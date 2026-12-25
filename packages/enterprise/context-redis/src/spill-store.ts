/** Redis-backed implementation of DSH native `SpillStore` (`ctx.spillStore`) with strict session isolation. */

import { randomUUID } from 'node:crypto'
import type { Context } from '@deepseek-ai/cordis'
import { SpillLocator, SpillStore, type SaveTextSpill, type SpillRef } from '@deepseek-ai/dsh-spill'
import { EnterpriseError } from '@dsh-enterprise/core'
import { Redis } from 'ioredis'

/** Connection and retention configuration for {@link RedisSpillStore}. */
export interface RedisSpillStoreConfig {
  /** Redis connection URL (never logged or serialized). */
  readonly url: string
  /** Key namespace prefix (e.g. `ent:`). */
  readonly keyPrefix: string
  /** TCP connection timeout in milliseconds. */
  readonly connectTimeoutMs: number
  /** Artifact retention TTL in seconds. */
  readonly ttlSeconds: number
}

/** Stored artifact payload retrieved for slicing or read-only sandbox mounting. */
export interface StoredSpillArtifact {
  readonly locator: string
  readonly sessionId: string
  readonly artifactId: string
  readonly fileName: string
  readonly bytes: number
  readonly content: string
  readonly createdAt: string
}

/** Slice options for reading a Redis spill artifact without bloating model context. */
export interface ReadArtifactSliceOptions {
  readonly offsetLines?: number
  readonly limitLines?: number
  readonly grepPattern?: string
  readonly maxBytes?: number
}

/** Paginated slice returned by {@link RedisSpillStore.readArtifactSlice}. */
export interface ArtifactSliceResult {
  readonly locator: string
  readonly fileName: string
  readonly totalBytes: number
  readonly totalLines: number
  readonly matchedLines: number
  readonly offsetLines: number
  readonly returnedLines: number
  readonly truncated: boolean
  readonly content: string
}

const LOCATOR_PATTERN = /^artifact:\/\/([A-Za-z0-9_.-]+)\/(art_[A-Za-z0-9_-]+)\/([A-Za-z0-9._-]+)$/u

/**
 * Session-scoped Redis spill artifact store implementing DSH's `SpillStore` Seam (`ctx.spillStore`).
 * Works seamlessly with `@deepseek-ai/dsh-spill-policy`, `read_artifact`, and `DockerSandboxExecutor`.
 */
export class RedisSpillStore extends SpillStore {
  private readonly redis: Redis
  private readonly prefix: string
  private readonly ttlSeconds: number
  private readonly state = { closed: false }

  constructor(ctx: Context, config: RedisSpillStoreConfig) {
    super(ctx)
    this.prefix = config.keyPrefix
    this.ttlSeconds = config.ttlSeconds
    this.redis = new Redis(config.url, {
      lazyConnect: true,
      connectTimeout: config.connectTimeoutMs,
      maxRetriesPerRequest: 2,
      enableReadyCheck: true,
    })
    ctx.effect(() => async () => { await this.close() }, 'enterprise-context-redis: close redis client')
  }

  /** Verify Redis connectivity during runtime startup. */
  async connectAndVerify(): Promise<void> {
    if (this.redis.status === 'wait') {
      await this.redis.connect()
    }
    await this.redis.ping()
  }

  /** Persist oversized text verbatim under a session-scoped Redis key with TTL. */
  override async saveText(input: SaveTextSpill): Promise<SpillRef> {
    const sessionId = String(input.owner.sessionId)
    const fileName = sanitizeFileName(input.suggestedName)
    const artifactId = `art_${randomUUID().replaceAll('-', '').slice(0, 12)}`
    const locator = `artifact://${sessionId}/${artifactId}/${fileName}`
    const bytes = Buffer.byteLength(input.content, 'utf8')

    const record: StoredSpillArtifact = {
      locator,
      sessionId,
      artifactId,
      fileName,
      bytes,
      content: input.content,
      createdAt: new Date().toISOString(),
    }

    const key = this.artifactKey(sessionId, artifactId)
    await this.redis.set(key, JSON.stringify(record), 'EX', this.ttlSeconds)

    return {
      locator: SpillLocator(locator),
      bytes,
      retrievalHint: `Inspect slices with read_artifact(locator="${locator}") or mount read-only inside run_sandbox_python(artifactLocators=["${locator}"]) for deterministic analysis.`,
    }
  }

  /**
   * Load full raw artifact text after enforcing strict session ownership (`FORBIDDEN_ARTIFACT` on mismatch).
   * Used by `read_artifact` and `DockerSandboxExecutor` to materialize read-only container inputs.
   */
  async readRawArtifact(callerSessionId: string, locator: string): Promise<StoredSpillArtifact> {
    const parsed = parseLocator(locator)
    if (parsed.sessionId !== callerSessionId) {
      throw new EnterpriseError(
        'FORBIDDEN_ARTIFACT',
        'Access denied to spill artifact belonging to another session',
        false,
      )
    }
    const raw = await this.redis.get(this.artifactKey(parsed.sessionId, parsed.artifactId))
    if (raw === null) {
      throw new EnterpriseError('ARTIFACT_NOT_FOUND', `Artifact "${locator}" not found or expired`, false)
    }
    const record = JSON.parse(raw) as StoredSpillArtifact
    if (record.sessionId !== callerSessionId) {
      throw new EnterpriseError(
        'FORBIDDEN_ARTIFACT',
        'Access denied to spill artifact belonging to another session',
        false,
      )
    }
    return record
  }

  /**
   * Read a line-bounded (and optionally filtered) slice of a session-owned Redis spill artifact.
   */
  async readArtifactSlice(
    callerSessionId: string,
    locator: string,
    options: ReadArtifactSliceOptions = {},
  ): Promise<ArtifactSliceResult> {
    const artifact = await this.readRawArtifact(callerSessionId, locator)
    const allLines = artifact.content.split(/\r?\n/u)
    const grep = options.grepPattern?.trim()
    const filtered = grep !== undefined && grep.length > 0
      ? allLines.filter(line => line.toLowerCase().includes(grep.toLowerCase()))
      : allLines

    const offset = Math.max(0, Math.floor(options.offsetLines ?? 0))
    const limit = Math.max(1, Math.min(500, Math.floor(options.limitLines ?? 80)))
    const maxBytes = Math.max(512, options.maxBytes ?? 32_768)

    const selected = filtered.slice(offset, offset + limit)
    const outLines: string[] = []
    let usedBytes = 0
    let byteTruncated = false

    for (const line of selected) {
      const lineBytes = Buffer.byteLength(line, 'utf8') + 1
      if (outLines.length > 0 && usedBytes + lineBytes > maxBytes) {
        byteTruncated = true
        break
      }
      outLines.push(line)
      usedBytes += lineBytes
    }

    const truncated = byteTruncated || offset + outLines.length < filtered.length
    return {
      locator: artifact.locator,
      fileName: artifact.fileName,
      totalBytes: artifact.bytes,
      totalLines: allLines.length,
      matchedLines: filtered.length,
      offsetLines: offset,
      returnedLines: outLines.length,
      truncated,
      content: outLines.join('\n'),
    }
  }

  /** Close the Redis client idempotently. */
  async close(): Promise<void> {
    if (this.state.closed) return
    this.state.closed = true
    if (this.redis.status !== 'end') {
      await this.redis.quit().catch(() => { this.redis.disconnect() })
    }
  }

  private artifactKey(sessionId: string, artifactId: string): string {
    return `${this.prefix}spill:${sessionId}:${artifactId}`
  }
}

function parseLocator(locator: string): { sessionId: string; artifactId: string; fileName: string } {
  const match = LOCATOR_PATTERN.exec(locator.trim())
  if (match?.[1] === undefined || match[2] === undefined || match[3] === undefined) {
    throw new EnterpriseError('INVALID_REQUEST', `Invalid artifact locator format: "${locator}"`, false)
  }
  return { sessionId: match[1], artifactId: match[2], fileName: match[3] }
}

function sanitizeFileName(suggested: string): string {
  const base = suggested.split(/[/\\]/u).at(-1) ?? 'artifact.txt'
  const cleaned = base.replace(/[^A-Za-z0-9._-]/gu, '_').replace(/^\.+/u, '')
  return cleaned.length > 0 ? cleaned.slice(0, 64) : 'artifact.txt'
}
