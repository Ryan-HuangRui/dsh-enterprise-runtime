/** Anti-poisoning Operations Memory service with evidence Write Gate, 3-way break-glass, and Redis alert cooldown. */

import { createHash } from 'node:crypto'
import { Context, Service } from '@deepseek-ai/cordis'
import {
  assertTenantAccess,
  EnterpriseError,
  type EnterpriseOpsMemoryRecord,
  type OpsMemoryStatus,
  type OpsMemoryType,
  type TenantContext,
} from '@dsh-enterprise/core'
import { redactTextPayload } from '@dsh-enterprise/governance'
import type {} from '@dsh-enterprise/store-mysql'
import { Redis } from 'ioredis'
import { z } from 'zod'

/** Optional Redis configuration for distributed alert cooldown suppression. */
export interface OpsMemoryRedisConfig {
  readonly url: string
  readonly keyPrefix: string
  readonly connectTimeoutMs: number
}

/** Structured input validated by the anti-poisoning Write Gate before persistence. */
export interface WriteOpsMemoryInput {
  readonly memoryType: OpsMemoryType
  readonly serviceName: string
  readonly errorCode: string
  readonly appVersion: string
  readonly summary: string
  readonly evidenceSessionId: string
  readonly evidenceEventSeq: number
  readonly confidence?: number
  readonly ttlSeconds?: number
  readonly burstThreshold?: number
  readonly burstWindowSeconds?: number
}

/** Input for checking whether a patrol anomaly should be suppressed as known noise or broken-glass escalated. */
export interface NoiseEvaluationInput {
  readonly tenantId: string
  readonly workspaceId: string
  readonly serviceName: string
  readonly errorCode: string
  readonly currentAppVersion: string
  readonly observedCount: number
}

/** Decision returned by {@link OpsMemoryService.evaluateNoiseSuppression}. */
export type NoiseEvaluationResult =
  | { readonly kind: 'no_match' }
  | { readonly kind: 'suppressed'; readonly memory: EnterpriseOpsMemoryRecord }
  | {
    readonly kind: 'break_glass'
    readonly memory: EnterpriseOpsMemoryRecord
    readonly reason: 'ttl_expired' | 'app_version_changed' | 'burst_threshold_exceeded'
    readonly detail: string
  }

const nonEmpty = z.string().trim().min(1)
const writeMemorySchema = z.object({
  memoryType: z.enum(['KNOWN_NOISE', 'RUNBOOK_HINT', 'INCIDENT_PATTERN']),
  serviceName: nonEmpty.max(128),
  errorCode: nonEmpty.max(128),
  appVersion: nonEmpty.max(64),
  summary: nonEmpty.max(1024),
  evidenceSessionId: nonEmpty.max(64),
  evidenceEventSeq: z.number().int().min(0),
  confidence: z.number().min(0).max(1).default(0.85),
  ttlSeconds: z.number().int().min(1).max(604_800).default(86_400),
  burstThreshold: z.number().int().min(1).max(100_000).default(20),
  burstWindowSeconds: z.number().int().min(60).max(86_400).default(300),
}).strict()

const WRITER_ROLES = new Set(['ops:memory:write', 'patrol:run', 'ops:admin'])

/** Compute deterministic dedup fingerprint over `(memoryType, serviceName, errorCode)`. */
export function computeOpsMemoryFingerprint(
  memoryType: OpsMemoryType,
  serviceName: string,
  errorCode: string,
): string {
  return createHash('sha256')
    .update(`${memoryType}\u0000${serviceName.trim()}\u0000${errorCode.trim()}`)
    .digest('hex')
}

declare module '@deepseek-ai/cordis' {
  interface Context {
    enterpriseOpsMemory: OpsMemoryService
  }
}

/**
 * Anti-poisoning operations memory service (`ctx.enterpriseOpsMemory`):
 * - Enforces structured schema, role/profile authorization, real MySQL evidence grounding, and PII scrubbing on write
 * - Prevents false silence via TTL expiry, app-version change, and burst-threshold break-glass invalidation
 * - Coordinates distributed Redis alert cooldowns to avoid notification storms
 */
export class OpsMemoryService extends Service {
  static inject = ['enterpriseStore']

  private readonly redis: Redis | undefined
  private readonly prefix: string
  private readonly state = { closed: false }

  constructor(ctx: Context, redisConfig?: OpsMemoryRedisConfig) {
    super(ctx, 'enterpriseOpsMemory')
    this.prefix = redisConfig?.keyPrefix ?? 'ent:'
    if (redisConfig !== undefined) {
      this.redis = new Redis(redisConfig.url, {
        lazyConnect: true,
        connectTimeout: redisConfig.connectTimeoutMs,
        maxRetriesPerRequest: 2,
        enableReadyCheck: true,
      })
      ctx.effect(() => async () => { await this.close() }, 'enterprise-ops-memory: close redis client')
    }
  }

  /** Verify optional Redis connection on startup. */
  async connectAndVerify(): Promise<void> {
    if (this.redis === undefined) return
    if (this.redis.status === 'wait') await this.redis.connect()
    await this.redis.ping()
  }

  /**
   * Persist one structured operations memory entry through the anti-poisoning Write Gate:
   * 1. Caller must hold a memory-writer role (`ops:memory:write`, `patrol:run`, or `ops:admin`)
   * 2. Input must satisfy strict structured schema (no free-form hallucinated prose)
   * 3. `evidenceSessionId` must exist in MySQL under caller's tenant+workspace AND contain `evidenceEventSeq`
   * 4. Summary text is scrubbed for PII/secrets before storage
   */
  async writeMemory(
    actor: TenantContext,
    rawInput: WriteOpsMemoryInput,
    options: { readonly profileWriteEnabled?: boolean } = {},
  ): Promise<EnterpriseOpsMemoryRecord> {
    if (options.profileWriteEnabled === false) {
      throw new EnterpriseError('MEMORY_WRITE_DENIED', 'Current profile does not allow writing to Ops Memory', false)
    }
    const authorized = actor.roles.some(role => WRITER_ROLES.has(role))
    if (!authorized) {
      throw new EnterpriseError(
        'MEMORY_WRITE_DENIED',
        'Caller lacks required role (ops:memory:write | patrol:run | ops:admin) to write Ops Memory',
        false,
      )
    }

    const parsed = writeMemorySchema.safeParse(rawInput)
    if (!parsed.success) {
      throw new EnterpriseError('MEMORY_WRITE_DENIED', 'Ops Memory payload failed structured Write Gate schema', false)
    }
    const input = parsed.data

    const session = await this.ctx.enterpriseStore.getSession(input.evidenceSessionId)
    if (session === undefined) {
      throw new EnterpriseError(
        'MEMORY_WRITE_DENIED',
        `Write Gate rejected ungrounded memory: evidenceSessionId "${input.evidenceSessionId}" does not exist`,
        false,
      )
    }
    try {
      assertTenantAccess(actor, session)
    } catch {
      throw new EnterpriseError(
        'MEMORY_WRITE_DENIED',
        'Write Gate rejected cross-tenant evidence session reference',
        false,
      )
    }

    const eventExists = await this.ctx.enterpriseStore.hasSessionEvent(input.evidenceSessionId, input.evidenceEventSeq)
    if (!eventExists) {
      throw new EnterpriseError(
        'MEMORY_WRITE_DENIED',
        `Write Gate rejected ungrounded memory: event seq ${String(input.evidenceEventSeq)} not found in session`,
        false,
      )
    }

    const scrubbedSummary = redactTextPayload(input.summary).redacted
    const fingerprint = computeOpsMemoryFingerprint(input.memoryType, input.serviceName, input.errorCode)
    const expiresAt = new Date(Date.now() + input.ttlSeconds * 1_000)

    return await this.ctx.enterpriseStore.upsertOpsMemory({
      tenantId: actor.tenantId,
      workspaceId: actor.workspaceId,
      memoryType: input.memoryType,
      fingerprint,
      serviceName: input.serviceName,
      errorCode: input.errorCode,
      appVersion: input.appVersion,
      summary: scrubbedSummary,
      evidenceSessionId: input.evidenceSessionId,
      evidenceEventSeq: input.evidenceEventSeq,
      confidence: input.confidence,
      burstThreshold: input.burstThreshold,
      burstWindowSeconds: input.burstWindowSeconds,
      expiresAt,
      createdBy: actor.subject,
    })
  }

  /**
   * Evaluate whether an incoming probe anomaly matches an active `KNOWN_NOISE` entry or trips break-glass:
   * - Expired TTL -> transitions entry to `EXPIRED` and breaks glass
   * - App version changed -> transitions entry to `BROKEN_GLASS` and breaks glass
   * - Burst threshold exceeded -> transitions entry to `BROKEN_GLASS` and breaks glass
   */
  async evaluateNoiseSuppression(input: NoiseEvaluationInput): Promise<NoiseEvaluationResult> {
    const memory = await this.ctx.enterpriseStore.findActiveNoiseMemory(
      input.tenantId,
      input.workspaceId,
      input.serviceName,
      input.errorCode,
    )
    if (memory === undefined) return { kind: 'no_match' }

    if (new Date(memory.expiresAt).getTime() <= Date.now()) {
      const detail = `Memory TTL expired at ${memory.expiresAt}`
      await this.ctx.enterpriseStore.updateOpsMemoryStatus(memory.memoryId, 'EXPIRED', detail)
      return {
        kind: 'break_glass',
        memory: { ...memory, status: 'EXPIRED', breakGlassReason: detail },
        reason: 'ttl_expired',
        detail,
      }
    }

    if (memory.appVersion !== input.currentAppVersion) {
      const detail = `Application version changed from ${memory.appVersion} to ${input.currentAppVersion}`
      await this.ctx.enterpriseStore.updateOpsMemoryStatus(memory.memoryId, 'BROKEN_GLASS', detail)
      return {
        kind: 'break_glass',
        memory: { ...memory, status: 'BROKEN_GLASS', breakGlassReason: detail },
        reason: 'app_version_changed',
        detail,
      }
    }

    if (input.observedCount >= memory.burstThreshold) {
      const detail = `Observed count ${String(input.observedCount)} reached burst threshold ${String(memory.burstThreshold)}`
      await this.ctx.enterpriseStore.updateOpsMemoryStatus(memory.memoryId, 'BROKEN_GLASS', detail)
      return {
        kind: 'break_glass',
        memory: { ...memory, status: 'BROKEN_GLASS', breakGlassReason: detail },
        reason: 'burst_threshold_exceeded',
        detail,
      }
    }

    return { kind: 'suppressed', memory }
  }

  /** List ops memory records owned by caller's tenant and workspace. */
  async listMemory(
    actor: TenantContext,
    status?: OpsMemoryStatus,
    limit: number = 50,
  ): Promise<readonly EnterpriseOpsMemoryRecord[]> {
    return await this.ctx.enterpriseStore.listOpsMemory(actor.tenantId, actor.workspaceId, status, limit)
  }

  /**
   * Atomically acquire a distributed alert cooldown window in Redis (`SET ... NX EX`).
   * Returns `{ inCooldown: true }` when an identical alert already fired within `cooldownSeconds`.
   */
  async checkAlertCooldown(
    tenantId: string,
    fingerprint: string,
    cooldownSeconds: number,
  ): Promise<{ inCooldown: boolean }> {
    if (this.redis === undefined || cooldownSeconds <= 0) return { inCooldown: false }
    const key = `${this.prefix}cooldown:${tenantId}:${fingerprint}`
    const acquired = await this.redis.set(key, '1', 'EX', cooldownSeconds, 'NX')
    return { inCooldown: acquired === null }
  }

  /** Close optional Redis connection idempotently. */
  async close(): Promise<void> {
    if (this.state.closed) return
    this.state.closed = true
    if (this.redis !== undefined && this.redis.status !== 'end') {
      await this.redis.quit().catch(() => { this.redis?.disconnect() })
    }
  }
}
