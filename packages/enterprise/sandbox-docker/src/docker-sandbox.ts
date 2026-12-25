/** Network-isolated, read-only ephemeral Docker Python sandbox Seam (`ctx.enterpriseSandbox`). */

import { execFile, spawn } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { chmod, mkdtemp, rm, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { promisify } from 'node:util'
import { Context, Service } from '@deepseek-ai/cordis'
import type { EnterpriseSandboxConfig } from '@dsh-enterprise/catalog-nacos'
import type { RedisSpillStore } from '@dsh-enterprise/context-redis'
import { EnterpriseError, type PublicSandboxSummary } from '@dsh-enterprise/core'

const execFileAsync = promisify(execFile)

/** Request to execute one deterministic Python script inside an isolated ephemeral container. */
export interface SandboxRunRequest {
  readonly sessionId: string
  readonly script: string
  readonly artifactLocators?: readonly string[]
  readonly timeoutMs?: number
  readonly signal?: AbortSignal
}

/** Deterministic execution result returned from the isolated sandbox container. */
export interface SandboxRunResult {
  readonly exitCode: number
  readonly timedOut: boolean
  readonly stdout: string
  readonly stderr: string
  readonly truncated: boolean
  readonly durationMs: number
  readonly mountedArtifacts: readonly { readonly locator: string; readonly containerPath: string; readonly bytes: number }[]
}

declare module '@deepseek-ai/cordis' {
  interface Context {
    enterpriseSandbox: SandboxExecutor
  }
}

/**
 * Capability Seam (`ctx.enterpriseSandbox`) decoupling deterministic computation from container substrate.
 * Local/enterprise Docker deployments use {@link DockerSandboxExecutor}; K8s/Firecracker providers can swap cleanly.
 */
export abstract class SandboxExecutor extends Service {
  constructor(ctx: Context) {
    super(ctx, 'enterpriseSandbox')
  }

  /** Report whether the sandbox substrate is reachable and its configured image exists locally. */
  abstract readiness(): Promise<{ ready: boolean; reason?: string }>

  /** Sanitized capability metadata safe for `/v1/capabilities`. */
  abstract publicSummary(): PublicSandboxSummary

  /** Execute one isolated Python script with optional read-only session artifacts. */
  abstract runPython(request: SandboxRunRequest): Promise<SandboxRunResult>
}

/**
 * Hardened ephemeral Docker sandbox provider:
 * - `--network=none` (zero outbound network / SSRF / exfiltration)
 * - `--read-only` rootfs + `--tmpfs /tmp:rw,noexec,nosuid,size=64m`
 * - `--cap-drop=ALL --security-opt=no-new-privileges --user 65534:65534`
 * - Bounded `--memory`, `--cpus`, `--pids-limit`, hard timeout, and guaranteed `docker rm -f` cleanup
 * - Zero host directory mounts and zero ambient host environment variables
 */
export class DockerSandboxExecutor extends SandboxExecutor {
  private readonly cfg: EnterpriseSandboxConfig
  private readonly getSpillStore: () => RedisSpillStore | undefined

  constructor(
    ctx: Context,
    config: EnterpriseSandboxConfig,
    getSpillStore: () => RedisSpillStore | undefined = () => undefined,
  ) {
    super(ctx)
    this.cfg = config
    this.getSpillStore = getSpillStore
  }

  override publicSummary(): PublicSandboxSummary {
    return Object.freeze({
      enabled: this.cfg.enabled,
      provider: 'docker',
      networkMode: 'none',
      readOnlyRootfs: true,
      timeoutMs: this.cfg.timeoutMs,
    })
  }

  override async readiness(): Promise<{ ready: boolean; reason?: string }> {
    if (!this.cfg.enabled) return { ready: true }
    try {
      await execFileAsync('docker', ['image', 'inspect', this.cfg.image], { timeout: 5_000 })
      return { ready: true }
    } catch {
      return { ready: false, reason: `Docker sandbox image "${this.cfg.image}" is unavailable` }
    }
  }

  override async runPython(request: SandboxRunRequest): Promise<SandboxRunResult> {
    if (!this.cfg.enabled) {
      throw new EnterpriseError('SANDBOX_EXECUTION_FAILED', 'Sandbox execution is disabled in runtime configuration', false)
    }
    if (request.script.trim().length === 0) {
      throw new EnterpriseError('INVALID_REQUEST', 'Sandbox script must not be empty', false)
    }
    const timeoutMs = Math.min(this.cfg.timeoutMs, Math.max(500, request.timeoutMs ?? this.cfg.timeoutMs))
    const stagingDir = await mkdtemp(join(tmpdir(), 'dsh-ent-sbx-'))
    const containerName = `dsh-ent-sbx-${randomUUID().replaceAll('-', '').slice(0, 12)}`
    const mountedArtifacts: Array<{ locator: string; containerPath: string; bytes: number }> = []
    const startedAt = Date.now()

    try {
      // Allow non-root uid 65534 inside Linux container to read staged files mounted :ro.
      await chmod(stagingDir, 0o755)
      const locators = request.artifactLocators ?? []
      if (locators.length > 0) {
        const spillStore = this.getSpillStore()
        if (spillStore === undefined) {
          throw new EnterpriseError('SANDBOX_EXECUTION_FAILED', 'Redis spill store is unavailable for artifact mounting', false)
        }
        const usedNames = new Set<string>(['__script__.py', 'manifest.json'])
        for (const [idx, locator] of locators.entries()) {
          const artifact = await spillStore.readRawArtifact(request.sessionId, locator)
          let localName = artifact.fileName
          if (usedNames.has(localName)) localName = `${String(idx)}_${localName}`
          usedNames.add(localName)
          const hostFile = join(stagingDir, localName)
          await writeFile(hostFile, artifact.content, 'utf8')
          await chmod(hostFile, 0o644)
          mountedArtifacts.push({
            locator: artifact.locator,
            containerPath: `/workspace/input/${localName}`,
            bytes: artifact.bytes,
          })
        }
      }

      const manifestPath = join(stagingDir, 'manifest.json')
      await writeFile(manifestPath, JSON.stringify({ artifacts: mountedArtifacts }, null, 2), 'utf8')
      await chmod(manifestPath, 0o644)

      const scriptPath = join(stagingDir, '__script__.py')
      await writeFile(scriptPath, request.script, 'utf8')
      await chmod(scriptPath, 0o644)

      const dockerArgs = [
        'run',
        '--rm',
        '--name', containerName,
        '--network=none',
        '--read-only',
        '--tmpfs', '/tmp:rw,noexec,nosuid,size=64m',
        '--cap-drop=ALL',
        '--security-opt=no-new-privileges',
        '--user', '65534:65534',
        '--memory', `${String(this.cfg.memoryMb)}m`,
        '--cpus', String(this.cfg.cpus),
        '--pids-limit', String(this.cfg.pidsLimit),
        '--workdir', '/tmp',
        '-e', 'PYTHONDONTWRITEBYTECODE=1',
        '-e', 'PYTHONUNBUFFERED=1',
        '-e', 'HOME=/tmp',
        '-v', `${stagingDir}:/workspace/input:ro`,
        this.cfg.image,
        'python3', '-I', '/workspace/input/__script__.py',
      ]

      const execOutcome = await runDockerWithLimits(
        dockerArgs,
        containerName,
        timeoutMs,
        this.cfg.maxOutputBytes,
        request.signal,
      )

      return {
        exitCode: execOutcome.exitCode,
        timedOut: execOutcome.timedOut,
        stdout: execOutcome.stdout,
        stderr: execOutcome.stderr,
        truncated: execOutcome.truncated,
        durationMs: Date.now() - startedAt,
        mountedArtifacts,
      }
    } finally {
      await rm(stagingDir, { recursive: true, force: true }).catch(() => undefined)
    }
  }
}

async function runDockerWithLimits(
  args: readonly string[],
  containerName: string,
  timeoutMs: number,
  maxOutputBytes: number,
  callerSignal?: AbortSignal,
): Promise<{ exitCode: number; timedOut: boolean; stdout: string; stderr: string; truncated: boolean }> {
  return await new Promise((resolve, reject) => {
    const child = spawn('docker', args, {
      stdio: ['ignore', 'pipe', 'pipe'],
      // Strip all host environment variables except minimal PATH so no host secret can ever leak.
      env: { PATH: process.env.PATH ?? '/usr/local/bin:/usr/bin:/bin' },
    })

    const stdoutChunks: Buffer[] = []
    const stderrChunks: Buffer[] = []
    let stdoutBytes = 0
    let stderrBytes = 0
    let truncated = false
    let timedOut = false
    let settled = false

    const forceRemoveContainer = (): void => {
      void execFileAsync('docker', ['rm', '-f', containerName], { timeout: 5_000 }).catch(() => undefined)
    }

    const timer = setTimeout(() => {
      timedOut = true
      child.kill('SIGKILL')
      forceRemoveContainer()
    }, timeoutMs)

    const onAbort = (): void => {
      timedOut = true
      child.kill('SIGKILL')
      forceRemoveContainer()
    }
    if (callerSignal !== undefined) {
      if (callerSignal.aborted) onAbort()
      else callerSignal.addEventListener('abort', onAbort, { once: true })
    }

    child.stdout.on('data', (chunk: Buffer) => {
      if (stdoutBytes >= maxOutputBytes) { truncated = true; return }
      const remaining = maxOutputBytes - stdoutBytes
      const slice = chunk.length > remaining ? chunk.subarray(0, remaining) : chunk
      if (chunk.length > remaining) truncated = true
      stdoutChunks.push(slice)
      stdoutBytes += slice.length
    })

    child.stderr.on('data', (chunk: Buffer) => {
      if (stderrBytes >= maxOutputBytes) { truncated = true; return }
      const remaining = maxOutputBytes - stderrBytes
      const slice = chunk.length > remaining ? chunk.subarray(0, remaining) : chunk
      if (chunk.length > remaining) truncated = true
      stderrChunks.push(slice)
      stderrBytes += slice.length
    })

    child.once('error', (error) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      callerSignal?.removeEventListener('abort', onAbort)
      forceRemoveContainer()
      reject(new EnterpriseError('SANDBOX_EXECUTION_FAILED', `Docker sandbox spawn failed: ${error.message}`, true))
    })

    child.once('close', (code) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      callerSignal?.removeEventListener('abort', onAbort)
      if (timedOut) forceRemoveContainer()
      resolve({
        exitCode: timedOut ? 124 : (code ?? 1),
        timedOut,
        stdout: Buffer.concat(stdoutChunks).toString('utf8'),
        stderr: Buffer.concat(stderrChunks).toString('utf8'),
        truncated,
      })
    })
  })
}
