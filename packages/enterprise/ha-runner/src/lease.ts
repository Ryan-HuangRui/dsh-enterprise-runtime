/** Distributed Redis Turn Lease manager with atomic CAS heartbeat renewal and safe release. */

import { randomUUID } from 'node:crypto'
import { Context, Service } from '@deepseek-ai/cordis'
import { Redis } from 'ioredis'

/** Connection and timing configuration for {@link RedisTurnLeaseManager}. */
export interface TurnLeaseConfig {
  /** Redis connection URL (never logged or serialized). */
  readonly url: string
  /** Namespace prefix isolating HA lease keys in a shared Redis instance. */
  readonly keyPrefix: string
  /** TCP connection timeout in milliseconds. */
  readonly connectTimeoutMs: number
  /** Stable identifier for this runtime replica (e.g. Pod name or `replica-a`). */
  readonly replicaId: string
  /** Default lease TTL in milliseconds before a crashed peer's lease expires. */
  readonly leaseTtlMs: number
  /** Heartbeat renewal interval in milliseconds (must be < leaseTtlMs). */
  readonly heartbeatIntervalMs: number
}

/** Active distributed Turn Lease held by this replica, with automatic background heartbeat renewal. */
export interface ActiveTurnLease {
  readonly turnId: string
  readonly replicaId: string
  readonly ownerToken: string
  /** Whether the most recent heartbeat confirmed this replica still owns the lease. */
  isHeld(): boolean
  /** Stop heartbeat renewal and atomically release the Redis key if still owned by this token. */
  release(): Promise<void>
}

const RENEW_CAS_LUA = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]))
end
return 0
`

const RELEASE_CAS_LUA = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`

declare module '@deepseek-ai/cordis' {
  interface Context {
    enterpriseLease: RedisTurnLeaseManager
  }
}

/**
 * Multi-replica Redis fencing lease manager (`ctx.enterpriseLease`).
 * Prevents split-brain concurrent execution of the same Turn across replicas while allowing
 * rapid automatic takeover once a `kill -9`'d replica stops renewing its heartbeat.
 */
export class RedisTurnLeaseManager extends Service {
  private readonly redis: Redis
  private readonly prefix: string
  private readonly cfg: TurnLeaseConfig
  private readonly activeLeases = new Map<string, ActiveTurnLease>()
  private readonly state = { closed: false }

  constructor(ctx: Context, config: TurnLeaseConfig) {
    super(ctx, 'enterpriseLease')
    this.cfg = config
    this.prefix = config.keyPrefix
    this.redis = new Redis(config.url, {
      lazyConnect: true,
      connectTimeout: config.connectTimeoutMs,
      maxRetriesPerRequest: 2,
      enableReadyCheck: true,
    })
    ctx.effect(() => async () => { await this.close() }, 'enterprise-ha-lease: close redis client')
  }

  /** Stable replica identifier owning leases minted by this service. */
  get replicaId(): string {
    return this.cfg.replicaId
  }

  /** Verify Redis connectivity during startup. */
  async connectAndVerify(): Promise<void> {
    if (this.redis.status === 'wait') await this.redis.connect()
    await this.redis.ping()
  }

  /**
   * Attempt to atomically acquire the distributed lease for `turnId` (`SET key token PX ttl NX`).
   * Returns an {@link ActiveTurnLease} with automatic CAS heartbeat renewal, or `undefined` if another replica holds it.
   */
  async tryAcquire(
    turnId: string,
    overrideTtlMs?: number,
    overrideHeartbeatMs?: number,
    autoRenew: boolean = true,
  ): Promise<ActiveTurnLease | undefined> {
    if (this.state.closed) return undefined
    const ttlMs = overrideTtlMs ?? this.cfg.leaseTtlMs
    const heartbeatMs = Math.min(Math.floor(ttlMs / 2), overrideHeartbeatMs ?? this.cfg.heartbeatIntervalMs)
    const key = this.leaseKey(turnId)
    const ownerToken = `${this.cfg.replicaId}:${randomUUID()}`

    const ok = await this.redis.set(key, ownerToken, 'PX', ttlMs, 'NX')
    if (ok !== 'OK') return undefined

    let held = true
    let released = false

    const timer = autoRenew
      ? setInterval(() => {
        if (released || this.state.closed) return
        void this.redis.eval(RENEW_CAS_LUA, 1, key, ownerToken, String(ttlMs))
          .then((renewed) => {
            if (renewed !== 1) held = false
          })
          .catch(() => {
            // Transient Redis hiccup: next heartbeat retries before TTL expiry.
          })
      }, Math.max(100, heartbeatMs))
      : undefined
    timer?.unref()

    const handle: ActiveTurnLease = {
      turnId,
      replicaId: this.cfg.replicaId,
      ownerToken,
      isHeld: () => held && !released,
      release: async () => {
        if (released) return
        released = true
        held = false
        if (timer !== undefined) clearInterval(timer)
        this.activeLeases.delete(turnId)
        if (!this.state.closed && this.redis.status !== 'end') {
          await this.redis.eval(RELEASE_CAS_LUA, 1, key, ownerToken).catch(() => undefined)
        }
      },
    }

    this.activeLeases.set(turnId, handle)
    return handle
  }

  /** Check whether any replica currently holds an unexpired Redis lease for `turnId`. */
  async isLeased(turnId: string): Promise<boolean> {
    const val = await this.redis.get(this.leaseKey(turnId))
    return val !== null
  }

  /** Release all active leases owned by this replica and close Redis idempotently. */
  async close(): Promise<void> {
    if (this.state.closed) return
    const leases = [...this.activeLeases.values()]
    await Promise.allSettled(leases.map(l => l.release()))
    this.state.closed = true
    if (this.redis.status !== 'end') {
      await this.redis.quit().catch(() => { this.redis.disconnect() })
    }
  }

  private leaseKey(turnId: string): string {
    return `${this.prefix}lease:turn:${turnId}`
  }
}
