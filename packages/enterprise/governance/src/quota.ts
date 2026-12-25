/** Atomic Redis Lua-backed per-tenant request rate and active turn concurrency quota service. */

import { Context, Service } from '@deepseek-ai/cordis'
import { Redis } from 'ioredis'
import type { EnterpriseGovernanceConfig } from '@dsh-enterprise/catalog-nacos'
import { EnterpriseError } from '@dsh-enterprise/core'

/** Connection settings for {@link RedisTenantQuota}. */
export interface RedisQuotaConnectionConfig {
  /** Redis connection URL (never logged or serialized into capabilities). */
  readonly url: string
  /** Key prefix namespace isolating enterprise keys in a shared Redis instance. */
  readonly keyPrefix: string
  /** TCP connection timeout in milliseconds. */
  readonly connectTimeoutMs: number
}

/** Atomic RPM check outcome. */
export interface RateQuotaOutcome {
  readonly allowed: boolean
  readonly current: number
  readonly limit: number
  readonly retryAfterSeconds: number
}

/** Atomic concurrency acquisition outcome. */
export interface ConcurrencyQuotaOutcome {
  readonly acquired: boolean
  readonly active: number
  readonly limit: number
}

const RPM_LUA = `
local key = KEYS[1]
local limit = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])
local current = redis.call('INCR', key)
if current == 1 then
  redis.call('EXPIRE', key, ttl)
end
local remainingTtl = redis.call('TTL', key)
if remainingTtl < 1 then
  remainingTtl = ttl
end
if current > limit then
  return {0, current, remainingTtl}
end
return {1, current, remainingTtl}
`

const CONCURRENCY_ACQUIRE_LUA = `
local key = KEYS[1]
local nowMs = tonumber(ARGV[1])
local expireMs = tonumber(ARGV[2])
local limit = tonumber(ARGV[3])
local member = ARGV[4]
local keyTtlSec = tonumber(ARGV[5])
redis.call('ZREMRANGEBYSCORE', key, '-inf', nowMs)
local existing = redis.call('ZSCORE', key, member)
if existing then
  redis.call('ZADD', key, expireMs, member)
  redis.call('EXPIRE', key, keyTtlSec)
  local active = redis.call('ZCARD', key)
  return {1, active}
end
local active = redis.call('ZCARD', key)
if active >= limit then
  return {0, active}
end
redis.call('ZADD', key, expireMs, member)
redis.call('EXPIRE', key, keyTtlSec)
return {1, active + 1}
`

declare module '@deepseek-ai/cordis' {
  interface Context {
    enterpriseQuota: RedisTenantQuota
  }
}

/**
 * Multi-replica consistent per-tenant RPM and active-turn concurrency quota service (`ctx.enterpriseQuota`).
 * Uses atomic Redis Lua scripts with lease-expiring ZSET members so crashed pods never leak slots.
 */
export class RedisTenantQuota extends Service {
  private readonly redis: Redis
  private readonly prefix: string
  private readonly state = { closed: false }

  constructor(ctx: Context, config: RedisQuotaConnectionConfig) {
    super(ctx, 'enterpriseQuota')
    this.prefix = config.keyPrefix
    this.redis = new Redis(config.url, {
      lazyConnect: true,
      connectTimeout: config.connectTimeoutMs,
      maxRetriesPerRequest: 2,
      enableReadyCheck: true,
    })
    ctx.effect(() => async () => { await this.close() }, 'enterprise-quota: close redis client')
  }

  /** Verify Redis connectivity during startup without leaking connection URIs. */
  async connectAndVerify(): Promise<void> {
    if (this.redis.status === 'wait') {
      await this.redis.connect()
    }
    await this.redis.ping()
  }

  /** Report whether Redis is currently reachable for `/health/ready`. */
  async readiness(): Promise<{ ready: boolean; reason?: string }> {
    try {
      await this.redis.ping()
      return { ready: true }
    } catch {
      return { ready: false, reason: 'Redis readiness check failed' }
    }
  }

  /**
   * Atomically consume 1 request from a tenant's current minute bucket.
   * @param tenantId - verified caller tenant id.
   * @param limitPerMinute - configured RPM cap.
   */
  async checkRateLimit(tenantId: string, limitPerMinute: number): Promise<RateQuotaOutcome> {
    const minuteBucket = Math.floor(Date.now() / 60_000)
    const key = `${this.prefix}rl:${tenantId}:${String(minuteBucket)}`
    const result = await this.redis.eval(RPM_LUA, 1, key, String(limitPerMinute), '65') as [number, number, number]
    return {
      allowed: result[0] === 1,
      current: result[1],
      limit: limitPerMinute,
      retryAfterSeconds: Math.max(1, result[2]),
    }
  }

  /**
   * Atomically acquire one concurrency slot for `turnId` under `tenantId`.
   * Stale entries older than `Date.now()` are evicted atomically before checking capacity.
   */
  async acquireTurnSlot(
    tenantId: string,
    turnId: string,
    maxConcurrent: number,
    leaseSeconds: number,
  ): Promise<ConcurrencyQuotaOutcome> {
    const key = `${this.prefix}conc:${tenantId}`
    const nowMs = Date.now()
    const expireMs = nowMs + leaseSeconds * 1_000
    const result = await this.redis.eval(
      CONCURRENCY_ACQUIRE_LUA,
      1,
      key,
      String(nowMs),
      String(expireMs),
      String(maxConcurrent),
      turnId,
      String(leaseSeconds + 60),
    ) as [number, number]
    return {
      acquired: result[0] === 1,
      active: result[1],
      limit: maxConcurrent,
    }
  }

  /** Release a tenant concurrency slot idempotently (called on turn completion, failure, or HITL suspend). */
  async releaseTurnSlot(tenantId: string, turnId: string): Promise<void> {
    const key = `${this.prefix}conc:${tenantId}`
    await this.redis.zrem(key, turnId)
  }

  /**
   * Enforce both RPM and active concurrency quotas for one turn admission.
   * Throws `TENANT_QUOTA_EXCEEDED` (HTTP 429) with `retryAfterSeconds` detail when breached.
   */
  async enforceAndAcquireTurn(
    tenantId: string,
    turnId: string,
    quota: EnterpriseGovernanceConfig['quota'],
  ): Promise<() => Promise<void>> {
    if (!quota.enabled) {
      return async () => {}
    }
    const rpm = await this.checkRateLimit(tenantId, quota.requestsPerMinutePerTenant)
    if (!rpm.allowed) {
      throw new EnterpriseError(
        'TENANT_QUOTA_EXCEEDED',
        `Tenant request rate limit exceeded (${String(rpm.limit)} requests/min)`,
        true,
        { quotaType: 'rpm', limit: rpm.limit, retryAfterSeconds: rpm.retryAfterSeconds },
      )
    }
    const conc = await this.acquireTurnSlot(
      tenantId,
      turnId,
      quota.maxConcurrentTurnsPerTenant,
      quota.concurrencyLeaseSeconds,
    )
    if (!conc.acquired) {
      throw new EnterpriseError(
        'TENANT_QUOTA_EXCEEDED',
        `Tenant concurrent turn limit exceeded (${String(conc.limit)} active turns)`,
        true,
        { quotaType: 'concurrency', active: conc.active, limit: conc.limit, retryAfterSeconds: 5 },
      )
    }
    let released = false
    return async () => {
      if (released) return
      released = true
      await this.releaseTurnSlot(tenantId, turnId).catch(() => undefined)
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
}
