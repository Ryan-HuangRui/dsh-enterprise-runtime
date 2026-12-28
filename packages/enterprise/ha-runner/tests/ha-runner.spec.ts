import { randomUUID } from 'node:crypto'
import { setTimeout as delay } from 'node:timers/promises'
import { Context } from '@deepseek-ai/cordis'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { enterpriseGovernanceConfigSchema } from '@dsh-enterprise/catalog-nacos'
import { EnterpriseGovernanceService } from '@dsh-enterprise/governance'
import { EnterpriseMysql, MysqlEnterpriseStore } from '@dsh-enterprise/store-mysql'
import { RedisTurnLeaseManager, ToolIdempotencyLedger } from '../src/index.ts'

const MYSQL_URI = process.env.ENT_TEST_MYSQL_URI ?? 'mysql://ent_runtime:ent_local_runtime_pw@127.0.0.1:3306/ent_runtime'
const REDIS_URL = process.env.ENT_TEST_REDIS_URL ?? 'redis://127.0.0.1:6379/0'

describe('@dsh-enterprise/ha-runner (real Redis leases + MySQL side-effect idempotency)', () => {
  const ctxA = new Context()
  const ctxB = new Context()
  const prefix = `ent-ha-test-${randomUUID().slice(0, 8)}:`
  const testTenant = `tenant-ha-${randomUUID().slice(0, 8)}`
  let dbA!: EnterpriseMysql
  let storeA!: MysqlEnterpriseStore

  beforeAll(async () => {
    dbA = new EnterpriseMysql(ctxA, { uri: MYSQL_URI, connectionLimit: 4 })
    await dbA.verifySchema()
    storeA = new MysqlEnterpriseStore(ctxA)
    new EnterpriseGovernanceService(ctxA, enterpriseGovernanceConfigSchema.parse({}))
    new ToolIdempotencyLedger(ctxA, 'replica-a')

    const leaseA = new RedisTurnLeaseManager(ctxA, {
      url: REDIS_URL,
      keyPrefix: prefix,
      connectTimeoutMs: 5_000,
      replicaId: 'replica-a',
      leaseTtlMs: 1_200,
      heartbeatIntervalMs: 300,
    })
    await leaseA.connectAndVerify()

    const leaseB = new RedisTurnLeaseManager(ctxB, {
      url: REDIS_URL,
      keyPrefix: prefix,
      connectTimeoutMs: 5_000,
      replicaId: 'replica-b',
      leaseTtlMs: 1_200,
      heartbeatIntervalMs: 300,
    })
    await leaseB.connectAndVerify()
  })

  afterAll(async () => {
    await dbA.execute('DELETE FROM ent_tool_idempotency WHERE tenant_id = ?', [testTenant]).catch(() => undefined)
    await ctxA.fiber.dispose()
    await ctxB.fiber.dispose()
  })

  it('enforces mutual exclusion via Redis Turn leases and allows takeover after expiry or release', async () => {
    const turnId = `trn_lease_${randomUUID().slice(0, 8)}`
    const heldA = await ctxA.enterpriseLease.tryAcquire(turnId, 1_000, 300)
    expect(heldA).toBeDefined()
    expect(heldA?.isHeld()).toBe(true)

    // Replica B cannot steal while Replica A's heartbeat renews the lease
    expect(await ctxB.enterpriseLease.tryAcquire(turnId, 1_000, 300)).toBeUndefined()
    await delay(450)
    expect(await ctxB.enterpriseLease.tryAcquire(turnId, 1_000, 300)).toBeUndefined()

    // Once Replica A releases, Replica B acquires immediately
    await heldA?.release()
    const heldB = await ctxB.enterpriseLease.tryAcquire(turnId, 1_000, 300)
    expect(heldB).toBeDefined()
    expect(heldB?.replicaId).toBe('replica-b')
    await heldB?.release()

    // Simulate ungraceful crash (no heartbeat -> TTL expiry -> Replica B takes over)
    const unrenewed = await ctxA.enterpriseLease.tryAcquire(`${turnId}_crash`, 400, 5_000, false)
    expect(unrenewed).toBeDefined()
    expect(await ctxB.enterpriseLease.tryAcquire(`${turnId}_crash`, 1_000, 300)).toBeUndefined()
    await delay(500)
    const takeover = await ctxB.enterpriseLease.tryAcquire(`${turnId}_crash`, 1_000, 300)
    expect(takeover).toBeDefined()
    await unrenewed?.release()
    await takeover?.release()
  })

  it('enforces MySQL unique-key side-effect idempotency across replicas and caches SUCCEEDED output', async () => {
    const sessionId = `ses_idp_${randomUUID().slice(0, 8)}`
    const turnId = `trn_idp_${randomUUID().slice(0, 8)}`
    const argsHash = 'e'.repeat(64)

    const first = await storeA.claimToolIdempotency({
      tenantId: testTenant,
      sessionId,
      turnId,
      toolName: 'mcp__pos_ops__dispatch_ha_webhook',
      argsHash,
      ownerReplicaId: 'replica-a',
    })
    expect(first.kind).toBe('claimed')
    expect(first.record.status).toBe('IN_PROGRESS')

    // Concurrent/crashed-in-flight duplicate sees IN_PROGRESS (fail-closed!)
    const inflightDup = await storeA.claimToolIdempotency({
      tenantId: testTenant,
      sessionId,
      turnId,
      toolName: 'mcp__pos_ops__dispatch_ha_webhook',
      argsHash,
      ownerReplicaId: 'replica-b',
    })
    expect(inflightDup).toMatchObject({ kind: 'existing', record: { status: 'IN_PROGRESS' } })

    // After Replica A commits SUCCEEDED, Replica B sees cached SUCCEEDED payload
    await storeA.completeToolIdempotency(first.record.idempotencyId, 'SUCCEEDED', { delivered: true, receipt: 'wh_1' })
    const replay = await storeA.claimToolIdempotency({
      tenantId: testTenant,
      sessionId,
      turnId,
      toolName: 'mcp__pos_ops__dispatch_ha_webhook',
      argsHash,
      ownerReplicaId: 'replica-b',
    })
    expect(replay.kind).toBe('existing')
    expect(replay.record.status).toBe('SUCCEEDED')
    expect(replay.record.result).toEqual({ delivered: true, receipt: 'wh_1' })
  })
})
