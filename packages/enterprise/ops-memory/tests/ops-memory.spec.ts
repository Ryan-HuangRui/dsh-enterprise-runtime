import { randomUUID } from 'node:crypto'
import { Context } from '@deepseek-ai/cordis'
import { SESSION_FORMAT_VERSION, SessionId, SessionSeq, type SessionEvent } from '@deepseek-ai/dsh-session'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import type { FrozenSessionSnapshot, TenantContext } from '@dsh-enterprise/core'
import { EnterpriseMysql, MysqlEnterpriseStore, MysqlSessionPersistence } from '@dsh-enterprise/store-mysql'
import { computeOpsMemoryFingerprint, OpsMemoryService } from '../src/index.ts'

const MYSQL_URI = process.env.ENT_TEST_MYSQL_URI ?? 'mysql://ent_runtime:ent_local_runtime_pw@127.0.0.1:3306/ent_runtime'
const REDIS_URL = process.env.ENT_TEST_REDIS_URL ?? 'redis://127.0.0.1:6379/0'

const sampleSnapshot: FrozenSessionSnapshot = {
  profileId: 'ops_patrol',
  profileVersion: '1.0.0',
  model: {
    routeRef: 'deepseek-main',
    configVersion: 'v1',
    provider: 'deepseek',
    model: 'deepseek-flash',
    configurationHash: 'd'.repeat(64),
  },
  mcpServers: [],
}

describe('@dsh-enterprise/ops-memory (Write Gate + 3-way Break-Glass + Redis Cooldown)', () => {
  const ctx = new Context()
  const tenantId = `tenant-mem-${randomUUID().slice(0, 8)}`
  const otherTenantId = `tenant-other-${randomUUID().slice(0, 8)}`
  const prefix = `ent-mem-test-${randomUUID().slice(0, 8)}:`
  const createdSessionIds: string[] = []
  let db!: EnterpriseMysql
  let store!: MysqlEnterpriseStore
  let persistence!: MysqlSessionPersistence

  const writer: TenantContext = {
    subject: 'patrol-cron',
    tenantId,
    workspaceId: 'ws-prod',
    principalType: 'service',
    roles: ['patrol:run', 'ops:memory:write'],
    scopes: ['store:*'],
  }
  const readerOnly: TenantContext = {
    ...writer,
    subject: 'alice',
    principalType: 'human',
    roles: ['ops:read'],
  }
  const otherTenantWriter: TenantContext = {
    ...writer,
    tenantId: otherTenantId,
  }

  beforeAll(async () => {
    db = new EnterpriseMysql(ctx, { uri: MYSQL_URI, connectionLimit: 4 })
    await db.verifySchema()
    persistence = new MysqlSessionPersistence(ctx)
    store = new MysqlEnterpriseStore(ctx)
    const memory = new OpsMemoryService(ctx, { url: REDIS_URL, keyPrefix: prefix, connectTimeoutMs: 5_000 })
    await memory.connectAndVerify()
  })

  afterAll(async () => {
    await db.execute('DELETE FROM ent_ops_memory WHERE tenant_id IN (?, ?)', [tenantId, otherTenantId]).catch(() => undefined)
    for (const id of createdSessionIds) {
      await db.execute('DELETE FROM ent_session_event WHERE session_id = ?', [id]).catch(() => undefined)
      await db.execute('DELETE FROM ent_session WHERE session_id = ?', [id]).catch(() => undefined)
    }
    await ctx.fiber.dispose()
  })

  it('enforces Write Gate (roles, real evidence anchor, cross-tenant block, PII scrub) and 3-way break-glass', async () => {
    const sesId = SessionId(`ses_mem_${randomUUID().slice(0, 8)}`)
    createdSessionIds.push(sesId)

    await store.reserveSession({
      sessionId: sesId,
      tenantId,
      workspaceId: 'ws-prod',
      ownerSubject: 'patrol-cron',
      principalType: 'service',
      profileId: 'ops_patrol',
      profileVersion: '1.0.0',
      frozenSnapshot: sampleSnapshot,
    })
    const handle = await persistence.create({
      version: SESSION_FORMAT_VERSION,
      id: sesId,
      createdAt: Date.now(),
      isSeeded: false,
    })
    const ev: SessionEvent = { type: 'turn/start', seq: SessionSeq(0), time: Date.now(), data: { turn: 1 } }
    await handle.append([ev])
    await handle.close()

    // 1. Unauthorized role blocked
    await expect(ctx.enterpriseOpsMemory.writeMemory(readerOnly, {
      memoryType: 'KNOWN_NOISE',
      serviceName: 'pos-sync',
      errorCode: 'HEARTBEAT_JITTER',
      appVersion: 'v2.1.0',
      summary: 'Benign network blip',
      evidenceSessionId: sesId,
      evidenceEventSeq: 0,
    })).rejects.toMatchObject({ code: 'MEMORY_WRITE_DENIED' })

    // 2. Ungrounded fabricated sessionId blocked
    await expect(ctx.enterpriseOpsMemory.writeMemory(writer, {
      memoryType: 'KNOWN_NOISE',
      serviceName: 'pos-sync',
      errorCode: 'HEARTBEAT_JITTER',
      appVersion: 'v2.1.0',
      summary: 'Hallucinated entry',
      evidenceSessionId: 'ses_does_not_exist',
      evidenceEventSeq: 0,
    })).rejects.toMatchObject({ code: 'MEMORY_WRITE_DENIED' })

    // 3. Fabricated event seq blocked
    await expect(ctx.enterpriseOpsMemory.writeMemory(writer, {
      memoryType: 'KNOWN_NOISE',
      serviceName: 'pos-sync',
      errorCode: 'HEARTBEAT_JITTER',
      appVersion: 'v2.1.0',
      summary: 'Bad seq',
      evidenceSessionId: sesId,
      evidenceEventSeq: 99,
    })).rejects.toMatchObject({ code: 'MEMORY_WRITE_DENIED' })

    // 4. Cross-tenant evidence reference blocked
    await expect(ctx.enterpriseOpsMemory.writeMemory(otherTenantWriter, {
      memoryType: 'KNOWN_NOISE',
      serviceName: 'pos-sync',
      errorCode: 'HEARTBEAT_JITTER',
      appVersion: 'v2.1.0',
      summary: 'Cross tenant',
      evidenceSessionId: sesId,
      evidenceEventSeq: 0,
    })).rejects.toMatchObject({ code: 'MEMORY_WRITE_DENIED' })

    // 5. Valid evidence-grounded write succeeds & scrubs PII
    const written = await ctx.enterpriseOpsMemory.writeMemory(writer, {
      memoryType: 'KNOWN_NOISE',
      serviceName: 'pos-sync',
      errorCode: 'HEARTBEAT_JITTER',
      appVersion: 'v2.1.0',
      summary: 'Harmless jitter seen for 13812345678 during nightly sync',
      evidenceSessionId: sesId,
      evidenceEventSeq: 0,
      ttlSeconds: 3600,
      burstThreshold: 10,
    })
    expect(written.status).toBe('ACTIVE')
    expect(written.summary).not.toContain('13812345678')
    expect(written.summary).toContain('138****5678')

    // 6. Same version & below burstThreshold -> SUPPRESSED
    const sup = await ctx.enterpriseOpsMemory.evaluateNoiseSuppression({
      tenantId,
      workspaceId: 'ws-prod',
      serviceName: 'pos-sync',
      errorCode: 'HEARTBEAT_JITTER',
      currentAppVersion: 'v2.1.0',
      observedCount: 3,
    })
    expect(sup.kind).toBe('suppressed')

    // 7. Break-Glass #1: App version upgrade (v2.1.0 -> v2.2.0) invalidates memory
    const bgVersion = await ctx.enterpriseOpsMemory.evaluateNoiseSuppression({
      tenantId,
      workspaceId: 'ws-prod',
      serviceName: 'pos-sync',
      errorCode: 'HEARTBEAT_JITTER',
      currentAppVersion: 'v2.2.0',
      observedCount: 2,
    })
    expect(bgVersion).toMatchObject({ kind: 'break_glass', reason: 'app_version_changed' })

    // 8. Re-activate on v2.2.0, then Break-Glass #2: Burst threshold exceeded
    await ctx.enterpriseOpsMemory.writeMemory(writer, {
      memoryType: 'KNOWN_NOISE',
      serviceName: 'pos-sync',
      errorCode: 'HEARTBEAT_JITTER',
      appVersion: 'v2.2.0',
      summary: 'Updated baseline for v2.2.0',
      evidenceSessionId: sesId,
      evidenceEventSeq: 0,
      ttlSeconds: 3600,
      burstThreshold: 10,
    })
    const bgBurst = await ctx.enterpriseOpsMemory.evaluateNoiseSuppression({
      tenantId,
      workspaceId: 'ws-prod',
      serviceName: 'pos-sync',
      errorCode: 'HEARTBEAT_JITTER',
      currentAppVersion: 'v2.2.0',
      observedCount: 25,
    })
    expect(bgBurst).toMatchObject({ kind: 'break_glass', reason: 'burst_threshold_exceeded' })

    // 9. Redis alert cooldown prevents duplicate flood
    const fp = computeOpsMemoryFingerprint('INCIDENT_PATTERN', 'pos-sync', 'POS_SYNC_TIMEOUT')
    expect(await ctx.enterpriseOpsMemory.checkAlertCooldown(tenantId, fp, 60)).toEqual({ inCooldown: false })
    expect(await ctx.enterpriseOpsMemory.checkAlertCooldown(tenantId, fp, 60)).toEqual({ inCooldown: true })
  })
})
