import { randomUUID } from 'node:crypto'
import { Context } from '@deepseek-ai/cordis'
import { SESSION_FORMAT_VERSION, SessionId, SessionLogOffset, SessionSeq, type SessionEvent } from '@deepseek-ai/dsh-session'
import { SessionAlreadyOwnedError, SessionReadOnlyError } from '@deepseek-ai/dsh-session-persistence'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { EnterpriseError, type FrozenSessionSnapshot } from '@dsh-enterprise/core'
import { EnterpriseMysql, MysqlEnterpriseStore, MysqlSessionPersistence } from '../src/index.ts'

const MYSQL_URI = process.env.ENT_TEST_MYSQL_URI ?? 'mysql://ent_runtime:ent_local_runtime_pw@127.0.0.1:3306/ent_runtime'

const sampleSnapshot: FrozenSessionSnapshot = {
  profileId: 'ops_rca',
  profileVersion: '1.0.0',
  model: {
    routeRef: 'deepseek-main',
    configVersion: 'v1',
    provider: 'deepseek',
    model: 'deepseek-flash',
    configurationHash: 'a'.repeat(64),
  },
  mcpServers: [],
}

describe('@dsh-enterprise/store-mysql (MySQL 8 DML-only integration)', () => {
  const ctx = new Context()
  let db!: EnterpriseMysql
  let persistence!: MysqlSessionPersistence
  let store!: MysqlEnterpriseStore
  const createdSessionIds: string[] = []
  const createdPatrolRunIds: string[] = []

  beforeAll(async () => {
    db = new EnterpriseMysql(ctx, { uri: MYSQL_URI, connectionLimit: 4 })
    await db.verifySchema()
    persistence = new MysqlSessionPersistence(ctx)
    store = new MysqlEnterpriseStore(ctx)
  })

  afterAll(async () => {
    for (const runId of createdPatrolRunIds) {
      await db.execute('DELETE FROM ent_patrol_run WHERE patrol_run_id = ?', [runId]).catch(() => undefined)
    }
    for (const id of createdSessionIds) {
      await db.execute('DELETE FROM ent_approval WHERE session_id = ?', [id]).catch(() => undefined)
      await db.execute('DELETE FROM ent_session_event WHERE session_id = ?', [id]).catch(() => undefined)
      await db.execute('DELETE FROM ent_turn WHERE session_id = ?', [id]).catch(() => undefined)
      await db.execute('DELETE FROM ent_session WHERE session_id = ?', [id]).catch(() => undefined)
    }
    await ctx.fiber.dispose()
  })

  it('passes read-only schema check and confirms runtime account cannot run DDL', async () => {
    await expect(db.readiness()).resolves.toEqual({ ready: true })
    await expect(db.execute('CREATE TABLE _ent_should_fail (id int)')).rejects.toThrow()
  })

  it('implements DSH 0.3.0-rc.5 SessionPersistence create/append/flush/read/open/ownership', async () => {
    const id = SessionId(`ses_test_${randomUUID()}`)
    createdSessionIds.push(id)

    await store.reserveSession({
      sessionId: id,
      tenantId: 'tenant-1',
      workspaceId: 'ws-1',
      ownerSubject: 'alice',
      principalType: 'human',
      profileId: 'ops_rca',
      profileVersion: '1.0.0',
      frozenSnapshot: sampleSnapshot,
    })

    const writer = await persistence.create({
      version: SESSION_FORMAT_VERSION,
      id,
      createdAt: Date.now(),
      isSeeded: false,
    })
    expect(writer.access).toBe('write')
    expect(writer.inheritedEventCount).toBe(SessionLogOffset(0))

    // Second concurrent write open must reject with SessionAlreadyOwnedError
    await expect(persistence.open(id, 'write')).rejects.toThrow(SessionAlreadyOwnedError)

    // Concurrent read handle succeeds and rejects mutations
    const reader = await persistence.open(id, 'read')
    await expect(reader.append([])).rejects.toThrow(SessionReadOnlyError)

    const e0: SessionEvent = {
      type: 'turn/start',
      seq: SessionSeq(0),
      time: Date.now(),
      data: { turn: 1 },
    }
    const e1: SessionEvent = {
      type: 'turn/end',
      seq: SessionSeq(1),
      time: Date.now(),
      data: { turn: 1, reason: { kind: 'completed' } },
    }
    await writer.append([e0, e1])
    await writer.flush()

    const readBack = await reader.read(0)
    expect(readBack.events).toHaveLength(2)
    expect(readBack.events[0]?.type).toBe('turn/start')
    expect(readBack.events[1]?.type).toBe('turn/end')

    const snapshot = await persistence.stat(id)
    expect(snapshot?.eventCount).toBe(2)
    expect(snapshot?.formatStatus).toBe('current')

    await reader.close()
    await writer.close()

    // After closing writer, a new writer can acquire ownership
    const writer2 = await persistence.open(id, 'write')
    await writer2.close()
  })

  it('enforces idempotent turn admission, conflict detection, busy guard, and completion', async () => {
    const id = `ses_turn_${randomUUID()}`
    createdSessionIds.push(id)

    await store.reserveSession({
      sessionId: id,
      tenantId: 'tenant-a',
      workspaceId: 'ws-a',
      ownerSubject: 'bob',
      principalType: 'human',
      profileId: 'ops_rca',
      profileVersion: '1.0.0',
      frozenSnapshot: sampleSnapshot,
    })
    await store.activateSession(id)

    // Cross-tenant turn admission rejected
    await expect(store.admitTurn({
      sessionId: id,
      tenantId: 'tenant-b',
      idempotencyKey: 'k1',
      requestId: 'r0',
      inputMessageId: 'm0',
      inputPayload: { content: 'hi' },
    })).rejects.toMatchObject({ code: 'FORBIDDEN_TENANT' })

    const first = await store.admitTurn({
      sessionId: id,
      tenantId: 'tenant-a',
      idempotencyKey: 'k1',
      requestId: 'r1',
      inputMessageId: 'm1',
      inputPayload: { content: 'check store 1001' },
    })
    expect(first.replayed).toBe(false)
    expect(first.turn.status).toBe('ACCEPTED')

    // Exact replay with same idempotencyKey and payload returns same turn
    const replay = await store.admitTurn({
      sessionId: id,
      tenantId: 'tenant-a',
      idempotencyKey: 'k1',
      requestId: 'r1-retry',
      inputMessageId: 'm1',
      inputPayload: { content: 'check store 1001' },
    })
    expect(replay.replayed).toBe(true)
    expect(replay.turn.turnId).toBe(first.turn.turnId)

    // Same idempotencyKey with different payload -> IDEMPOTENCY_CONFLICT
    await expect(store.admitTurn({
      sessionId: id,
      tenantId: 'tenant-a',
      idempotencyKey: 'k1',
      requestId: 'r2',
      inputMessageId: 'm2',
      inputPayload: { content: 'different prompt' },
    })).rejects.toThrow(EnterpriseError)

    // New idempotencyKey while turn 1 is active -> SESSION_BUSY
    await expect(store.admitTurn({
      sessionId: id,
      tenantId: 'tenant-a',
      idempotencyKey: 'k2',
      requestId: 'r3',
      inputMessageId: 'm3',
      inputPayload: { content: 'concurrent turn' },
    })).rejects.toMatchObject({ code: 'SESSION_BUSY' })

    await store.markTurnRunning(first.turn.turnId, 0)
    const nowIso = new Date().toISOString()
    const done = await store.completeTurn(id, first.turn.turnId, {
      sessionId: id,
      turnId: first.turn.turnId,
      status: 'COMPLETED',
      output: { finalMessage: 'All green', structuredOutput: null },
      evidence: {
        requestId: 'r1',
        eventsFromSeq: 0,
        eventsToSeq: 2,
        toolCalls: [],
        usage: { inputTokens: 10, outputTokens: 5, totalTokens: 15 },
      },
      error: null,
      startedAt: nowIso,
      completedAt: nowIso,
    }, 2)
    expect(done.status).toBe('COMPLETED')
    expect((await store.getSession(id))?.activeTurnId).toBeNull()
  })

  it('persists HITL approvals with atomic PENDING -> APPROVED -> EXECUTED and expiry enforcement', async () => {
    const id = `ses_apr_${randomUUID()}`
    createdSessionIds.push(id)

    await store.reserveSession({
      sessionId: id,
      tenantId: 'tenant-apr',
      workspaceId: 'ws-prod',
      ownerSubject: 'alice',
      principalType: 'human',
      profileId: 'ops_rca',
      profileVersion: '1.0.0',
      frozenSnapshot: sampleSnapshot,
    })
    await store.activateSession(id)

    const admitted = await store.admitTurn({
      sessionId: id,
      tenantId: 'tenant-apr',
      idempotencyKey: 'k-apr-1',
      requestId: 'req-apr-1',
      inputMessageId: 'msg-apr-1',
      inputPayload: { content: 'restart terminal 02' },
    })
    await store.markTurnRunning(admitted.turn.turnId, 0)

    const approval = await store.createApprovalAndSuspendTurn({
      tenantId: 'tenant-apr',
      workspaceId: 'ws-prod',
      sessionId: id,
      turnId: admitted.turn.turnId,
      toolCallId: 'call_1',
      toolName: 'mcp__pos_ops__restart_pos_terminal',
      riskLevel: 'WRITE',
      arguments: { storeId: '1001', terminalId: 'term-02' },
      argsHash: 'b'.repeat(64),
      requestedBy: 'alice',
      reason: 'WRITE tool requires human approval',
      expiresAt: new Date(Date.now() + 60_000),
      eventEndSequence: 4,
    })
    expect(approval.status).toBe('PENDING')
    const suspendedTurn = await store.getTurn(admitted.turn.turnId)
    expect(suspendedTurn?.status).toBe('WAITING_APPROVAL')
    expect(suspendedTurn?.pendingApprovalId).toBe(approval.approvalId)

    const pendingList = await store.listApprovals('tenant-apr', 'ws-prod', 'PENDING')
    expect(pendingList.some(a => a.approvalId === approval.approvalId)).toBe(true)

    const approved = await store.resolveApproval({
      approvalId: approval.approvalId,
      decision: 'approve',
      decidedBy: 'carol',
      decisionReason: 'Verified maintenance window',
    })
    expect(approved.status).toBe('APPROVED')
    expect(approved.decidedBy).toBe('carol')

    // Duplicate resolution must reject with APPROVAL_ALREADY_RESOLVED
    await expect(store.resolveApproval({
      approvalId: approval.approvalId,
      decision: 'reject',
      decidedBy: 'carol',
      decisionReason: 'too late',
    })).rejects.toMatchObject({ code: 'APPROVAL_ALREADY_RESOLVED', httpStatus: 409 })

    const executed = await store.markApprovalExecuted(approval.approvalId, { restarted: true })
    expect(executed.status).toBe('EXECUTED')
    expect(executed.executionResult).toEqual({ restarted: true })

    // Expired ticket rejects with APPROVAL_EXPIRED (410)
    const expired = await store.createApprovalAndSuspendTurn({
      tenantId: 'tenant-apr',
      workspaceId: 'ws-prod',
      sessionId: id,
      turnId: admitted.turn.turnId,
      toolCallId: 'call_2',
      toolName: 'mcp__pos_ops__send_ops_alert',
      riskLevel: 'NOTIFY',
      arguments: { storeId: '1001' },
      argsHash: 'c'.repeat(64),
      requestedBy: 'alice',
      reason: 'NOTIFY tool requires approval',
      expiresAt: new Date(Date.now() - 1_000),
      eventEndSequence: 5,
    })
    await expect(store.resolveApproval({
      approvalId: expired.approvalId,
      decision: 'approve',
      decidedBy: 'carol',
      decisionReason: 'late approval',
    })).rejects.toMatchObject({ code: 'APPROVAL_EXPIRED', httpStatus: 410 })
    expect((await store.getApproval(expired.approvalId))?.status).toBe('EXPIRED')
  })

  it('persists patrol run idempotency claims, scope isolation, 409 conflicts, expired pre-turn takeover, and closeWriter', async () => {
    const scopeKey = `idem-${randomUUID().slice(0, 8)}`
    const tenantA = `tenant-ptr-a-${randomUUID().slice(0, 6)}`
    const tenantB = `tenant-ptr-b-${randomUUID().slice(0, 6)}`

    const claimed = await store.patrolRuns.claim({
      tenantId: tenantA,
      workspaceId: 'ws-prod',
      actorSubject: 'patrol-svc',
      actorPrincipalType: 'service',
      logicalTaskKey: 'patrol:run',
      idempotencyKey: scopeKey,
      requestHash: '1'.repeat(64),
      requestId: 'req-1',
      ownerReplicaId: 'replica-a',
      leaseTtlMs: 1_000,
    })
    expect(claimed.kind).toBe('claimed')
    createdPatrolRunIds.push(claimed.record.patrolRunId)

    // Same key + same hash + different trace requestId -> existing claim
    const replayed = await store.patrolRuns.claim({
      tenantId: tenantA,
      workspaceId: 'ws-prod',
      actorSubject: 'patrol-svc',
      actorPrincipalType: 'service',
      logicalTaskKey: 'patrol:run',
      idempotencyKey: scopeKey,
      requestHash: '1'.repeat(64),
      requestId: 'req-2',
      ownerReplicaId: 'replica-b',
      leaseTtlMs: 1_000,
    })
    expect(replayed.kind).toBe('existing')
    expect(replayed.record.patrolRunId).toBe(claimed.record.patrolRunId)

    // Same key + different hash -> 409 IDEMPOTENCY_CONFLICT
    await expect(store.patrolRuns.claim({
      tenantId: tenantA,
      workspaceId: 'ws-prod',
      actorSubject: 'patrol-svc',
      actorPrincipalType: 'service',
      logicalTaskKey: 'patrol:run',
      idempotencyKey: scopeKey,
      requestHash: '2'.repeat(64),
      requestId: 'req-3',
      ownerReplicaId: 'replica-b',
      leaseTtlMs: 1_000,
    })).rejects.toMatchObject({ code: 'IDEMPOTENCY_CONFLICT', httpStatus: 409 })

    // Isolated by tenant, workspace, actor subject, and logicalTaskKey
    const otherTenant = await store.patrolRuns.claim({
      tenantId: tenantB,
      workspaceId: 'ws-prod',
      actorSubject: 'patrol-svc',
      actorPrincipalType: 'service',
      logicalTaskKey: 'patrol:run',
      idempotencyKey: scopeKey,
      requestHash: '9'.repeat(64),
      requestId: 'req-4',
      ownerReplicaId: 'replica-a',
      leaseTtlMs: 5_000,
    })
    expect(otherTenant.kind).toBe('claimed')
    createdPatrolRunIds.push(otherTenant.record.patrolRunId)

    const otherTask = await store.patrolRuns.claim({
      tenantId: tenantA,
      workspaceId: 'ws-prod',
      actorSubject: 'patrol-svc',
      actorPrincipalType: 'service',
      logicalTaskKey: 'patrol:review',
      idempotencyKey: scopeKey,
      requestHash: '8'.repeat(64),
      requestId: 'req-5',
      ownerReplicaId: 'replica-a',
      leaseTtlMs: 5_000,
    })
    expect(otherTask.kind).toBe('claimed')
    createdPatrolRunIds.push(otherTask.record.patrolRunId)

    // Force lease expiry while turn_id IS NULL -> takeover succeeds once and increments claimEpoch
    expect(claimed.record.claimEpoch).toBe(1)
    await db.execute(
      'UPDATE ent_patrol_run SET lease_expires_at = ? WHERE patrol_run_id = ?',
      [new Date(Date.now() - 5_000), claimed.record.patrolRunId],
    )
    const takenOver = await store.patrolRuns.tryTakeoverExpiredPreTurn(claimed.record.patrolRunId, 'replica-b', 5_000)
    expect(takenOver?.ownerReplicaId).toBe('replica-b')
    expect(takenOver?.claimEpoch).toBe(2)

    // Stale epoch 1 is fenced out of renewLease, bindSession, and bindTurn
    expect(await store.patrolRuns.renewLease(claimed.record.patrolRunId, 'replica-a', 1, 5_000)).toBe(false)
    expect(await store.patrolRuns.bindSession(claimed.record.patrolRunId, 'ses_stale', 1)).toBe(false)
    expect(await store.patrolRuns.bindTurn(claimed.record.patrolRunId, 'ses_stale', 'trn_stale', 1)).toBe(false)

    // Exact case-sensitive isolation on actor_subject (utf8mb4_bin)
    const caseSubjectClaim = await store.patrolRuns.claim({
      tenantId: tenantA,
      workspaceId: 'ws-prod',
      actorSubject: 'Patrol-Svc',
      actorPrincipalType: 'service',
      logicalTaskKey: 'patrol:run',
      idempotencyKey: scopeKey,
      requestHash: '7'.repeat(64),
      requestId: 'req-case',
      ownerReplicaId: 'replica-a',
      leaseTtlMs: 5_000,
    })
    expect(caseSubjectClaim.kind).toBe('claimed')
    createdPatrolRunIds.push(caseSubjectClaim.record.patrolRunId)

    // If turn_id was reserved under epoch 2 without admitting ent_turn, expired pre-turn takeover clears turn_id & bumps epoch
    const boundSesId = SessionId(`ses_bnd_${randomUUID()}`)
    createdSessionIds.push(boundSesId)
    await store.reserveSession({
      sessionId: boundSesId,
      tenantId: tenantA,
      workspaceId: 'ws-prod',
      ownerSubject: 'patrol-svc',
      principalType: 'service',
      profileId: 'ops_patrol',
      profileVersion: '1.0.0',
      frozenSnapshot: sampleSnapshot,
    })
    await store.activateSession(boundSesId)
    expect(await store.patrolRuns.bindTurn(claimed.record.patrolRunId, boundSesId, 'trn_unadmitted', 2)).toBe(true)
    await db.execute(
      'UPDATE ent_patrol_run SET lease_expires_at = ? WHERE patrol_run_id = ?',
      [new Date(Date.now() - 5_000), claimed.record.patrolRunId],
    )
    const takenUnadmitted = await store.patrolRuns.tryTakeoverExpiredPreTurn(claimed.record.patrolRunId, 'replica-c', 5_000)
    expect(takenUnadmitted?.claimEpoch).toBe(3)
    expect(takenUnadmitted?.turnId).toBeNull()

    // Once ent_turn is actually admitted under epoch 3, expired pre-turn takeover MUST refuse to prevent duplicate turns
    const admittedBoundId = `trn_admitted_${randomUUID().slice(0, 8)}`
    expect(await store.patrolRuns.bindTurn(claimed.record.patrolRunId, boundSesId, admittedBoundId, 3)).toBe(true)
    await store.admitTurn({
      turnId: admittedBoundId,
      sessionId: boundSesId,
      tenantId: tenantA,
      idempotencyKey: `patrol-run:${claimed.record.patrolRunId}`,
      requestId: 'req-admit-1',
      inputMessageId: 'msg-admit-1',
      inputPayload: { content: 'test' },
      patrolFencing: { patrolRunId: claimed.record.patrolRunId, claimEpoch: 3 },
    })
    await db.execute(
      'UPDATE ent_patrol_run SET lease_expires_at = ? WHERE patrol_run_id = ?',
      [new Date(Date.now() - 5_000), claimed.record.patrolRunId],
    )
    expect(await store.patrolRuns.tryTakeoverExpiredPreTurn(claimed.record.patrolRunId, 'replica-d', 5_000)).toBeUndefined()

    // Fresh ACCEPTED turn is excluded from listRecoverableTurns(grace=60s), included when grace=0
    const freshScan = await store.listRecoverableTurns(3, 50, 60_000)
    expect(freshScan.some(t => t.turnId === admittedBoundId)).toBe(false)
    const expiredScan = await store.listRecoverableTurns(3, 50, 0)
    expect(expiredScan.some(t => t.turnId === admittedBoundId)).toBe(true)

    // abortUnstartedTurn refuses to clear active_turn_id once markTurnRunning committed RUNNING
    expect(await store.markTurnRunning(admittedBoundId, 0, 'replica-c', { requireAccepted: true })).toBe(true)
    expect(await store.abortUnstartedTurn(boundSesId, admittedBoundId, {
      code: 'RUNTIME_INTERNAL_ERROR',
      message: 'must not clear running turn',
      retryable: true,
    })).toBe(false)
    expect((await store.getSession(boundSesId))?.activeTurnId).toBe(admittedBoundId)

    // reclaimIdleWriter refuses to clear persistence_incarnation while active_turn_id is set
    const activeSesId = SessionId(`ses_act_${randomUUID()}`)
    createdSessionIds.push(activeSesId)
    await store.reserveSession({
      sessionId: activeSesId,
      tenantId: tenantA,
      workspaceId: 'ws-prod',
      ownerSubject: 'patrol-svc',
      principalType: 'service',
      profileId: 'ops_patrol',
      profileVersion: '1.0.0',
      frozenSnapshot: sampleSnapshot,
    })
    await store.activateSession(activeSesId)
    await db.execute(
      'UPDATE ent_session SET active_turn_id = ?, persistence_incarnation = ? WHERE session_id = ?',
      ['trn_live_1', randomUUID(), activeSesId],
    )
    expect(await persistence.reclaimIdleWriter(activeSesId)).toBe(false)
    await db.execute('UPDATE ent_session SET active_turn_id = NULL WHERE session_id = ?', [activeSesId])
    expect(await persistence.reclaimIdleWriter(activeSesId)).toBe(true)

    // closeWriter clears both local writer map and MySQL persistence_incarnation deterministically
    const sesId = SessionId(`ses_cw_${randomUUID()}`)
    createdSessionIds.push(sesId)
    await store.reserveSession({
      sessionId: sesId,
      tenantId: tenantA,
      workspaceId: 'ws-prod',
      ownerSubject: 'patrol-svc',
      principalType: 'service',
      profileId: 'ops_patrol',
      profileVersion: '1.0.0',
      frozenSnapshot: sampleSnapshot,
    })
    await persistence.create({
      version: SESSION_FORMAT_VERSION,
      id: sesId,
      createdAt: Date.now(),
      isSeeded: false,
    })
    expect(persistence.hasActiveWriter(sesId)).toBe(true)
    await persistence.closeWriter(sesId)
    expect(persistence.hasActiveWriter(sesId)).toBe(false)
    const reopened = await persistence.open(sesId, 'write')
    await reopened.close()
  })
})
