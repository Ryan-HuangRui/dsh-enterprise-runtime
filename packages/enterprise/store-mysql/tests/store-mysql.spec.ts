import { randomUUID } from 'node:crypto'
import { Context } from '@deepseek-ai/cordis'
import { SESSION_FORMAT_VERSION, SessionId, SessionLogOffset, type SessionEvent } from '@deepseek-ai/dsh-session'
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

  beforeAll(async () => {
    db = new EnterpriseMysql(ctx, { uri: MYSQL_URI, connectionLimit: 4 })
    await db.verifySchema()
    persistence = new MysqlSessionPersistence(ctx)
    store = new MysqlEnterpriseStore(ctx)
  })

  afterAll(async () => {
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
      seq: 0,
      time: Date.now(),
      data: { turn: 1 },
    }
    const e1: SessionEvent = {
      type: 'turn/end',
      seq: 1,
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
})
