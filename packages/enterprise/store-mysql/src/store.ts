/** Tenant-isolated enterprise session, turn, and event-stream MySQL store. */

import { createHash, randomUUID } from 'node:crypto'
import { Context, Service } from '@deepseek-ai/cordis'
import { SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import {
  EnterpriseError,
  projectPersistedEventData,
  type ApprovalDecisionKind,
  type ApprovalStatus,
  type EnterpriseApprovalRecord,
  type EnterpriseErrorDetail,
  type EnterpriseOpsMemoryRecord,
  type EnterpriseSessionRecord,
  type EnterpriseSessionStatus,
  type EnterpriseToolIdempotencyRecord,
  type EnterpriseTurnRecord,
  type EnterpriseTurnStatus,
  type FrozenSessionSnapshot,
  type OpsMemoryStatus,
  type OpsMemoryType,
  type PrincipalType,
  type RuntimeEventDto,
  type ToolIdempotencyStatus,
  type TurnResult,
} from '@dsh-enterprise/core'
import type { PoolConnection, ResultSetHeader, RowDataPacket } from 'mysql2/promise'
import type { EnterpriseMysql } from './mysql.ts'
import { MysqlPatrolRunStore } from './patrol-runs.ts'

/** Input for reserving a new enterprise session before Agent setup runs. */
export interface ReserveSessionInput {
  readonly sessionId?: string
  readonly tenantId: string
  readonly workspaceId: string
  readonly ownerSubject: string
  readonly principalType: PrincipalType
  readonly profileId: string
  readonly profileVersion: string
  readonly parentSession?: string
  readonly origin?: 'subagent' | 'side' | 'rewind'
  readonly delegationDepth?: number
  readonly correlationContext?: Readonly<Record<string, unknown>>
  readonly frozenSnapshot: FrozenSessionSnapshot
}

/** Input for claiming a side-effect tool execution in `ent_tool_idempotency`. */
export interface ClaimToolIdempotencyInput {
  readonly tenantId: string
  readonly sessionId: string
  readonly turnId: string
  readonly toolName: string
  readonly argsHash: string
  readonly ownerReplicaId: string
}

/** Result of attempting to claim a unique side-effect tool execution slot. */
export type ClaimToolIdempotencyOutcome =
  | { readonly kind: 'claimed'; readonly record: EnterpriseToolIdempotencyRecord }
  | { readonly kind: 'existing'; readonly record: EnterpriseToolIdempotencyRecord }

/** Input for admitting an idempotent turn onto an active session. */
export interface AdmitTurnInput {
  readonly turnId?: string
  readonly sessionId: string
  readonly tenantId: string
  readonly idempotencyKey: string
  readonly requestId: string
  readonly inputMessageId: string
  readonly inputPayload: Readonly<Record<string, unknown>>
  /** Optional patrol claim fencing verified atomically inside the admission transaction. */
  readonly patrolFencing?: {
    readonly patrolRunId: string
    readonly claimEpoch: number
  }
}

/** Input for atomically creating a HITL approval ticket and suspending its turn. */
export interface CreateApprovalInput {
  readonly approvalId?: string
  readonly tenantId: string
  readonly workspaceId: string
  readonly sessionId: string
  readonly turnId: string
  readonly toolCallId: string
  readonly toolName: string
  readonly riskLevel: 'NOTIFY' | 'WRITE'
  readonly arguments: Readonly<Record<string, unknown>>
  readonly argsHash: string
  readonly requestedBy: string
  readonly reason: string
  readonly expiresAt: Date
  readonly eventEndSequence: number
}

/** Input for atomically resolving a pending HITL approval ticket. */
export interface ResolveApprovalInput {
  readonly approvalId: string
  readonly decision: ApprovalDecisionKind
  readonly decidedBy: string
  readonly decisionReason: string
}

/** Input for upserting one Write-Gate-verified operations memory record. */
export interface UpsertOpsMemoryInput {
  readonly tenantId: string
  readonly workspaceId: string
  readonly memoryType: OpsMemoryType
  readonly fingerprint: string
  readonly serviceName: string
  readonly errorCode: string
  readonly appVersion: string
  readonly summary: string
  readonly evidenceSessionId: string
  readonly evidenceEventSeq: number
  readonly confidence: number
  readonly burstThreshold: number
  readonly burstWindowSeconds: number
  readonly expiresAt: Date
  readonly createdBy: string
}

/** Result of idempotent turn admission. */
export interface AdmitTurnOutcome {
  readonly turn: EnterpriseTurnRecord
  readonly replayed: boolean
}

interface EnterpriseSessionRow extends RowDataPacket {
  session_id: string
  tenant_id: string
  workspace_id: string
  owner_subject: string
  principal_type: PrincipalType
  profile_id: string
  profile_version: string
  status: EnterpriseSessionStatus
  active_turn_id: string | null
  next_sequence: number | string
  correlation_context: unknown
  frozen_snapshot: unknown
  snapshot_hash: string
  taken_over_by: string | null
  taken_over_at: Date | string | null
  created_at: Date | string
  updated_at: Date | string
}

interface EnterpriseTurnRow extends RowDataPacket {
  turn_id: string
  session_id: string
  tenant_id: string
  idempotency_key: string
  request_hash: string
  request_id: string
  status: EnterpriseTurnStatus
  input_message_id: string
  input_payload: unknown
  final_result: unknown
  error_code: string | null
  error_detail: unknown
  started_at: Date | string | null
  completed_at: Date | string | null
  event_start_sequence: number | string | null
  event_end_sequence: number | string | null
  pending_approval_id: string | null
  owner_replica_id: string | null
  recovery_attempts: number | string
  last_recovered_at: Date | string | null
  cancel_requested_at: Date | string | null
  created_at: Date | string
}

interface EnterpriseToolIdempotencyRow extends RowDataPacket {
  idempotency_id: string
  tenant_id: string
  session_id: string
  turn_id: string
  tool_name: string
  args_hash: string
  status: ToolIdempotencyStatus
  result_json: string | null
  owner_replica_id: string
  created_at: Date | string
  updated_at: Date | string
}

interface EnterpriseApprovalRow extends RowDataPacket {
  approval_id: string
  tenant_id: string
  workspace_id: string
  session_id: string
  turn_id: string
  tool_call_id: string
  tool_name: string
  risk_level: 'NOTIFY' | 'WRITE'
  arguments_json: unknown
  args_hash: string
  status: ApprovalStatus
  requested_by: string
  reason: string
  decided_by: string | null
  decision_reason: string | null
  execution_result_json: unknown
  expires_at: Date | string
  decided_at: Date | string | null
  executed_at: Date | string | null
  created_at: Date | string
  updated_at: Date | string
}

interface EnterpriseOpsMemoryRow extends RowDataPacket {
  memory_id: string
  tenant_id: string
  workspace_id: string
  memory_type: OpsMemoryType
  fingerprint: string
  service_name: string
  error_code: string
  app_version: string
  summary: string
  evidence_session_id: string
  evidence_event_seq: number | string
  confidence: number | string
  burst_threshold: number | string
  burst_window_seconds: number | string
  status: OpsMemoryStatus
  break_glass_reason: string | null
  expires_at: Date | string
  created_by: string
  created_at: Date | string
  updated_at: Date | string
}

interface EnterpriseEventRow extends RowDataPacket {
  session_id: string
  sequence: number | string
  turn_id: string | null
  event_type: string
  event_time: Date | string
  event_json: string
}

declare module '@deepseek-ai/cordis' {
  interface Context {
    enterpriseStore: MysqlEnterpriseStore
  }
}

/** Durable MySQL store for enterprise session metadata, idempotent turns, and event pagination. */
export class MysqlEnterpriseStore extends Service {
  static inject = ['enterpriseMysql']

  private patrolRunsCache: MysqlPatrolRunStore | undefined

  constructor(ctx: Context) {
    super(ctx, 'enterpriseStore')
  }

  /** Durable patrol request idempotency ledger (`ent_patrol_run`). */
  get patrolRuns(): MysqlPatrolRunStore {
    this.patrolRunsCache ??= new MysqlPatrolRunStore(this.db)
    return this.patrolRunsCache
  }

  private get db(): EnterpriseMysql {
    return this.ctx.enterpriseMysql
  }

  /**
   * Reserve a new session row in `PROVISIONING` state with its frozen sanitized snapshot.
   * @param input - tenant identity, profile version, and sanitized frozen snapshot.
   * @returns newly persisted session metadata record.
   */
  async reserveSession(input: ReserveSessionInput): Promise<EnterpriseSessionRecord> {
    const sessionId = input.sessionId ?? `ses_${randomUUID()}`
    const now = new Date()
    const snapshotJson = JSON.stringify(input.frozenSnapshot)
    const snapshotHash = createHash('sha256').update(snapshotJson).digest('hex')
    await this.db.execute(
      `INSERT INTO ent_session (
        session_id, tenant_id, workspace_id, owner_subject, principal_type,
        profile_id, profile_version, status, next_sequence, correlation_context,
        frozen_snapshot, snapshot_hash, session_format_version, session_created_at_ms,
        is_seeded, inherited_event_count, parent_session, origin, delegation_depth,
        persistence_revision, created_at, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, 'PROVISIONING', 0, ?, ?, ?, ?, ?, 0, 0, ?, ?, ?, 0, ?, ?)`,
      [
        sessionId,
        input.tenantId,
        input.workspaceId,
        input.ownerSubject,
        input.principalType,
        input.profileId,
        input.profileVersion,
        input.correlationContext === undefined ? null : JSON.stringify(input.correlationContext),
        snapshotJson,
        snapshotHash,
        SESSION_FORMAT_VERSION,
        now.getTime(),
        input.parentSession ?? null,
        input.origin ?? null,
        input.delegationDepth ?? null,
        now,
        now,
      ],
    )
    const created = await this.getSession(sessionId)
    if (created === undefined) throw new Error('Reserved session disappeared immediately after insert')
    return created
  }

  /** Transition a provisioned session to `ACTIVE`. */
  async activateSession(sessionId: string): Promise<EnterpriseSessionRecord> {
    await this.db.execute(
      "UPDATE ent_session SET status = 'ACTIVE', updated_at = ? WHERE session_id = ?",
      [new Date(), sessionId],
    )
    const updated = await this.getSession(sessionId)
    if (updated === undefined) throw new EnterpriseError('SESSION_NOT_FOUND', 'Session not found', false)
    return updated
  }

  /** Transition a session to `CLOSED` and clear any active turn pointer. */
  async closeSession(sessionId: string): Promise<void> {
    await this.db.execute(
      "UPDATE ent_session SET status = 'CLOSED', active_turn_id = NULL, updated_at = ? WHERE session_id = ?",
      [new Date(), sessionId],
    )
  }

  /** Fetch one enterprise session record by id, or `undefined` when absent. */
  async getSession(sessionId: string): Promise<EnterpriseSessionRecord | undefined> {
    const rows = await this.db.query<EnterpriseSessionRow[]>(
      `SELECT session_id, tenant_id, workspace_id, owner_subject, principal_type,
              profile_id, profile_version, status, active_turn_id, next_sequence,
              correlation_context, frozen_snapshot, snapshot_hash, taken_over_by, taken_over_at,
              created_at, updated_at
       FROM ent_session WHERE session_id = ?`,
      [sessionId],
    )
    const row = rows[0]
    return row === undefined ? undefined : mapSessionRow(row)
  }

  /** Record a human SRE attaching to / taking over a session. */
  async attachSession(sessionId: string, takenOverBy: string): Promise<EnterpriseSessionRecord> {
    const now = new Date()
    await this.db.execute(
      `UPDATE ent_session
       SET taken_over_by = ?, taken_over_at = ?, updated_at = ?
       WHERE session_id = ?`,
      [takenOverBy, now, now, sessionId],
    )
    const updated = await this.getSession(sessionId)
    if (updated === undefined) throw new EnterpriseError('SESSION_NOT_FOUND', 'Session not found', false)
    return updated
  }

  /** List sessions owned by one tenant and workspace ordered newest-first. */
  async listSessions(tenantId: string, workspaceId: string, limit: number = 50): Promise<readonly EnterpriseSessionRecord[]> {
    const rows = await this.db.query<EnterpriseSessionRow[]>(
      `SELECT session_id, tenant_id, workspace_id, owner_subject, principal_type,
              profile_id, profile_version, status, active_turn_id, next_sequence,
              correlation_context, frozen_snapshot, snapshot_hash, taken_over_by, taken_over_at,
              created_at, updated_at
       FROM ent_session
       WHERE tenant_id = ? AND workspace_id = ?
       ORDER BY created_at DESC
       LIMIT ?`,
      [tenantId, workspaceId, Math.max(1, Math.min(200, limit))],
    )
    return rows.map(mapSessionRow)
  }

  /**
   * Atomically admit a turn or replay an existing turn for the same `(sessionId, idempotencyKey)`.
   * Rejects mismatched idempotency payloads with `IDEMPOTENCY_CONFLICT` and concurrent turns with `SESSION_BUSY`.
   */
  async admitTurn(input: AdmitTurnInput): Promise<AdmitTurnOutcome> {
    const requestHash = hashJson({
      messageId: input.inputMessageId,
      payload: input.inputPayload,
    })

    return await this.db.transaction(async (conn) => {
      const [sessions] = await conn.query<EnterpriseSessionRow[]>(
        `SELECT session_id, tenant_id, workspace_id, owner_subject, principal_type,
                profile_id, profile_version, status, active_turn_id, next_sequence,
                correlation_context, frozen_snapshot, snapshot_hash, taken_over_by, taken_over_at,
                created_at, updated_at
         FROM ent_session WHERE session_id = ? FOR UPDATE`,
        [input.sessionId],
      )
      const session = sessions[0]
      if (session === undefined) {
        throw new EnterpriseError('SESSION_NOT_FOUND', 'Session not found', false)
      }
      if (session.tenant_id !== input.tenantId) {
        throw new EnterpriseError('FORBIDDEN_TENANT', 'Access denied across tenant boundary', false)
      }

      const [existingTurns] = await conn.query<EnterpriseTurnRow[]>(
        'SELECT * FROM ent_turn WHERE session_id = ? AND idempotency_key = ?',
        [input.sessionId, input.idempotencyKey],
      )
      const existing = existingTurns[0]
      if (existing !== undefined) {
        if (existing.request_hash !== requestHash) {
          throw new EnterpriseError(
            'IDEMPOTENCY_CONFLICT',
            'Idempotency key was already used with a different request payload',
            false,
          )
        }
        return { turn: mapTurnRow(existing), replayed: true }
      }

      if (session.status !== 'ACTIVE') {
        throw new EnterpriseError('SESSION_BUSY', `Session is not active (status=${session.status})`, false)
      }
      if (session.active_turn_id !== null) {
        throw new EnterpriseError('SESSION_BUSY', 'Session already has an active turn in progress', true)
      }

      const turnId = input.turnId ?? `trn_${randomUUID()}`
      const now = new Date()
      if (input.patrolFencing !== undefined) {
        const [prRows] = await conn.query<Array<RowDataPacket & {
          status: string
          claim_epoch: number | string
          lease_expires_at: Date | string | null
          turn_id: string | null
        }>>(
          'SELECT status, claim_epoch, lease_expires_at, turn_id FROM ent_patrol_run WHERE patrol_run_id = ? FOR UPDATE',
          [input.patrolFencing.patrolRunId],
        )
        const pr = prRows[0]
        const leaseExpiry = pr?.lease_expires_at === null || pr?.lease_expires_at === undefined
          ? null
          : (pr.lease_expires_at instanceof Date ? pr.lease_expires_at : new Date(pr.lease_expires_at))
        const stillOwned = pr !== undefined
          && pr.status === 'IN_PROGRESS'
          && Number(pr.claim_epoch) === input.patrolFencing.claimEpoch
          && (pr.turn_id === null || pr.turn_id === turnId)
          && (leaseExpiry === null || leaseExpiry.getTime() > now.getTime())
        if (!stillOwned) {
          throw new EnterpriseError(
            'IDEMPOTENCY_IN_FLIGHT',
            'Patrol claim ownership was superseded before turn admission',
            true,
            { fencingLost: true, patrolRunId: input.patrolFencing.patrolRunId },
          )
        }
      }
      await conn.execute(
        `INSERT INTO ent_turn (
          turn_id, session_id, tenant_id, idempotency_key, request_hash, request_id,
          status, input_message_id, input_payload, created_at
        ) VALUES (?, ?, ?, ?, ?, ?, 'ACCEPTED', ?, ?, ?)`,
        [
          turnId,
          input.sessionId,
          input.tenantId,
          input.idempotencyKey,
          requestHash,
          input.requestId,
          input.inputMessageId,
          JSON.stringify(input.inputPayload),
          now,
        ],
      )
      await conn.execute(
        'UPDATE ent_session SET active_turn_id = ?, updated_at = ? WHERE session_id = ?',
        [turnId, now, input.sessionId],
      )
      const [inserted] = await conn.query<EnterpriseTurnRow[]>('SELECT * FROM ent_turn WHERE turn_id = ?', [turnId])
      const turnRow = inserted[0]
      if (turnRow === undefined) throw new Error('Admitted turn disappeared immediately after insert')
      return { turn: mapTurnRow(turnRow), replayed: false }
    })
  }

  /**
   * Mark an admitted turn as `RUNNING` with its starting session event sequence and owning replica.
   * When `requireAccepted` is true, enforces an atomic `ACCEPTED -> RUNNING` transition and returns `false`
   * if another replica already claimed or transitioned the turn.
   */
  async markTurnRunning(
    turnId: string,
    eventStartSequence: number,
    ownerReplicaId?: string,
    options?: { readonly requireAccepted?: boolean },
  ): Promise<boolean> {
    const statusClause = options?.requireAccepted === true
      ? "status = 'ACCEPTED'"
      : "status IN ('ACCEPTED', 'RUNNING')"
    const result = await this.db.execute(
      `UPDATE ent_turn
       SET status = 'RUNNING',
           started_at = COALESCE(started_at, ?),
           event_start_sequence = COALESCE(event_start_sequence, ?),
           owner_replica_id = COALESCE(?, owner_replica_id)
       WHERE turn_id = ? AND ${statusClause}`,
      [new Date(), eventStartSequence, ownerReplicaId ?? null, turnId],
    )
    return result.affectedRows === 1
  }

  /**
   * List turns eligible for cross-replica HA lease recovery.
   * Covers `RUNNING` turns and, when `acceptedGraceMs` is provided, orphaned `ACCEPTED` turns
   * whose creation age exceeds `acceptedGraceMs` (crashed between `admitTurn` and `markTurnRunning`).
   */
  async listRecoverableTurns(
    maxRecoveryAttempts: number,
    limit: number = 50,
    acceptedGraceMs?: number,
  ): Promise<readonly EnterpriseTurnRecord[]> {
    const capped = Math.max(1, Math.min(200, limit))
    const rows = acceptedGraceMs === undefined
      ? await this.db.query<EnterpriseTurnRow[]>(
        `SELECT * FROM ent_turn
         WHERE status = 'RUNNING' AND recovery_attempts < ?
         ORDER BY started_at ASC, created_at ASC
         LIMIT ?`,
        [maxRecoveryAttempts, capped],
      )
      : await this.db.query<EnterpriseTurnRow[]>(
        `SELECT * FROM ent_turn
         WHERE (status = 'RUNNING' OR (status = 'ACCEPTED' AND created_at <= ?))
           AND recovery_attempts < ?
         ORDER BY COALESCE(started_at, created_at) ASC, created_at ASC
         LIMIT ?`,
        [new Date(Date.now() - Math.max(0, acceptedGraceMs)), maxRecoveryAttempts, capped],
      )
    return rows.map(mapTurnRow)
  }

  /**
   * Atomically claim recovery ownership of an orphaned `ACCEPTED` or `RUNNING` turn for `newOwnerReplicaId`.
   * Throws `SESSION_BUSY` if the turn is no longer in a recoverable state.
   */
  async markTurnRecovered(turnId: string, newOwnerReplicaId: string): Promise<EnterpriseTurnRecord> {
    const now = new Date()
    const result = await this.db.execute(
      `UPDATE ent_turn
       SET status = 'RUNNING',
           started_at = COALESCE(started_at, ?),
           owner_replica_id = ?,
           recovery_attempts = recovery_attempts + 1,
           last_recovered_at = ?
       WHERE turn_id = ? AND status IN ('ACCEPTED', 'RUNNING')`,
      [now, newOwnerReplicaId, now, turnId],
    )
    if (result.affectedRows !== 1) {
      throw new EnterpriseError('SESSION_BUSY', 'Turn is no longer in a recoverable state', true)
    }
    const updated = await this.getTurn(turnId)
    if (updated === undefined) throw new EnterpriseError('TURN_NOT_FOUND', 'Turn not found', false)
    return updated
  }

  /** Atomically persist terminal turn status/result and release `ent_session.active_turn_id`. */
  async completeTurn(
    sessionId: string,
    turnId: string,
    result: TurnResult,
    eventEndSequence: number,
  ): Promise<EnterpriseTurnRecord> {
    return await this.db.transaction(async (conn) => {
      const now = new Date()
      await conn.execute(
        `UPDATE ent_turn
         SET status = ?,
             final_result = ?,
             error_code = ?,
             error_detail = ?,
             completed_at = ?,
             event_end_sequence = ?,
             pending_approval_id = NULL
         WHERE turn_id = ?`,
        [
          result.status,
          JSON.stringify(result),
          result.error?.code ?? null,
          result.error === null ? null : JSON.stringify(result.error),
          now,
          eventEndSequence,
          turnId,
        ],
      )
      await conn.execute(
        'UPDATE ent_session SET active_turn_id = NULL, updated_at = ? WHERE session_id = ? AND active_turn_id = ?',
        [now, sessionId, turnId],
      )
      const [rows] = await conn.query<EnterpriseTurnRow[]>('SELECT * FROM ent_turn WHERE turn_id = ?', [turnId])
      const row = rows[0]
      if (row === undefined) throw new EnterpriseError('TURN_NOT_FOUND', 'Turn not found', false)
      return mapTurnRow(row)
    })
  }

  /**
   * Atomically abort an unstarted `ACCEPTED` turn and release `ent_session.active_turn_id`
   * ONLY when the turn was still in `ACCEPTED` and transitioned to `FAILED`.
   * If `markTurnRunning` already committed before a lost DB ack, leaves `active_turn_id` intact
   * and returns `false` so session-turn mutual exclusion is preserved.
   */
  async abortUnstartedTurn(sessionId: string, turnId: string, error: EnterpriseErrorDetail): Promise<boolean> {
    const now = new Date()
    const failedResult: TurnResult = {
      sessionId,
      turnId,
      status: 'FAILED',
      output: { finalMessage: '', structuredOutput: null },
      evidence: {
        requestId: '',
        eventsFromSeq: null,
        eventsToSeq: null,
        toolCalls: [],
        usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
      },
      error,
      startedAt: now.toISOString(),
      completedAt: now.toISOString(),
    }
    return await this.db.transaction(async (conn) => {
      const [turnUpdate] = await conn.execute<ResultSetHeader>(
        `UPDATE ent_turn
         SET status = 'FAILED', final_result = ?, error_code = ?, error_detail = ?, completed_at = ?
         WHERE turn_id = ? AND status = 'ACCEPTED'`,
        [JSON.stringify(failedResult), error.code, JSON.stringify(error), now, turnId],
      )
      if (turnUpdate.affectedRows !== 1) return false
      await conn.execute(
        'UPDATE ent_session SET active_turn_id = NULL, updated_at = ? WHERE session_id = ? AND active_turn_id = ?',
        [now, sessionId, turnId],
      )
      return true
    })
  }

  /** Stamp `cancel_requested_at` on a running or accepted turn. */
  async requestTurnCancel(turnId: string): Promise<void> {
    await this.db.execute(
      'UPDATE ent_turn SET cancel_requested_at = COALESCE(cancel_requested_at, ?) WHERE turn_id = ?',
      [new Date(), turnId],
    )
  }

  /** Fetch one turn record by id. */
  async getTurn(turnId: string): Promise<EnterpriseTurnRecord | undefined> {
    const rows = await this.db.query<EnterpriseTurnRow[]>('SELECT * FROM ent_turn WHERE turn_id = ?', [turnId])
    const row = rows[0]
    return row === undefined ? undefined : mapTurnRow(row)
  }

  /**
   * Atomically persist a `PENDING` HITL approval ticket and move its turn into `WAITING_APPROVAL`.
   * Keeps `ent_session.active_turn_id` assigned so no concurrent turn can interleave before resolution.
   */
  async createApprovalAndSuspendTurn(input: CreateApprovalInput): Promise<EnterpriseApprovalRecord> {
    const approvalId = input.approvalId ?? `apr_${randomUUID()}`
    const now = new Date()
    return await this.db.transaction(async (conn) => {
      await conn.execute(
        `INSERT INTO ent_approval (
          approval_id, tenant_id, workspace_id, session_id, turn_id,
          tool_call_id, tool_name, risk_level, arguments_json, args_hash,
          status, requested_by, reason, expires_at, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING', ?, ?, ?, ?, ?)`,
        [
          approvalId,
          input.tenantId,
          input.workspaceId,
          input.sessionId,
          input.turnId,
          input.toolCallId,
          input.toolName,
          input.riskLevel,
          JSON.stringify(input.arguments),
          input.argsHash,
          input.requestedBy,
          input.reason,
          input.expiresAt,
          now,
          now,
        ],
      )
      await conn.execute(
        `UPDATE ent_turn
         SET status = 'WAITING_APPROVAL',
             pending_approval_id = ?,
             event_end_sequence = ?
         WHERE turn_id = ?`,
        [approvalId, input.eventEndSequence, input.turnId],
      )
      const [rows] = await conn.query<EnterpriseApprovalRow[]>(
        'SELECT * FROM ent_approval WHERE approval_id = ?',
        [approvalId],
      )
      const row = rows[0]
      if (row === undefined) throw new Error('Created approval disappeared immediately after insert')
      return mapApprovalRow(row)
    })
  }

  /** Fetch one HITL approval ticket by id. */
  async getApproval(approvalId: string): Promise<EnterpriseApprovalRecord | undefined> {
    const rows = await this.db.query<EnterpriseApprovalRow[]>(
      'SELECT * FROM ent_approval WHERE approval_id = ?',
      [approvalId],
    )
    const row = rows[0]
    return row === undefined ? undefined : mapApprovalRow(row)
  }

  /** List approval tickets owned by one tenant and workspace, optionally filtered by status. */
  async listApprovals(
    tenantId: string,
    workspaceId: string,
    status?: ApprovalStatus,
    limit: number = 50,
  ): Promise<readonly EnterpriseApprovalRecord[]> {
    const cappedLimit = Math.max(1, Math.min(200, limit))
    const rows = status === undefined
      ? await this.db.query<EnterpriseApprovalRow[]>(
        `SELECT * FROM ent_approval
         WHERE tenant_id = ? AND workspace_id = ?
         ORDER BY created_at DESC
         LIMIT ?`,
        [tenantId, workspaceId, cappedLimit],
      )
      : await this.db.query<EnterpriseApprovalRow[]>(
        `SELECT * FROM ent_approval
         WHERE tenant_id = ? AND workspace_id = ? AND status = ?
         ORDER BY created_at DESC
         LIMIT ?`,
        [tenantId, workspaceId, status, cappedLimit],
      )
    return rows.map(mapApprovalRow)
  }

  /**
   * Atomically resolve one `PENDING` approval ticket and move its turn back to `RUNNING`.
   * Rejects duplicate decisions (`APPROVAL_ALREADY_RESOLVED`) and expired tickets (`APPROVAL_EXPIRED`).
   */
  async resolveApproval(input: ResolveApprovalInput): Promise<EnterpriseApprovalRecord> {
    const now = new Date()
    const outcome = await this.db.transaction<
      { kind: 'expired' } | { kind: 'resolved'; record: EnterpriseApprovalRecord }
    >(async (conn) => {
      const [rows] = await conn.query<EnterpriseApprovalRow[]>(
        'SELECT * FROM ent_approval WHERE approval_id = ? FOR UPDATE',
        [input.approvalId],
      )
      const row = rows[0]
      if (row === undefined) {
        throw new EnterpriseError('APPROVAL_NOT_FOUND', 'Approval ticket not found', false)
      }
      if (row.status !== 'PENDING') {
        throw new EnterpriseError(
          'APPROVAL_ALREADY_RESOLVED',
          `Approval ticket is already resolved (status=${row.status})`,
          false,
        )
      }
      const expiresAt = row.expires_at instanceof Date ? row.expires_at : new Date(row.expires_at)
      if (expiresAt.getTime() <= now.getTime()) {
        await expireApprovalInTx(conn, row, now)
        return { kind: 'expired' }
      }

      const nextStatus: ApprovalStatus = input.decision === 'approve' ? 'APPROVED' : 'REJECTED'
      await conn.execute(
        `UPDATE ent_approval
         SET status = ?, decided_by = ?, decision_reason = ?, decided_at = ?, updated_at = ?
         WHERE approval_id = ?`,
        [nextStatus, input.decidedBy, input.decisionReason, now, now, input.approvalId],
      )
      await conn.execute(
        `UPDATE ent_turn
         SET status = 'RUNNING', pending_approval_id = NULL
         WHERE turn_id = ? AND status = 'WAITING_APPROVAL'`,
        [row.turn_id],
      )
      const [updated] = await conn.query<EnterpriseApprovalRow[]>(
        'SELECT * FROM ent_approval WHERE approval_id = ?',
        [input.approvalId],
      )
      const updatedRow = updated[0]
      if (updatedRow === undefined) throw new Error('Resolved approval disappeared immediately after update')
      return { kind: 'resolved', record: mapApprovalRow(updatedRow) }
    })
    if (outcome.kind === 'expired') {
      throw new EnterpriseError('APPROVAL_EXPIRED', 'Approval ticket has expired', false)
    }
    return outcome.record
  }

  /**
   * Atomically expire a timed-out `PENDING` approval, fail its suspended `WAITING_APPROVAL` turn
   * with `APPROVAL_EXPIRED`, and release `ent_session.active_turn_id`.
   */
  async expirePendingApproval(approvalId: string): Promise<EnterpriseApprovalRecord | undefined> {
    const now = new Date()
    await this.db.transaction(async (conn) => {
      const [rows] = await conn.query<EnterpriseApprovalRow[]>(
        'SELECT * FROM ent_approval WHERE approval_id = ? FOR UPDATE',
        [approvalId],
      )
      const row = rows[0]
      if (row === undefined) return
      const expiresAt = row.expires_at instanceof Date ? row.expires_at : new Date(row.expires_at)
      if (row.status === 'EXPIRED' || (row.status === 'PENDING' && expiresAt.getTime() <= now.getTime())) {
        await expireApprovalInTx(conn, row, now)
      }
    })
    return await this.getApproval(approvalId)
  }

  /** Record sanitized execution output once an `APPROVED` tool call has run. */
  async markApprovalExecuted(approvalId: string, executionResult: unknown): Promise<EnterpriseApprovalRecord> {
    const now = new Date()
    await this.db.execute(
      `UPDATE ent_approval
       SET status = 'EXECUTED',
           execution_result_json = ?,
           executed_at = ?,
           updated_at = ?
       WHERE approval_id = ? AND status = 'APPROVED'`,
      [JSON.stringify(executionResult), now, now, approvalId],
    )
    const updated = await this.getApproval(approvalId)
    if (updated === undefined) throw new EnterpriseError('APPROVAL_NOT_FOUND', 'Approval ticket not found', false)
    return updated
  }

  /** Upsert one evidence-verified ops memory record by `(tenantId, workspaceId, fingerprint)`. */
  async upsertOpsMemory(input: UpsertOpsMemoryInput): Promise<EnterpriseOpsMemoryRecord> {
    const now = new Date()
    const memoryId = `mem_${randomUUID()}`
    await this.db.execute(
      `INSERT INTO ent_ops_memory (
        memory_id, tenant_id, workspace_id, memory_type, fingerprint,
        service_name, error_code, app_version, summary,
        evidence_session_id, evidence_event_seq, confidence,
        burst_threshold, burst_window_seconds, status, break_glass_reason,
        expires_at, created_by, created_at, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'ACTIVE', NULL, ?, ?, ?, ?)
      ON DUPLICATE KEY UPDATE
        app_version = VALUES(app_version),
        summary = VALUES(summary),
        evidence_session_id = VALUES(evidence_session_id),
        evidence_event_seq = VALUES(evidence_event_seq),
        confidence = VALUES(confidence),
        burst_threshold = VALUES(burst_threshold),
        burst_window_seconds = VALUES(burst_window_seconds),
        status = 'ACTIVE',
        break_glass_reason = NULL,
        expires_at = VALUES(expires_at),
        updated_at = VALUES(updated_at)`,
      [
        memoryId,
        input.tenantId,
        input.workspaceId,
        input.memoryType,
        input.fingerprint,
        input.serviceName,
        input.errorCode,
        input.appVersion,
        input.summary,
        input.evidenceSessionId,
        input.evidenceEventSeq,
        input.confidence,
        input.burstThreshold,
        input.burstWindowSeconds,
        input.expiresAt,
        input.createdBy,
        now,
        now,
      ],
    )
    const rows = await this.db.query<EnterpriseOpsMemoryRow[]>(
      'SELECT * FROM ent_ops_memory WHERE tenant_id = ? AND workspace_id = ? AND fingerprint = ?',
      [input.tenantId, input.workspaceId, input.fingerprint],
    )
    const row = rows[0]
    if (row === undefined) throw new Error('Upserted ops memory disappeared immediately after write')
    return mapOpsMemoryRow(row)
  }

  /** Find an active `KNOWN_NOISE` entry matching tenant, workspace, service, and error code. */
  async findActiveNoiseMemory(
    tenantId: string,
    workspaceId: string,
    serviceName: string,
    errorCode: string,
  ): Promise<EnterpriseOpsMemoryRecord | undefined> {
    const rows = await this.db.query<EnterpriseOpsMemoryRow[]>(
      `SELECT * FROM ent_ops_memory
       WHERE tenant_id = ? AND workspace_id = ? AND memory_type = 'KNOWN_NOISE'
         AND service_name = ? AND error_code = ? AND status = 'ACTIVE'
       ORDER BY updated_at DESC
       LIMIT 1`,
      [tenantId, workspaceId, serviceName, errorCode],
    )
    const row = rows[0]
    return row === undefined ? undefined : mapOpsMemoryRow(row)
  }

  /** Transition an ops memory entry to `EXPIRED`, `BROKEN_GLASS`, or `REVOKED` with an explicit reason. */
  async updateOpsMemoryStatus(
    memoryId: string,
    status: Exclude<OpsMemoryStatus, 'ACTIVE'>,
    breakGlassReason: string,
  ): Promise<void> {
    await this.db.execute(
      `UPDATE ent_ops_memory
       SET status = ?, break_glass_reason = ?, updated_at = ?
       WHERE memory_id = ?`,
      [status, breakGlassReason, new Date(), memoryId],
    )
  }

  /** List ops memory records owned by one tenant and workspace. */
  async listOpsMemory(
    tenantId: string,
    workspaceId: string,
    status?: OpsMemoryStatus,
    limit: number = 50,
  ): Promise<readonly EnterpriseOpsMemoryRecord[]> {
    const capped = Math.max(1, Math.min(200, limit))
    const rows = status === undefined
      ? await this.db.query<EnterpriseOpsMemoryRow[]>(
        `SELECT * FROM ent_ops_memory
         WHERE tenant_id = ? AND workspace_id = ?
         ORDER BY updated_at DESC
         LIMIT ?`,
        [tenantId, workspaceId, capped],
      )
      : await this.db.query<EnterpriseOpsMemoryRow[]>(
        `SELECT * FROM ent_ops_memory
         WHERE tenant_id = ? AND workspace_id = ? AND status = ?
         ORDER BY updated_at DESC
         LIMIT ?`,
        [tenantId, workspaceId, status, capped],
      )
    return rows.map(mapOpsMemoryRow)
  }

  /** Check whether `(sessionId, sequence)` exists in `ent_session_event` for evidence grounding. */
  async hasSessionEvent(sessionId: string, sequence: number): Promise<boolean> {
    const rows = await this.db.query<RowDataPacket[]>(
      'SELECT 1 AS ok FROM ent_session_event WHERE session_id = ? AND sequence = ? LIMIT 1',
      [sessionId, sequence],
    )
    return rows.length > 0
  }

  /**
   * Atomically claim one unique side-effect tool execution slot `(tenantId, sessionId, turnId, toolName, argsHash)`.
   * Returns `{ kind: 'claimed' }` for a fresh execution or `{ kind: 'existing' }` on duplicate key.
   */
  async claimToolIdempotency(input: ClaimToolIdempotencyInput): Promise<ClaimToolIdempotencyOutcome> {
    const idempotencyId = `idp_${randomUUID()}`
    const now = new Date()
    try {
      await this.db.execute(
        `INSERT INTO ent_tool_idempotency (
          idempotency_id, tenant_id, session_id, turn_id, tool_name, args_hash,
          status, result_json, owner_replica_id, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, 'IN_PROGRESS', NULL, ?, ?, ?)`,
        [
          idempotencyId,
          input.tenantId,
          input.sessionId,
          input.turnId,
          input.toolName,
          input.argsHash,
          input.ownerReplicaId,
          now,
          now,
        ],
      )
      return {
        kind: 'claimed',
        record: {
          idempotencyId,
          tenantId: input.tenantId,
          sessionId: input.sessionId,
          turnId: input.turnId,
          toolName: input.toolName,
          argsHash: input.argsHash,
          status: 'IN_PROGRESS',
          result: null,
          ownerReplicaId: input.ownerReplicaId,
          createdAt: now.toISOString(),
          updatedAt: now.toISOString(),
        },
      }
    } catch (error) {
      if (!isDuplicateKeyError(error)) throw error
      const rows = await this.db.query<EnterpriseToolIdempotencyRow[]>(
        `SELECT * FROM ent_tool_idempotency
         WHERE tenant_id = ? AND session_id = ? AND turn_id = ? AND tool_name = ? AND args_hash = ?`,
        [input.tenantId, input.sessionId, input.turnId, input.toolName, input.argsHash],
      )
      const row = rows[0]
      if (row === undefined) throw error
      return { kind: 'existing', record: mapIdempotencyRow(row) }
    }
  }

  /** Record terminal `SUCCEEDED` (with cached sanitized output) or `FAILED` state in `ent_tool_idempotency`. */
  async completeToolIdempotency(
    idempotencyId: string,
    status: 'SUCCEEDED' | 'FAILED',
    result: unknown,
  ): Promise<void> {
    await this.db.execute(
      `UPDATE ent_tool_idempotency
       SET status = ?, result_json = ?, updated_at = ?
       WHERE idempotency_id = ?`,
      [status, result === undefined ? null : JSON.stringify(result), new Date(), idempotencyId],
    )
  }

  /** Read paginated persisted events strictly after `afterSequence` (pass `-1` to start from sequence `0`). */
  async readEvents(sessionId: string, afterSequence: number, limit: number = 200): Promise<readonly RuntimeEventDto[]> {
    const rows = await this.db.query<EnterpriseEventRow[]>(
      `SELECT session_id, sequence, turn_id, event_type, event_time, event_json
       FROM ent_session_event
       WHERE session_id = ? AND sequence > ?
       ORDER BY sequence ASC
       LIMIT ?`,
      [sessionId, afterSequence, Math.max(1, Math.min(1000, limit))],
    )
    return rows.map(projectPersistedEventRow)
  }
}

/**
 * Project one raw `ent_session_event` database row into a {@link RuntimeEventDto},
 * applying consistent `tool/result` status/isError projection.
 * @param row - persisted `ent_session_event` column projection.
 * @returns normalized {@link RuntimeEventDto} returned by `GET /v1/sessions/:id/events` and SSE replay.
 */
export function projectPersistedEventRow(row: {
  readonly session_id: string
  readonly sequence: number | string
  readonly turn_id: string | null
  readonly event_type: string
  readonly event_time: Date | string
  readonly event_json: string
}): RuntimeEventDto {
  const parsed = JSON.parse(row.event_json) as { data?: unknown }
  const rawData = typeof parsed.data === 'object' && parsed.data !== null
    ? (parsed.data as Record<string, unknown>)
    : {}
  return {
    sessionId: row.session_id,
    turnId: row.turn_id,
    sequence: Number(row.sequence),
    type: row.event_type,
    time: toIso(row.event_time),
    data: projectPersistedEventData(row.event_type, rawData),
  }
}

function mapSessionRow(row: EnterpriseSessionRow): EnterpriseSessionRecord {
  return {
    sessionId: row.session_id,
    tenantId: row.tenant_id,
    workspaceId: row.workspace_id,
    ownerSubject: row.owner_subject,
    principalType: row.principal_type,
    profileId: row.profile_id,
    profileVersion: row.profile_version,
    status: row.status,
    activeTurnId: row.active_turn_id,
    nextSequence: Number(row.next_sequence),
    correlationContext: parseJsonOrNull(row.correlation_context) as Record<string, unknown> | null,
    frozenSnapshot: parseJson(row.frozen_snapshot) as FrozenSessionSnapshot,
    snapshotHash: row.snapshot_hash,
    takenOverBy: row.taken_over_by ?? null,
    takenOverAt: row.taken_over_at === null ? null : toIso(row.taken_over_at),
    createdAt: toIso(row.created_at),
    updatedAt: toIso(row.updated_at),
  }
}

function mapTurnRow(row: EnterpriseTurnRow): EnterpriseTurnRecord {
  return {
    turnId: row.turn_id,
    sessionId: row.session_id,
    tenantId: row.tenant_id,
    idempotencyKey: row.idempotency_key,
    requestHash: row.request_hash,
    requestId: row.request_id,
    status: row.status,
    inputMessageId: row.input_message_id,
    inputPayload: parseJson(row.input_payload) as Record<string, unknown>,
    finalResult: parseJsonOrNull(row.final_result) as TurnResult | null,
    errorCode: row.error_code,
    errorDetail: parseJsonOrNull(row.error_detail) as EnterpriseErrorDetail | null,
    startedAt: row.started_at === null ? null : toIso(row.started_at),
    completedAt: row.completed_at === null ? null : toIso(row.completed_at),
    eventStartSequence: row.event_start_sequence === null ? null : Number(row.event_start_sequence),
    eventEndSequence: row.event_end_sequence === null ? null : Number(row.event_end_sequence),
    pendingApprovalId: row.pending_approval_id,
    ownerReplicaId: row.owner_replica_id,
    recoveryAttempts: Number(row.recovery_attempts),
    lastRecoveredAt: row.last_recovered_at === null ? null : toIso(row.last_recovered_at),
    cancelRequestedAt: row.cancel_requested_at === null ? null : toIso(row.cancel_requested_at),
    createdAt: toIso(row.created_at),
  }
}

function mapIdempotencyRow(row: EnterpriseToolIdempotencyRow): EnterpriseToolIdempotencyRecord {
  return {
    idempotencyId: row.idempotency_id,
    tenantId: row.tenant_id,
    sessionId: row.session_id,
    turnId: row.turn_id,
    toolName: row.tool_name,
    argsHash: row.args_hash,
    status: row.status,
    result: parseJsonOrNull(row.result_json),
    ownerReplicaId: row.owner_replica_id,
    createdAt: toIso(row.created_at),
    updatedAt: toIso(row.updated_at),
  }
}

function isDuplicateKeyError(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) return false
  const e = error as { code?: unknown; errno?: unknown }
  return e.code === 'ER_DUP_ENTRY' || e.errno === 1062
}

function mapApprovalRow(row: EnterpriseApprovalRow): EnterpriseApprovalRecord {
  return {
    approvalId: row.approval_id,
    tenantId: row.tenant_id,
    workspaceId: row.workspace_id,
    sessionId: row.session_id,
    turnId: row.turn_id,
    toolCallId: row.tool_call_id,
    toolName: row.tool_name,
    riskLevel: row.risk_level,
    arguments: parseJson(row.arguments_json) as Record<string, unknown>,
    argsHash: row.args_hash,
    status: row.status,
    requestedBy: row.requested_by,
    reason: row.reason,
    decidedBy: row.decided_by,
    decisionReason: row.decision_reason,
    executionResult: parseJsonOrNull(row.execution_result_json),
    expiresAt: toIso(row.expires_at),
    decidedAt: row.decided_at === null ? null : toIso(row.decided_at),
    executedAt: row.executed_at === null ? null : toIso(row.executed_at),
    createdAt: toIso(row.created_at),
    updatedAt: toIso(row.updated_at),
  }
}

function mapOpsMemoryRow(row: EnterpriseOpsMemoryRow): EnterpriseOpsMemoryRecord {
  return {
    memoryId: row.memory_id,
    tenantId: row.tenant_id,
    workspaceId: row.workspace_id,
    memoryType: row.memory_type,
    fingerprint: row.fingerprint,
    serviceName: row.service_name,
    errorCode: row.error_code,
    appVersion: row.app_version,
    summary: row.summary,
    evidenceSessionId: row.evidence_session_id,
    evidenceEventSeq: Number(row.evidence_event_seq),
    confidence: Number(row.confidence),
    burstThreshold: Number(row.burst_threshold),
    burstWindowSeconds: Number(row.burst_window_seconds),
    status: row.status,
    breakGlassReason: row.break_glass_reason,
    expiresAt: toIso(row.expires_at),
    createdBy: row.created_by,
    createdAt: toIso(row.created_at),
    updatedAt: toIso(row.updated_at),
  }
}

function parseJson(value: unknown): unknown {
  if (typeof value === 'string') return JSON.parse(value) as unknown
  return value
}

function parseJsonOrNull(value: unknown): unknown {
  if (value === null || value === undefined) return null
  return parseJson(value)
}

function toIso(value: Date | string): string {
  return value instanceof Date ? value.toISOString() : new Date(value).toISOString()
}

function hashJson(value: unknown): string {
  return createHash('sha256').update(JSON.stringify(value)).digest('hex')
}

async function expireApprovalInTx(
  conn: PoolConnection,
  row: EnterpriseApprovalRow,
  now: Date,
): Promise<void> {
  const errDetail = new EnterpriseError('APPROVAL_EXPIRED', 'Approval ticket has expired', false).toDetail()
  const failedResult: TurnResult = {
    sessionId: row.session_id,
    turnId: row.turn_id,
    status: 'FAILED',
    output: { finalMessage: '', structuredOutput: null },
    evidence: {
      requestId: '',
      eventsFromSeq: null,
      eventsToSeq: null,
      toolCalls: [],
      usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
    },
    error: errDetail,
    startedAt: toIso(row.created_at),
    completedAt: now.toISOString(),
  }
  await conn.execute(
    "UPDATE ent_approval SET status = 'EXPIRED', updated_at = ? WHERE approval_id = ? AND status = 'PENDING'",
    [now, row.approval_id],
  )
  await conn.execute(
    `UPDATE ent_turn
     SET status = 'FAILED', final_result = ?, error_code = ?, error_detail = ?, completed_at = ?, pending_approval_id = NULL
     WHERE turn_id = ? AND status = 'WAITING_APPROVAL'`,
    [JSON.stringify(failedResult), errDetail.code, JSON.stringify(errDetail), now, row.turn_id],
  )
  await conn.execute(
    'UPDATE ent_session SET active_turn_id = NULL, updated_at = ? WHERE session_id = ? AND active_turn_id = ?',
    [now, row.session_id, row.turn_id],
  )
}
