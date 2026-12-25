/** Tenant-isolated enterprise session, turn, and event-stream MySQL store. */

import { createHash, randomUUID } from 'node:crypto'
import { Context, Service } from '@deepseek-ai/cordis'
import { SESSION_FORMAT_VERSION } from '@deepseek-ai/dsh-session'
import {
  EnterpriseError,
  type EnterpriseErrorDetail,
  type EnterpriseSessionRecord,
  type EnterpriseSessionStatus,
  type EnterpriseTurnRecord,
  type EnterpriseTurnStatus,
  type FrozenSessionSnapshot,
  type PrincipalType,
  type RuntimeEventDto,
  type TurnResult,
} from '@dsh-enterprise/core'
import type { RowDataPacket } from 'mysql2/promise'
import type { EnterpriseMysql } from './mysql.ts'

/** Input for reserving a new enterprise session before Agent setup runs. */
export interface ReserveSessionInput {
  readonly sessionId?: string
  readonly tenantId: string
  readonly workspaceId: string
  readonly ownerSubject: string
  readonly principalType: PrincipalType
  readonly profileId: string
  readonly profileVersion: string
  readonly correlationContext?: Readonly<Record<string, unknown>>
  readonly frozenSnapshot: FrozenSessionSnapshot
}

/** Input for admitting an idempotent turn onto an active session. */
export interface AdmitTurnInput {
  readonly sessionId: string
  readonly tenantId: string
  readonly idempotencyKey: string
  readonly requestId: string
  readonly inputMessageId: string
  readonly inputPayload: Readonly<Record<string, unknown>>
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
  cancel_requested_at: Date | string | null
  created_at: Date | string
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

  constructor(ctx: Context) {
    super(ctx, 'enterpriseStore')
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
        is_seeded, inherited_event_count, persistence_revision, created_at, updated_at
      ) VALUES (?, ?, ?, ?, ?, ?, ?, 'PROVISIONING', 0, ?, ?, ?, ?, ?, 0, 0, 0, ?, ?)`,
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
              correlation_context, frozen_snapshot, snapshot_hash, created_at, updated_at
       FROM ent_session WHERE session_id = ?`,
      [sessionId],
    )
    const row = rows[0]
    return row === undefined ? undefined : mapSessionRow(row)
  }

  /** List sessions owned by one tenant and workspace ordered newest-first. */
  async listSessions(tenantId: string, workspaceId: string, limit = 50): Promise<readonly EnterpriseSessionRecord[]> {
    const rows = await this.db.query<EnterpriseSessionRow[]>(
      `SELECT session_id, tenant_id, workspace_id, owner_subject, principal_type,
              profile_id, profile_version, status, active_turn_id, next_sequence,
              correlation_context, frozen_snapshot, snapshot_hash, created_at, updated_at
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
                correlation_context, frozen_snapshot, snapshot_hash, created_at, updated_at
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

      const turnId = `trn_${randomUUID()}`
      const now = new Date()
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

  /** Mark an admitted turn as `RUNNING` with its starting session event sequence. */
  async markTurnRunning(turnId: string, eventStartSequence: number): Promise<void> {
    await this.db.execute(
      "UPDATE ent_turn SET status = 'RUNNING', started_at = ?, event_start_sequence = ? WHERE turn_id = ?",
      [new Date(), eventStartSequence, turnId],
    )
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
             event_end_sequence = ?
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

  /** Read paginated persisted events strictly after `afterSequence` (pass `-1` to start from sequence `0`). */
  async readEvents(sessionId: string, afterSequence: number, limit = 200): Promise<readonly RuntimeEventDto[]> {
    const rows = await this.db.query<EnterpriseEventRow[]>(
      `SELECT session_id, sequence, turn_id, event_type, event_time, event_json
       FROM ent_session_event
       WHERE session_id = ? AND sequence > ?
       ORDER BY sequence ASC
       LIMIT ?`,
      [sessionId, afterSequence, Math.max(1, Math.min(1000, limit))],
    )
    return rows.map((row) => {
      const parsed = JSON.parse(row.event_json) as { data?: unknown }
      const data = typeof parsed.data === 'object' && parsed.data !== null
        ? (parsed.data as Record<string, unknown>)
        : {}
      return {
        sessionId: row.session_id,
        turnId: row.turn_id,
        sequence: Number(row.sequence),
        type: row.event_type,
        time: toIso(row.event_time),
        data,
      }
    })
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
    cancelRequestedAt: row.cancel_requested_at === null ? null : toIso(row.cancel_requested_at),
    createdAt: toIso(row.created_at),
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
