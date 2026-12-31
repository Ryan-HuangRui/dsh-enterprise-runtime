/** Persistent request-level idempotency ledger for `POST /v1/patrols/run` (`ent_patrol_run`). */

import { createHash, randomUUID } from 'node:crypto'
import {
  EnterpriseError,
  type EnterpriseErrorDetail,
  type EnterprisePatrolRunRecord,
  type PatrolRunAction,
  type PatrolRunStatus,
  type PrincipalType,
  type RunPatrolOutcome,
} from '@dsh-enterprise/core'
import type { RowDataPacket } from 'mysql2/promise'
import type { EnterpriseMysql } from './mysql.ts'

/** Unique isolation key for one durable patrol idempotency claim (all string fields are exact case-sensitive). */
export interface PatrolRunScopeKey {
  readonly tenantId: string
  readonly workspaceId: string
  readonly actorSubject: string
  readonly actorPrincipalType: PrincipalType
  readonly logicalTaskKey: string
  readonly idempotencyKey: string
}

/** Input for claiming a durable patrol run slot in `ent_patrol_run`. */
export interface ClaimPatrolRunInput extends PatrolRunScopeKey {
  readonly requestHash: string
  readonly requestId: string
  readonly ownerReplicaId: string
  readonly leaseTtlMs: number
}

/** Outcome of attempting to claim a unique patrol run slot. */
export type ClaimPatrolRunOutcome =
  | { readonly kind: 'claimed'; readonly record: EnterprisePatrolRunRecord }
  | { readonly kind: 'existing'; readonly record: EnterprisePatrolRunRecord }

interface EnterprisePatrolRunRow extends RowDataPacket {
  patrol_run_id: string
  tenant_id: string
  workspace_id: string
  actor_subject: string
  actor_principal_type: PrincipalType
  logical_task_key: string
  idempotency_key: string
  request_hash: string
  request_id: string
  status: PatrolRunStatus
  action: PatrolRunAction | null
  session_id: string | null
  turn_id: string | null
  approval_id: string | null
  owner_replica_id: string | null
  claim_epoch: number | string
  outcome_json: string | null
  error_code: string | null
  error_detail: unknown
  lease_expires_at: Date | string | null
  created_at: Date | string
  updated_at: Date | string
  completed_at: Date | string | null
}

/**
 * Compute a deterministic canonical SHA-256 digest of a JSON-serializable value (sorted object keys).
 * Used to verify same-key patrol retries carry identical effective inputs regardless of key ordering.
 */
export function computeCanonicalJsonHash(value: unknown): string {
  return createHash('sha256').update(canonicalJson(value)).digest('hex')
}

/** MySQL DML-only store managing `ent_patrol_run` idempotency claims, monotonic claim_epoch fencing, and terminal results. */
export class MysqlPatrolRunStore {
  constructor(private readonly db: EnterpriseMysql) {}

  /**
   * Atomically claim one unique patrol execution slot scoped by tenant, workspace, principal, logical task, and idempotency key.
   * Rejects mismatched payloads with `IDEMPOTENCY_CONFLICT` (HTTP 409).
   */
  async claim(input: ClaimPatrolRunInput): Promise<ClaimPatrolRunOutcome> {
    const patrolRunId = `ptr_${randomUUID()}`
    const now = new Date()
    const leaseExpiresAt = new Date(now.getTime() + Math.max(250, input.leaseTtlMs))
    try {
      await this.db.execute(
        `INSERT INTO ent_patrol_run (
          patrol_run_id, tenant_id, workspace_id, actor_subject, actor_principal_type,
          logical_task_key, idempotency_key, request_hash, request_id,
          status, owner_replica_id, claim_epoch, lease_expires_at, created_at, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'IN_PROGRESS', ?, 1, ?, ?, ?)`,
        [
          patrolRunId,
          input.tenantId,
          input.workspaceId,
          input.actorSubject,
          input.actorPrincipalType,
          input.logicalTaskKey,
          input.idempotencyKey,
          input.requestHash,
          input.requestId,
          input.ownerReplicaId,
          leaseExpiresAt,
          now,
          now,
        ],
      )
      return {
        kind: 'claimed',
        record: {
          patrolRunId,
          tenantId: input.tenantId,
          workspaceId: input.workspaceId,
          actorSubject: input.actorSubject,
          actorPrincipalType: input.actorPrincipalType,
          logicalTaskKey: input.logicalTaskKey,
          idempotencyKey: input.idempotencyKey,
          requestHash: input.requestHash,
          requestId: input.requestId,
          status: 'IN_PROGRESS',
          action: null,
          sessionId: null,
          turnId: null,
          approvalId: null,
          ownerReplicaId: input.ownerReplicaId,
          claimEpoch: 1,
          outcome: null,
          errorCode: null,
          errorDetail: null,
          leaseExpiresAt: leaseExpiresAt.toISOString(),
          createdAt: now.toISOString(),
          updatedAt: now.toISOString(),
          completedAt: null,
        },
      }
    } catch (error) {
      if (!isDuplicateKeyError(error)) throw error
      const existing = await this.findByScope(input)
      if (existing === undefined) throw error
      if (existing.requestHash !== input.requestHash) {
        throw new EnterpriseError(
          'IDEMPOTENCY_CONFLICT',
          'Idempotency-Key was already used with different patrol parameters',
          false,
          { patrolRunId: existing.patrolRunId, idempotencyKey: input.idempotencyKey },
        )
      }
      return { kind: 'existing', record: existing }
    }
  }

  /** Fetch one patrol run record by opaque id. */
  async getById(patrolRunId: string): Promise<EnterprisePatrolRunRecord | undefined> {
    const rows = await this.db.query<EnterprisePatrolRunRow[]>(
      'SELECT * FROM ent_patrol_run WHERE patrol_run_id = ?',
      [patrolRunId],
    )
    const row = rows[0]
    return row === undefined ? undefined : mapPatrolRunRow(row)
  }

  /** Fetch one patrol run record by its full exact case-sensitive isolation scope key. */
  async findByScope(scope: PatrolRunScopeKey): Promise<EnterprisePatrolRunRecord | undefined> {
    const rows = await this.db.query<EnterprisePatrolRunRow[]>(
      `SELECT * FROM ent_patrol_run
       WHERE tenant_id = ? AND workspace_id = ? AND actor_subject = ?
         AND actor_principal_type = ? AND logical_task_key = ? AND idempotency_key = ?`,
      [
        scope.tenantId,
        scope.workspaceId,
        scope.actorSubject,
        scope.actorPrincipalType,
        scope.logicalTaskKey,
        scope.idempotencyKey,
      ],
    )
    for (const row of rows) {
      const mapped = mapPatrolRunRow(row)
      if (
        mapped.tenantId === scope.tenantId
        && mapped.workspaceId === scope.workspaceId
        && mapped.actorSubject === scope.actorSubject
        && mapped.actorPrincipalType === scope.actorPrincipalType
        && mapped.logicalTaskKey === scope.logicalTaskKey
        && mapped.idempotencyKey === scope.idempotencyKey
      ) {
        return mapped
      }
    }
    return undefined
  }

  /**
   * Atomically take over a stale pre-turn `IN_PROGRESS` claim whose lease has expired,
   * incrementing `claim_epoch` so the expired owner is fenced out of every subsequent write.
   * Covers both `turn_id IS NULL` and a reserved `turn_id` that has no committed `ent_turn` row
   * (crash between `bindTurn` and `admitTurn`), locking `ent_session` before `ent_patrol_run` to
   * match `admitTurn` lock order and prevent concurrent admission races.
   * Refuses takeover once an `ent_turn` row exists, preventing duplicate turn creation.
   */
  async tryTakeoverExpiredPreTurn(
    patrolRunId: string,
    ownerReplicaId: string,
    leaseTtlMs: number,
  ): Promise<EnterprisePatrolRunRecord | undefined> {
    const now = new Date()
    const nextLease = new Date(now.getTime() + Math.max(250, leaseTtlMs))
    const preRows = await this.db.query<Array<RowDataPacket & { session_id: string | null }>>(
      'SELECT session_id FROM ent_patrol_run WHERE patrol_run_id = ?',
      [patrolRunId],
    )
    const preSessionId = preRows[0]?.session_id ?? null

    return await this.db.transaction(async (conn) => {
      if (preSessionId !== null) {
        await conn.query('SELECT session_id FROM ent_session WHERE session_id = ? FOR UPDATE', [preSessionId])
      }
      const [rows] = await conn.query<EnterprisePatrolRunRow[]>(
        'SELECT * FROM ent_patrol_run WHERE patrol_run_id = ? FOR UPDATE',
        [patrolRunId],
      )
      const row = rows[0]
      if (row === undefined || row.status !== 'IN_PROGRESS' || row.lease_expires_at === null) {
        return undefined
      }
      const leaseExpiry = row.lease_expires_at instanceof Date ? row.lease_expires_at : new Date(row.lease_expires_at)
      if (leaseExpiry.getTime() > now.getTime()) return undefined

      if (row.turn_id !== null) {
        const [byId] = await conn.query<Array<RowDataPacket & { turn_id: string }>>(
          'SELECT turn_id FROM ent_turn WHERE turn_id = ? LIMIT 1',
          [row.turn_id],
        )
        if (byId.length > 0) return undefined
        if (row.session_id !== null) {
          const [byKey] = await conn.query<Array<RowDataPacket & { turn_id: string }>>(
            'SELECT turn_id FROM ent_turn WHERE session_id = ? AND idempotency_key = ? LIMIT 1',
            [row.session_id, `patrol-run:${patrolRunId}`],
          )
          if (byKey.length > 0) return undefined
        }
      }

      await conn.execute(
        `UPDATE ent_patrol_run
         SET owner_replica_id = ?,
             claim_epoch = claim_epoch + 1,
             turn_id = NULL,
             lease_expires_at = ?,
             updated_at = ?
         WHERE patrol_run_id = ?`,
        [ownerReplicaId, nextLease, now, patrolRunId],
      )
      const [updated] = await conn.query<EnterprisePatrolRunRow[]>(
        'SELECT * FROM ent_patrol_run WHERE patrol_run_id = ?',
        [patrolRunId],
      )
      const updatedRow = updated[0]
      return updatedRow === undefined ? undefined : mapPatrolRunRow(updatedRow)
    })
  }

  /**
   * Extend the lease timestamp for the current fencing epoch.
   * Returns `false` if ownership was lost or the run already left `IN_PROGRESS`.
   */
  async renewLease(
    patrolRunId: string,
    ownerReplicaId: string,
    claimEpoch: number,
    leaseTtlMs: number,
  ): Promise<boolean> {
    const now = new Date()
    const nextLease = new Date(now.getTime() + Math.max(250, leaseTtlMs))
    const result = await this.db.execute(
      `UPDATE ent_patrol_run
       SET lease_expires_at = ?, updated_at = ?
       WHERE patrol_run_id = ?
         AND owner_replica_id = ?
         AND claim_epoch = ?
         AND status = 'IN_PROGRESS'`,
      [nextLease, now, patrolRunId, ownerReplicaId, claimEpoch],
    )
    return result.affectedRows === 1
  }

  /**
   * Fenced session reservation: binds `sessionId` onto `ent_patrol_run` only while `claimEpoch`
   * still owns the `IN_PROGRESS` pre-turn claim. Never overwrites a previously bound `session_id` or newer epoch.
   * Returns `true` when this epoch holds the reservation, or `false` when fencing was lost.
   */
  async bindSession(patrolRunId: string, sessionId: string, claimEpoch?: number): Promise<boolean> {
    const now = new Date()
    const result = claimEpoch === undefined
      ? await this.db.execute(
        `UPDATE ent_patrol_run
         SET action = 'ESCALATED_TO_AGENT',
             session_id = COALESCE(session_id, ?),
             updated_at = ?
         WHERE patrol_run_id = ? AND status = 'IN_PROGRESS' AND turn_id IS NULL`,
        [sessionId, now, patrolRunId],
      )
      : await this.db.execute(
        `UPDATE ent_patrol_run
         SET action = 'ESCALATED_TO_AGENT',
             session_id = COALESCE(session_id, ?),
             updated_at = ?
         WHERE patrol_run_id = ?
           AND status = 'IN_PROGRESS'
           AND claim_epoch = ?
           AND turn_id IS NULL
           AND (lease_expires_at IS NULL OR lease_expires_at > ?)`,
        [sessionId, now, patrolRunId, claimEpoch, now],
      )
    return result.affectedRows === 1
  }

  /**
   * Fenced turn reservation: binds `turnId` onto `ent_patrol_run` before turn admission/execution
   * only while `claimEpoch` still owns the `IN_PROGRESS` claim.
   * Returns `true` when bound by this epoch, or `false` when fencing was lost.
   */
  async bindTurn(
    patrolRunId: string,
    sessionId: string,
    turnId: string,
    claimEpoch?: number,
  ): Promise<boolean> {
    const now = new Date()
    const result = claimEpoch === undefined
      ? await this.db.execute(
        `UPDATE ent_patrol_run
         SET action = 'ESCALATED_TO_AGENT',
             session_id = ?,
             turn_id = COALESCE(turn_id, ?),
             updated_at = ?
         WHERE patrol_run_id = ? AND status = 'IN_PROGRESS' AND (turn_id IS NULL OR turn_id = ?)`,
        [sessionId, turnId, now, patrolRunId, turnId],
      )
      : await this.db.execute(
        `UPDATE ent_patrol_run
         SET action = 'ESCALATED_TO_AGENT',
             session_id = ?,
             turn_id = COALESCE(turn_id, ?),
             updated_at = ?
         WHERE patrol_run_id = ?
           AND status = 'IN_PROGRESS'
           AND claim_epoch = ?
           AND (turn_id IS NULL OR turn_id = ?)
           AND (lease_expires_at IS NULL OR lease_expires_at > ?)`,
        [sessionId, turnId, now, patrolRunId, claimEpoch, turnId, now],
      )
    return result.affectedRows === 1
  }

  /**
   * Transition a `WAITING_APPROVAL` patrol run back to `IN_PROGRESS` when its underlying turn has been
   * resumed (`RUNNING`) after a human approval decision.
   */
  async markInProgressFromWaitingApproval(
    patrolRunId: string,
    ownerReplicaId: string | null,
    leaseTtlMs: number,
  ): Promise<EnterprisePatrolRunRecord | undefined> {
    const now = new Date()
    const nextLease = new Date(now.getTime() + Math.max(1_000, leaseTtlMs))
    await this.db.execute(
      `UPDATE ent_patrol_run
       SET status = 'IN_PROGRESS',
           approval_id = NULL,
           owner_replica_id = COALESCE(?, owner_replica_id),
           lease_expires_at = ?,
           updated_at = ?
       WHERE patrol_run_id = ? AND status = 'WAITING_APPROVAL'`,
      [ownerReplicaId, nextLease, now, patrolRunId],
    )
    return await this.getById(patrolRunId)
  }

  /** Persist a `WAITING_APPROVAL` patrol checkpoint (fenced by optional `claimEpoch`, never overwriting terminal rows). */
  async markWaitingApproval(
    patrolRunId: string,
    sessionId: string,
    turnId: string,
    approvalId: string,
    outcome: RunPatrolOutcome,
    claimEpoch?: number,
  ): Promise<EnterprisePatrolRunRecord> {
    const now = new Date()
    if (claimEpoch === undefined) {
      await this.db.execute(
        `UPDATE ent_patrol_run
         SET status = 'WAITING_APPROVAL',
             action = 'ESCALATED_TO_AGENT',
             session_id = ?,
             turn_id = ?,
             approval_id = ?,
             outcome_json = ?,
             error_code = NULL,
             error_detail = NULL,
             lease_expires_at = NULL,
             updated_at = ?
         WHERE patrol_run_id = ? AND status IN ('IN_PROGRESS', 'WAITING_APPROVAL')`,
        [sessionId, turnId, approvalId, JSON.stringify(outcome), now, patrolRunId],
      )
    } else {
      await this.db.execute(
        `UPDATE ent_patrol_run
         SET status = 'WAITING_APPROVAL',
             action = 'ESCALATED_TO_AGENT',
             session_id = ?,
             turn_id = ?,
             approval_id = ?,
             outcome_json = ?,
             error_code = NULL,
             error_detail = NULL,
             lease_expires_at = NULL,
             updated_at = ?
         WHERE patrol_run_id = ? AND claim_epoch = ? AND status IN ('IN_PROGRESS', 'WAITING_APPROVAL')`,
        [sessionId, turnId, approvalId, JSON.stringify(outcome), now, patrolRunId, claimEpoch],
      )
    }
    const updated = await this.getById(patrolRunId)
    if (updated === undefined) throw new EnterpriseError('PATROL_RUN_NOT_FOUND', 'Patrol run not found', false)
    return updated
  }

  /**
   * Persist a terminal `COMPLETED` patrol outcome (fenced by optional `claimEpoch`).
   * Never overwrites an already-terminal row or a newer epoch's ownership.
   */
  async complete(
    patrolRunId: string,
    outcome: RunPatrolOutcome,
    claimEpoch?: number,
  ): Promise<EnterprisePatrolRunRecord> {
    const now = new Date()
    if (claimEpoch === undefined) {
      await this.db.execute(
        `UPDATE ent_patrol_run
         SET status = 'COMPLETED',
             action = ?,
             session_id = ?,
             turn_id = ?,
             approval_id = NULL,
             outcome_json = ?,
             error_code = NULL,
             error_detail = NULL,
             lease_expires_at = NULL,
             updated_at = ?,
             completed_at = COALESCE(completed_at, ?)
         WHERE patrol_run_id = ? AND status IN ('IN_PROGRESS', 'WAITING_APPROVAL')`,
        [
          outcome.action,
          outcome.sessionId,
          outcome.turn?.turnId ?? null,
          JSON.stringify(outcome),
          now,
          now,
          patrolRunId,
        ],
      )
    } else {
      await this.db.execute(
        `UPDATE ent_patrol_run
         SET status = 'COMPLETED',
             action = ?,
             session_id = ?,
             turn_id = ?,
             approval_id = NULL,
             outcome_json = ?,
             error_code = NULL,
             error_detail = NULL,
             lease_expires_at = NULL,
             updated_at = ?,
             completed_at = COALESCE(completed_at, ?)
         WHERE patrol_run_id = ? AND claim_epoch = ? AND status IN ('IN_PROGRESS', 'WAITING_APPROVAL')`,
        [
          outcome.action,
          outcome.sessionId,
          outcome.turn?.turnId ?? null,
          JSON.stringify(outcome),
          now,
          now,
          patrolRunId,
          claimEpoch,
        ],
      )
    }
    const updated = await this.getById(patrolRunId)
    if (updated === undefined) throw new EnterpriseError('PATROL_RUN_NOT_FOUND', 'Patrol run not found', false)
    return updated
  }

  /**
   * Persist a terminal `FAILED` patrol outcome (fenced by optional `claimEpoch`).
   * Never overwrites an already-terminal row or a newer epoch's ownership.
   */
  async fail(
    patrolRunId: string,
    outcome: RunPatrolOutcome | null,
    error: EnterpriseErrorDetail,
    claimEpoch?: number,
  ): Promise<EnterprisePatrolRunRecord> {
    const now = new Date()
    if (claimEpoch === undefined) {
      await this.db.execute(
        `UPDATE ent_patrol_run
         SET status = 'FAILED',
             action = COALESCE(?, action),
             session_id = COALESCE(?, session_id),
             turn_id = COALESCE(?, turn_id),
             approval_id = NULL,
             outcome_json = ?,
             error_code = ?,
             error_detail = ?,
             lease_expires_at = NULL,
             updated_at = ?,
             completed_at = COALESCE(completed_at, ?)
         WHERE patrol_run_id = ? AND status IN ('IN_PROGRESS', 'WAITING_APPROVAL')`,
        [
          outcome?.action ?? null,
          outcome?.sessionId ?? null,
          outcome?.turn?.turnId ?? null,
          outcome === null ? null : JSON.stringify(outcome),
          error.code,
          JSON.stringify(error),
          now,
          now,
          patrolRunId,
        ],
      )
    } else {
      await this.db.execute(
        `UPDATE ent_patrol_run
         SET status = 'FAILED',
             action = COALESCE(?, action),
             session_id = COALESCE(?, session_id),
             turn_id = COALESCE(?, turn_id),
             approval_id = NULL,
             outcome_json = ?,
             error_code = ?,
             error_detail = ?,
             lease_expires_at = NULL,
             updated_at = ?,
             completed_at = COALESCE(completed_at, ?)
         WHERE patrol_run_id = ? AND claim_epoch = ? AND status IN ('IN_PROGRESS', 'WAITING_APPROVAL')`,
        [
          outcome?.action ?? null,
          outcome?.sessionId ?? null,
          outcome?.turn?.turnId ?? null,
          outcome === null ? null : JSON.stringify(outcome),
          error.code,
          JSON.stringify(error),
          now,
          now,
          patrolRunId,
          claimEpoch,
        ],
      )
    }
    const updated = await this.getById(patrolRunId)
    if (updated === undefined) throw new EnterpriseError('PATROL_RUN_NOT_FOUND', 'Patrol run not found', false)
    return updated
  }
}

function mapPatrolRunRow(row: EnterprisePatrolRunRow): EnterprisePatrolRunRecord {
  return {
    patrolRunId: row.patrol_run_id,
    tenantId: row.tenant_id,
    workspaceId: row.workspace_id,
    actorSubject: row.actor_subject,
    actorPrincipalType: row.actor_principal_type,
    logicalTaskKey: row.logical_task_key,
    idempotencyKey: row.idempotency_key,
    requestHash: row.request_hash,
    requestId: row.request_id,
    status: row.status,
    action: row.action,
    sessionId: row.session_id,
    turnId: row.turn_id,
    approvalId: row.approval_id,
    ownerReplicaId: row.owner_replica_id,
    claimEpoch: Number(row.claim_epoch),
    outcome: parseJsonOrNull(row.outcome_json) as RunPatrolOutcome | null,
    errorCode: row.error_code,
    errorDetail: parseJsonOrNull(row.error_detail) as EnterpriseErrorDetail | null,
    leaseExpiresAt: row.lease_expires_at === null ? null : toIso(row.lease_expires_at),
    createdAt: toIso(row.created_at),
    updatedAt: toIso(row.updated_at),
    completedAt: row.completed_at === null ? null : toIso(row.completed_at),
  }
}

function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`
  if (value !== null && typeof value === 'object') {
    const entries = Object.entries(value as Record<string, unknown>)
      .filter(([, v]) => v !== undefined)
      .sort(([a], [b]) => a.localeCompare(b))
    return `{${entries.map(([k, v]) => `${JSON.stringify(k)}:${canonicalJson(v)}`).join(',')}}`
  }
  return JSON.stringify(value)
}

function isDuplicateKeyError(error: unknown): boolean {
  if (typeof error !== 'object' || error === null) return false
  const e = error as { code?: unknown; errno?: unknown }
  return e.code === 'ER_DUP_ENTRY' || e.errno === 1062
}

function parseJsonOrNull(value: unknown): unknown {
  if (value === null || value === undefined) return null
  if (typeof value === 'string') return JSON.parse(value)
  return value
}

function toIso(value: Date | string): string {
  return value instanceof Date ? value.toISOString() : new Date(value).toISOString()
}
