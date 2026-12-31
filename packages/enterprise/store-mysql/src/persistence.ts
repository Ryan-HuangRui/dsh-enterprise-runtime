/** MySQL 8 implementation of DSH 0.3.0-rc.5 `SessionPersistence` (SESSION_FORMAT_VERSION = 4). */

import { randomUUID } from 'node:crypto'
import type { Context } from '@deepseek-ai/cordis'
import {
  SESSION_FORMAT_VERSION,
  SessionId,
  SessionLogOffset,
  type SessionEvent,
  type SessionHeader,
  type SessionOrigin,
} from '@deepseek-ai/dsh-session'
import {
  assertContiguous,
  assertStoredId,
  assertVersion,
  materializeAppendBatch,
  materializeCreateHeader,
  SessionAlreadyExistsError,
  SessionAlreadyOwnedError,
  SessionHandleClosedError,
  SessionOwnershipLostError,
  SessionPersistence,
  SessionPersistenceNotFoundError,
  SessionPersistenceRevision,
  SessionReadOnlyError,
  validateStoredEvents,
  type SessionAccess,
  type SessionHandle,
  type SessionHandleAppendOptions,
  type SessionHandleFlushOptions,
  type SessionHandleReadOptions,
  type SessionHandleReadResult,
  type SessionPersistenceCreateOptions,
  type SessionPersistenceListOptions,
  type SessionPersistenceOpenOptions,
  type SessionPersistenceSnapshot,
  type SessionPersistenceStatOptions,
} from '@deepseek-ai/dsh-session-persistence'
import type { ResultSetHeader, RowDataPacket } from 'mysql2/promise'
import type { EnterpriseMysql } from './mysql.ts'

interface SessionRow extends RowDataPacket {
  session_id: string
  session_format_version: number
  session_created_at_ms: number | string
  is_seeded: number
  inherited_event_count: number | string
  next_sequence: number | string
  cwd: string | null
  parent_session: string | null
  origin: string | null
  delegation_depth: number | null
  agent_preset: string | null
  persistence_incarnation: string | null
  persistence_revision: number | string
}

interface EventRow extends RowDataPacket {
  sequence: number | string
  event_json: string
}

/**
 * Durable MySQL-backed `SessionPersistence` provider (`ctx.sessionPersistence`).
 * Works both for sessions pre-reserved by `MysqlEnterpriseStore` and standalone persistence callers.
 */
export class MysqlSessionPersistence extends SessionPersistence {
  static inject = ['enterpriseMysql']

  private readonly writers = new Map<string, MysqlSessionHandle>()
  private readonly closingWriters = new Map<string, Promise<void>>()

  constructor(ctx: Context) {
    super(ctx)
    ctx.on('session/event', (session, event) => {
      const handle = this.writers.get(session.id)
      if (handle === undefined) return
      void handle.append([event]).catch((error: unknown) => {
        ctx.logger.error(`enterprise-mysql persistence append failed for ${session.id}: ${error instanceof Error ? error.message : String(error)}`)
      })
    })
    ctx.on('session/flush', session => this.writers.get(session.id)?.flush())
    ctx.on('session/disposed', (session) => {
      const handle = this.writers.get(session.id)
      if (handle === undefined) return
      void handle.close().catch((error: unknown) => {
        ctx.logger.error(`enterprise-mysql handle close failed for ${session.id}: ${error instanceof Error ? error.message : String(error)}`)
      })
    })
    ctx.effect(() => async () => {
      await Promise.allSettled([
        ...[...this.writers.values()].map(handle => handle.close()),
        ...this.closingWriters.values(),
      ])
    }, 'enterprise-mysql-session-persistence: close active handles')
  }

  private get db(): EnterpriseMysql {
    return this.ctx.enterpriseMysql
  }

  /**
   * Flush queued writes for a single session handle without touching or being disrupted by
   * concurrent closes on unrelated sibling sessions.
   */
  async flushSession(sessionId: string): Promise<void> {
    const handle = this.writers.get(sessionId)
    if (handle !== undefined) {
      await handle.flush()
      return
    }
    const closing = this.closingWriters.get(sessionId)
    if (closing !== undefined) {
      await closing
    }
  }

  /**
   * Await full closure of any active or closing local write handle for `sessionId` (including flushing queued writes
   * and clearing `ent_session.persistence_incarnation` in MySQL) so subsequent resume/attach never races.
   */
  async closeWriter(sessionId: string): Promise<void> {
    const handle = this.writers.get(sessionId)
    if (handle !== undefined) {
      await handle.close()
      return
    }
    const closing = this.closingWriters.get(sessionId)
    if (closing !== undefined) {
      await closing
    }
  }

  /** Whether this persistence service currently holds an open or closing local write handle for `sessionId`. */
  hasActiveWriter(sessionId: string): boolean {
    return this.writers.has(sessionId) || this.closingWriters.has(sessionId)
  }

  /**
   * Release a stale write-incarnation lock ONLY when no active turn owns the session (`active_turn_id IS NULL`).
   * Used during fenced pre-turn patrol takeover so an active turn's live writer is never cleared blindly.
   */
  async reclaimIdleWriter(sessionId: string): Promise<boolean> {
    if (this.hasActiveWriter(sessionId)) return false
    const result = await this.db.execute(
      'UPDATE ent_session SET persistence_incarnation = NULL, updated_at = ? WHERE session_id = ? AND active_turn_id IS NULL',
      [new Date(), sessionId],
    )
    return result.affectedRows === 1
  }

  /**
   * Release a stale write-incarnation lock left behind by a `kill -9`'d peer replica.
   * Callers MUST already hold the Redis distributed Turn Lease before invoking this method.
   */
  async reclaimStaleWriter(sessionId: string): Promise<void> {
    if (this.hasActiveWriter(sessionId)) return
    await this.db.execute(
      'UPDATE ent_session SET persistence_incarnation = NULL, updated_at = ? WHERE session_id = ?',
      [new Date(), sessionId],
    )
  }

  override async create(header: SessionHeader, options?: SessionPersistenceCreateOptions): Promise<SessionHandle> {
    options?.signal?.throwIfAborted()
    const materialized = materializeCreateHeader(header)
    assertVersion(materialized)
    const inheritedCount = options?.inheritedEventCount ?? SessionLogOffset(0)
    if (materialized.isSeeded && inheritedCount <= 0) {
      throw new Error(`seeded session "${materialized.id}" requires positive inheritedEventCount`)
    }
    if (!materialized.isSeeded && inheritedCount !== 0) {
      throw new Error(`unseeded session "${materialized.id}" must have inheritedEventCount 0`)
    }
    if (this.hasActiveWriter(materialized.id)) {
      throw new SessionAlreadyExistsError(materialized.id)
    }

    const incarnation = randomUUID()
    const seedEvents = options?.parentSource?.events ?? []
    const materializedSeed = seedEvents.length > 0 ? materializeAppendBatch(seedEvents) : []
    if (materializedSeed.length > 0) {
      assertContiguous(materialized.id, materializedSeed, 0)
    }

    await this.db.transaction(async (conn) => {
      const [existing] = await conn.query<SessionRow[]>(
        `SELECT session_id, persistence_incarnation, next_sequence, session_format_version
         FROM ent_session WHERE session_id = ? FOR UPDATE`,
        [materialized.id],
      )
      const now = new Date()
      const row = existing[0]
      if (row !== undefined) {
        if (row.persistence_incarnation !== null || Number(row.next_sequence) > 0) {
          throw new SessionAlreadyExistsError(materialized.id)
        }
        await conn.execute(
          `UPDATE ent_session
           SET session_format_version = ?,
               session_created_at_ms = ?,
               is_seeded = ?,
               inherited_event_count = ?,
               cwd = ?,
               parent_session = ?,
               origin = ?,
               delegation_depth = ?,
               agent_preset = ?,
               persistence_incarnation = ?,
               persistence_revision = persistence_revision + 1,
               updated_at = ?
           WHERE session_id = ?`,
          [
            materialized.version,
            materialized.createdAt,
            materialized.isSeeded ? 1 : 0,
            inheritedCount,
            materialized.cwd ?? null,
            materialized.parentSession ?? null,
            materialized.origin ?? null,
            materialized.delegationDepth ?? null,
            materialized.agentPreset ?? null,
            incarnation,
            now,
            materialized.id,
          ],
        )
      } else {
        await conn.execute(
          `INSERT INTO ent_session (
            session_id, tenant_id, workspace_id, owner_subject, principal_type,
            profile_id, profile_version, status, next_sequence, frozen_snapshot, snapshot_hash,
            session_format_version, session_created_at_ms, is_seeded, inherited_event_count,
            cwd, parent_session, origin, delegation_depth, agent_preset,
            persistence_incarnation, persistence_revision, created_at, updated_at
          ) VALUES (?, ?, ?, ?, ?, ?, ?, 'ACTIVE', 0, '{}', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)`,
          [
            materialized.id,
            'default',
            'default',
            'system',
            'service',
            'standalone',
            '0.0.0',
            '0'.repeat(64),
            materialized.version,
            materialized.createdAt,
            materialized.isSeeded ? 1 : 0,
            inheritedCount,
            materialized.cwd ?? null,
            materialized.parentSession ?? null,
            materialized.origin ?? null,
            materialized.delegationDepth ?? null,
            materialized.agentPreset ?? null,
            incarnation,
            now,
            now,
          ],
        )
      }

      if (materializedSeed.length > 0) {
        for (const event of materializedSeed) {
          await conn.execute(
            `INSERT INTO ent_session_event (session_id, sequence, turn_id, event_type, event_time, event_json, ignorable)
             VALUES (?, ?, ?, ?, ?, ?, ?)`,
            [
              materialized.id,
              event.seq,
              extractTurnId(event),
              event.type,
              new Date(event.time),
              JSON.stringify(event),
              event.ignorable === true ? 1 : null,
            ],
          )
        }
        await conn.execute(
          `UPDATE ent_session SET next_sequence = ?, persistence_revision = persistence_revision + 1, updated_at = ?
           WHERE session_id = ?`,
          [materializedSeed.length, now, materialized.id],
        )
      }
    })

    const handle = this.registerWriter(
      materialized,
      inheritedCount,
      incarnation,
      materializedSeed.length,
    )
    return handle
  }

  override async open(
    id: SessionId,
    access: SessionAccess,
    options?: SessionPersistenceOpenOptions,
  ): Promise<SessionHandle> {
    options?.signal?.throwIfAborted()
    if (access === 'write' && this.hasActiveWriter(id)) {
      throw new SessionAlreadyOwnedError(id)
    }

    if (access === 'read') {
      const rows = await this.db.query<SessionRow[]>(
        `SELECT session_id, session_format_version, session_created_at_ms, is_seeded, inherited_event_count,
                next_sequence, cwd, parent_session, origin, delegation_depth, agent_preset,
                persistence_incarnation, persistence_revision
         FROM ent_session WHERE session_id = ?`,
        [id],
      )
      const row = rows[0]
      if (row === undefined) throw new SessionPersistenceNotFoundError(id)
      const header = rowToHeader(row)
      assertStoredId(id, header)
      assertVersion(header)
      return new MysqlSessionHandle(
        this.db,
        header,
        SessionLogOffset(Number(row.inherited_event_count)),
        'read',
        undefined,
        Number(row.next_sequence),
        () => {},
      )
    }

    const incarnation = randomUUID()
    const opened = await this.db.transaction(async (conn) => {
      const [rows] = await conn.query<SessionRow[]>(
        `SELECT session_id, session_format_version, session_created_at_ms, is_seeded, inherited_event_count,
                next_sequence, cwd, parent_session, origin, delegation_depth, agent_preset,
                persistence_incarnation, persistence_revision
         FROM ent_session WHERE session_id = ? FOR UPDATE`,
        [id],
      )
      const row = rows[0]
      if (row === undefined) throw new SessionPersistenceNotFoundError(id)
      const header = rowToHeader(row)
      assertStoredId(id, header)
      assertVersion(header)
      if (row.persistence_incarnation !== null) {
        throw new SessionAlreadyOwnedError(id)
      }
      await conn.execute(
        'UPDATE ent_session SET persistence_incarnation = ?, updated_at = ? WHERE session_id = ?',
        [incarnation, new Date(), id],
      )
      return {
        header,
        inheritedCount: SessionLogOffset(Number(row.inherited_event_count)),
        nextSeq: Number(row.next_sequence),
      }
    })

    const handle = this.registerWriter(
      opened.header,
      opened.inheritedCount,
      incarnation,
      opened.nextSeq,
    )
    return handle
  }

  private registerWriter(
    header: SessionHeader,
    inheritedCount: SessionLogOffset,
    incarnation: string,
    nextSeq: number,
  ): MysqlSessionHandle {
    const id = header.id
    const handle = new MysqlSessionHandle(
      this.db,
      header,
      inheritedCount,
      'write',
      incarnation,
      nextSeq,
      (closePromise) => {
        if (this.writers.get(id) === handle) this.writers.delete(id)
        this.closingWriters.set(id, closePromise)
        void closePromise.finally(() => {
          if (this.closingWriters.get(id) === closePromise) this.closingWriters.delete(id)
        })
      },
    )
    this.writers.set(id, handle)
    return handle
  }

  override async flush(): Promise<void> {
    const handles = [...this.writers.values()]
    const settled = await Promise.allSettled(handles.map(handle => handle.flush()))
    const errors: unknown[] = settled
      .filter((item): item is PromiseRejectedResult => item.status === 'rejected')
      .map((item): unknown => item.reason)
    if (errors.length > 0) {
      throw new AggregateError(errors, 'Failed to flush one or more MySQL session handles')
    }
  }

  override async stat(
    id: SessionId,
    options?: SessionPersistenceStatOptions,
  ): Promise<SessionPersistenceSnapshot | undefined> {
    options?.signal?.throwIfAborted()
    const rows = await this.db.query<SessionRow[]>(
      `SELECT session_id, session_format_version, session_created_at_ms, is_seeded, inherited_event_count,
              next_sequence, cwd, parent_session, origin, delegation_depth, agent_preset,
              persistence_incarnation, persistence_revision
       FROM ent_session WHERE session_id = ?`,
      [id],
    )
    const row = rows[0]
    if (row === undefined) return undefined
    return rowToSnapshot(row)
  }

  override async list(options?: SessionPersistenceListOptions): Promise<readonly SessionPersistenceSnapshot[]> {
    options?.signal?.throwIfAborted()
    const rows = await this.db.query<SessionRow[]>(
      `SELECT session_id, session_format_version, session_created_at_ms, is_seeded, inherited_event_count,
              next_sequence, cwd, parent_session, origin, delegation_depth, agent_preset,
              persistence_incarnation, persistence_revision
       FROM ent_session`,
    )
    return rows.map(rowToSnapshot)
  }
}

class MysqlSessionHandle implements SessionHandle {
  readonly id: SessionId
  #closed = false
  #nextSeq: number
  #writeChain: Promise<void> = Promise.resolve()
  #closePromise: Promise<void> | undefined

  constructor(
    private readonly db: EnterpriseMysql,
    readonly header: SessionHeader,
    readonly inheritedEventCount: SessionLogOffset,
    readonly access: SessionAccess,
    private readonly incarnation: string | undefined,
    initialNextSeq: number,
    private readonly onClosing: (closePromise: Promise<void>) => void,
  ) {
    this.id = header.id
    this.#nextSeq = initialNextSeq
  }

  async read(
    offset: number = 0,
    length?: number,
    options?: SessionHandleReadOptions,
  ): Promise<SessionHandleReadResult> {
    this.assertOpen('read')
    options?.signal?.throwIfAborted()
    const start = Math.max(0, offset)
    const sql = length === undefined
      ? 'SELECT sequence, event_json FROM ent_session_event WHERE session_id = ? AND sequence >= ? ORDER BY sequence ASC'
      : 'SELECT sequence, event_json FROM ent_session_event WHERE session_id = ? AND sequence >= ? ORDER BY sequence ASC LIMIT ?'
    const params = length === undefined ? [this.id, start] : [this.id, start, Math.max(0, length)]
    const rows = await this.db.query<EventRow[]>(sql, params)
    const decoded = rows.map(row => JSON.parse(row.event_json) as SessionEvent)
    const validated = validateStoredEvents(this.header, decoded)
    return { eventState: 'shared-frozen', events: validated }
  }

  async append(events: readonly SessionEvent[], options?: SessionHandleAppendOptions): Promise<void> {
    this.assertOpen('append')
    if (this.access !== 'write') throw new SessionReadOnlyError(this.id, 'append')
    options?.signal?.throwIfAborted()
    if (events.length === 0) return
    const batch = materializeAppendBatch(events)

    const task = this.#writeChain.then(async () => {
      this.assertOpen('append')
      options?.signal?.throwIfAborted()
      assertContiguous(this.id, batch, this.#nextSeq)
      const expectedNext = this.#nextSeq
      const updatedNext = expectedNext + batch.length

      await this.db.transaction(async (conn) => {
        const [updateResult] = await conn.execute<ResultSetHeader>(
          `UPDATE ent_session
           SET next_sequence = ?, persistence_revision = persistence_revision + 1, updated_at = ?
           WHERE session_id = ? AND persistence_incarnation = ? AND next_sequence = ?`,
          [updatedNext, new Date(), this.id, this.incarnation ?? null, expectedNext],
        )
        if (updateResult.affectedRows !== 1) {
          throw new SessionOwnershipLostError(this.id)
        }
        for (const event of batch) {
          await conn.execute(
            `INSERT INTO ent_session_event (session_id, sequence, turn_id, event_type, event_time, event_json, ignorable)
             VALUES (?, ?, ?, ?, ?, ?, ?)`,
            [
              this.id,
              event.seq,
              extractTurnId(event),
              event.type,
              new Date(event.time),
              JSON.stringify(event),
              event.ignorable === true ? 1 : null,
            ],
          )
        }
      })
      this.#nextSeq = updatedNext
    })
    this.#writeChain = task.catch(() => undefined)
    await task
  }

  async flush(options?: SessionHandleFlushOptions): Promise<void> {
    this.assertOpen('flush')
    if (this.access !== 'write') throw new SessionReadOnlyError(this.id, 'flush')
    options?.signal?.throwIfAborted()
    await this.#writeChain
  }

  close(): Promise<void> {
    if (this.#closePromise === undefined) {
      this.#closePromise = this.closeOnce()
      if (this.access === 'write') {
        this.onClosing(this.#closePromise)
      }
    }
    return this.#closePromise
  }

  async [Symbol.asyncDispose](): Promise<void> {
    await this.close()
  }

  private async closeOnce(): Promise<void> {
    try {
      await this.#writeChain
    } finally {
      this.#closed = true
      if (this.access === 'write' && this.incarnation !== undefined) {
        try {
          await this.db.execute(
            `UPDATE ent_session SET persistence_incarnation = NULL, updated_at = ?
             WHERE session_id = ? AND persistence_incarnation = ?`,
            [new Date(), this.id, this.incarnation],
          )
        } catch {
          // Pool may already be closing during shutdown; ownership cleanup is best-effort here.
        }
      }
    }
  }

  private assertOpen(operation: string): void {
    if (this.#closed) throw new SessionHandleClosedError(this.id, operation)
  }
}

function rowToHeader(row: SessionRow): SessionHeader {
  const origin: SessionOrigin | undefined = row.origin === 'subagent' || row.origin === 'side' || row.origin === 'rewind'
    ? row.origin
    : undefined
  return {
    version: row.session_format_version as typeof SESSION_FORMAT_VERSION,
    id: SessionId(row.session_id),
    createdAt: Number(row.session_created_at_ms),
    isSeeded: row.is_seeded === 1,
    ...(row.cwd === null ? {} : { cwd: row.cwd }),
    ...(row.parent_session === null ? {} : { parentSession: SessionId(row.parent_session) }),
    ...(origin === undefined ? {} : { origin }),
    ...(row.delegation_depth === null ? {} : { delegationDepth: row.delegation_depth }),
    ...(row.agent_preset === null ? {} : { agentPreset: row.agent_preset }),
  }
}

function rowToSnapshot(row: SessionRow): SessionPersistenceSnapshot {
  return {
    header: rowToHeader(row),
    formatStatus: row.session_format_version === SESSION_FORMAT_VERSION ? 'current' : 'migration-required',
    revision: SessionPersistenceRevision(`${row.session_id}:${String(row.persistence_revision)}`),
    eventCount: Number(row.next_sequence),
  }
}

function extractTurnId(event: SessionEvent): string | null {
  const data = event.data as Record<string, unknown> | undefined
  if (data !== undefined && typeof data['turnId'] === 'string' && data['turnId'].length > 0) {
    return data['turnId']
  }
  return null
}
