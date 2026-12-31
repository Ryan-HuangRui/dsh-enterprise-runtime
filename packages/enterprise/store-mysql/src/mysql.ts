/** MySQL 8 connection pool service with DML-only startup table verification (never executes DDL). */

import { Context, Service } from '@deepseek-ai/cordis'
import mysql, { type Pool, type PoolConnection, type ResultSetHeader, type RowDataPacket } from 'mysql2/promise'

/** Primitive SQL parameter accepted by mysql2 prepared statements. */
export type SqlParam = string | number | boolean | Date | Buffer | null

/** Connection settings for {@link EnterpriseMysql}. */
export interface EnterpriseMysqlConfig {
  /** MySQL connection URI using a DML-only runtime account. */
  readonly uri: string
  /** Maximum pooled connections. */
  readonly connectionLimit?: number
}

declare module '@deepseek-ai/cordis' {
  interface Context {
    enterpriseMysql: EnterpriseMysql
  }
}

/** Injectable MySQL 8 pool for externally provisioned enterprise runtime tables. */
export class EnterpriseMysql extends Service {
  readonly pool: Pool
  private readonly state = { closed: false }

  constructor(ctx: Context, config: EnterpriseMysqlConfig) {
    super(ctx, 'enterpriseMysql')
    this.pool = mysql.createPool({
      uri: config.uri,
      connectionLimit: config.connectionLimit ?? 10,
      waitForConnections: true,
      enableKeepAlive: true,
      timezone: 'Z',
    })
    ctx.effect(() => async () => { await this.close() }, 'enterprise-mysql: close pool')
  }

  protected async [Service.init](): Promise<void> {
    await this.verifySchema()
  }

  /**
   * Check required runtime tables with read-only zero-row selects; never runs DDL.
   * @returns resolves when `ent_session`, `ent_session_event`, `ent_turn`, and `ent_approval` are readable.
   */
  async verifySchema(): Promise<void> {
    await this.pool.query('SELECT session_id, tenant_id, workspace_id, taken_over_by, persistence_revision FROM ent_session LIMIT 0')
    await this.pool.query('SELECT session_id, sequence, event_type, event_json FROM ent_session_event LIMIT 0')
    await this.pool.query('SELECT turn_id, session_id, idempotency_key, status, pending_approval_id, owner_replica_id, recovery_attempts FROM ent_turn LIMIT 0')
    await this.pool.query('SELECT approval_id, tenant_id, workspace_id, session_id, turn_id, status FROM ent_approval LIMIT 0')
    await this.pool.query('SELECT memory_id, tenant_id, workspace_id, fingerprint, status FROM ent_ops_memory LIMIT 0')
    await this.pool.query('SELECT idempotency_id, tenant_id, session_id, turn_id, tool_name, args_hash, status FROM ent_tool_idempotency LIMIT 0')
    await this.pool.query('SELECT patrol_run_id, tenant_id, workspace_id, actor_subject, actor_principal_type, logical_task_key, idempotency_key, claim_epoch, status FROM ent_patrol_run LIMIT 0')
  }

  /** Report whether the pool can reach MySQL and read required schema anchors. */
  async readiness(): Promise<{ ready: boolean; reason?: string }> {
    try {
      await this.verifySchema()
      return { ready: true }
    } catch {
      return { ready: false, reason: 'MySQL schema check failed' }
    }
  }

  /** Execute a typed SELECT query against the pool. */
  async query<T extends RowDataPacket[]>(sql: string, params: readonly SqlParam[] = []): Promise<T> {
    const [rows] = await this.pool.query<T>(sql, [...params])
    return rows
  }

  /** Execute an INSERT/UPDATE/DELETE statement against the pool. */
  async execute(sql: string, params: readonly SqlParam[] = []): Promise<ResultSetHeader> {
    const [result] = await this.pool.execute<ResultSetHeader>(sql, [...params])
    return result
  }

  /** Run a callback inside one MySQL transaction with automatic commit/rollback. */
  async transaction<T>(fn: (conn: PoolConnection) => Promise<T>): Promise<T> {
    const conn = await this.pool.getConnection()
    try {
      await conn.beginTransaction()
      const result = await fn(conn)
      await conn.commit()
      return result
    } catch (error) {
      await conn.rollback().catch(() => undefined)
      throw error
    } finally {
      conn.release()
    }
  }

  /** Close the MySQL pool idempotently. */
  async close(): Promise<void> {
    if (this.state.closed) return
    this.state.closed = true
    await this.pool.end()
  }
}
