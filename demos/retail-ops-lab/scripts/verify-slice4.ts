#!/usr/bin/env node
/**
 * End-to-end verification for Slice 4 (2-Replica HA Failover + Idempotency Ledger + Parallel Subagent Isolation):
 * 1. Launches two real `enterprise-runtime` replicas sharing MySQL + Redis + Nacos:
 *    - Replica A (`replica-a`, :8091)
 *    - Replica B (`replica-b`, :8092)
 * 2. Real `kill -9` (`SIGKILL`) crash failover:
 *    - Submits async turn executing `mcp__pos_ops__dispatch_ha_webhook` on Replica A
 *    - Waits for MCP invocation count === 1 and commits, then sends `SIGKILL` (`kill -9`) to Replica A
 *    - Replica B's `HaRecoveryRunner` claims the expired Redis lease, reclaims stale MySQL writer,
 *      resumes session via DSH `interruptedTurnClosers`, and completes turn
 *    - Even though the LLM deliberately retries `dispatch_ha_webhook` with a new `tool_call_id`,
 *      `ent_tool_idempotency` returns cached result -> strictly 1x downstream MCP execution (`dispatch_ha_webhook === 1`)
 *    - Verifies `plugin:enterprise/ha_turn_recovered` and `plugin:enterprise/tool_idempotency_hit` in MySQL
 * 3. Multi-store parallel subagent isolation (`investigate_stores_parallel`):
 *    - Caller scoped to `['store:1001', 'store:1002']` fans out across `['1001', '1002', '9999']`
 *    - Stores `1001` & `1002` complete in isolated MySQL child sessions (`origin='subagent'`, `delegation_depth=1`)
 *    - Unauthorized store `9999` returns `policy_denied` with 0 upstream MCP calls and zero impact on sibling stores
 */

import { spawn, type ChildProcess } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { createRequire } from 'node:module'
import { resolve } from 'node:path'
import { setTimeout as delay } from 'node:timers/promises'
import { signLocalJwt } from '@dsh-enterprise/core'

const REPO_ROOT = resolve(import.meta.dirname, '../../..')
const runtimeRequire = createRequire(resolve(REPO_ROOT, 'apps/enterprise-runtime/package.json'))
const mysql = runtimeRequire('mysql2/promise') as {
  createConnection(opts: { host: string; port: number; user: string; password: string; database: string }): Promise<{
    query(sql: string, params?: readonly unknown[]): Promise<[unknown, unknown]>
    end(): Promise<void>
  }>
}

const REPLICA_A_PORT = Number(process.env.ENT_HA_REPLICA_A_PORT ?? '8091')
const REPLICA_B_PORT = Number(process.env.ENT_HA_REPLICA_B_PORT ?? '8092')
const REPLICA_A_URL = `http://127.0.0.1:${String(REPLICA_A_PORT)}`
const REPLICA_B_URL = `http://127.0.0.1:${String(REPLICA_B_PORT)}`
const LOGS_STATS_URL = `http://127.0.0.1:${process.env.ENT_LAB_LOGS_MCP_PORT ?? '19001'}/debug/stats`
const POS_OPS_STATS_URL = `http://127.0.0.1:${process.env.ENT_LAB_POS_OPS_MCP_PORT ?? '19003'}/debug/stats`
const JWT_ISSUER = process.env.ENT_LOCAL_JWT_ISSUER ?? 'dsh-enterprise-local'
const JWT_AUDIENCE = process.env.ENT_LOCAL_JWT_AUDIENCE ?? 'dsh-enterprise-runtime'
const JWT_SECRET = process.env.ENT_LOCAL_JWT_SECRET ?? 'ent-local-hs256-jwt-secret-key-2026'
const MYSQL_USER = process.env.ENT_LOCAL_MYSQL_USER ?? 'ent_runtime'
const MYSQL_PASSWORD = process.env.ENT_LOCAL_MYSQL_PASSWORD ?? 'ent_local_runtime_pw'
const MYSQL_HOST = process.env.ENT_LOCAL_MYSQL_HOST ?? '127.0.0.1'
const MYSQL_PORT = Number(process.env.ENT_LOCAL_MYSQL_PORT ?? '3306')
const MYSQL_DB = process.env.ENT_LOCAL_MYSQL_DB ?? 'ent_runtime'
const MODEL_ROUTE_REF = process.env.ENT_LOCAL_MODEL_ROUTE_REF ?? 'deepseek-main'
const MODEL_NAME = process.env.ENT_LOCAL_MODEL_NAME ?? 'deepseek-flash'

function assert(cond: unknown, msg: string): asserts cond {
  if (!cond) throw new Error(`Slice 4 verification failed: ${msg}`)
}

async function fetchJson(
  url: string,
  init: RequestInit = {},
): Promise<{ status: number; body: Record<string, unknown>; text: string }> {
  const res = await fetch(url, init)
  const text = await res.text()
  let body: Record<string, unknown> = {}
  try { body = JSON.parse(text) as Record<string, unknown> } catch { /* non-json */ }
  return { status: res.status, body, text }
}

function authHeaders(token: string, extra: Record<string, string> = {}): Record<string, string> {
  return {
    authorization: `Bearer ${token}`,
    'x-request-id': `slice4-${randomUUID()}`,
    ...extra,
  }
}

function startReplica(replicaId: string, port: number): ChildProcess {
  const logPath = resolve(REPO_ROOT, `.local/enterprise/logs/${replicaId}.log`)
  return spawn(resolve(REPO_ROOT, 'demos/retail-ops-lab/scripts/start-runtime.sh'), [], {
    env: {
      ...process.env,
      ENT_REPLICA_ID: replicaId,
      ENT_RUNTIME_HTTP_PORT: String(port),
      ENT_RUNTIME_LOG_PATH: logPath,
    },
    stdio: ['ignore', 'pipe', 'pipe'],
  })
}

async function waitForReady(baseUrl: string): Promise<Record<string, unknown>> {
  for (let i = 0; i < 60; i += 1) {
    try {
      const res = await fetchJson(`${baseUrl}/health/ready`)
      if (res.status === 200 && res.body.status === 'UP') return res.body
    } catch { /* waiting for startup */ }
    await delay(250)
  }
  throw new Error(`Replica at ${baseUrl} did not become ready within 15s`)
}

async function stopGracefully(proc: ChildProcess): Promise<number> {
  if (proc.exitCode !== null || proc.signalCode !== null) return proc.exitCode ?? 0
  proc.kill('SIGTERM')
  return await new Promise<number>((resolveCode, reject) => {
    const timer = setTimeout(() => { reject(new Error('Replica did not exit cleanly within 15s')) }, 15_000)
    proc.once('exit', (code) => {
      clearTimeout(timer)
      resolveCode(code ?? 1)
    })
  })
}

async function main(): Promise<void> {
  const replicaA = startReplica('replica-a', REPLICA_A_PORT)
  const replicaB = startReplica('replica-b', REPLICA_B_PORT)
  try {
    const [readyA, readyB] = await Promise.all([
      waitForReady(REPLICA_A_URL),
      waitForReady(REPLICA_B_URL),
    ])
    assert(readyA.replicaId === 'replica-a', `Expected replica-a, got ${JSON.stringify(readyA)}`)
    assert(readyB.replicaId === 'replica-b', `Expected replica-b, got ${JSON.stringify(readyB)}`)

    const tenantId = `tenant-s4-${randomUUID().slice(0, 6)}`
    const aliceJwt = await signLocalJwt({
      subject: 'alice',
      tenantId,
      workspaceId: 'ws-prod',
      principalType: 'human',
      roles: ['ops:read'],
      scopes: ['store:1001', 'store:1002'],
      issuer: JWT_ISSUER,
      audience: JWT_AUDIENCE,
      hs256Secret: JWT_SECRET,
    })

    const capsA = await fetchJson(`${REPLICA_A_URL}/v1/capabilities`, { headers: authHeaders(aliceJwt) })
    assert(capsA.status === 200, `Capabilities failed: ${capsA.text}`)
    const haCap = capsA.body.ha as { enabled?: boolean; replicaId?: string; leaseTtlMs?: number } | undefined
    assert(haCap?.enabled === true && haCap.replicaId === 'replica-a', `HA capabilities missing: ${capsA.text}`)
    const routes = capsA.body.modelRoutes as Array<{ routeRef: string; configVersion: string }>
    const modelVersion = routes.find(r => r.routeRef === MODEL_ROUTE_REF)?.configVersion ?? 'v1'
    console.log(`[OK] 2 replicas ready: replica-a (:${String(REPLICA_A_PORT)}) & replica-b (:${String(REPLICA_B_PORT)}), HA leaseTtlMs=${String(haCap.leaseTtlMs)}`)

    // -------------------------------------------------------------------------
    // Scenario 1: Real `kill -9` (`SIGKILL`) crash failover + 0 duplicate side effects
    // -------------------------------------------------------------------------
    const posStatsBefore = await fetchJson(POS_OPS_STATS_URL)
    const webhooksBefore = Number(posStatsBefore.body.dispatch_ha_webhook ?? 0)

    const haSessionRes = await fetchJson(`${REPLICA_A_URL}/v1/sessions`, {
      method: 'POST',
      headers: authHeaders(aliceJwt, { 'content-type': 'application/json' }),
      body: JSON.stringify({
        profile: 'ops_rca',
        modelSelection: { routeRef: MODEL_ROUTE_REF, configVersion: modelVersion, model: MODEL_NAME },
        mcpBindings: [
          { serverRef: 'logs', configVersion: 'v1' },
          { serverRef: 'metrics', configVersion: 'v1' },
          { serverRef: 'pos_ops', configVersion: 'v1' },
        ],
        correlationContext: { storeId: '1001', scenario: 'ha-kill9' },
      }),
    })
    assert(haSessionRes.status === 201, `Create HA session failed: ${haSessionRes.text}`)
    const haSessionId = haSessionRes.body.sessionId as string

    const asyncTurnRes = await fetchJson(`${REPLICA_A_URL}/v1/sessions/${haSessionId}/chat`, {
      method: 'POST',
      headers: authHeaders(aliceJwt, {
        'content-type': 'application/json',
        'idempotency-key': `ha-kill9-${randomUUID()}`,
        prefer: 'respond-async',
      }),
      body: JSON.stringify({
        messageId: `msg-ha-${randomUUID()}`,
        content: 'HA_KILL9_TEST: dispatch failover webhook for store 1001 incident INC-HA-1001',
        waitTimeoutMs: 0,
      }),
    })
    assert(asyncTurnRes.status === 202, `Expected 202 Accepted for async HA turn: ${asyncTurnRes.text}`)
    const haTurnId = asyncTurnRes.body.turnId as string

    // Wait until Replica A invokes dispatch_ha_webhook once, then let ent_tool_idempotency commit before SIGKILL
    let webhookCount = webhooksBefore
    for (let i = 0; i < 100; i += 1) {
      const cur = await fetchJson(POS_OPS_STATS_URL)
      webhookCount = Number(cur.body.dispatch_ha_webhook ?? 0)
      if (webhookCount >= webhooksBefore + 1) break
      await delay(50)
    }
    assert(webhookCount === webhooksBefore + 1, `Expected dispatch_ha_webhook === ${String(webhooksBefore + 1)} before SIGKILL, got ${String(webhookCount)}`)
    await delay(250)

    const killStartedAt = Date.now()
    const exitedPromise = new Promise<NodeJS.Signals | null>((resolveExit) => {
      replicaA.once('exit', (_code, signal) => { resolveExit(signal) })
    })
    replicaA.kill('SIGKILL')
    const killSignal = await exitedPromise
    assert(killSignal === 'SIGKILL', `Expected SIGKILL on replica-a, got ${String(killSignal)}`)
    console.log(`[OK] Sent real SIGKILL (kill -9) to replica-a mid-turn (${haTurnId}) right after dispatch_ha_webhook executed once`)

    // Poll Replica B until HaRecoveryRunner detects expired lease, takes over, and settles turn
    let recoveredTurn: Record<string, unknown> | undefined
    for (let i = 0; i < 80; i += 1) {
      const poll = await fetchJson(`${REPLICA_B_URL}/v1/turns/${haTurnId}`, { headers: authHeaders(aliceJwt) })
      if (poll.status === 200 && poll.body.status === 'COMPLETED') {
        recoveredTurn = poll.body
        break
      }
      await delay(250)
    }
    const failoverMs = Date.now() - killStartedAt
    assert(recoveredTurn !== undefined, 'Turn was not recovered to COMPLETED by replica-b within 20s')
    assert(recoveredTurn.ownerReplicaId === 'replica-b', `Expected ownerReplicaId=replica-b, got ${JSON.stringify(recoveredTurn)}`)
    assert(Number(recoveredTurn.recoveryAttempts ?? 0) >= 1, `Expected recoveryAttempts >= 1, got ${JSON.stringify(recoveredTurn)}`)
    assert(recoveredTurn.lastRecoveredAt !== null, 'Expected non-null lastRecoveredAt after failover')

    const posStatsAfter = await fetchJson(POS_OPS_STATS_URL)
    const webhooksAfter = Number(posStatsAfter.body.dispatch_ha_webhook ?? 0)
    assert(
      webhooksAfter === webhooksBefore + 1,
      `Duplicate side effect detected! Expected dispatch_ha_webhook=${String(webhooksBefore + 1)}, got ${String(webhooksAfter)}`,
    )
    console.log(`[OK] replica-b recovered orphaned turn ${haTurnId} in ${String(failoverMs)}ms (attempts=${String(recoveredTurn.recoveryAttempts)}); dispatch_ha_webhook executed STRICTLY 1x (0 duplicates)`)

    // -------------------------------------------------------------------------
    // Scenario 2: Multi-Store Parallel Subagent Isolation (`investigate_stores_parallel`)
    // -------------------------------------------------------------------------
    const logsStatsBefore = await fetchJson(LOGS_STATS_URL)
    const store9999Before = Number(((logsStatsBefore.body.byStore ?? {}) as Record<string, number>)['9999'] ?? 0)

    const parentRes = await fetchJson(`${REPLICA_B_URL}/v1/sessions`, {
      method: 'POST',
      headers: authHeaders(aliceJwt, { 'content-type': 'application/json' }),
      body: JSON.stringify({
        profile: 'ops_rca',
        modelSelection: { routeRef: MODEL_ROUTE_REF, configVersion: modelVersion, model: MODEL_NAME },
        mcpBindings: [
          { serverRef: 'logs', configVersion: 'v1' },
          { serverRef: 'metrics', configVersion: 'v1' },
        ],
        correlationContext: { scenario: 'multi-store-subagent' },
      }),
    })
    assert(parentRes.status === 201, `Create parent session failed: ${parentRes.text}`)
    const parentSessionId = parentRes.body.sessionId as string

    const fanoutRes = await fetchJson(`${REPLICA_B_URL}/v1/sessions/${parentSessionId}/chat`, {
      method: 'POST',
      headers: authHeaders(aliceJwt, {
        'content-type': 'application/json',
        'idempotency-key': `fanout-${randomUUID()}`,
      }),
      body: JSON.stringify({
        messageId: `msg-fanout-${randomUUID()}`,
        content: 'MULTI_STORE_FANOUT: investigate stores 1001, 1002, and 9999 in parallel',
      }),
    })
    assert(fanoutRes.status === 200 && fanoutRes.body.status === 'COMPLETED', `Fan-out turn failed: ${fanoutRes.text}`)

    const fanoutEvidence = fanoutRes.body.evidence as { toolCalls: Array<{ name: string; result: unknown }> }
    const fanoutCall = fanoutEvidence.toolCalls.find(t => t.name === 'investigate_stores_parallel')
    assert(fanoutCall !== undefined, `Expected investigate_stores_parallel tool call, got ${JSON.stringify(fanoutEvidence)}`)
    const fanoutBlocks = fanoutCall.result as Array<{ type: string; text: string }>
    const fanoutPayload = JSON.parse(fanoutBlocks[0]?.text ?? '{}') as {
      succeeded: number
      denied: number
      failed: number
      results: Array<{ storeId: string; childSessionId: string | null; status: string; summary: string | null; error: string | null }>
    }
    assert(
      fanoutPayload.succeeded === 2 && fanoutPayload.denied === 1 && fanoutPayload.failed === 0,
      `Unexpected fan-out summary: ${JSON.stringify(fanoutPayload)}`,
    )
    const r1001 = fanoutPayload.results.find(r => r.storeId === '1001')
    const r1002 = fanoutPayload.results.find(r => r.storeId === '1002')
    const r9999 = fanoutPayload.results.find(r => r.storeId === '9999')
    assert(r1001?.status === 'completed' && r1001.childSessionId !== null && (r1001.summary ?? '').includes('POS_SYNC_TIMEOUT'), `Store 1001 subagent mismatch: ${JSON.stringify(r1001)}`)
    assert(r1002?.status === 'completed' && r1002.childSessionId !== null && (r1002.summary ?? '').includes('1002'), `Store 1002 subagent mismatch: ${JSON.stringify(r1002)}`)
    assert(r9999?.status === 'policy_denied' && r9999.childSessionId === null && (r9999.error ?? '').includes('store_scope_violation'), `Store 9999 was not denied: ${JSON.stringify(r9999)}`)

    const logsStatsAfter = await fetchJson(LOGS_STATS_URL)
    const store9999After = Number(((logsStatsAfter.body.byStore ?? {}) as Record<string, number>)['9999'] ?? 0)
    assert(store9999After === store9999Before, 'Unauthorized store 9999 leaked an upstream MCP call!')
    console.log(`[OK] Multi-store parallel subagents isolated: 1001 (${r1001.childSessionId}) & 1002 (${r1002.childSessionId}) succeeded; unauthorized 9999 denied with 0 MCP calls`)

    // -------------------------------------------------------------------------
    // Scenario 3: MySQL durable audit & lineage verification
    // -------------------------------------------------------------------------
    const conn = await mysql.createConnection({
      host: MYSQL_HOST,
      port: MYSQL_PORT,
      user: MYSQL_USER,
      password: MYSQL_PASSWORD,
      database: MYSQL_DB,
    })
    try {
      const [haEvents] = await conn.query('SELECT event_type FROM ent_session_event WHERE session_id = ?', [haSessionId])
      const haEventTypes = new Set((haEvents as Array<{ event_type: string }>).map(e => e.event_type))
      assert(haEventTypes.has('plugin:enterprise/ha_turn_recovered'), 'Missing plugin:enterprise/ha_turn_recovered in ent_session_event')
      assert(haEventTypes.has('plugin:enterprise/tool_idempotency_hit'), 'Missing plugin:enterprise/tool_idempotency_hit in ent_session_event')

      const [idemRows] = await conn.query(
        'SELECT status, tool_name, owner_replica_id FROM ent_tool_idempotency WHERE turn_id = ?',
        [haTurnId],
      )
      const idemList = idemRows as Array<{ status: string; tool_name: string; owner_replica_id: string }>
      assert(
        idemList.length === 1
        && idemList[0]?.status === 'SUCCEEDED'
        && idemList[0].tool_name === 'mcp__pos_ops__dispatch_ha_webhook'
        && idemList[0].owner_replica_id === 'replica-a',
        `Unexpected ent_tool_idempotency rows: ${JSON.stringify(idemList)}`,
      )

      const [childRows] = await conn.query(
        'SELECT session_id, parent_session, origin, delegation_depth, active_turn_id FROM ent_session WHERE parent_session = ?',
        [parentSessionId],
      )
      const children = childRows as Array<{
        session_id: string
        parent_session: string
        origin: string
        delegation_depth: number
        active_turn_id: string | null
      }>
      assert(children.length === 2, `Expected exactly 2 child subagent sessions, got ${String(children.length)}`)
      for (const child of children) {
        assert(child.origin === 'subagent' && child.delegation_depth === 1 && child.active_turn_id === null, `Invalid child lineage row: ${JSON.stringify(child)}`)
      }

      const [parentEvents] = await conn.query('SELECT event_type FROM ent_session_event WHERE session_id = ?', [parentSessionId])
      const parentTypes = new Set((parentEvents as Array<{ event_type: string }>).map(e => e.event_type))
      assert(parentTypes.has('plugin:enterprise/policy_denied'), 'Missing plugin:enterprise/policy_denied for store 9999 on parent session')

      console.log('[OK] MySQL verified: ha_turn_recovered + tool_idempotency_hit + ent_tool_idempotency(SUCCEEDED) + 2 child subagent sessions (origin=subagent, depth=1)')
    } finally {
      await conn.end()
    }

    const exitB = await stopGracefully(replicaB)
    assert(exitB === 0, `replica-b exited non-zero on SIGTERM: ${String(exitB)}`)
    console.log('[OK] replica-b shut down cleanly on SIGTERM (exit=0)')
  } finally {
    if (replicaA.exitCode === null && replicaA.signalCode === null) replicaA.kill('SIGKILL')
    if (replicaB.exitCode === null && replicaB.signalCode === null) replicaB.kill('SIGTERM')
  }
}

main().catch((error: unknown) => {
  console.error(error instanceof Error ? error.message : String(error))
  process.exitCode = 1
})
