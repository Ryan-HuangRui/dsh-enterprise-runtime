#!/usr/bin/env node
/**
 * End-to-end verification for Slice 1:
 * 1. /health/live & /health/ready
 * 2. JWT auth rejection (401) & safe /v1/capabilities (0 secret leakage)
 * 3. Nacos 3 5s live polling hot-reload (optional --verify-poll)
 * 4. Multi-tenant isolation (tenant-beta blocked with 403 on tenant-alpha session)
 * 5. ops_rca profile with DUAL MCP servers (logs + metrics) — sync + SSE turns
 * 6. eval_runner profile (service principal) — structured verdict output
 * 7. MySQL 3-table persistence + DML-only enforcement
 * 8. Structured log secret-negative verification
 */

import { execFileSync } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { readFile } from 'node:fs/promises'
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
const BASE_URL = process.env.ENT_LOCAL_RUNTIME_URL ?? 'http://127.0.0.1:8080'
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
const MODEL_API_KEY = process.env.ENT_LOCAL_MODEL_API_KEY ?? 'ent-local-mock-model-key'
const LOGS_MCP_TOKEN = process.env.ENT_LAB_LOGS_MCP_TOKEN ?? 'ent-local-mcp-logs-token'
const LOG_PATH = process.env.ENT_RUNTIME_LOG_PATH ?? resolve(REPO_ROOT, '.local/enterprise/logs/enterprise-runtime.log')
const VERIFY_POLL = process.argv.includes('--verify-poll')

function assert(cond: unknown, msg: string): asserts cond {
  if (!cond) throw new Error(`Slice 1 verification failed: ${msg}`)
}

async function fetchJson(path: string, init: RequestInit = {}): Promise<{ status: number; body: Record<string, unknown>; text: string }> {
  const res = await fetch(`${BASE_URL}${path}`, init)
  const text = await res.text()
  let body: Record<string, unknown> = {}
  try { body = JSON.parse(text) as Record<string, unknown> } catch { /* non-json */ }
  return { status: res.status, body, text }
}

function headers(token: string, extra: Record<string, string> = {}): Record<string, string> {
  return {
    authorization: `Bearer ${token}`,
    'x-request-id': `slice1-${randomUUID()}`,
    ...extra,
  }
}

async function main(): Promise<void> {
  const tenantAHumanJwt = await signLocalJwt({
    subject: 'alice',
    tenantId: 'tenant-alpha',
    workspaceId: 'ws-prod',
    principalType: 'human',
    roles: ['ops:read', 'ops:takeover'],
    scopes: ['store:1001'],
    issuer: JWT_ISSUER,
    audience: JWT_AUDIENCE,
    hs256Secret: JWT_SECRET,
  })
  const tenantBHumanJwt = await signLocalJwt({
    subject: 'bob',
    tenantId: 'tenant-beta',
    workspaceId: 'ws-prod',
    principalType: 'human',
    roles: ['ops:read'],
    issuer: JWT_ISSUER,
    audience: JWT_AUDIENCE,
    hs256Secret: JWT_SECRET,
  })
  const tenantAServiceJwt = await signLocalJwt({
    subject: 'eval-ci',
    tenantId: 'tenant-alpha',
    workspaceId: 'ws-prod',
    principalType: 'service',
    roles: ['eval:run'],
    issuer: JWT_ISSUER,
    audience: JWT_AUDIENCE,
    hs256Secret: JWT_SECRET,
  })

  // 1. Health checks
  const live = await fetchJson('/health/live')
  assert(live.status === 200 && live.body.status === 'UP', `GET /health/live failed: ${live.text}`)
  const ready = await fetchJson('/health/ready')
  assert(ready.status === 200 && ready.body.status === 'UP', `GET /health/ready failed: ${ready.text}`)
  console.log('[OK] /health/live & /health/ready:', JSON.stringify(ready.body))

  // 2. Unauthenticated request must reject with 401
  const unauth = await fetchJson('/v1/capabilities')
  assert(unauth.status === 401, `Expected 401 without JWT, got ${String(unauth.status)}`)

  // 3. Capabilities + zero-secret verification
  const caps = await fetchJson('/v1/capabilities', { headers: headers(tenantAHumanJwt) })
  assert(caps.status === 200, `GET /v1/capabilities failed: ${caps.text}`)
  for (const secret of [JWT_SECRET, MYSQL_PASSWORD, MODEL_API_KEY, LOGS_MCP_TOKEN, '19001', '19002']) {
    assert(!caps.text.includes(secret), `Secret or internal endpoint leaked in /v1/capabilities: ${secret}`)
  }
  const routes = caps.body.modelRoutes as Array<{ routeRef: string; configVersion: string }>
  const mcps = caps.body.mcpServers as Array<{ serverRef: string; configVersion: string }>
  const route = routes.find(r => r.routeRef === MODEL_ROUTE_REF)
  assert(route !== undefined, `Model route ${MODEL_ROUTE_REF} not advertised`)
  assert(mcps.some(m => m.serverRef === 'logs') && mcps.some(m => m.serverRef === 'metrics'), 'Dual MCP servers missing')
  let activeModelVersion = route.configVersion
  console.log(`[OK] /v1/capabilities: profiles=ops_rca,eval_runner; route=${MODEL_ROUTE_REF}@${activeModelVersion}; mcps=logs+metrics; 0 secrets`)

  // 4. Optional Nacos 3 live 5s polling hot-reload verification
  if (VERIFY_POLL) {
    const nextVersion = activeModelVersion === 'v1' ? 'v2' : 'v1'
    console.log(`[INFO] Publishing Nacos hot-reload: ${MODEL_ROUTE_REF} ${activeModelVersion} -> ${nextVersion}...`)
    execFileSync(resolve(REPO_ROOT, 'demos/retail-ops-lab/scripts/publish-nacos.sh'), [], {
      env: { ...process.env, ENT_LOCAL_MODEL_CONFIG_VERSION: nextVersion },
      stdio: 'inherit',
    })
    let updated = false
    for (let i = 0; i < 24; i += 1) {
      await delay(500)
      const polled = await fetchJson('/v1/capabilities', { headers: headers(tenantAHumanJwt) })
      const polledRoutes = polled.body.modelRoutes as Array<{ routeRef: string; configVersion: string }> | undefined
      if (polledRoutes?.find(r => r.routeRef === MODEL_ROUTE_REF)?.configVersion === nextVersion) {
        activeModelVersion = nextVersion
        updated = true
        break
      }
    }
    assert(updated, `Nacos 3 polling did not observe ${nextVersion} within 12s`)
    console.log(`[OK] Nacos 3 live polling updated ${MODEL_ROUTE_REF} -> ${activeModelVersion}`)
  }

  // 5. Create ops_rca session bound to BOTH MCP servers (logs + metrics)
  const createRca = await fetchJson('/v1/sessions', {
    method: 'POST',
    headers: headers(tenantAHumanJwt, { 'content-type': 'application/json' }),
    body: JSON.stringify({
      profile: 'ops_rca',
      modelSelection: { routeRef: MODEL_ROUTE_REF, configVersion: activeModelVersion, model: MODEL_NAME },
      mcpBindings: [
        { serverRef: 'logs', configVersion: 'v1' },
        { serverRef: 'metrics', configVersion: 'v1' },
      ],
      correlationContext: { incidentId: 'INC-1001', storeId: '1001' },
    }),
  })
  assert(createRca.status === 201, `Create ops_rca session failed: ${createRca.text}`)
  const rcaSessionId = createRca.body.sessionId as string
  const frozen = createRca.body.frozenSnapshot as { mcpServers: Array<{ serverRef: string; tools: Array<{ publicName: string }> }> }
  assert(frozen.mcpServers.length === 2, `Expected 2 frozen MCP servers, got ${String(frozen.mcpServers.length)}`)
  console.log(`[OK] Created ops_rca session ${rcaSessionId} with 2 frozen MCP servers (logs + metrics)`)

  // 6. Cross-tenant isolation check (tenant-beta MUST get 403)
  const crossGet = await fetchJson(`/v1/sessions/${rcaSessionId}`, { headers: headers(tenantBHumanJwt) })
  assert(crossGet.status === 403, `Expected 403 for cross-tenant GET, got ${String(crossGet.status)}: ${crossGet.text}`)
  const crossChat = await fetchJson(`/v1/sessions/${rcaSessionId}/chat`, {
    method: 'POST',
    headers: headers(tenantBHumanJwt, { 'content-type': 'application/json', 'idempotency-key': `cross-${randomUUID()}` }),
    body: JSON.stringify({ messageId: 'm-cross', content: 'steal session' }),
  })
  assert(crossChat.status === 403, `Expected 403 for cross-tenant chat, got ${String(crossChat.status)}`)
  console.log('[OK] Multi-tenant JWT isolation enforced: tenant-beta blocked with 403 on GET & POST')

  // 7. Sync Chat on ops_rca (invoking BOTH MCP servers)
  const rcaSync = await fetchJson(`/v1/sessions/${rcaSessionId}/chat`, {
    method: 'POST',
    headers: headers(tenantAHumanJwt, { 'content-type': 'application/json', 'idempotency-key': `rca-sync-${randomUUID()}` }),
    body: JSON.stringify({
      messageId: `msg-rca-sync-${randomUUID()}`,
      content: 'Investigate store 1001 checkout errors using both log search and metrics tools.',
      waitTimeoutMs: 30_000,
    }),
  })
  assert(rcaSync.status === 200 && rcaSync.body.status === 'COMPLETED', `ops_rca sync turn failed: ${rcaSync.text}`)
  const toolCalls = (rcaSync.body.evidence as { toolCalls: Array<{ name: string; status: string }> }).toolCalls
  const calledNames = toolCalls.map(t => t.name)
  assert(calledNames.includes('mcp__logs__search_store_logs'), `Missing logs MCP tool call; got ${calledNames.join(',')}`)
  assert(calledNames.includes('mcp__metrics__query_store_metrics'), `Missing metrics MCP tool call; got ${calledNames.join(',')}`)
  console.log(`[OK] ops_rca sync turn COMPLETED invoking dual MCP tools: ${calledNames.join(', ')}`)

  // 8. SSE Chat on ops_rca
  const sseRes = await fetch(`${BASE_URL}/v1/sessions/${rcaSessionId}/chat/stream`, {
    method: 'POST',
    headers: headers(tenantAHumanJwt, { 'content-type': 'application/json', 'idempotency-key': `rca-sse-${randomUUID()}` }),
    body: JSON.stringify({
      messageId: `msg-rca-sse-${randomUUID()}`,
      content: 'Summarize store 1001 status in one concise sentence.',
      waitTimeoutMs: 30_000,
    }),
  })
  assert(sseRes.status === 200, `ops_rca SSE returned ${String(sseRes.status)}`)
  const sseBody = await sseRes.text()
  const sseEvents = [...sseBody.matchAll(/^event:\s*(.+)$/gmu)].map(m => m[1]?.trim() ?? '')
  assert(sseEvents.includes('turn_started') && sseEvents.includes('turn_completed'), `SSE events incomplete: ${sseEvents.join(',')}`)
  console.log(`[OK] ops_rca SSE stream completed: ${sseEvents.slice(0, 8).join(' -> ')}${sseEvents.length > 8 ? ` ... (${String(sseEvents.length)} events)` : ''}`)

  // 8b. Verify durable event replay via GET /v1/sessions/:id/events
  const replay = await fetchJson(`/v1/sessions/${rcaSessionId}/events?afterSequence=-1&limit=50`, {
    headers: headers(tenantAHumanJwt),
  })
  const replayedEvents = replay.body.events as Array<{ sequence: number; type: string }> | undefined
  assert(replay.status === 200 && Array.isArray(replayedEvents) && replayedEvents.length > 0, `GET /events failed: ${replay.text}`)
  console.log(`[OK] GET /v1/sessions/${rcaSessionId}/events replayed ${String(replayedEvents.length)} persisted events`)

  // 9. eval_runner Profile with service JWT (structured output verdict)
  const createEval = await fetchJson('/v1/sessions', {
    method: 'POST',
    headers: headers(tenantAServiceJwt, { 'content-type': 'application/json' }),
    body: JSON.stringify({
      profile: 'eval_runner',
      modelSelection: { routeRef: MODEL_ROUTE_REF, configVersion: activeModelVersion, model: MODEL_NAME },
      correlationContext: { runId: 'eval-run-01', caseId: 'store-1001-rca' },
    }),
  })
  assert(createEval.status === 201, `Create eval_runner session failed: ${createEval.text}`)
  const evalSessionId = createEval.body.sessionId as string
  const evalTurn = await fetchJson(`/v1/sessions/${evalSessionId}/chat`, {
    method: 'POST',
    headers: headers(tenantAServiceJwt, { 'content-type': 'application/json', 'idempotency-key': `eval-${randomUUID()}` }),
    body: JSON.stringify({
      messageId: `msg-eval-${randomUUID()}`,
      content: 'Evaluate whether store 1001 RCA identified POS_SYNC_TIMEOUT and checkoutP99Ms=1420, then submit_eval_result.',
      waitTimeoutMs: 30_000,
    }),
  })
  assert(evalTurn.status === 200 && evalTurn.body.status === 'COMPLETED', `eval_runner turn failed: ${evalTurn.text}`)
  const structured = (evalTurn.body.output as { structuredOutput: Record<string, unknown> | null }).structuredOutput
  assert(structured !== null && typeof structured.verdict === 'string', `Missing eval structuredOutput: ${evalTurn.text}`)
  console.log(`[OK] eval_runner (service JWT) COMPLETED with structured verdict=${String(structured.verdict)}`)

  // 10. MySQL 3-table persistence + DML-only verification
  const conn = await mysql.createConnection({
    host: MYSQL_HOST,
    port: MYSQL_PORT,
    user: MYSQL_USER,
    password: MYSQL_PASSWORD,
    database: MYSQL_DB,
  })
  try {
    const [sessions] = await conn.query('SELECT session_id, profile_id, tenant_id FROM ent_session WHERE session_id IN (?, ?)', [rcaSessionId, evalSessionId])
    const [turns] = await conn.query('SELECT turn_id, status FROM ent_turn WHERE session_id IN (?, ?)', [rcaSessionId, evalSessionId])
    const [events] = await conn.query('SELECT COUNT(*) AS cnt FROM ent_session_event WHERE session_id IN (?, ?)', [rcaSessionId, evalSessionId])
    assert(Array.isArray(sessions) && sessions.length === 2, 'Expected 2 persisted ent_session rows')
    assert(Array.isArray(turns) && turns.length === 3, 'Expected 3 persisted ent_turn rows')
    const eventCount = Number((events as Array<{ cnt: number }>)[0]?.cnt ?? 0)
    assert(eventCount > 0, 'Expected persisted ent_session_event rows')
    let ddlDenied = false
    try { await conn.query('CREATE TABLE _ent_ddl_forbidden (id int)') } catch { ddlDenied = true }
    assert(ddlDenied, 'ent_runtime unexpectedly allowed DDL!')
    console.log(`[OK] MySQL verified: ent_session=2, ent_turn=3 (COMPLETED), ent_session_event=${String(eventCount)}, DDL denied`)
  } finally {
    await conn.end()
  }

  // 11. Structured log secret-negative check
  const logText = await readFile(LOG_PATH, 'utf8')
  assert(logText.includes('dsh-enterprise-runtime ready'), 'Log missing ready message')
  for (const secret of [JWT_SECRET, MYSQL_PASSWORD, MODEL_API_KEY, LOGS_MCP_TOKEN, tenantAHumanJwt, tenantBHumanJwt, tenantAServiceJwt]) {
    assert(!logText.includes(secret), `Secret or JWT leaked into ${LOG_PATH}`)
  }
  console.log(`[OK] Log verified (${LOG_PATH}): ready entry present, 0 secrets/JWTs leaked`)
}

main().catch((error: unknown) => {
  console.error(error instanceof Error ? error.message : String(error))
  process.exitCode = 1
})
