#!/usr/bin/env node
/**
 * End-to-end verification for Slice 3 (Docker Sandbox + Redis Spill + Ops Memory + Patrol + Attach Takeover):
 * 1. Healthy probe -> POST /v1/patrols/run returns SKIPPED_HEALTHY with 0 LLM tokens
 * 2. Anti-poisoning Ops Memory Write Gate (unprivileged role, missing session, cross-tenant evidence -> 400)
 * 3. Verified KNOWN_NOISE write -> same version/low count returns SUPPRESSED_KNOWN_NOISE (0 LLM tokens)
 * 4. App version upgrade (v2.1.0 -> v2.2.0) triggers automatic break-glass -> spawns ops_patrol Agent
 * 5. Oversized 200-order batch (~45KB + synthetic PII 13987654321) redacted BEFORE spill to RedisSpillStore
 *    (>80% inline compression), sliced via read_artifact, and reconciled deterministically inside real
 *    OrbStack Docker python:3.12-alpine3.20 (--network=none, --read-only, uid=65534, 0 leaked containers)
 * 6. service -> human attach takeover (403 for unauthorized role/tenant, 200 for alice ops:takeover +
 *    seamless interactive follow-up chat on exact same patrol session + durable audit events in MySQL)
 */

import { execFileSync } from 'node:child_process'
import { randomUUID } from 'node:crypto'
import { createRequire } from 'node:module'
import { resolve } from 'node:path'
import { signLocalJwt } from '@dsh-enterprise/core'

const REPO_ROOT = resolve(import.meta.dirname, '../../..')
const runtimeRequire = createRequire(resolve(REPO_ROOT, 'apps/enterprise-runtime/package.json'))
const mysql = runtimeRequire('mysql2/promise') as {
  createConnection(opts: { host: string; port: number; user: string; password: string; database: string }): Promise<{
    query(sql: string, params?: readonly unknown[]): Promise<[unknown, unknown]>
    end(): Promise<void>
  }>
}

const HTTP_PORT = Number(process.env.ENT_LOCAL_HTTP_PORT ?? '8090')
const BASE_URL = process.env.ENT_LOCAL_RUNTIME_URL ?? `http://127.0.0.1:${String(HTTP_PORT)}`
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
  if (!cond) throw new Error(`Slice 3 verification failed: ${msg}`)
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
    'x-request-id': `slice3-${randomUUID()}`,
    ...extra,
  }
}

async function main(): Promise<void> {
  const tenantId = `tenant-s3-${randomUUID().slice(0, 6)}`
  const otherTenantId = `tenant-s3-other-${randomUUID().slice(0, 6)}`

  const patrolServiceJwt = await signLocalJwt({
    subject: 'patrol-cron',
    tenantId,
    workspaceId: 'ws-prod',
    principalType: 'service',
    roles: ['patrol:run', 'ops:memory:write'],
    scopes: ['store:1001'],
    issuer: JWT_ISSUER,
    audience: JWT_AUDIENCE,
    hs256Secret: JWT_SECRET,
  })
  const aliceTakeoverJwt = await signLocalJwt({
    subject: 'alice',
    tenantId,
    workspaceId: 'ws-prod',
    principalType: 'human',
    roles: ['ops:read', 'ops:takeover'],
    scopes: ['store:1001'],
    issuer: JWT_ISSUER,
    audience: JWT_AUDIENCE,
    hs256Secret: JWT_SECRET,
  })
  const daveReadOnlyJwt = await signLocalJwt({
    subject: 'dave',
    tenantId,
    workspaceId: 'ws-prod',
    principalType: 'human',
    roles: ['ops:read'],
    scopes: ['store:1001'],
    issuer: JWT_ISSUER,
    audience: JWT_AUDIENCE,
    hs256Secret: JWT_SECRET,
  })
  const bobOtherTenantJwt = await signLocalJwt({
    subject: 'bob',
    tenantId: otherTenantId,
    workspaceId: 'ws-prod',
    principalType: 'human',
    roles: ['ops:takeover', 'ops:memory:write'],
    scopes: ['store:*'],
    issuer: JWT_ISSUER,
    audience: JWT_AUDIENCE,
    hs256Secret: JWT_SECRET,
  })

  // 0. Health & capabilities verification (sandbox + spillStore advertised cleanly)
  const ready = await fetchJson('/health/ready')
  const checks = ready.body.checks as Record<string, string>
  assert(ready.status === 200 && checks.mysql === 'UP' && checks.redis === 'UP' && checks.sandbox === 'UP', `Readiness check failed: ${ready.text}`)
  const caps = await fetchJson('/v1/capabilities', { headers: headers(aliceTakeoverJwt) })
  assert(caps.status === 200, `Capabilities failed: ${caps.text}`)
  const sbxCap = caps.body.sandbox as { enabled?: boolean; networkMode?: string; readOnlyRootfs?: boolean } | undefined
  const ctxCap = caps.body.context as { spillStoreEnabled?: boolean; maxInlineTokens?: number } | undefined
  assert(sbxCap?.enabled === true && sbxCap.networkMode === 'none' && sbxCap.readOnlyRootfs === true, `Sandbox cap invalid: ${caps.text}`)
  assert(ctxCap?.spillStoreEnabled === true, `SpillStore cap invalid: ${caps.text}`)
  const routes = caps.body.modelRoutes as Array<{ routeRef: string; configVersion: string }>
  const modelVersion = routes.find(r => r.routeRef === MODEL_ROUTE_REF)?.configVersion ?? 'v1'
  console.log(`[OK] Ready (MySQL+Redis+Docker Sandbox) & /v1/capabilities: networkMode=none, readOnlyRootfs=true, maxInlineTokens=${String(ctxCap.maxInlineTokens)}`)

  // 1. Healthy patrol probe -> 0 LLM tokens, 0 sessions
  const healthyPatrol = await fetchJson('/v1/patrols/run', {
    method: 'POST',
    headers: headers(patrolServiceJwt, { 'content-type': 'application/json' }),
    body: JSON.stringify({
      storeId: '1001',
      serviceName: 'pos-reconciler',
      appVersion: 'v2.1.0',
      probe: { healthy: true },
      modelSelection: { routeRef: MODEL_ROUTE_REF, configVersion: modelVersion, model: MODEL_NAME },
    }),
  })
  assert(
    healthyPatrol.status === 200
    && healthyPatrol.body.action === 'SKIPPED_HEALTHY'
    && healthyPatrol.body.llmTokensUsed === 0
    && healthyPatrol.body.sessionId === null,
    `Healthy patrol failed: ${healthyPatrol.text}`,
  )
  console.log('[OK] Healthy store patrol returned SKIPPED_HEALTHY (0 LLM tokens, 0 sessions)')

  // 2. Anti-poisoning Write Gate rejections (fabricated session & unauthorized role)
  const badRoleWrite = await fetchJson('/v1/ops-memory', {
    method: 'POST',
    headers: headers(daveReadOnlyJwt, { 'content-type': 'application/json' }),
    body: JSON.stringify({
      memoryType: 'KNOWN_NOISE',
      serviceName: 'pos-reconciler',
      errorCode: 'SETTLEMENT_LAG',
      appVersion: 'v2.1.0',
      summary: 'Unauthorized attempt',
      evidenceSessionId: 'ses_fake',
      evidenceEventSeq: 0,
    }),
  })
  assert(badRoleWrite.status === 400, `Expected 400 MEMORY_WRITE_DENIED for unprivileged role, got ${String(badRoleWrite.status)}`)

  const fabricatedEvidence = await fetchJson('/v1/ops-memory', {
    method: 'POST',
    headers: headers(patrolServiceJwt, { 'content-type': 'application/json' }),
    body: JSON.stringify({
      memoryType: 'KNOWN_NOISE',
      serviceName: 'pos-reconciler',
      errorCode: 'SETTLEMENT_LAG',
      appVersion: 'v2.1.0',
      summary: 'Ungrounded hallucination',
      evidenceSessionId: 'ses_does_not_exist',
      evidenceEventSeq: 0,
    }),
  })
  assert(fabricatedEvidence.status === 400, `Expected 400 MEMORY_WRITE_DENIED for fake evidence, got ${String(fabricatedEvidence.status)}`)

  // Seed one real anchor session+turn for evidence-grounded KNOWN_NOISE write
  const seedSes = await fetchJson('/v1/sessions', {
    method: 'POST',
    headers: headers(patrolServiceJwt, { 'content-type': 'application/json' }),
    body: JSON.stringify({
      profile: 'ops_patrol',
      modelSelection: { routeRef: MODEL_ROUTE_REF, configVersion: modelVersion, model: MODEL_NAME },
    }),
  })
  assert(seedSes.status === 201, `Seed session failed: ${seedSes.text}`)
  const seedSessionId = seedSes.body.sessionId as string

  // Cross-tenant memory write referencing seedSessionId must be rejected
  const crossTenantWrite = await fetchJson('/v1/ops-memory', {
    method: 'POST',
    headers: headers(bobOtherTenantJwt, { 'content-type': 'application/json' }),
    body: JSON.stringify({
      memoryType: 'KNOWN_NOISE',
      serviceName: 'pos-reconciler',
      errorCode: 'SETTLEMENT_LAG',
      appVersion: 'v2.1.0',
      summary: 'Cross-tenant hijack attempt',
      evidenceSessionId: seedSessionId,
      evidenceEventSeq: 0,
    }),
  })
  assert(crossTenantWrite.status === 400, `Expected 400 MEMORY_WRITE_DENIED for cross-tenant evidence, got ${String(crossTenantWrite.status)}`)

  // Valid grounded KNOWN_NOISE write on v2.1.0 succeeds
  const validWrite = await fetchJson('/v1/ops-memory', {
    method: 'POST',
    headers: headers(patrolServiceJwt, { 'content-type': 'application/json' }),
    body: JSON.stringify({
      memoryType: 'KNOWN_NOISE',
      serviceName: 'pos-reconciler',
      errorCode: 'SETTLEMENT_LAG',
      appVersion: 'v2.1.0',
      summary: 'Known benign 2-minute gateway settlement delay on v2.1.0',
      evidenceSessionId: seedSessionId,
      evidenceEventSeq: 0,
      ttlSeconds: 3600,
      burstThreshold: 10,
    }),
  })
  assert(validWrite.status === 201 && validWrite.body.status === 'ACTIVE', `Valid ops-memory write failed: ${validWrite.text}`)
  console.log('[OK] Ops Memory Write Gate blocked unprivileged/ungrounded/cross-tenant writes and persisted verified KNOWN_NOISE')

  // 3. Same appVersion (v2.1.0) & low count (3) -> SUPPRESSED_KNOWN_NOISE (0 LLM tokens!)
  const suppressedPatrol = await fetchJson('/v1/patrols/run', {
    method: 'POST',
    headers: headers(patrolServiceJwt, { 'content-type': 'application/json' }),
    body: JSON.stringify({
      storeId: '1001',
      serviceName: 'pos-reconciler',
      appVersion: 'v2.1.0',
      probe: { healthy: false, errorCode: 'SETTLEMENT_LAG', observedCount: 3 },
      modelSelection: { routeRef: MODEL_ROUTE_REF, configVersion: modelVersion, model: MODEL_NAME },
      mcpBindings: [{ serverRef: 'metrics', configVersion: 'v1' }],
    }),
  })
  assert(
    suppressedPatrol.status === 200
    && suppressedPatrol.body.action === 'SUPPRESSED_KNOWN_NOISE'
    && suppressedPatrol.body.llmTokensUsed === 0,
    `Expected SUPPRESSED_KNOWN_NOISE: ${suppressedPatrol.text}`,
  )
  console.log('[OK] Known benign noise suppressed deterministically (SUPPRESSED_KNOWN_NOISE, 0 LLM tokens)')

  // 4 & 5. App version upgrade (v2.1.0 -> v2.2.0) triggers BREAK-GLASS -> ops_patrol Agent ->
  //        200-order batch (~45KB) redacted & spilled to Redis -> read_artifact + real Docker --network=none reconciliation!
  const escalated = await fetchJson('/v1/patrols/run', {
    method: 'POST',
    headers: headers(patrolServiceJwt, { 'content-type': 'application/json' }),
    body: JSON.stringify({
      storeId: '1001',
      serviceName: 'pos-reconciler',
      appVersion: 'v2.2.0',
      probe: {
        healthy: false,
        errorCode: 'SETTLEMENT_LAG',
        observedCount: 4,
        prompt: 'Patrol reconciliation triggered for store 1001 on v2.2.0: fetch reconciliation batch, inspect spilled artifact, and compute exact discrepancies in Docker sandbox.',
      },
      modelSelection: { routeRef: MODEL_ROUTE_REF, configVersion: modelVersion, model: MODEL_NAME },
      mcpBindings: [{ serverRef: 'metrics', configVersion: 'v1' }],
    }),
  })
  assert(
    escalated.status === 200
    && escalated.body.action === 'ESCALATED_TO_AGENT'
    && escalated.body.breakGlassReason === 'app_version_changed',
    `Expected break-glass escalation: ${escalated.text}`,
  )
  const patrolSessionId = escalated.body.sessionId as string
  const patrolTurn = escalated.body.turn as {
    status: string
    output: { finalMessage: string }
    evidence: { toolCalls: Array<{ name: string; status: string; result: unknown }> }
  }
  assert(patrolTurn.status === 'COMPLETED', `Escalated patrol turn failed: ${escalated.text}`)

  const calledTools = patrolTurn.evidence.toolCalls.map(t => t.name)
  assert(calledTools.includes('mcp__metrics__fetch_reconciliation_batch'), `Missing batch fetch tool: ${calledTools.join(',')}`)
  assert(calledTools.includes('read_artifact'), `Missing read_artifact call: ${calledTools.join(',')}`)
  assert(calledTools.includes('run_sandbox_python'), `Missing run_sandbox_python call: ${calledTools.join(',')}`)

  const batchCall = patrolTurn.evidence.toolCalls.find(t => t.name === 'mcp__metrics__fetch_reconciliation_batch')!
  const inlineBatchBytes = Buffer.byteLength(JSON.stringify(batchCall.result), 'utf8')
  assert(JSON.stringify(batchCall.result).includes('artifact://'), 'Batch tool result did not spill to RedisSpillStore!')
  assert(inlineBatchBytes < 5_000, `Expected spilled inline result < 5KB, got ${String(inlineBatchBytes)}B`)
  assert(!escalated.text.includes('13987654321'), 'Raw PII phone leaked into escalated patrol response!')

  const sbxCall = patrolTurn.evidence.toolCalls.find(t => t.name === 'run_sandbox_python')!
  const sbxBlocks = sbxCall.result as Array<{ type: string; text: string }>
  const sbxEnvelope = JSON.parse(sbxBlocks[0]?.text ?? '{}') as {
    exitCode: number
    stdout: string
    durationMs: number
    mountedArtifacts: Array<{ bytes: number }>
  }
  assert(sbxEnvelope.exitCode === 0, `Sandbox exited non-zero: ${JSON.stringify(sbxEnvelope)}`)
  const rawSpilledBytes = sbxEnvelope.mountedArtifacts[0]?.bytes ?? 0
  assert(rawSpilledBytes > 50_000, `Expected >50KB raw artifact in Redis, got ${String(rawSpilledBytes)}B`)
  const reductionPct = Math.round((1 - inlineBatchBytes / rawSpilledBytes) * 100)
  const sbxOut = JSON.parse(sbxEnvelope.stdout) as {
    recordCount: number
    missing: string[]
    amountDiffs: Record<string, number>
    networkBlocked: boolean
    readonlyBlocked: boolean
    uid: number
    rawPiiAbsentInArtifact: boolean
    maskedPiiPresentInArtifact: boolean
  }
  assert(sbxOut.recordCount === 200, `Expected 200 orders, got ${String(sbxOut.recordCount)}`)
  assert(sbxOut.missing.join(',') === 'ORD-1001-0142,ORD-1001-0188', `Unexpected missing orders: ${sbxOut.missing.join(',')}`)
  assert(sbxOut.amountDiffs['ORD-1001-0077'] === 300, `Unexpected amountDiffs: ${JSON.stringify(sbxOut.amountDiffs)}`)
  assert(sbxOut.networkBlocked === true, 'Sandbox network isolation not proven')
  assert(sbxOut.readonlyBlocked === true, 'Sandbox read-only rootfs not proven')
  assert(sbxOut.uid === 65534, `Expected non-root uid=65534, got ${String(sbxOut.uid)}`)
  assert(sbxOut.rawPiiAbsentInArtifact === true && sbxOut.maskedPiiPresentInArtifact === true, 'PII was NOT scrubbed before spilling to Redis')

  const leakedContainers = execFileSync('docker', ['ps', '-a', '--filter', 'name=dsh-ent-sbx-', '--format', '{{.Names}}'], { encoding: 'utf8' }).trim()
  assert(leakedContainers.length === 0, `Leaked sandbox containers detected: ${leakedContainers}`)

  console.log(`[OK] Version break-glass escalated to ops_patrol (${patrolSessionId}); ${String(rawSpilledBytes)}B batch spilled to ${String(inlineBatchBytes)}B inline (${String(reductionPct)}% reduction, PII scrubbed pre-spill)`)
  console.log(`[OK] Real Docker sandbox (${String(sbxEnvelope.durationMs)}ms, --network=none, --read-only, uid=65534) computed exact missing=[ORD-1001-0142, ORD-1001-0188], diff={ORD-1001-0077:+300}; 0 leaked containers`)

  // 6. service -> human Attach Takeover (RBAC + Cross-Tenant + Seamless Interactive Follow-up)
  const unauthAttach = await fetchJson(`/v1/sessions/${patrolSessionId}/attach`, {
    method: 'POST',
    headers: headers(daveReadOnlyJwt, { 'content-type': 'application/json' }),
    body: JSON.stringify({ reason: 'No takeover role' }),
  })
  assert(unauthAttach.status === 403, `Expected 403 for non-takeover role, got ${String(unauthAttach.status)}`)

  const crossTenantAttach = await fetchJson(`/v1/sessions/${patrolSessionId}/attach`, {
    method: 'POST',
    headers: headers(bobOtherTenantJwt, { 'content-type': 'application/json' }),
    body: JSON.stringify({ reason: 'Cross tenant attach' }),
  })
  assert(crossTenantAttach.status === 403, `Expected 403 for cross-tenant attach, got ${String(crossTenantAttach.status)}`)

  const attached = await fetchJson(`/v1/sessions/${patrolSessionId}/attach`, {
    method: 'POST',
    headers: headers(aliceTakeoverJwt, { 'content-type': 'application/json' }),
    body: JSON.stringify({ reason: 'On-call SRE investigating store 1001 reconciliation mismatch' }),
  })
  assert(attached.status === 200 && attached.body.takenOverBy === 'alice', `Attach takeover failed: ${attached.text}`)

  const followup = await fetchJson(`/v1/sessions/${patrolSessionId}/chat`, {
    method: 'POST',
    headers: headers(aliceTakeoverJwt, { 'content-type': 'application/json', 'idempotency-key': `tk-${randomUUID()}` }),
    body: JSON.stringify({
      messageId: `msg-tk-${randomUUID()}`,
      content: 'Takeover follow-up: confirm which exact order IDs were missing settlement.',
    }),
  })
  assert(followup.status === 200 && followup.body.status === 'COMPLETED', `Takeover follow-up failed: ${followup.text}`)
  assert(followup.text.includes('ORD-1001-0142') && followup.text.includes('ORD-1001-0188'), `Follow-up lost patrol context: ${followup.text}`)
  console.log('[OK] service -> human attach takeover succeeded: unauthorized/cross-tenant blocked (403); alice took over patrol session and continued seamlessly')

  // 7. MySQL audit trail & zero raw PII in ent_session_event + ent_ops_memory status check
  const conn = await mysql.createConnection({
    host: MYSQL_HOST,
    port: MYSQL_PORT,
    user: MYSQL_USER,
    password: MYSQL_PASSWORD,
    database: MYSQL_DB,
  })
  try {
    const [evRows] = await conn.query('SELECT event_type, event_json FROM ent_session_event WHERE session_id = ?', [patrolSessionId])
    const events = evRows as Array<{ event_type: string; event_json: string }>
    const types = new Set(events.map(e => e.event_type))
    assert(types.has('plugin:enterprise/patrol_break_glass'), 'Missing plugin:enterprise/patrol_break_glass in ent_session_event')
    assert(types.has('plugin:enterprise/session_attached'), 'Missing plugin:enterprise/session_attached in ent_session_event')
    assert(types.has('plugin:enterprise/output_redacted'), 'Missing plugin:enterprise/output_redacted in ent_session_event')
    const allJson = events.map(e => e.event_json).join('\n')
    assert(!allJson.includes('13987654321'), 'Raw PII leaked into MySQL ent_session_event!')

    const [memRows] = await conn.query('SELECT status, break_glass_reason FROM ent_ops_memory WHERE tenant_id = ?', [tenantId])
    const mem = (memRows as Array<{ status: string; break_glass_reason: string | null }>)[0]
    assert(mem?.status === 'BROKEN_GLASS' && (mem.break_glass_reason ?? '').includes('v2.2.0'), `Expected BROKEN_GLASS memory row, got ${JSON.stringify(mem)}`)
    console.log('[OK] MySQL verified: patrol_break_glass + session_attached + output_redacted persisted, 0 raw PII, ent_ops_memory=BROKEN_GLASS')
  } finally {
    await conn.end()
  }
}

main().catch((error: unknown) => {
  console.error(error instanceof Error ? error.message : String(error))
  process.exitCode = 1
})
