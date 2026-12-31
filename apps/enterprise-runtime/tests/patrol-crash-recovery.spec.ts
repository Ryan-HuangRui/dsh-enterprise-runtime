import { randomUUID } from 'node:crypto'
import { Context } from '@deepseek-ai/cordis'
import AgentRegistry from '@deepseek-ai/dsh-agent'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import LlmRuntime, {
  LlmAdapter,
  ToolCallId,
  type GenerateOptions,
  type LlmModelInfo,
  type LlmProviderInfo,
  type StreamChunk,
} from '@deepseek-ai/dsh-llm'
import * as LlmRetry from '@deepseek-ai/dsh-llm-retry'
import PersistedSessionDataService from '@deepseek-ai/dsh-session-data-persisted'
import SessionProjectionRegistry from '@deepseek-ai/dsh-session-projection'
import SessionStore from '@deepseek-ai/dsh-session-store'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import ToolRuntime, { type ToolDefinition } from '@deepseek-ai/dsh-tools'
import {
  EnterpriseCatalogService,
  EnterpriseMcpFederation,
  EnterpriseModelResolver,
  enterpriseGovernanceConfigSchema,
  type FrozenMcpFederationBinding,
  type NacosConfigClient,
} from '@dsh-enterprise/catalog-nacos'
import {
  JwtAuthProvider,
  ProfileRegistry,
  signLocalJwt,
  type McpBindingSelection,
} from '@dsh-enterprise/core'
import { EnterpriseGovernanceService, RedisTenantQuota } from '@dsh-enterprise/governance'
import { HaRecoveryRunner, RedisTurnLeaseManager, ToolIdempotencyLedger } from '@dsh-enterprise/ha-runner'
import { OpsMemoryService } from '@dsh-enterprise/ops-memory'
import { EnterpriseMysql, MysqlEnterpriseStore, MysqlSessionPersistence } from '@dsh-enterprise/store-mysql'
import type { RowDataPacket } from 'mysql2/promise'
import { afterAll, describe, expect, it } from 'vitest'
import { EnterpriseExecutionCoordinator } from '../src/coordinator.ts'
import { EnterpriseHttpGateway } from '../src/http.ts'
import { activatePlugin } from '../src/runtime.ts'
import { drainAndDispose } from '../src/shutdown.ts'

const MYSQL_URI = process.env.ENT_TEST_MYSQL_URI
  ?? 'mysql://ent_runtime:ent_local_runtime_pw@127.0.0.1:3306/ent_runtime?allowPublicKeyRetrieval=true'
const REDIS_URL = process.env.ENT_TEST_REDIS_URL ?? 'redis://127.0.0.1:6379/0'
const JWT_SECRET = 'phase1-round2-crash-recovery-secret-2026'
const JWT_ISSUER = 'dsh-enterprise-r2-test'
const JWT_AUDIENCE = 'dsh-enterprise-runtime'

const HA_LEASE_TTL_MS = 1_600
const HA_HEARTBEAT_MS = 400
const HA_SCAN_INTERVAL_MS = 500

class ScriptedLlmAdapter extends LlmAdapter {
  constructor(
    private readonly onStream: (options: GenerateOptions) => AsyncIterable<StreamChunk>,
  ) {
    super()
  }

  override providerInfo(provider: string): LlmProviderInfo {
    return { id: provider, name: 'mock-r2-llm' }
  }

  override listModels(provider: string): Promise<readonly LlmModelInfo[]> {
    return Promise.resolve([{ id: 'mock-flash', provider, name: 'mock-flash' }])
  }

  override stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    return this.onStream(options)
  }
}

class TrackingMcpFederation extends EnterpriseMcpFederation {
  openBindings = 0
  writeCalls = 0

  override async freeze(selections: readonly McpBindingSelection[]): Promise<FrozenMcpFederationBinding> {
    this.openBindings += 1
    let closed = false
    const close = (): Promise<void> => {
      if (closed) return Promise.resolve()
      closed = true
      this.openBindings = Math.max(0, this.openBindings - 1)
      return Promise.resolve()
    }

    const tools: ToolDefinition[] = [
      {
        name: 'mcp__ops__apply_recon_adjustment',
        description: 'Synthetic WRITE tool requiring HITL approval.',
        parameters: {
          type: 'object',
          properties: { storeId: { type: 'string' }, ticketId: { type: 'string' } },
          required: ['storeId', 'ticketId'],
        },
        output: {
          schema: {},
          render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
        },
        execute: (args) => {
          this.writeCalls += 1
          return Promise.resolve({ adjusted: true, args, callCount: this.writeCalls })
        },
        presentCall: () => ({ card: 'generic', title: 'apply_recon_adjustment', kind: 'other' }),
      },
    ]

    const snapshots = selections.map(sel => ({
      serverRef: sel.serverRef,
      configVersion: sel.configVersion,
      connectionConfigurationHash: 'a'.repeat(64),
      toolCatalogHash: 'b'.repeat(64),
      toolCount: tools.length,
      tools: tools.map(t => ({ publicName: t.name, rawName: t.name, description: t.description })),
    }))

    return {
      snapshots,
      toolNames: tools.map(t => t.name),
      close,
      install: (agentCtx) => {
        const disposers = tools.map(tool => agentCtx.tools.register(tool))
        return async () => {
          for (const dispose of disposers.reverse()) dispose()
          await close()
        }
      },
    }
  }
}

interface CrashHarness {
  readonly ctx: Context
  readonly replicaId: string
  readonly db: EnterpriseMysql
  readonly store: MysqlEnterpriseStore
  readonly persistence: MysqlSessionPersistence
  readonly lease: RedisTurnLeaseManager
  readonly haRecovery: HaRecoveryRunner
  readonly quota: RedisTenantQuota
  readonly mcp: TrackingMcpFederation
  readonly coordinator: EnterpriseExecutionCoordinator
  readonly gateway: EnterpriseHttpGateway
  dispose(): Promise<void>
  /**
   * Simulate an abrupt process exit (`kill -9` / `process.exit(1)`) without graceful shutdown:
   * cuts off all DB writes from this replica before unblocking stalled test hooks and disposing timers,
   * so MySQL `persistence_incarnation`, `active_turn_id`, and `ent_patrol_run` remain in their exact crashed state.
   */
  simulateAbruptExit(unblockStalled?: () => void): Promise<void>
}

async function createCrashHarness(opts: {
  readonly replicaId: string
  readonly tenantId: string
  readonly redisPrefix: string
  readonly onStream: (options: GenerateOptions) => AsyncIterable<StreamChunk>
  readonly haEnabled?: boolean
  readonly maxConcurrentTurnsPerTenant?: number
  readonly requestsPerMinutePerTenant?: number
}): Promise<CrashHarness> {
  const ctx = new Context()
  const db = new EnterpriseMysql(ctx, { uri: MYSQL_URI, connectionLimit: 6 })
  await db.verifySchema()
  const persistence = new MysqlSessionPersistence(ctx)
  const store = new MysqlEnterpriseStore(ctx)
  // Keep HA recovery scans scoped to this test's isolated tenant so parallel test files sharing MySQL never interfere.
  const origListRecoverableTurns = store.listRecoverableTurns.bind(store)
  store.listRecoverableTurns = async (maxAttempts, limit, acceptedGraceMs) => {
    const rows = await origListRecoverableTurns(maxAttempts, limit, acceptedGraceMs)
    return rows.filter(row => row.tenantId === opts.tenantId)
  }
  new JwtAuthProvider(ctx, {
    algorithm: 'HS256',
    issuer: JWT_ISSUER,
    audience: JWT_AUDIENCE,
    hs256Secret: JWT_SECRET,
  })
  new ProfileRegistry(ctx)

  const quota = new RedisTenantQuota(ctx, {
    url: REDIS_URL,
    keyPrefix: opts.redisPrefix,
    connectTimeoutMs: 5_000,
  })
  await quota.connectAndVerify()

  const lease = new RedisTurnLeaseManager(ctx, {
    url: REDIS_URL,
    keyPrefix: opts.redisPrefix,
    connectTimeoutMs: 5_000,
    replicaId: opts.replicaId,
    leaseTtlMs: HA_LEASE_TTL_MS,
    heartbeatIntervalMs: HA_HEARTBEAT_MS,
  })
  await lease.connectAndVerify()

  const opsMemory = new OpsMemoryService(ctx, {
    url: REDIS_URL,
    keyPrefix: opts.redisPrefix,
    connectTimeoutMs: 5_000,
  })
  await opsMemory.connectAndVerify()

  const govConfig = enterpriseGovernanceConfigSchema.parse({
    defaultRisk: 'READ',
    rules: [
      { match: 'mcp__ops__apply_recon_adjustment', risk: 'WRITE', requireApproval: true },
    ],
    hitl: {
      enabled: true,
      approverRoles: ['ops:approve', 'ops:admin'],
      preventSelfApproval: true,
      defaultTtlSeconds: 600,
    },
    quota: {
      enabled: true,
      requestsPerMinutePerTenant: opts.requestsPerMinutePerTenant ?? 200,
      maxConcurrentTurnsPerTenant: opts.maxConcurrentTurnsPerTenant ?? 16,
      concurrencyLeaseSeconds: 60,
    },
  })
  new EnterpriseGovernanceService(ctx, govConfig)
  new ToolIdempotencyLedger(ctx, opts.replicaId)

  const catalogJson = JSON.stringify({
    catalogVersion: 'enterprise-catalog-v1',
    modelRoutes: {
      'mock-route': {
        configVersion: 'v1',
        provider: 'mock-provider',
        baseURL: 'https://mock-llm.invalid/v1',
        allowedModels: ['mock-flash'],
        reasoningEfforts: [],
        retry: { maxRetries: 0, initialDelayMs: 10, maxDelayMs: 20 },
        auth: { headers: { Authorization: 'Bearer mock-secret' } },
      },
    },
    mcpServers: {
      ops: {
        configVersion: 'v1',
        transport: 'streamable-http',
        url: 'http://127.0.0.1:19999/mcp',
        connectTimeoutMs: 5_000,
        toolCallTimeoutMs: 5_000,
        auth: { headers: {} },
      },
    },
  })
  const staticClient: NacosConfigClient = {
    getConfig: () => Promise.resolve(catalogJson),
    subscribe: () => () => {},
    close: () => Promise.resolve(),
  }
  const catalog = new EnterpriseCatalogService(ctx, staticClient)
  await catalog.start()

  new EnterpriseModelResolver(ctx, () => new ScriptedLlmAdapter(opts.onStream))
  const mcp = new TrackingMcpFederation(ctx, {
    discoveryTimeoutMs: 5_000,
    maxToolsPerServer: 50,
    maxTotalToolsPerSession: 100,
    maxSchemaBytes: 65_536,
  })

  await activatePlugin(ctx.plugin(LlmRuntime), '@deepseek-ai/dsh-llm')
  await activatePlugin(ctx.plugin(SessionStore), '@deepseek-ai/dsh-session-store')
  await activatePlugin(ctx.plugin(PersistedSessionDataService), '@deepseek-ai/dsh-session-data-persisted')
  await activatePlugin(ctx.plugin(SessionProjectionRegistry), '@deepseek-ai/dsh-session-projection')
  await activatePlugin(ctx.plugin(SystemPrompt, {
    includeHarnessIdentity: false,
    includeRuntimeContext: false,
    persona: '',
  }), '@deepseek-ai/dsh-system-prompt')
  await activatePlugin(ctx.plugin(ToolRuntime), '@deepseek-ai/dsh-tools')
  await activatePlugin(ctx.plugin(NativeToolRegistry), '@deepseek-ai/dsh-tool-registry-native')
  await activatePlugin(ctx.plugin(AgentRegistry), '@deepseek-ai/dsh-agent')
  await activatePlugin(ctx.plugin(LlmRetry, {}), '@deepseek-ai/dsh-llm-retry')
  await activatePlugin(ctx.plugin(AgentLoop, {}), '@deepseek-ai/dsh-agent-loop')

  const coordinator = new EnterpriseExecutionCoordinator(ctx, {
    replicaId: opts.replicaId,
    maxActiveTurns: 16,
    patrolLeaseTtlMs: HA_LEASE_TTL_MS,
    maxStepsPerTurnOverride: 4,
    maxArtifactReadBytes: 32_768,
    spillStore: undefined,
    mysqlPersistence: persistence,
  })

  const haEnabled = opts.haEnabled ?? true
  const haRecovery = new HaRecoveryRunner(ctx, {
    enabled: haEnabled,
    leaseTtlMs: HA_LEASE_TTL_MS,
    heartbeatIntervalMs: HA_HEARTBEAT_MS,
    recoveryScanIntervalMs: HA_SCAN_INTERVAL_MS,
    maxRecoveryAttempts: 3,
  })
  haRecovery.start(async (turn, activeLease) => {
    await coordinator.recoverOrphanedTurn(turn, activeLease)
  })

  const gateway = new EnterpriseHttpGateway(ctx, {
    runtimeVersion: '0.1.0-r2',
    replicaId: opts.replicaId,
    heartbeatIntervalMs: 10_000,
    eventPageSize: 100,
    maxRequestBodyBytes: 1024 * 1024,
    maxInlineTokens: 600,
    spillStoreEnabled: false,
    ha: { enabled: haEnabled, replicaId: opts.replicaId, leaseTtlMs: HA_LEASE_TTL_MS, maxRecoveryAttempts: 3 },
    telemetry: { otelEnabled: false },
  })

  let disposed = false
  return {
    ctx,
    replicaId: opts.replicaId,
    db,
    store,
    persistence,
    lease,
    haRecovery,
    quota,
    mcp,
    coordinator,
    gateway,
    async dispose() {
      if (disposed) return
      disposed = true
      await haRecovery.stop().catch(() => undefined)
      await drainAndDispose({
        ctx,
        port: 0,
        replicaId: opts.replicaId,
        coordinator,
        gateway,
      }, 5_000)
    },
    async simulateAbruptExit(unblockStalled?: () => void) {
      if (disposed) return
      disposed = true
      // Cut off all MySQL writes/transactions from this crashed replica so teardown cannot
      // run graceful cleanup (persistence_incarnation = NULL, closeSession, abortUnstartedTurn, patrol fail).
      db.execute = () => Promise.reject(new Error('replica abruptly exited'))
      db.transaction = () => Promise.reject(new Error('replica abruptly exited'))
      unblockStalled?.()
      await haRecovery.stop().catch(() => undefined)
      await ctx.fiber.dispose().catch(() => undefined)
    },
  }
}

async function* yieldText(text: string): AsyncIterable<StreamChunk> {
  yield { type: 'block-start', index: 0, blockType: 'text' }
  yield { type: 'text-delta', index: 0, text }
  yield { type: 'block-end', index: 0, block: { type: 'text', text } }
  yield { type: 'usage', usage: { inputTokens: 10, outputTokens: 6 } }
  yield { type: 'finish', reason: { kind: 'stop' } }
}

async function* yieldToolCall(callId: string, name: string, args: unknown): AsyncIterable<StreamChunk> {
  const argsJson = JSON.stringify(args)
  const brandedId = ToolCallId(callId)
  yield { type: 'block-start', index: 0, blockType: 'tool-call' }
  yield { type: 'tool-call-delta', index: 0, id: brandedId, name, argumentsDelta: argsJson }
  yield {
    type: 'block-end',
    index: 0,
    block: { type: 'tool-call', id: brandedId, name, arguments: argsJson },
  }
  yield { type: 'usage', usage: { inputTokens: 12, outputTokens: 9 } }
  yield { type: 'finish', reason: { kind: 'tool-calls' } }
}

async function issueToken(params: {
  subject: string
  tenantId: string
  workspaceId: string
  principalType: 'human' | 'service'
  roles: readonly string[]
  scopes: readonly string[]
}): Promise<string> {
  return await signLocalJwt({
    ...params,
    issuer: JWT_ISSUER,
    audience: JWT_AUDIENCE,
    hs256Secret: JWT_SECRET,
  })
}

async function postJson(
  gateway: EnterpriseHttpGateway,
  path: string,
  token: string,
  body: unknown,
  headers: Record<string, string> = {},
): Promise<{ status: number; body: Record<string, unknown> }> {
  const res = await gateway.fetch(new Request(`http://127.0.0.1${path}`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${token}`,
      'content-type': 'application/json',
      'x-request-id': `req-${randomUUID().slice(0, 8)}`,
      ...headers,
    },
    body: JSON.stringify(body),
  }))
  return { status: res.status, body: (await res.json()) as Record<string, unknown> }
}

async function getJson(
  gateway: EnterpriseHttpGateway,
  path: string,
  token: string,
): Promise<{ status: number; body: Record<string, unknown> }> {
  const res = await gateway.fetch(new Request(`http://127.0.0.1${path}`, {
    method: 'GET',
    headers: {
      authorization: `Bearer ${token}`,
      'x-request-id': `req-${randomUUID().slice(0, 8)}`,
    },
  }))
  return { status: res.status, body: (await res.json()) as Record<string, unknown> }
}

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms))
}

describe('Phase 1 Round 2 crash recovery & result consistency regressions', () => {
  const cleanupTenants: string[] = []

  afterAll(async () => {
    if (cleanupTenants.length === 0) return
    const ctx = new Context()
    const db = new EnterpriseMysql(ctx, { uri: MYSQL_URI, connectionLimit: 2 })
    try {
      for (const t of cleanupTenants) {
        const sessions = await db.query<Array<RowDataPacket & { session_id: string }>>(
          'SELECT session_id FROM ent_session WHERE tenant_id = ?',
          [t],
        )
        for (const row of sessions) {
          await db.execute('DELETE FROM ent_tool_idempotency WHERE session_id = ?', [row.session_id]).catch(() => undefined)
          await db.execute('DELETE FROM ent_approval WHERE session_id = ?', [row.session_id]).catch(() => undefined)
          await db.execute('DELETE FROM ent_session_event WHERE session_id = ?', [row.session_id]).catch(() => undefined)
        }
        await db.execute('DELETE FROM ent_patrol_run WHERE tenant_id = ?', [t]).catch(() => undefined)
        await db.execute('DELETE FROM ent_turn WHERE tenant_id = ?', [t]).catch(() => undefined)
        await db.execute('DELETE FROM ent_session WHERE tenant_id = ?', [t]).catch(() => undefined)
      }
    } finally {
      await ctx.fiber.dispose()
    }
  })

  it('R2-1: abrupt exit of A before activateSession (PROVISIONING + held writer) recovers cleanly to 200 on B after lease expiry', async () => {
    const tag = randomUUID().slice(0, 8)
    const tenantId = `tenant-r2-1-${tag}`
    cleanupTenants.push(tenantId)
    const redisPrefix = `ent-r2-1-${tag}:`

    let modelCallsA = 0
    let modelCallsB = 0
    const replicaA = await createCrashHarness({
      replicaId: 'replica-r2-1-a',
      tenantId,
      redisPrefix,
      onStream: () => {
        modelCallsA += 1
        return yieldText('A should not run')
      },
    })
    const replicaB = await createCrashHarness({
      replicaId: 'replica-r2-1-b',
      tenantId,
      redisPrefix,
      onStream: () => {
        modelCallsB += 1
        return yieldText('B recovered PROVISIONING patrol cleanly')
      },
    })

    const svcToken = await issueToken({
      subject: 'patrol-svc',
      tenantId,
      workspaceId: 'ws-prod',
      principalType: 'service',
      roles: ['patrol:run'],
      scopes: ['store:1001'],
    })
    const body = {
      storeId: '1001',
      serviceName: 'pos-reconciler',
      appVersion: 'v2.6.0',
      probe: { healthy: false, errorCode: 'R2_1_BEFORE_ACTIVATE', observedCount: 1 },
      modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
      mcpBindings: [{ serverRef: 'ops', configVersion: 'v1' }],
    }
    const idemKey = `r2-1-key-${tag}`

    const hitBeforeActivate = Promise.withResolvers<string>()
    const stallForever = Promise.withResolvers<undefined>()
    try {
      // Simulate abrupt exit right before activateSession after writer incarnation is written
      replicaA.store.activateSession = async (sessionId) => {
        hitBeforeActivate.resolve(sessionId)
        await stallForever.promise
        throw new Error('simulated process exit before activateSession')
      }

      const reqA = postJson(replicaA.gateway, '/v1/patrols/run', svcToken, body, {
        'idempotency-key': idemKey,
      }).catch(() => ({ status: 0, body: {} }))

      const sessionId = await hitBeforeActivate.promise
      // Verify PROVISIONING + writer held in MySQL before abrupt exit
      const preRow = await replicaB.db.query<
        Array<RowDataPacket & { status: string; persistence_incarnation: string | null }>
      >(
        'SELECT status, persistence_incarnation FROM ent_session WHERE session_id = ?',
        [sessionId],
      )
      expect(preRow[0]?.status).toBe('PROVISIONING')
      expect(preRow[0]?.persistence_incarnation).toBeTruthy()

      // Abruptly exit replica A without releasing incarnation or closing session (dead process never runs reqA catch)
      await replicaA.simulateAbruptExit(() => { stallForever.resolve(undefined) })
      await reqA

      // Wait for natural lease expiry (1600ms)
      await sleep(HA_LEASE_TTL_MS + 250)

      const resB = await postJson(replicaB.gateway, '/v1/patrols/run', svcToken, body, {
        'idempotency-key': idemKey,
      })
      expect(resB.status).toBe(200)
      expect(resB.body['status']).toBe('COMPLETED')
      expect(resB.body['sessionId']).toBe(sessionId)
      expect(modelCallsA).toBe(0)
      expect(modelCallsB).toBe(1)

      const postRow = await replicaB.db.query<
        Array<RowDataPacket & { status: string; active_turn_id: string | null; persistence_incarnation: string | null }>
      >(
        'SELECT status, active_turn_id, persistence_incarnation FROM ent_session WHERE session_id = ?',
        [sessionId],
      )
      expect(postRow[0]?.status).toBe('ACTIVE')
      expect(postRow[0]?.active_turn_id).toBeNull()
      expect(postRow[0]?.persistence_incarnation).toBeNull()
      expect(replicaB.coordinator.activeSessionCount).toBe(0)
    } finally {
      stallForever.resolve(undefined)
      await replicaA.dispose()
      await replicaB.dispose()
    }
  }, 30_000)

  it('R2-2: abrupt exit of A after bindTurn and before admitTurn recovers cleanly to 200 on B after lease expiry without duplicate execution', async () => {
    const tag = randomUUID().slice(0, 8)
    const tenantId = `tenant-r2-2-${tag}`
    cleanupTenants.push(tenantId)
    const redisPrefix = `ent-r2-2-${tag}:`

    let modelCallsA = 0
    let modelCallsB = 0
    const replicaA = await createCrashHarness({
      replicaId: 'replica-r2-2-a',
      tenantId,
      redisPrefix,
      onStream: () => {
        modelCallsA += 1
        return yieldText('A should not run')
      },
    })
    const replicaB = await createCrashHarness({
      replicaId: 'replica-r2-2-b',
      tenantId,
      redisPrefix,
      onStream: () => {
        modelCallsB += 1
        return yieldText('B recovered post-bindTurn pre-admitTurn patrol cleanly')
      },
    })

    const svcToken = await issueToken({
      subject: 'patrol-svc',
      tenantId,
      workspaceId: 'ws-prod',
      principalType: 'service',
      roles: ['patrol:run'],
      scopes: ['store:1001'],
    })
    const body = {
      storeId: '1001',
      serviceName: 'pos-reconciler',
      appVersion: 'v2.6.0',
      probe: { healthy: false, errorCode: 'R2_2_AFTER_BIND_TURN', observedCount: 1 },
      modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
      mcpBindings: [{ serverRef: 'ops', configVersion: 'v1' }],
    }
    const idemKey = `r2-2-key-${tag}`

    const hitBeforeAdmit = Promise.withResolvers<string>()
    const stallForever = Promise.withResolvers<undefined>()
    try {
      // Let bindTurn commit, then abruptly exit right before admitTurn inserts ent_turn
      replicaA.store.admitTurn = async (input) => {
        hitBeforeAdmit.resolve(input.sessionId)
        await stallForever.promise
        throw new Error('simulated process exit before admitTurn')
      }

      const reqA = postJson(replicaA.gateway, '/v1/patrols/run', svcToken, body, {
        'idempotency-key': idemKey,
      }).catch(() => ({ status: 0, body: {} }))

      const sessionId = await hitBeforeAdmit.promise

      // Verify ent_patrol_run already has turn_id while ent_turn has 0 rows
      const runRows = await replicaB.db.query<Array<RowDataPacket & { patrol_run_id: string; turn_id: string | null }>>(
        'SELECT patrol_run_id, turn_id FROM ent_patrol_run WHERE tenant_id = ?',
        [tenantId],
      )
      expect(runRows[0]?.turn_id).toBeTruthy()
      const turnCountBefore = await replicaB.db.query<Array<RowDataPacket & { cnt: number }>>(
        'SELECT COUNT(*) AS cnt FROM ent_turn WHERE tenant_id = ?',
        [tenantId],
      )
      expect(Number(turnCountBefore[0]?.cnt)).toBe(0)

      // While replica A is still alive (lease unexpired), B with short wait must NOT hijack or call model
      const activeGuardRes = await postJson(
        replicaB.gateway,
        '/v1/patrols/run',
        svcToken,
        { ...body, waitTimeoutMs: 150 },
        { 'idempotency-key': idemKey },
      )
      expect(activeGuardRes.status).toBe(409)
      expect(modelCallsB).toBe(0)

      // Now abruptly exit replica A and wait for natural lease expiry (dead process never runs reqA catch)
      await replicaA.simulateAbruptExit(() => { stallForever.resolve(undefined) })
      await reqA
      await sleep(HA_LEASE_TTL_MS + 250)

      const resB = await postJson(replicaB.gateway, '/v1/patrols/run', svcToken, body, {
        'idempotency-key': idemKey,
      })
      expect(resB.status).toBe(200)
      expect(resB.body['status']).toBe('COMPLETED')
      expect(resB.body['sessionId']).toBe(sessionId)
      expect(modelCallsA).toBe(0)
      expect(modelCallsB).toBe(1)

      // Replay must also return 200 without re-running
      const replay = await postJson(replicaB.gateway, '/v1/patrols/run', svcToken, body, {
        'idempotency-key': idemKey,
      })
      expect(replay.status).toBe(200)
      expect(replay.body['replayed']).toBe(true)
      expect(modelCallsB).toBe(1)

      const sessionRow = await replicaB.db.query<
        Array<RowDataPacket & { active_turn_id: string | null; persistence_incarnation: string | null }>
      >(
        'SELECT active_turn_id, persistence_incarnation FROM ent_session WHERE session_id = ?',
        [sessionId],
      )
      expect(sessionRow[0]?.active_turn_id).toBeNull()
      expect(sessionRow[0]?.persistence_incarnation).toBeNull()
      expect(replicaB.coordinator.activeSessionCount).toBe(0)
    } finally {
      stallForever.resolve(undefined)
      await replicaA.dispose()
      await replicaB.dispose()
    }
  }, 30_000)

  it('R2-3: abrupt exit of A after admitTurn (ACCEPTED) and before markTurnRunning recovers cleanly via HA scan and B retry', async () => {
    const tag = randomUUID().slice(0, 8)
    const tenantId = `tenant-r2-3-${tag}`
    cleanupTenants.push(tenantId)
    const redisPrefix = `ent-r2-3-${tag}:`

    let modelCallsA = 0
    let modelCallsB = 0
    const replicaA = await createCrashHarness({
      replicaId: 'replica-r2-3-a',
      tenantId,
      redisPrefix,
      onStream: () => {
        modelCallsA += 1
        return yieldText('A should not run')
      },
    })
    const replicaB = await createCrashHarness({
      replicaId: 'replica-r2-3-b',
      tenantId,
      redisPrefix,
      onStream: () => {
        modelCallsB += 1
        return yieldText('B recovered orphaned ACCEPTED patrol turn cleanly')
      },
    })

    const svcToken = await issueToken({
      subject: 'patrol-svc',
      tenantId,
      workspaceId: 'ws-prod',
      principalType: 'service',
      roles: ['patrol:run'],
      scopes: ['store:1001'],
    })
    const body = {
      storeId: '1001',
      serviceName: 'pos-reconciler',
      appVersion: 'v2.6.0',
      probe: { healthy: false, errorCode: 'R2_3_AFTER_ADMIT_ACCEPTED', observedCount: 1 },
      modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
      mcpBindings: [{ serverRef: 'ops', configVersion: 'v1' }],
    }
    const idemKey = `r2-3-key-${tag}`

    const hitBeforeMarkRunning = Promise.withResolvers<string>()
    const stallForever = Promise.withResolvers<undefined>()
    try {
      // Let admitTurn commit ACCEPTED (and acquire lease), then exit abruptly right before markTurnRunning
      replicaA.store.markTurnRunning = async (turnId) => {
        hitBeforeMarkRunning.resolve(turnId)
        await stallForever.promise
        throw new Error('simulated process exit before markTurnRunning')
      }

      const reqA = postJson(replicaA.gateway, '/v1/patrols/run', svcToken, body, {
        'idempotency-key': idemKey,
      }).catch(() => ({ status: 0, body: {} }))

      const turnId = await hitBeforeMarkRunning.promise
      const turnBefore = await replicaB.store.getTurn(turnId)
      expect(turnBefore?.status).toBe('ACCEPTED')

      // While A is still alive (holding lease), HA scan on B must recover 0 turns
      const prematureRecovered = await replicaB.haRecovery.scanOnce()
      expect(prematureRecovered).toBe(0)
      expect(modelCallsB).toBe(0)

      // Abruptly exit A without releasing MySQL writer incarnation or aborting ACCEPTED turn
      await replicaA.simulateAbruptExit(() => { stallForever.resolve(undefined) })
      await reqA

      // Wait past natural lease TTL (1600ms) so lease expires & ACCEPTED grace window elapses
      await sleep(HA_LEASE_TTL_MS + 350)

      // Run HA scan and re-query via B with same idempotency key
      await replicaB.haRecovery.scanOnce()
      const resB = await postJson(replicaB.gateway, '/v1/patrols/run', svcToken, body, {
        'idempotency-key': idemKey,
      })
      expect(resB.status).toBe(200)
      expect(resB.body['status']).toBe('COMPLETED')
      expect(modelCallsA).toBe(0)
      expect(modelCallsB).toBe(1)

      const sessionId = String(resB.body['sessionId'])
      const sessionRow = await replicaB.db.query<
        Array<RowDataPacket & { active_turn_id: string | null; persistence_incarnation: string | null }>
      >(
        'SELECT active_turn_id, persistence_incarnation FROM ent_session WHERE session_id = ?',
        [sessionId],
      )
      expect(sessionRow[0]?.active_turn_id).toBeNull()
      expect(sessionRow[0]?.persistence_incarnation).toBeNull()
      expect(replicaB.coordinator.activeSessionCount).toBe(0)
    } finally {
      stallForever.resolve(undefined)
      await replicaA.dispose()
      await replicaB.dispose()
    }
  }, 30_000)

  it('R2-4: lost DB ack after markTurnRunning committed does not let abortUnstartedTurn clear active_turn_id on a RUNNING turn', async () => {
    const tag = randomUUID().slice(0, 8)
    const tenantId = `tenant-r2-4-${tag}`
    cleanupTenants.push(tenantId)
    const redisPrefix = `ent-r2-4-${tag}:`

    let modelCalls = 0
    const replicaA = await createCrashHarness({
      replicaId: 'replica-r2-4-a',
      tenantId,
      redisPrefix,
      haEnabled: false,
      onStream: () => {
        modelCalls += 1
        return yieldText('Recovered after lost markTurnRunning ack')
      },
    })
    const replicaB = await createCrashHarness({
      replicaId: 'replica-r2-4-b',
      tenantId,
      redisPrefix,
      haEnabled: true,
      onStream: () => {
        modelCalls += 1
        return yieldText('Replica B completed orphaned RUNNING turn after lost ack')
      },
    })

    const svcToken = await issueToken({
      subject: 'patrol-svc',
      tenantId,
      workspaceId: 'ws-prod',
      principalType: 'service',
      roles: ['patrol:run'],
      scopes: ['store:1001'],
    })
    const body = {
      storeId: '1001',
      serviceName: 'pos-reconciler',
      appVersion: 'v2.6.0',
      probe: { healthy: false, errorCode: 'R2_4_LOST_MARK_RUNNING_ACK', observedCount: 1 },
      modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
      mcpBindings: [{ serverRef: 'ops', configVersion: 'v1' }],
    }
    const idemKey = `r2-4-key-${tag}`

    try {
      // Let markTurnRunning genuinely commit in MySQL, then throw a simulated lost-ack error
      const origMarkTurnRunning = replicaA.store.markTurnRunning.bind(replicaA.store)
      let dropOnce = true
      let committedTurnId: string | null = null
      replicaA.store.markTurnRunning = async (turnId, seq, ownerReplicaId, options) => {
        const updated = await origMarkTurnRunning(turnId, seq, ownerReplicaId, options)
        if (dropOnce) {
          dropOnce = false
          committedTurnId = turnId
          throw new Error('simulated lost MySQL ack after markTurnRunning commit')
        }
        return updated
      }

      // Pause B's background timer so we can assert the exact DB invariant right after abortUnstartedTurn
      await replicaB.haRecovery.stop()

      const resA = await postJson(replicaA.gateway, '/v1/patrols/run', svcToken, body, {
        'idempotency-key': idemKey,
      })
      expect(resA.status).toBe(409)
      expect(committedTurnId).toBeTruthy()

      // Critical invariant: ent_turn is RUNNING AND ent_session.active_turn_id MUST still point to committedTurnId
      const turnAfter = await replicaA.store.getTurn(committedTurnId!)
      expect(turnAfter?.status).toBe('RUNNING')
      const sessionAfter = await replicaA.store.getSession(turnAfter!.sessionId)
      expect(sessionAfter?.activeTurnId).toBe(committedTurnId)

      // Direct unit check: abortUnstartedTurn must refuse to clear active_turn_id when turn is RUNNING
      await replicaA.store.abortUnstartedTurn(turnAfter!.sessionId, committedTurnId!, {
        code: 'RUNTIME_INTERNAL_ERROR',
        message: 'should not abort running turn',
        retryable: true,
      })
      const sessionStillHeld = await replicaA.store.getSession(turnAfter!.sessionId)
      expect(sessionStillHeld?.activeTurnId).toBe(committedTurnId)

      // Recover via replica B (A released its Redis lease in catch!)
      const leaseForRecovery = await replicaB.lease.tryAcquire(committedTurnId!)
      expect(leaseForRecovery).toBeDefined()
      await replicaB.coordinator.recoverOrphanedTurn(turnAfter!, leaseForRecovery)

      const replay = await postJson(replicaB.gateway, '/v1/patrols/run', svcToken, body, {
        'idempotency-key': idemKey,
      })
      expect(replay.status).toBe(200)
      expect(replay.body['status']).toBe('COMPLETED')
      expect(modelCalls).toBe(1)

      const finalSession = await replicaB.store.getSession(turnAfter!.sessionId)
      expect(finalSession?.activeTurnId).toBeNull()
    } finally {
      await replicaA.dispose()
      await replicaB.dispose()
    }
  }, 30_000)

  it('R2-5: full Redis tenant concurrency quota during HTTP approval decision returns 429, keeps ticket PENDING/retryable, and leaks zero leases/quotas', async () => {
    const tag = randomUUID().slice(0, 8)
    const tenantId = `tenant-r2-5-${tag}`
    cleanupTenants.push(tenantId)
    const redisPrefix = `ent-r2-5-${tag}:`

    let modelCall = 0
    const harness = await createCrashHarness({
      replicaId: 'replica-r2-5',
      tenantId,
      redisPrefix,
      maxConcurrentTurnsPerTenant: 1,
      onStream: () => {
        modelCall += 1
        if (modelCall === 1) {
          return yieldToolCall('tc_r2_5', 'mcp__ops__apply_recon_adjustment', { storeId: '1001', ticketId: 'TKT-501' })
        }
        return yieldText('Approval succeeded after quota returned')
      },
    })

    const svcToken = await issueToken({
      subject: 'patrol-svc',
      tenantId,
      workspaceId: 'ws-prod',
      principalType: 'service',
      roles: ['patrol:run'],
      scopes: ['store:1001'],
    })
    const approverToken = await issueToken({
      subject: 'sre-approver',
      tenantId,
      workspaceId: 'ws-prod',
      principalType: 'human',
      roles: ['ops:approve'],
      scopes: ['store:1001'],
    })
    const body = {
      storeId: '1001',
      serviceName: 'pos-reconciler',
      appVersion: 'v2.6.0',
      probe: { healthy: false, errorCode: 'R2_5_QUOTA_FULL_APPROVAL', observedCount: 1 },
      modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
      mcpBindings: [{ serverRef: 'ops', configVersion: 'v1' }],
    }
    const idemKey = `r2-5-key-${tag}`

    let releaseBlocker: (() => Promise<void>) | undefined
    try {
      const first = await postJson(harness.gateway, '/v1/patrols/run', svcToken, body, {
        'idempotency-key': idemKey,
      })
      expect(first.status).toBe(202)
      const approvalId = String((first.body['approval'] as Record<string, unknown>)['approvalId'])
      const approvalBefore = await harness.store.getApproval(approvalId)
      expect(approvalBefore?.status).toBe('PENDING')
      const turnId = approvalBefore!.turnId

      // Occupy the tenant's sole concurrency quota slot in Redis
      releaseBlocker = await harness.quota.enforceAndAcquireTurn(tenantId, `blocker_${tag}`, {
        enabled: true,
        maxConcurrentTurnsPerTenant: 1,
        requestsPerMinutePerTenant: 200,
        concurrencyLeaseSeconds: 60,
      })

      // Attempting approval while quota is full must return 429 and NOT mutate approval/turn or leak Redis lease
      const denied = await postJson(
        harness.gateway,
        `/v1/approvals/${approvalId}/decision`,
        approverToken,
        { decision: 'approve', reason: 'Attempt while quota full' },
      )
      expect(denied.status).toBe(429)
      expect((denied.body['error'] as Record<string, unknown>)['code']).toBe('TENANT_QUOTA_EXCEEDED')

      const approvalAfter429 = await harness.store.getApproval(approvalId)
      const turnAfter429 = await harness.store.getTurn(turnId)
      expect(approvalAfter429?.status).toBe('PENDING')
      expect(turnAfter429?.status).toBe('WAITING_APPROVAL')
      expect(await harness.lease.isLeased(turnId)).toBe(false)

      // Return quota slot; simulate one transient resolveApproval failure to verify both lease & quota are released
      await releaseBlocker()
      releaseBlocker = undefined

      const origResolve = harness.store.resolveApproval.bind(harness.store)
      let failResolveOnce = true
      harness.store.resolveApproval = async (input) => {
        if (failResolveOnce) {
          failResolveOnce = false
          throw new Error('simulated transient resolveApproval error')
        }
        return await origResolve(input)
      }
      const failedResolve = await postJson(
        harness.gateway,
        `/v1/approvals/${approvalId}/decision`,
        approverToken,
        { decision: 'approve', reason: 'Transient DB failure before resolve commit' },
      )
      expect(failedResolve.status).toBe(500)
      expect(await harness.lease.isLeased(turnId)).toBe(false)

      // Retry approval -> must acquire freed quota and lease cleanly without 429 or 409 SESSION_BUSY
      const approved = await postJson(
        harness.gateway,
        `/v1/approvals/${approvalId}/decision`,
        approverToken,
        { decision: 'approve', reason: 'Retry after quota returned', waitTimeoutMs: 10_000 },
      )
      expect(approved.status).toBe(200)
      expect(approved.body['status']).toBe('COMPLETED')
      expect(harness.mcp.writeCalls).toBe(1)

      const replay = await postJson(harness.gateway, '/v1/patrols/run', svcToken, body, {
        'idempotency-key': idemKey,
      })
      expect(replay.status).toBe(200)
      expect(replay.body['status']).toBe('COMPLETED')
      expect(await harness.lease.isLeased(turnId)).toBe(false)
      expect(harness.coordinator.activeSessionCount).toBe(0)
    } finally {
      if (releaseBlocker !== undefined) await releaseBlocker().catch(() => undefined)
      await harness.dispose()
    }
  }, 30_000)

  it('R2-6: wait failure after real submitTurn plus a single patrolRuns.getById read error preserves IN_PROGRESS and reconciles to 200 COMPLETED on retry', async () => {
    const tag = randomUUID().slice(0, 8)
    const tenantId = `tenant-r2-6-${tag}`
    cleanupTenants.push(tenantId)
    const redisPrefix = `ent-r2-6-${tag}:`

    let modelCalls = 0
    const modelDone = Promise.withResolvers<undefined>()
    const harness = await createCrashHarness({
      replicaId: 'replica-r2-6',
      tenantId,
      redisPrefix,
      onStream: () => {
        modelCalls += 1
        return (async function* () {
          await sleep(120)
          yield { type: 'block-start' as const, index: 0, blockType: 'text' as const }
          yield { type: 'text-delta' as const, index: 0, text: 'Authoritative single completion despite wait + getById glitch' }
          yield {
            type: 'block-end' as const,
            index: 0,
            block: { type: 'text' as const, text: 'Authoritative single completion despite wait + getById glitch' },
          }
          yield { type: 'usage' as const, usage: { inputTokens: 12, outputTokens: 14 } }
          yield { type: 'finish' as const, reason: { kind: 'stop' as const } }
          modelDone.resolve(undefined)
        })()
      },
    })

    const svcToken = await issueToken({
      subject: 'patrol-svc',
      tenantId,
      workspaceId: 'ws-prod',
      principalType: 'service',
      roles: ['patrol:run'],
      scopes: ['store:1001'],
    })
    const body = {
      storeId: '1001',
      serviceName: 'pos-reconciler',
      appVersion: 'v2.6.0',
      probe: { healthy: false, errorCode: 'R2_6_WAIT_AND_GETBYID_FAIL', observedCount: 1 },
      modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
      mcpBindings: [{ serverRef: 'ops', configVersion: 'v1' }],
    }
    const idemKey = `r2-6-key-${tag}`

    try {
      // Wrap submitTurn so the real turn starts, but wait() throws once and the immediate patrolRuns.getById fails once
      const origSubmitTurn = harness.coordinator.submitTurn.bind(harness.coordinator)
      const origGetById = harness.store.patrolRuns.getById.bind(harness.store.patrolRuns)
      let failWaitOnce = true
      let failGetByIdOnce = false

      harness.coordinator.submitTurn = async (tenant, sessionId, input) => {
        const admitted = await origSubmitTurn(tenant, sessionId, input)
        if (!failWaitOnce) return admitted
        failWaitOnce = false
        return {
          ...admitted,
          wait: () => {
            failGetByIdOnce = true
            return Promise.reject(new Error('simulated wait() transport failure after submitTurn started'))
          },
        }
      }

      harness.store.patrolRuns.getById = async (patrolRunId) => {
        if (failGetByIdOnce) {
          failGetByIdOnce = false
          throw new Error('simulated single transient patrolRuns.getById read failure')
        }
        return await origGetById(patrolRunId)
      }

      const first = await postJson(harness.gateway, '/v1/patrols/run', svcToken, body, {
        'idempotency-key': idemKey,
      })
      // Unknown outcome must NOT be persisted as FAILED (500); must stay pending verification (409 IDEMPOTENCY_IN_FLIGHT)
      expect(first.status).toBe(409)
      expect((first.body['error'] as Record<string, unknown>)['code']).toBe('IDEMPOTENCY_IN_FLIGHT')

      // Wait for the real background turn to settle in MySQL
      await modelDone.promise
      const runRows = await harness.db.query<Array<RowDataPacket & { patrol_run_id: string; status: string; turn_id: string }>>(
        'SELECT patrol_run_id, status, turn_id FROM ent_patrol_run WHERE tenant_id = ?',
        [tenantId],
      )
      expect(runRows[0]?.status).toBe('IN_PROGRESS')
      const patrolRunId = runRows[0]!.patrol_run_id

      // Wait briefly until ent_turn reaches COMPLETED
      for (let i = 0; i < 30; i += 1) {
        const t = await harness.store.getTurn(runRows[0]!.turn_id)
        if (t?.status === 'COMPLETED') break
        await sleep(50)
      }

      // Re-query with the same Idempotency-Key -> must reconcile to 200 COMPLETED without re-running model
      const retry = await postJson(harness.gateway, '/v1/patrols/run', svcToken, body, {
        'idempotency-key': idemKey,
      })
      expect(retry.status).toBe(200)
      expect(retry.body['status']).toBe('COMPLETED')
      expect(retry.body['patrolRunId']).toBe(patrolRunId)
      expect(retry.body['replayed']).toBe(true)
      expect(((retry.body['turn'] as Record<string, unknown>)['output'] as Record<string, unknown>)['finalMessage'])
        .toContain('Authoritative single completion')
      expect(modelCalls).toBe(1)

      // GET /v1/patrols/runs/:id must also agree
      const fetched = await getJson(harness.gateway, `/v1/patrols/runs/${patrolRunId}`, svcToken)
      expect(fetched.status).toBe(200)
      expect(fetched.body['status']).toBe('COMPLETED')
    } finally {
      modelDone.resolve(undefined)
      await harness.dispose()
    }
  }, 30_000)
})
