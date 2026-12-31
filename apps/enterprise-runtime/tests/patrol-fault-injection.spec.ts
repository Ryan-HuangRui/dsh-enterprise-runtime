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
  PATROL_REVIEW_TOOL_NAME,
  ProfileRegistry,
  signLocalJwt,
  type McpBindingSelection,
  type PatrolReviewRequest,
} from '@dsh-enterprise/core'
import { EnterpriseGovernanceService, RedisTenantQuota } from '@dsh-enterprise/governance'
import { RedisTurnLeaseManager, ToolIdempotencyLedger } from '@dsh-enterprise/ha-runner'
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
const JWT_SECRET = 'phase1-fault-injection-secret-2026'
const JWT_ISSUER = 'dsh-enterprise-fi-test'
const JWT_AUDIENCE = 'dsh-enterprise-runtime'

class ScriptedLlmAdapter extends LlmAdapter {
  constructor(
    private readonly onStream: (options: GenerateOptions) => AsyncIterable<StreamChunk>,
  ) {
    super()
  }

  override providerInfo(provider: string): LlmProviderInfo {
    return { id: provider, name: 'mock-fi-llm' }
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
  totalFrozen = 0
  totalClosed = 0
  notifyCalls = 0
  writeCalls = 0
  writeDelayMs = 0

  override async freeze(selections: readonly McpBindingSelection[]): Promise<FrozenMcpFederationBinding> {
    this.totalFrozen += 1
    this.openBindings += 1
    let closed = false
    const close = (): Promise<void> => {
      if (closed) return Promise.resolve()
      closed = true
      this.openBindings = Math.max(0, this.openBindings - 1)
      this.totalClosed += 1
      return Promise.resolve()
    }

    const tools: ToolDefinition[] = [
      {
        name: 'mcp__ops__send_patrol_notice',
        description: 'Synthetic NOTIFY tool.',
        parameters: {
          type: 'object',
          properties: { storeId: { type: 'string' }, summary: { type: 'string' } },
          required: ['storeId', 'summary'],
        },
        output: {
          schema: {},
          render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
        },
        execute: (args) => {
          this.notifyCalls += 1
          return Promise.resolve({ notified: true, args, callCount: this.notifyCalls })
        },
        presentCall: () => ({ card: 'generic', title: 'send_patrol_notice', kind: 'other' }),
      },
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
        execute: async (args) => {
          if (this.writeDelayMs > 0) await new Promise(r => setTimeout(r, this.writeDelayMs))
          this.writeCalls += 1
          return { adjusted: true, args, callCount: this.writeCalls }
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

interface FiHarness {
  readonly ctx: Context
  readonly replicaId: string
  readonly db: EnterpriseMysql
  readonly store: MysqlEnterpriseStore
  readonly persistence: MysqlSessionPersistence
  readonly lease: RedisTurnLeaseManager
  readonly quota: RedisTenantQuota
  readonly opsMemory: OpsMemoryService
  readonly mcp: TrackingMcpFederation
  readonly coordinator: EnterpriseExecutionCoordinator
  readonly gateway: EnterpriseHttpGateway
  dispose(): Promise<void>
}

async function createFiHarness(params: {
  readonly replicaId: string
  readonly redisPrefix: string
  readonly patrolLeaseTtlMs?: number
  readonly maxStepsPerTurnOverride?: number
  readonly onStream: (options: GenerateOptions) => AsyncIterable<StreamChunk>
}): Promise<FiHarness> {
  const ctx = new Context()
  const db = new EnterpriseMysql(ctx, { uri: MYSQL_URI, connectionLimit: 6 })
  await db.verifySchema()
  const persistence = new MysqlSessionPersistence(ctx)
  const store = new MysqlEnterpriseStore(ctx)
  new JwtAuthProvider(ctx, {
    algorithm: 'HS256',
    issuer: JWT_ISSUER,
    audience: JWT_AUDIENCE,
    hs256Secret: JWT_SECRET,
  })
  new ProfileRegistry(ctx)

  const quota = new RedisTenantQuota(ctx, {
    url: REDIS_URL,
    keyPrefix: params.redisPrefix,
    connectTimeoutMs: 5_000,
  })
  await quota.connectAndVerify()

  const lease = new RedisTurnLeaseManager(ctx, {
    url: REDIS_URL,
    keyPrefix: params.redisPrefix,
    connectTimeoutMs: 5_000,
    replicaId: params.replicaId,
    leaseTtlMs: params.patrolLeaseTtlMs ?? 15_000,
    heartbeatIntervalMs: 5_000,
  })
  await lease.connectAndVerify()

  const opsMemory = new OpsMemoryService(ctx, {
    url: REDIS_URL,
    keyPrefix: params.redisPrefix,
    connectTimeoutMs: 5_000,
  })
  await opsMemory.connectAndVerify()

  const govConfig = enterpriseGovernanceConfigSchema.parse({
    defaultRisk: 'READ',
    rules: [
      { match: 'mcp__ops__send_patrol_notice', risk: 'NOTIFY', requireApproval: false },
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
      requestsPerMinutePerTenant: 200,
      maxConcurrentTurnsPerTenant: 16,
      concurrencyLeaseSeconds: 60,
    },
  })
  new EnterpriseGovernanceService(ctx, govConfig)
  new ToolIdempotencyLedger(ctx, params.replicaId)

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

  new EnterpriseModelResolver(ctx, () => new ScriptedLlmAdapter(params.onStream))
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
    replicaId: params.replicaId,
    maxActiveTurns: 16,
    ...(params.maxStepsPerTurnOverride === undefined
      ? {}
      : { maxStepsPerTurnOverride: params.maxStepsPerTurnOverride }),
    patrolLeaseTtlMs: params.patrolLeaseTtlMs ?? 15_000,
    maxArtifactReadBytes: 32_768,
    spillStore: undefined,
    mysqlPersistence: persistence,
  })

  const gateway = new EnterpriseHttpGateway(ctx, {
    runtimeVersion: '0.1.0-fi',
    replicaId: params.replicaId,
    heartbeatIntervalMs: 10_000,
    eventPageSize: 100,
    maxRequestBodyBytes: 1024 * 1024,
    maxInlineTokens: 600,
    spillStoreEnabled: false,
    ha: { enabled: true, replicaId: params.replicaId, leaseTtlMs: 15_000, maxRecoveryAttempts: 3 },
    telemetry: { otelEnabled: false },
  })

  return {
    ctx,
    replicaId: params.replicaId,
    db,
    store,
    persistence,
    lease,
    quota,
    opsMemory,
    mcp,
    coordinator,
    gateway,
    dispose: async () => {
      await drainAndDispose({
        ctx,
        port: 0,
        replicaId: params.replicaId,
        coordinator,
        gateway,
      }, 5_000)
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
        await db.execute('DELETE FROM ent_turn WHERE session_id = ?', [row.session_id]).catch(() => undefined)
      }
      await db.execute('DELETE FROM ent_patrol_run WHERE tenant_id = ?', [t]).catch(() => undefined)
      await db.execute('DELETE FROM ent_ops_memory WHERE tenant_id = ?', [t]).catch(() => undefined)
      await db.execute('DELETE FROM ent_session WHERE tenant_id = ?', [t]).catch(() => undefined)
    }
  } finally {
    await ctx.fiber.dispose()
  }
})

describe('Phase 1 fault-injection & concurrency regressions', () => {
  it('FI-1: stale owner paused before bindSession cannot spawn duplicate session/turn/model call or overwrite takeover result', async () => {
    const tag = randomUUID().slice(0, 8)
    const tenantId = `tenant-fi1-${tag}`
    cleanupTenants.push(tenantId)
    const redisPrefix = `ent-fi1-${tag}:`

    let modelCallsA = 0
    let modelCallsB = 0
    const replicaA = await createFiHarness({
      replicaId: 'replica-fi1-a',
      redisPrefix,
      patrolLeaseTtlMs: 60_000,
      onStream: () => {
        modelCallsA += 1
        return yieldText('Response from stale replica A (should never run)')
      },
    })
    const replicaB = await createFiHarness({
      replicaId: 'replica-fi1-b',
      redisPrefix,
      patrolLeaseTtlMs: 60_000,
      onStream: () => {
        modelCallsB += 1
        return yieldText('Authoritative response from replica B')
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
    const patrolBody = {
      storeId: '1001',
      serviceName: 'pos-reconciler',
      appVersion: 'v2.5.0',
      probe: { healthy: false, errorCode: 'FI1_SPLIT_BRAIN', observedCount: 2 },
      modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
      mcpBindings: [{ serverRef: 'ops', configVersion: 'v1' }],
    }
    const idemKey = `fi1-key-${tag}`

    const pausedAtBind = Promise.withResolvers<string>()
    const releaseBind = Promise.withResolvers<undefined>()
    try {
      // Controllable pause point on replica A right before bindSession writes
      const origBindSession = replicaA.store.patrolRuns.bindSession.bind(replicaA.store.patrolRuns)
      replicaA.store.patrolRuns.bindSession = async (patrolRunId, sessionId, claimEpoch) => {
        pausedAtBind.resolve(patrolRunId)
        await releaseBind.promise
        return await origBindSession(patrolRunId, sessionId, claimEpoch)
      }

      const reqAPromise = postJson(replicaA.gateway, '/v1/patrols/run', svcToken, patrolBody, {
        'idempotency-key': idemKey,
      })

      const patrolRunId = await pausedAtBind.promise

      // Force entry lease expiration so replica B takes over
      await replicaA.db.execute(
        'UPDATE ent_patrol_run SET lease_expires_at = ? WHERE patrol_run_id = ?',
        [new Date(Date.now() - 5_000), patrolRunId],
      )

      const resB = await postJson(replicaB.gateway, '/v1/patrols/run', svcToken, patrolBody, {
        'idempotency-key': idemKey,
      })
      expect(resB.status).toBe(200)
      expect(resB.body['patrolRunId']).toBe(patrolRunId)
      expect(resB.body['status']).toBe('COMPLETED')
      const sessionIdB = String(resB.body['sessionId'])

      // Resume stale replica A
      releaseBind.resolve(undefined)
      const resA = await reqAPromise

      // Stale A must NOT have executed a model call, created a second turn, or overwritten B's outcome
      expect(modelCallsB).toBe(1)
      expect(modelCallsA).toBe(0)

      const replay = await postJson(replicaB.gateway, '/v1/patrols/run', svcToken, patrolBody, {
        'idempotency-key': idemKey,
      })
      expect(replay.status).toBe(200)
      expect(replay.body['sessionId']).toBe(sessionIdB)
      expect(((replay.body['turn'] as Record<string, unknown>)['output'] as Record<string, unknown>)['finalMessage'])
        .toContain('Authoritative response from replica B')

      const sessionRows = await replicaB.db.query<Array<RowDataPacket & { cnt: number }>>(
        'SELECT COUNT(*) AS cnt FROM ent_session WHERE tenant_id = ?',
        [tenantId],
      )
      const turnRows = await replicaB.db.query<Array<RowDataPacket & { cnt: number }>>(
        'SELECT COUNT(*) AS cnt FROM ent_turn WHERE tenant_id = ?',
        [tenantId],
      )
      expect(Number(sessionRows[0]?.cnt)).toBe(1)
      expect(Number(turnRows[0]?.cnt)).toBe(1)
      expect(resA.status === 200 ? resA.body['sessionId'] : sessionIdB).toBe(sessionIdB)
      expect(replicaA.coordinator.activeSessionCount).toBe(0)
      expect(replicaB.coordinator.activeSessionCount).toBe(0)
      expect(replicaA.mcp.openBindings).toBe(0)
      expect(replicaB.mcp.openBindings).toBe(0)
    } finally {
      releaseBind.resolve(undefined)
      await replicaA.dispose()
      await replicaB.dispose()
    }
  }, 30_000)

  it('FI-2: replica B cleanly takes over after A pauses between bindSession and submitTurn without leaving stuck ACCEPTED turn or stale incarnation', async () => {
    const tag = randomUUID().slice(0, 8)
    const tenantId = `tenant-fi2-${tag}`
    cleanupTenants.push(tenantId)
    const redisPrefix = `ent-fi2-${tag}:`

    let modelCallsA = 0
    let modelCallsB = 0
    const replicaA = await createFiHarness({
      replicaId: 'replica-fi2-a',
      redisPrefix,
      patrolLeaseTtlMs: 60_000,
      onStream: () => {
        modelCallsA += 1
        return yieldText('Stale A should never run turn')
      },
    })
    const replicaB = await createFiHarness({
      replicaId: 'replica-fi2-b',
      redisPrefix,
      patrolLeaseTtlMs: 60_000,
      onStream: () => {
        modelCallsB += 1
        return yieldText('Replica B resumed pre-turn session cleanly')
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
    const patrolBody = {
      storeId: '1001',
      serviceName: 'pos-reconciler',
      appVersion: 'v2.5.0',
      probe: { healthy: false, errorCode: 'FI2_AFTER_BIND_SESSION', observedCount: 1 },
      modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
      mcpBindings: [{ serverRef: 'ops', configVersion: 'v1' }],
    }
    const idemKey = `fi2-key-${tag}`

    const pausedBeforeTurn = Promise.withResolvers<string>()
    const releaseBeforeTurn = Promise.withResolvers<undefined>()
    try {
      // Pause A AFTER session creation (holding A's persistence_incarnation) and BEFORE turn binding/submission
      const origBindTurn = replicaA.store.patrolRuns.bindTurn.bind(replicaA.store.patrolRuns)
      replicaA.store.patrolRuns.bindTurn = async (patrolRunId, sessionId, turnId, claimEpoch) => {
        pausedBeforeTurn.resolve(patrolRunId)
        await releaseBeforeTurn.promise
        return await origBindTurn(patrolRunId, sessionId, turnId, claimEpoch)
      }

      const reqAPromise = postJson(replicaA.gateway, '/v1/patrols/run', svcToken, patrolBody, {
        'idempotency-key': idemKey,
      })
      const patrolRunId = await pausedBeforeTurn.promise

      // Verify A genuinely created the session and holds persistence_incarnation before expiry
      const runBeforeTakeover = await replicaA.store.patrolRuns.getById(patrolRunId)
      expect(runBeforeTakeover?.sessionId).toBeTruthy()
      const preInc = await replicaA.db.query<Array<RowDataPacket & { persistence_incarnation: string | null }>>(
        'SELECT persistence_incarnation FROM ent_session WHERE session_id = ?',
        [runBeforeTakeover!.sessionId!],
      )
      expect(preInc[0]?.persistence_incarnation).toBeTruthy()

      // Expire lease -> B takes over the already-created session and reclaims stale idle writer cleanly
      await replicaA.db.execute(
        'UPDATE ent_patrol_run SET lease_expires_at = ? WHERE patrol_run_id = ?',
        [new Date(Date.now() - 5_000), patrolRunId],
      )

      const resB = await postJson(replicaB.gateway, '/v1/patrols/run', svcToken, patrolBody, {
        'idempotency-key': idemKey,
      })
      expect(resB.status).toBe(200)
      expect(resB.body['status']).toBe('COMPLETED')
      const sessionId = String(resB.body['sessionId'])
      expect(sessionId).toBe(runBeforeTakeover!.sessionId)

      releaseBeforeTurn.resolve(undefined)
      await reqAPromise

      expect(modelCallsB).toBe(1)
      expect(modelCallsA).toBe(0)

      const sessionRow = await replicaB.db.query<
        Array<RowDataPacket & { active_turn_id: string | null; persistence_incarnation: string | null }>
      >(
        'SELECT active_turn_id, persistence_incarnation FROM ent_session WHERE session_id = ?',
        [sessionId],
      )
      expect(sessionRow[0]?.active_turn_id).toBeNull()
      expect(sessionRow[0]?.persistence_incarnation).toBeNull()

      const turns = await replicaB.db.query<Array<RowDataPacket & { status: string }>>(
        'SELECT status FROM ent_turn WHERE session_id = ?',
        [sessionId],
      )
      expect(turns).toHaveLength(1)
      expect(turns[0]?.status).toBe('COMPLETED')
      expect(replicaA.coordinator.activeSessionCount).toBe(0)
      expect(replicaB.coordinator.activeSessionCount).toBe(0)
    } finally {
      releaseBeforeTurn.resolve(undefined)
      await replicaA.dispose()
      await replicaB.dispose()
    }
  }, 30_000)

  it('FI-3: isolates patrol idempotency keys with exact case sensitivity across subject, tenant, workspace, task, and key', async () => {
    const tag = randomUUID().slice(0, 8)
    const tenantLower = `tenant-fi3-${tag}`
    const tenantUpper = `Tenant-FI3-${tag}`
    cleanupTenants.push(tenantLower, tenantUpper)
    const redisPrefix = `ent-fi3-${tag}:`

    const harness = await createFiHarness({
      replicaId: 'replica-fi3',
      redisPrefix,
      onStream: () => yieldText('unused'),
    })

    const svcLower = await issueToken({
      subject: 'patrol-svc',
      tenantId: tenantLower,
      workspaceId: 'ws-prod',
      principalType: 'service',
      roles: ['patrol:run'],
      scopes: ['store:*'],
    })
    const svcUpper = await issueToken({
      subject: 'Patrol-Svc',
      tenantId: tenantLower,
      workspaceId: 'ws-prod',
      principalType: 'service',
      roles: ['patrol:run'],
      scopes: ['store:*'],
    })
    const svcUpperTenant = await issueToken({
      subject: 'patrol-svc',
      tenantId: tenantUpper,
      workspaceId: 'ws-prod',
      principalType: 'service',
      roles: ['patrol:run'],
      scopes: ['store:*'],
    })
    const svcUpperWs = await issueToken({
      subject: 'patrol-svc',
      tenantId: tenantLower,
      workspaceId: 'Ws-Prod',
      principalType: 'service',
      roles: ['patrol:run'],
      scopes: ['store:*'],
    })

    const body = {
      storeId: '1001',
      serviceName: 'pos-reconciler',
      appVersion: 'v2.5.0',
      probe: { healthy: true },
      modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
    }
    const key = `Fi3-Key-${tag}`

    try {
      const r1 = await postJson(harness.gateway, '/v1/patrols/run', svcLower, body, { 'idempotency-key': key })
      const r2 = await postJson(harness.gateway, '/v1/patrols/run', svcUpper, body, { 'idempotency-key': key })
      const r3 = await postJson(harness.gateway, '/v1/patrols/run', svcUpperTenant, body, { 'idempotency-key': key })
      const r4 = await postJson(harness.gateway, '/v1/patrols/run', svcUpperWs, body, { 'idempotency-key': key })
      const r5 = await postJson(harness.gateway, '/v1/patrols/run', svcLower, body, { 'idempotency-key': key.toLowerCase() })
      const r6 = await postJson(harness.gateway, '/v1/patrols/run', svcLower, {
        ...body,
        logicalTaskKey: 'Patrol:Run',
      }, { 'idempotency-key': key })

      for (const r of [r1, r2, r3, r4, r5, r6]) {
        expect(r.status).toBe(200)
        expect(r.body['replayed']).toBe(false)
      }
      expect(new Set([r1, r2, r3, r4, r5, r6].map(r => r.body['patrolRunId'])).size).toBe(6)
    } finally {
      await harness.dispose()
    }
  }, 30_000)

  it('FI-4 & FI-5: explicit review.items rejects healthy=true and bypasses KNOWN_NOISE suppression instead of completing with structuredReview=null', async () => {
    const tag = randomUUID().slice(0, 8)
    const tenantId = `tenant-fi45-${tag}`
    cleanupTenants.push(tenantId)
    const redisPrefix = `ent-fi45-${tag}:`

    const reviewRequest: PatrolReviewRequest = {
      batchId: `batch-fi45-${tag}`,
      subjectKind: 'reconciliation_ticket',
      items: [{ itemId: 'TKT-4501', scopeRef: 'store:1001', summary: 'Synthetic ticket' }],
    }
    let llmCalls = 0
    const harness = await createFiHarness({
      replicaId: 'replica-fi45',
      redisPrefix,
      onStream: (options) => {
        llmCalls += 1
        if (options.messages.some(m => m.role === 'tool')) {
          return yieldText('Reviewed TKT-4501.')
        }
        return yieldToolCall(`call_rev_${String(llmCalls)}`, PATROL_REVIEW_TOOL_NAME, {
          batchId: reviewRequest.batchId,
          overallVerdict: 'ok',
          summary: 'Verified benign synthetic ticket TKT-4501.',
          items: [{
            itemId: 'TKT-4501',
            verdict: 'benign',
            authorizedScope: 'store:1001',
            evidence: [{ source: 'synthetic-check', reference: 'TKT-4501', summary: 'No variance' }],
            impact: { severity: 'none', summary: 'None', affectedCount: 0 },
          }],
        })
      },
    })

    const svcToken = await issueToken({
      subject: 'patrol-svc',
      tenantId,
      workspaceId: 'ws-prod',
      principalType: 'service',
      roles: ['patrol:run', 'ops:memory:write'],
      scopes: ['store:1001'],
    })

    try {
      // FI-4: review.items + healthy=true MUST NOT return 200 COMPLETED with structuredReview=null
      const healthyWithReview = await postJson(harness.gateway, '/v1/patrols/run', svcToken, {
        storeId: '1001',
        serviceName: 'pos-reconciler',
        appVersion: 'v2.5.0',
        probe: { healthy: true },
        modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
        review: reviewRequest,
      }, { 'idempotency-key': `fi4-healthy-rev-${tag}` })
      expect(healthyWithReview.status).toBe(400)
      expect((healthyWithReview.body['error'] as Record<string, unknown>)['code']).toBe('INVALID_REQUEST')
      expect(llmCalls).toBe(0)

      // Seed a session + active KNOWN_NOISE entry
      const seedPatrol = await postJson(harness.gateway, '/v1/patrols/run', svcToken, {
        storeId: '1001',
        serviceName: 'pos-reconciler',
        appVersion: 'v2.5.0',
        probe: { healthy: false, errorCode: 'FI5_NOISE', observedCount: 1 },
        modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
      }, { 'idempotency-key': `fi5-seed-${tag}` })
      expect(seedPatrol.status).toBe(200)

      const mem = await postJson(harness.gateway, '/v1/ops-memory', svcToken, {
        memoryType: 'KNOWN_NOISE',
        serviceName: 'pos-reconciler',
        errorCode: 'FI5_NOISE',
        appVersion: 'v2.5.0',
        summary: 'Known synthetic noise',
        evidenceSessionId: String(seedPatrol.body['sessionId']),
        evidenceEventSeq: 0,
      })
      expect(mem.status).toBe(201)

      // Without review: KNOWN_NOISE still suppresses with 0 LLM calls and 0 sessions
      const callsBeforeNoReview = llmCalls
      const suppressedNoReview = await postJson(harness.gateway, '/v1/patrols/run', svcToken, {
        storeId: '1001',
        serviceName: 'pos-reconciler',
        appVersion: 'v2.5.0',
        probe: { healthy: false, errorCode: 'FI5_NOISE', observedCount: 1 },
        modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
      }, { 'idempotency-key': `fi5-suppressed-${tag}` })
      expect(suppressedNoReview.status).toBe(200)
      expect(suppressedNoReview.body['action']).toBe('SUPPRESSED_KNOWN_NOISE')
      expect(suppressedNoReview.body['sessionId']).toBeNull()
      expect(llmCalls).toBe(callsBeforeNoReview)

      // FI-5: WITH explicit review.items + KNOWN_NOISE -> must NOT complete with structuredReview=null; must review every item!
      const reviewWithNoise = await postJson(harness.gateway, '/v1/patrols/run', svcToken, {
        storeId: '1001',
        serviceName: 'pos-reconciler',
        appVersion: 'v2.5.0',
        probe: { healthy: false, errorCode: 'FI5_NOISE', observedCount: 1 },
        modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
        review: reviewRequest,
      }, { 'idempotency-key': `fi5-review-noise-${tag}` })
      expect(reviewWithNoise.status).toBe(200)
      expect(reviewWithNoise.body['status']).toBe('COMPLETED')
      expect(reviewWithNoise.body['structuredReview']).toMatchObject({
        batchId: reviewRequest.batchId,
        overallVerdict: 'ok',
      })
    } finally {
      await harness.dispose()
    }
  }, 30_000)

  it('FI-6: pausing one session writer close UPDATE does not fail an unrelated concurrent patrol via global flush', async () => {
    const tag = randomUUID().slice(0, 8)
    const tenantId = `tenant-fi6-${tag}`
    cleanupTenants.push(tenantId)
    const redisPrefix = `ent-fi6-${tag}:`

    const harness = await createFiHarness({
      replicaId: 'replica-fi6',
      redisPrefix,
      onStream: () => yieldText('Patrol completed cleanly.'),
    })
    const svcToken = await issueToken({
      subject: 'patrol-svc',
      tenantId,
      workspaceId: 'ws-prod',
      principalType: 'service',
      roles: ['patrol:run'],
      scopes: ['store:*'],
    })

    const pausedCloseUpdate = Promise.withResolvers<undefined>()
    const releaseCloseUpdate = Promise.withResolvers<undefined>()
    try {
      let armed = true
      const origExecute = harness.db.execute.bind(harness.db)
      harness.db.execute = async (sql, params) => {
        if (armed && sql.includes('SET persistence_incarnation = NULL')) {
          armed = false
          pausedCloseUpdate.resolve(undefined)
          await releaseCloseUpdate.promise
        }
        return await origExecute(sql, params)
      }

      const patrol1Promise = postJson(harness.gateway, '/v1/patrols/run', svcToken, {
        storeId: '1001',
        serviceName: 'pos-reconciler',
        appVersion: 'v2.5.0',
        probe: { healthy: false, errorCode: 'FI6_A', observedCount: 1 },
        modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
      }, { 'idempotency-key': `fi6-a-${tag}` })

      // Wait until patrol 1 is mid-way through closing its writer (paused on UPDATE persistence_incarnation = NULL)
      await pausedCloseUpdate.promise

      // Independent patrol 2 MUST succeed cleanly (200) instead of failing with SessionHandleClosedError!
      const patrol2 = await postJson(harness.gateway, '/v1/patrols/run', svcToken, {
        storeId: '1002',
        serviceName: 'pos-reconciler',
        appVersion: 'v2.5.0',
        probe: { healthy: false, errorCode: 'FI6_B', observedCount: 1 },
        modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
      }, { 'idempotency-key': `fi6-b-${tag}` })
      expect(patrol2.status).toBe(200)
      expect(patrol2.body['status']).toBe('COMPLETED')

      releaseCloseUpdate.resolve(undefined)
      const patrol1 = await patrol1Promise
      expect(patrol1.status).toBe(200)
      expect(harness.coordinator.activeSessionCount).toBe(0)
    } finally {
      releaseCloseUpdate.resolve(undefined)
      await harness.dispose()
    }
  }, 30_000)

  it('FI-7: throwing before bindSession cleans up the locally created session, MCP binding, and writer handle', async () => {
    const tag = randomUUID().slice(0, 8)
    const tenantId = `tenant-fi7-${tag}`
    cleanupTenants.push(tenantId)
    const redisPrefix = `ent-fi7-${tag}:`

    const harness = await createFiHarness({
      replicaId: 'replica-fi7',
      redisPrefix,
      onStream: () => yieldText('should not reach model'),
    })
    const svcToken = await issueToken({
      subject: 'patrol-svc',
      tenantId,
      workspaceId: 'ws-prod',
      principalType: 'service',
      roles: ['patrol:run'],
      scopes: ['store:1001'],
    })

    try {
      // Case A: error before bindSession writes -> 0 sessions created, 0 mounted, 0 open MCP bindings
      const origBind = harness.store.patrolRuns.bindSession.bind(harness.store.patrolRuns)
      harness.store.patrolRuns.bindSession = () => {
        return Promise.reject(new Error('Injected transient failure before bindSession write'))
      }

      const resA = await postJson(harness.gateway, '/v1/patrols/run', svcToken, {
        storeId: '1001',
        serviceName: 'pos-reconciler',
        appVersion: 'v2.5.0',
        probe: { healthy: false, errorCode: 'FI7_BIND_ERR', observedCount: 1 },
        modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
        mcpBindings: [{ serverRef: 'ops', configVersion: 'v1' }],
      }, { 'idempotency-key': `fi7-bind-session-${tag}` })
      harness.store.patrolRuns.bindSession = origBind
      expect(resA.status).toBe(500)
      expect(harness.coordinator.activeSessionCount).toBe(0)
      expect(harness.mcp.openBindings).toBe(0)

      // Case B: error AFTER local session creation (at bindTurn) -> locally created Agent, MCP, and writer all released!
      let capturedSessionId: string | null = null
      const origBindTurn = harness.store.patrolRuns.bindTurn.bind(harness.store.patrolRuns)
      harness.store.patrolRuns.bindTurn = (_patrolRunId, sessionId) => {
        capturedSessionId = sessionId
        return Promise.reject(new Error('Injected failure right after local session creation'))
      }

      const resB = await postJson(harness.gateway, '/v1/patrols/run', svcToken, {
        storeId: '1001',
        serviceName: 'pos-reconciler',
        appVersion: 'v2.5.0',
        probe: { healthy: false, errorCode: 'FI7_AFTER_CREATE', observedCount: 1 },
        modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
        mcpBindings: [{ serverRef: 'ops', configVersion: 'v1' }],
      }, { 'idempotency-key': `fi7-after-create-${tag}` })
      harness.store.patrolRuns.bindTurn = origBindTurn

      expect(resB.status).toBe(500)
      expect(capturedSessionId).toBeTruthy()
      expect(harness.coordinator.activeSessionCount).toBe(0)
      expect(harness.mcp.openBindings).toBe(0)
      expect(harness.persistence.hasActiveWriter(capturedSessionId!)).toBe(false)
      const rows = await harness.db.query<Array<RowDataPacket & { persistence_incarnation: string | null }>>(
        'SELECT persistence_incarnation FROM ent_session WHERE session_id = ?',
        [capturedSessionId!],
      )
      expect(rows[0]?.persistence_incarnation).toBeNull()
    } finally {
      await harness.dispose()
    }
  }, 30_000)

  it('Review supplements S1-S3: untrusted chat metadata ignored, approver admin not inherited, default scopeRef enforced, single submission & wrap-up', async () => {
    const tag = randomUUID().slice(0, 8)
    const tenantId = `tenant-s123-${tag}`
    cleanupTenants.push(tenantId)
    const redisPrefix = `ent-s123-${tag}:`

    let phase: 'chat_meta' | 'approver_escalation' | 'default_scope' | 'double_submit_wrapup' = 'chat_meta'
    let stepPromptSawRepeatSubmit = false
    let doubleSubmitCount = 0

    const harness = await createFiHarness({
      replicaId: 'replica-s123',
      redisPrefix,
      maxStepsPerTurnOverride: 2,
      onStream: (options) => {
        const serialized = JSON.stringify(options.messages)
        if (phase === 'chat_meta') {
          return yieldText('Plain chat reply without calling submit_patrol_review.')
        }
        if (phase === 'approver_escalation') {
          if (!serialized.includes('Human approval') && !serialized.includes('apply_recon_adjustment')) {
            return yieldToolCall('call_w_s1', 'mcp__ops__apply_recon_adjustment', {
              storeId: '1001',
              ticketId: 'TKT-S1',
            })
          }
          if (!serialized.includes('"overallVerdict"')) {
            // Model tries to exploit approver's ops:admin role by submitting store:9999!
            return yieldToolCall('call_r_s1', PATROL_REVIEW_TOOL_NAME, {
              batchId: `batch-s1-${tag}`,
              overallVerdict: 'ok',
              summary: 'Attempting unauthorized store scope via approver admin inheritance',
              items: [{
                itemId: 'TKT-S1',
                verdict: 'benign',
                authorizedScope: 'store:9999',
                evidence: [{ source: 'logs', reference: 'ref-1', summary: 'ok' }],
                impact: { severity: 'none', summary: 'none' },
              }],
            })
          }
          return yieldText('Done.')
        }
        if (phase === 'default_scope') {
          if (options.messages.some(m => m.role === 'tool')) return yieldText('Done.')
          return yieldToolCall('call_r_s2', PATROL_REVIEW_TOOL_NAME, {
            batchId: `batch-s2-${tag}`,
            overallVerdict: 'ok',
            summary: 'Submitting wrong default store scope when scopeRef omitted',
            items: [{
              itemId: 'TKT-S2',
              verdict: 'benign',
              authorizedScope: 'store:9999',
              evidence: [{ source: 'logs', reference: 'ref-2', summary: 'ok' }],
              impact: { severity: 'none', summary: 'none' },
            }],
          })
        }
        // phase === 'double_submit_wrapup' (maxStepsPerTurnOverride = 2)
        doubleSubmitCount += 1
        if (doubleSubmitCount === 1) {
          return yieldToolCall('call_r_s3_1', PATROL_REVIEW_TOOL_NAME, {
            batchId: `batch-s3-${tag}`,
            overallVerdict: 'ok',
            summary: 'First valid submission.',
            items: [{
              itemId: 'TKT-S3',
              verdict: 'benign',
              authorizedScope: 'store:1001',
              evidence: [{ source: 'logs', reference: 'ref-3', summary: 'ok' }],
              impact: { severity: 'none', summary: 'none' },
            }],
          })
        }
        // Step 2 (final step Soft Wrap-Up): check prompt does NOT ask to call submit_patrol_review again!
        if (serialized.includes(`immediately call "${PATROL_REVIEW_TOOL_NAME}"`)) {
          stepPromptSawRepeatSubmit = true
        }
        if (doubleSubmitCount === 2) {
          // Even if the model tries a second submit_patrol_review, runtime must deny it and keep the first valid one!
          return yieldToolCall('call_r_s3_2', PATROL_REVIEW_TOOL_NAME, {
            batchId: `batch-s3-${tag}`,
            overallVerdict: 'escalate',
            summary: 'Conflicting second submission should be rejected.',
            items: [{
              itemId: 'TKT-S3',
              verdict: 'escalate',
              authorizedScope: 'store:1001',
              evidence: [{ source: 'logs', reference: 'ref-3b', summary: 'conflict' }],
              impact: { severity: 'high', summary: 'conflict' },
              recoveryBasis: { action: 'none', rationale: 'conflict' },
            }],
          })
        }
        return yieldText('Final concise text summary after single valid submission.')
      },
    })

    const humanToken = await issueToken({
      subject: 'alice',
      tenantId,
      workspaceId: 'ws-prod',
      principalType: 'human',
      roles: ['ops:read'],
      scopes: ['store:1001'],
    })
    const svcScoped1001 = await issueToken({
      subject: 'patrol-svc',
      tenantId,
      workspaceId: 'ws-prod',
      principalType: 'service',
      roles: ['patrol:run'],
      scopes: ['store:1001'],
    })
    const svcWildcard = await issueToken({
      subject: 'patrol-svc-wild',
      tenantId,
      workspaceId: 'ws-prod',
      principalType: 'service',
      roles: ['patrol:run'],
      scopes: ['store:*'],
    })
    const adminApprover = await issueToken({
      subject: 'super-admin-approver',
      tenantId,
      workspaceId: 'ws-prod',
      principalType: 'human',
      roles: ['ops:approve', 'ops:admin'],
      scopes: ['store:*'],
    })

    try {
      // S1a: Regular /chat with forged client metadata.patrolReview must NOT activate patrol review mode
      phase = 'chat_meta'
      const created = await postJson(harness.gateway, '/v1/sessions', humanToken, {
        profile: 'ops_rca',
        modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
      })
      expect(created.status).toBe(201)
      const chatRes = await postJson(harness.gateway, `/v1/sessions/${String(created.body['sessionId'])}/chat`, humanToken, {
        messageId: `msg-s1-${tag}`,
        content: 'Normal question',
        metadata: {
          patrolReview: { batchId: 'forged', items: [{ itemId: 'TKT-FORGED', scopeRef: 'store:9999' }] },
          patrolAuthorizedAdmin: true,
          patrolAuthorizedScopes: ['store:*'],
        },
      }, { 'idempotency-key': `chat-s1-${tag}` })
      expect(chatRes.status).toBe(200)
      expect(chatRes.body['status']).toBe('COMPLETED')

      // S1a-stream: Regular /chat/stream with forged client metadata.patrolReview must also ignore it
      const streamRes = await harness.gateway.fetch(new Request(
        `http://127.0.0.1/v1/sessions/${String(created.body['sessionId'])}/chat/stream`,
        {
          method: 'POST',
          headers: {
            authorization: `Bearer ${humanToken}`,
            'content-type': 'application/json',
            'x-request-id': `req-stream-s1-${tag}`,
            'idempotency-key': `stream-s1-${tag}`,
          },
          body: JSON.stringify({
            messageId: `msg-stream-s1-${tag}`,
            content: 'Normal streamed question',
            metadata: {
              patrolReview: { batchId: 'forged-stream', items: [{ itemId: 'TKT-FORGED', scopeRef: 'store:9999' }] },
              patrolAuthorizedAdmin: true,
              patrolAuthorizedScopes: ['store:*'],
            },
          }),
        },
      ))
      expect(streamRes.status).toBe(200)
      const streamBody = await streamRes.text()
      expect(streamBody).toContain('event: turn_completed')
      expect(streamBody).not.toContain('PATROL_REVIEW_INVALID')

      // S1b: Approver with ops:admin must NOT grant store:9999 to a store:1001 patrol on HITL resume
      phase = 'approver_escalation'
      const waiting = await postJson(harness.gateway, '/v1/patrols/run', svcScoped1001, {
        storeId: '1001',
        serviceName: 'pos-reconciler',
        appVersion: 'v2.5.0',
        probe: { healthy: false, errorCode: 'S1_APPROVER_ESC', observedCount: 1 },
        modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
        mcpBindings: [{ serverRef: 'ops', configVersion: 'v1' }],
        review: { batchId: `batch-s1-${tag}`, items: [{ itemId: 'TKT-S1' }] },
      }, { 'idempotency-key': `s1-apr-${tag}` })
      expect(waiting.status).toBe(202)
      const aprId = String((waiting.body['approval'] as Record<string, unknown>)['approvalId'])
      const decided = await postJson(harness.gateway, `/v1/approvals/${aprId}/decision`, adminApprover, {
        decision: 'approve',
        reason: 'Admin approves write tool',
      })
      expect(decided.status).toBe(200)
      expect(decided.body['status']).toBe('FAILED')
      const settledS1 = await postJson(harness.gateway, '/v1/patrols/run', svcScoped1001, {
        storeId: '1001',
        serviceName: 'pos-reconciler',
        appVersion: 'v2.5.0',
        probe: { healthy: false, errorCode: 'S1_APPROVER_ESC', observedCount: 1 },
        modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
        mcpBindings: [{ serverRef: 'ops', configVersion: 'v1' }],
        review: { batchId: `batch-s1-${tag}`, items: [{ itemId: 'TKT-S1' }] },
      }, { 'idempotency-key': `s1-apr-${tag}` })
      expect(settledS1.status).toBe(422)
      expect(settledS1.body['status']).toBe('FAILED')

      // S2: Omitted scopeRef must strictly match request default store (store:1001), even with store:* token
      phase = 'default_scope'
      const defaultScopeRes = await postJson(harness.gateway, '/v1/patrols/run', svcWildcard, {
        storeId: '1001',
        serviceName: 'pos-reconciler',
        appVersion: 'v2.5.0',
        probe: { healthy: false, errorCode: 'S2_DEFAULT_SCOPE', observedCount: 1 },
        modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
        review: { batchId: `batch-s2-${tag}`, items: [{ itemId: 'TKT-S2' }] },
      }, { 'idempotency-key': `s2-key-${tag}` })
      expect(defaultScopeRes.status).toBe(422)
      expect(defaultScopeRes.body['status']).toBe('FAILED')
      expect((defaultScopeRes.body['error'] as Record<string, unknown>)['code']).toBe('PATROL_REVIEW_INVALID')

      // S3: Single valid submission per turn & final-step Soft Wrap-Up does NOT re-request already-succeeded submission
      phase = 'double_submit_wrapup'
      const s3Res = await postJson(harness.gateway, '/v1/patrols/run', svcScoped1001, {
        storeId: '1001',
        serviceName: 'pos-reconciler',
        appVersion: 'v2.5.0',
        probe: { healthy: false, errorCode: 'S3_SINGLE_SUBMIT', observedCount: 1 },
        modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
        review: { batchId: `batch-s3-${tag}`, items: [{ itemId: 'TKT-S3', scopeRef: 'store:1001' }] },
      }, { 'idempotency-key': `s3-key-${tag}` })
      expect(s3Res.status).toBe(200)
      expect(s3Res.body['status']).toBe('COMPLETED')
      expect(stepPromptSawRepeatSubmit).toBe(false)
      expect((s3Res.body['structuredReview'] as Record<string, unknown>)['overallVerdict']).toBe('ok')
      const s3Events = await harness.db.query<Array<RowDataPacket & { cnt: number }>>(
        `SELECT COUNT(*) AS cnt FROM ent_session_event
         WHERE session_id = ? AND event_type = 'plugin:enterprise/patrol_review_submitted'`,
        [String(s3Res.body['sessionId'])],
      )
      expect(Number(s3Events[0]?.cnt)).toBe(1)
    } finally {
      await harness.dispose()
    }
  }, 30_000)

  it('Review supplement S4: delayed releaseQuota cannot evict a resumed HITL session; handles in-progress approval, cross-replica takeover, and expired approval', async () => {
    const tag = randomUUID().slice(0, 8)
    const tenantId = `tenant-s4-${tag}`
    cleanupTenants.push(tenantId)
    const redisPrefix = `ent-s4-${tag}:`

    const onStream = (options: GenerateOptions): AsyncIterable<StreamChunk> => {
      const serialized = JSON.stringify(options.messages)
      if (!serialized.includes('Human approval') && !serialized.includes('apply_recon_adjustment')) {
        return yieldToolCall(`call_w_s4_${randomUUID().slice(0, 4)}`, 'mcp__ops__apply_recon_adjustment', {
          storeId: '1001',
          ticketId: 'TKT-S4',
        })
      }
      return yieldText('HITL write completed safely after resume.')
    }

    const replicaA = await createFiHarness({ replicaId: 'replica-s4-a', redisPrefix, onStream })
    const replicaB = await createFiHarness({ replicaId: 'replica-s4-b', redisPrefix, onStream })

    const svcToken = await issueToken({
      subject: 'patrol-svc',
      tenantId,
      workspaceId: 'ws-prod',
      principalType: 'service',
      roles: ['patrol:run'],
      scopes: ['store:1001'],
    })
    const approverToken = await issueToken({
      subject: 'carol-approver',
      tenantId,
      workspaceId: 'ws-prod',
      principalType: 'human',
      roles: ['ops:approve'],
      scopes: ['store:1001'],
    })

    const patrolBody = {
      storeId: '1001',
      serviceName: 'pos-reconciler',
      appVersion: 'v2.5.0',
      probe: { healthy: false, errorCode: 'S4_HITL_RACE', observedCount: 1 },
      modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
      mcpBindings: [{ serverRef: 'ops', configVersion: 'v1' }],
    }

    const releaseQuotaEntered = Promise.withResolvers<undefined>()
    const finishReleaseQuota = Promise.withResolvers<undefined>()
    try {
      // 1. Delay releaseQuota on replica A during HITL suspend, and trigger approval immediately on same replica
      const origAcquire = replicaA.quota.enforceAndAcquireTurn.bind(replicaA.quota)
      let delayOnce = true
      replicaA.quota.enforceAndAcquireTurn = async (tid, slotId, cfg) => {
        const origRelease = await origAcquire(tid, slotId, cfg)
        if (!delayOnce) return origRelease
        delayOnce = false
        return async () => {
          releaseQuotaEntered.resolve(undefined)
          await finishReleaseQuota.promise
          await origRelease()
        }
      }

      const key1 = `s4-race-${tag}`
      const patrolPromise = postJson(replicaA.gateway, '/v1/patrols/run', svcToken, patrolBody, {
        'idempotency-key': key1,
      })

      // Wait until suspend enters delayed releaseQuota (lease already released on old buggy code!)
      await releaseQuotaEntered.promise
      const pendingApprovals = await replicaA.store.listApprovals(tenantId, 'ws-prod', 'PENDING')
      expect(pendingApprovals.length).toBeGreaterThanOrEqual(1)
      const apr1 = pendingApprovals[0]!

      // Slow down approved tool execution slightly so decision overlaps with finishReleaseQuota
      replicaA.mcp.writeDelayMs = 150
      const decidePromise = postJson(replicaA.gateway, `/v1/approvals/${apr1.approvalId}/decision`, approverToken, {
        decision: 'approve',
        reason: 'Concurrent approval during delayed releaseQuota',
      })

      // Let delayed releaseQuota finish WHILE decision is mid-flight!
      await new Promise(r => setTimeout(r, 40))
      finishReleaseQuota.resolve(undefined)

      // Meanwhile retry POST /v1/patrols/run with short waitTimeoutMs while approval execution is RUNNING:
      // must NOT return stale 202 WAITING_APPROVAL!
      const inFlightRetry = await postJson(replicaB.gateway, '/v1/patrols/run', svcToken, {
        ...patrolBody,
        waitTimeoutMs: 20,
      }, { 'idempotency-key': key1 })
      expect([200, 409]).toContain(inFlightRetry.status)
      expect(inFlightRetry.status).not.toBe(202)

      const [patrol1, decided1] = await Promise.all([patrolPromise, decidePromise])
      expect(patrol1.status).toBe(202)
      expect(decided1.status).toBe(200)
      expect(decided1.body['status']).toBe('COMPLETED')
      expect(replicaA.mcp.writeCalls).toBe(1)
      expect(replicaA.coordinator.activeSessionCount).toBe(0)

      // 2. Cross-replica approval takeover (suspended on A, approved & executed on B)
      replicaA.mcp.writeDelayMs = 0
      const key2 = `s4-cross-${tag}`
      const waiting2 = await postJson(replicaA.gateway, '/v1/patrols/run', svcToken, patrolBody, {
        'idempotency-key': key2,
      })
      expect(waiting2.status).toBe(202)
      const apr2Id = String((waiting2.body['approval'] as Record<string, unknown>)['approvalId'])
      const decidedOnB = await postJson(replicaB.gateway, `/v1/approvals/${apr2Id}/decision`, approverToken, {
        decision: 'approve',
        reason: 'Cross-replica takeover approval',
      })
      expect(decidedOnB.status).toBe(200)
      expect(decidedOnB.body['status']).toBe('COMPLETED')
      expect(replicaB.mcp.writeCalls).toBe(1)
      expect(replicaB.coordinator.activeSessionCount).toBe(0)

      // 3. Expired approval ticket: retrying POST /v1/patrols/run marks approval EXPIRED, fails turn, clears active_turn_id, returns 410!
      const key3 = `s4-expired-${tag}`
      const waiting3 = await postJson(replicaA.gateway, '/v1/patrols/run', svcToken, patrolBody, {
        'idempotency-key': key3,
      })
      expect(waiting3.status).toBe(202)
      const apr3Id = String((waiting3.body['approval'] as Record<string, unknown>)['approvalId'])
      const ses3Id = String(waiting3.body['sessionId'])
      await replicaA.db.execute(
        'UPDATE ent_approval SET expires_at = ? WHERE approval_id = ?',
        [new Date(Date.now() - 5_000), apr3Id],
      )

      const expiredRetry = await postJson(replicaB.gateway, '/v1/patrols/run', svcToken, patrolBody, {
        'idempotency-key': key3,
      })
      expect(expiredRetry.status).toBe(410)
      expect(expiredRetry.body['status']).toBe('FAILED')
      expect((expiredRetry.body['error'] as Record<string, unknown>)['code']).toBe('APPROVAL_EXPIRED')
      expect((await replicaB.store.getApproval(apr3Id))?.status).toBe('EXPIRED')
      expect((await replicaB.store.getSession(ses3Id))?.activeTurnId).toBeNull()

      // 4. Unknown mid-turn error after bindTurn while turn is still RUNNING must NOT permanently mark patrol FAILED
      const key4 = `s4-unknown-running-${tag}`
      const runningTurnId = `trn_running_${randomUUID().slice(0, 8)}`
      const runningSesId = `ses_running_${randomUUID().slice(0, 8)}`
      const hashSource = await replicaA.store.patrolRuns.getById(String(waiting3.body['patrolRunId']))
      const claim4 = await replicaA.store.patrolRuns.claim({
        tenantId,
        workspaceId: 'ws-prod',
        actorSubject: 'patrol-svc',
        actorPrincipalType: 'service',
        logicalTaskKey: 'patrol:run',
        idempotencyKey: key4,
        requestHash: hashSource!.requestHash,
        requestId: 'req-running-4',
        ownerReplicaId: 'replica-s4-a',
        leaseTtlMs: 5_000,
      })
      expect(claim4.kind).toBe('claimed')
      await replicaA.store.reserveSession({
        sessionId: runningSesId,
        tenantId,
        workspaceId: 'ws-prod',
        ownerSubject: 'patrol-svc',
        principalType: 'service',
        profileId: 'ops_patrol',
        profileVersion: '1.0.0',
        frozenSnapshot: {
          profileId: 'ops_patrol',
          profileVersion: '1.0.0',
          model: { routeRef: 'mock-route', configVersion: 'v1', provider: 'mock-provider', model: 'mock-flash', configurationHash: 'a'.repeat(64) },
          mcpServers: [],
        },
      })
      await replicaA.store.activateSession(runningSesId)
      await replicaA.store.admitTurn({
        turnId: runningTurnId,
        sessionId: runningSesId,
        tenantId,
        idempotencyKey: `patrol-run:${claim4.record.patrolRunId}`,
        requestId: 'req-running-4',
        inputMessageId: `msg-patrol:${claim4.record.patrolRunId}`,
        inputPayload: { content: 'in flight turn' },
      })
      await replicaA.store.markTurnRunning(runningTurnId, 0, 'replica-s4-a')
      await replicaA.store.patrolRuns.bindTurn(claim4.record.patrolRunId, runningSesId, runningTurnId, 1)
      await replicaA.db.execute(
        'UPDATE ent_patrol_run SET lease_expires_at = ? WHERE patrol_run_id = ?',
        [new Date(Date.now() - 5_000), claim4.record.patrolRunId],
      )

      const inFlightUnknown = await postJson(replicaB.gateway, '/v1/patrols/run', svcToken, patrolBody, {
        'idempotency-key': key4,
      })
      expect(inFlightUnknown.status).toBe(409)
      expect((inFlightUnknown.body['error'] as Record<string, unknown>)['code']).toBe('IDEMPOTENCY_IN_FLIGHT')
      // Confirm patrol run was NOT permanently stamped FAILED while turn is unsettled
      expect((await replicaB.store.patrolRuns.getById(claim4.record.patrolRunId))?.status).toBe('IN_PROGRESS')
    } finally {
      finishReleaseQuota.resolve(undefined)
      await replicaA.dispose()
      await replicaB.dispose()
    }
  }, 30_000)
})
