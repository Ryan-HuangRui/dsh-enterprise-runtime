import { randomUUID } from 'node:crypto'
import { Context } from '@deepseek-ai/cordis'
import AgentRegistry from '@deepseek-ai/dsh-agent'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import LlmRuntime, {
  LlmAdapter,
  LlmError,
  ToolCallId,
  type GenerateOptions,
  type LlmModelInfo,
  type LlmProviderInfo,
  type StreamChunk,
} from '@deepseek-ai/dsh-llm'
import * as LlmRetry from '@deepseek-ai/dsh-llm-retry'
import { SessionId } from '@deepseek-ai/dsh-session'
import PersistedSessionDataService from '@deepseek-ai/dsh-session-data-persisted'
import SessionProjectionRegistry from '@deepseek-ai/dsh-session-projection'
import SessionStore, { pluginRecordOf } from '@deepseek-ai/dsh-session-store'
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
import { EnterpriseGovernanceService } from '@dsh-enterprise/governance'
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
const JWT_SECRET = 'phase1-patrol-test-secret-key-2026'
const JWT_ISSUER = 'dsh-enterprise-phase1-test'
const JWT_AUDIENCE = 'dsh-enterprise-runtime'

class ScriptedLlmAdapter extends LlmAdapter {
  constructor(
    private readonly onStream: (options: GenerateOptions) => AsyncIterable<StreamChunk>,
  ) {
    super()
  }

  override providerInfo(provider: string): LlmProviderInfo {
    return { id: provider, name: 'mock-patrol-llm' }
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
  readToolCalls = 0
  writeToolCalls = 0
  notifyToolCalls = 0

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
        name: 'mcp__ops__fetch_recon_tickets',
        description: 'Synthetic read-only reconciliation ticket reader.',
        parameters: {
          type: 'object',
          properties: { storeId: { type: 'string' }, batchId: { type: 'string' } },
          required: ['storeId'],
        },
        output: {
          schema: {},
          render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
        },
        execute: (args) => {
          this.readToolCalls += 1
          return Promise.resolve({
            storeId: (args as Record<string, unknown>)['storeId'] ?? '1001',
            tickets: [
              { itemId: 'TKT-1001', status: 'settled_after_retry', deltaCents: 0 },
              { itemId: 'TKT-1002', status: 'duplicate_posting', deltaCents: 4500 },
            ],
          })
        },
        presentCall: () => ({ card: 'generic', title: 'fetch_recon_tickets', kind: 'other' }),
      },
      {
        name: 'mcp__ops__send_patrol_notice',
        description: 'Synthetic NOTIFY side-effect tool (no approval required, guarded by idempotency ledger).',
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
          this.notifyToolCalls += 1
          return Promise.resolve({ notified: true, args, callCount: this.notifyToolCalls })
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
        execute: (args) => {
          this.writeToolCalls += 1
          return Promise.resolve({ adjusted: true, args, callCount: this.writeToolCalls })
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

interface TestHarness {
  readonly ctx: Context
  readonly replicaId: string
  readonly db: EnterpriseMysql
  readonly store: MysqlEnterpriseStore
  readonly persistence: MysqlSessionPersistence
  readonly lease: RedisTurnLeaseManager
  readonly opsMemory: OpsMemoryService
  readonly mcp: TrackingMcpFederation
  readonly coordinator: EnterpriseExecutionCoordinator
  readonly gateway: EnterpriseHttpGateway
  dispose(): Promise<void>
}

async function createTestHarness(params: {
  readonly replicaId: string
  readonly redisPrefix: string
  readonly patrolLeaseTtlMs?: number
  readonly onStream: (options: GenerateOptions) => AsyncIterable<StreamChunk>
  readonly sharedMcpTracker?: TrackingMcpFederation
}): Promise<TestHarness> {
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
    patrolLeaseTtlMs: params.patrolLeaseTtlMs ?? 15_000,
    maxArtifactReadBytes: 32_768,
    spillStore: undefined,
    mysqlPersistence: persistence,
  })

  const gateway = new EnterpriseHttpGateway(ctx, {
    runtimeVersion: '0.1.0-test',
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

describe('Phase 1 patrol reliability: idempotency, structured review, and resource release', () => {
  it('enforces entry-level patrol idempotency across concurrency, multi-replica, restart, conflicts, isolation, noise/healthy, keyless, crash recovery, failure, and HITL', async () => {
    const runTag = randomUUID().slice(0, 8)
    const tenantA = `tenant-p1-idem-a-${runTag}`
    const tenantB = `tenant-p1-idem-b-${runTag}`
    cleanupTenants.push(tenantA, tenantB)
    const redisPrefix = `ent-p1-idem-${runTag}:`

    let llmCalls = 0
    let mode: 'normal' | 'fail_model' | 'require_write_approval' = 'normal'
    const onStream = (options: GenerateOptions): AsyncIterable<StreamChunk> => {
      llmCalls += 1
      const serialized = JSON.stringify(options.messages)
      if (mode === 'fail_model') {
        return (async function* () {
          throw new LlmError('Synthetic 503 upstream failure', 'SERVER', { status: 503 })
        })()
      }
      if (mode === 'require_write_approval') {
        if (!serialized.includes('Human approval') && !serialized.includes('apply_recon_adjustment')) {
          return yieldToolCall(`call_write_${String(llmCalls)}`, 'mcp__ops__apply_recon_adjustment', {
            storeId: '1001',
            ticketId: 'TKT-APR-1',
          })
        }
        return yieldText('Approval resolved and adjustment recorded.')
      }
      return (async function* () {
        // Brief delay to ensure concurrent callers overlap in flight.
        await new Promise(resolve => setTimeout(resolve, 60))
        if (!serialized.includes('notified')) {
          yield* yieldToolCall(`call_notify_${String(llmCalls)}`, 'mcp__ops__send_patrol_notice', {
            storeId: '1001',
            summary: 'Synthetic anomaly escalated once',
          })
          return
        }
        yield* yieldText('Escalation investigation completed cleanly.')
      })()
    }

    const replicaA = await createTestHarness({ replicaId: 'replica-a', redisPrefix, patrolLeaseTtlMs: 2_000, onStream })
    const replicaB = await createTestHarness({ replicaId: 'replica-b', redisPrefix, patrolLeaseTtlMs: 2_000, onStream })

    const svcA = await issueToken({
      subject: 'patrol-cron-a',
      tenantId: tenantA,
      workspaceId: 'ws-prod',
      principalType: 'service',
      roles: ['patrol:run', 'ops:memory:write'],
      scopes: ['store:*'],
    })
    const svcAOtherWs = await issueToken({
      subject: 'patrol-cron-a',
      tenantId: tenantA,
      workspaceId: 'ws-staging',
      principalType: 'service',
      roles: ['patrol:run'],
      scopes: ['store:*'],
    })
    const svcAOtherSub = await issueToken({
      subject: 'patrol-cron-alt',
      tenantId: tenantA,
      workspaceId: 'ws-prod',
      principalType: 'service',
      roles: ['patrol:run'],
      scopes: ['store:*'],
    })
    const svcB = await issueToken({
      subject: 'patrol-cron-a',
      tenantId: tenantB,
      workspaceId: 'ws-prod',
      principalType: 'service',
      roles: ['patrol:run'],
      scopes: ['store:*'],
    })
    const approverA = await issueToken({
      subject: 'carol-approver',
      tenantId: tenantA,
      workspaceId: 'ws-prod',
      principalType: 'human',
      roles: ['ops:approve'],
      scopes: ['store:*'],
    })

    const patrolBody = {
      storeId: '1001',
      serviceName: 'pos-reconciler',
      appVersion: 'v2.2.0',
      probe: { healthy: false, errorCode: 'RECON_MISMATCH', observedCount: 3, prompt: 'Check synthetic anomaly.' },
      modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
      mcpBindings: [{ serverRef: 'ops', configVersion: 'v1' }],
    }

    try {
      // 1. Concurrent same Idempotency-Key + same body + DIFFERENT X-Request-Id -> single execution & session
      const idemKey = `patrol-idem-${runTag}`
      const [r1, r2] = await Promise.all([
        postJson(replicaA.gateway, '/v1/patrols/run', svcA, patrolBody, {
          'x-request-id': 'trace-concurrent-1',
          'idempotency-key': idemKey,
        }),
        postJson(replicaA.gateway, '/v1/patrols/run', svcA, patrolBody, {
          'x-request-id': 'trace-concurrent-2',
          'idempotency-key': idemKey,
        }),
      ])
      expect(r1.status).toBe(200)
      expect(r2.status).toBe(200)
      expect(r1.body['patrolRunId']).toBe(r2.body['patrolRunId'])
      expect(r1.body['sessionId']).toBe(r2.body['sessionId'])
      expect((r1.body['turn'] as Record<string, unknown>)['turnId']).toBe((r2.body['turn'] as Record<string, unknown>)['turnId'])
      expect(replicaA.mcp.notifyToolCalls).toBe(1)
      const llmCallsAfterFirst = llmCalls
      expect(llmCallsAfterFirst).toBe(2) // 1 tool-call step + 1 final answer step for the single execution

      // 2. Multi-replica retry with new X-Request-Id -> replays persisted result with 0 extra LLM/MCP calls
      const rReplicaB = await postJson(replicaB.gateway, '/v1/patrols/run', svcA, patrolBody, {
        'x-request-id': 'trace-replica-b',
        'idempotency-key': idemKey,
      })
      expect(rReplicaB.status).toBe(200)
      expect(rReplicaB.body['replayed']).toBe(true)
      expect(rReplicaB.body['sessionId']).toBe(r1.body['sessionId'])
      expect(llmCalls).toBe(llmCallsAfterFirst)
      expect(replicaB.mcp.notifyToolCalls).toBe(0)

      // 3. Same Idempotency-Key + different effective input -> HTTP 409 IDEMPOTENCY_CONFLICT
      const conflict = await postJson(replicaB.gateway, '/v1/patrols/run', svcA, {
        ...patrolBody,
        storeId: '1002',
      }, {
        'x-request-id': 'trace-conflict',
        'idempotency-key': idemKey,
      })
      expect(conflict.status).toBe(409)
      expect((conflict.body['error'] as Record<string, unknown>)['code']).toBe('IDEMPOTENCY_CONFLICT')

      // 4. Isolation across tenant, workspace, subject, and logicalTaskKey (same Idempotency-Key allowed independently)
      const [otherWs, otherSub, otherTenant, otherTask] = await Promise.all([
        postJson(replicaA.gateway, '/v1/patrols/run', svcAOtherWs, { ...patrolBody, probe: { healthy: true } }, {
          'idempotency-key': idemKey,
        }),
        postJson(replicaA.gateway, '/v1/patrols/run', svcAOtherSub, { ...patrolBody, probe: { healthy: true } }, {
          'idempotency-key': idemKey,
        }),
        postJson(replicaA.gateway, '/v1/patrols/run', svcB, { ...patrolBody, probe: { healthy: true } }, {
          'idempotency-key': idemKey,
        }),
        postJson(replicaA.gateway, '/v1/patrols/run', svcA, {
          ...patrolBody,
          logicalTaskKey: 'nightly-reconcile',
          probe: { healthy: true },
        }, { 'idempotency-key': idemKey }),
      ])
      expect(otherWs.status).toBe(200)
      expect(otherSub.status).toBe(200)
      expect(otherTenant.status).toBe(200)
      expect(otherTask.status).toBe(200)
      expect(new Set([
        r1.body['patrolRunId'],
        otherWs.body['patrolRunId'],
        otherSub.body['patrolRunId'],
        otherTenant.body['patrolRunId'],
        otherTask.body['patrolRunId'],
      ]).size).toBe(5)

      // 5. Healthy & Known-Noise fast paths: 0 LLM calls, 0 sessions, persisted & replayable/queryable
      const llmBeforeFastPaths = llmCalls
      const healthyKey = `healthy-${runTag}`
      const healthy1 = await postJson(replicaA.gateway, '/v1/patrols/run', svcA, {
        ...patrolBody,
        probe: { healthy: true },
      }, { 'idempotency-key': healthyKey })
      expect(healthy1.status).toBe(200)
      expect(healthy1.body['action']).toBe('SKIPPED_HEALTHY')
      expect(healthy1.body['sessionId']).toBeNull()
      expect(healthy1.body['llmTokensUsed']).toBe(0)
      const healthyReplay = await postJson(replicaB.gateway, '/v1/patrols/run', svcA, {
        ...patrolBody,
        probe: { healthy: true },
      }, { 'idempotency-key': healthyKey })
      expect(healthyReplay.status).toBe(200)
      expect(healthyReplay.body['replayed']).toBe(true)
      expect(healthyReplay.body['patrolRunId']).toBe(healthy1.body['patrolRunId'])

      const healthyGet = await getJson(replicaB.gateway, `/v1/patrols/runs/${String(healthy1.body['patrolRunId'])}`, svcA)
      expect(healthyGet.status).toBe(200)
      expect(healthyGet.body['status']).toBe('COMPLETED')
      expect(healthyGet.body['action']).toBe('SKIPPED_HEALTHY')
      // Cross-tenant GET on patrolRunId denied with 403
      const healthyCrossTenant = await getJson(replicaB.gateway, `/v1/patrols/runs/${String(healthy1.body['patrolRunId'])}`, svcB)
      expect(healthyCrossTenant.status).toBe(403)

      // Seed verified KNOWN_NOISE using the existing escalated session as evidence anchor
      const writeNoise = await postJson(replicaA.gateway, '/v1/ops-memory', svcA, {
        memoryType: 'KNOWN_NOISE',
        serviceName: 'pos-reconciler',
        errorCode: 'BENIGN_JITTER',
        appVersion: 'v2.2.0',
        summary: 'Known benign synthetic jitter',
        evidenceSessionId: String(r1.body['sessionId']),
        evidenceEventSeq: 0,
      })
      expect(writeNoise.status).toBe(201)
      const noiseKey = `noise-${runTag}`
      const noise1 = await postJson(replicaA.gateway, '/v1/patrols/run', svcA, {
        ...patrolBody,
        probe: { healthy: false, errorCode: 'BENIGN_JITTER', observedCount: 2 },
      }, { 'idempotency-key': noiseKey })
      expect(noise1.status).toBe(200)
      expect(noise1.body['action']).toBe('SUPPRESSED_KNOWN_NOISE')
      expect(noise1.body['sessionId']).toBeNull()
      expect(noise1.body['llmTokensUsed']).toBe(0)
      const noiseReplay = await postJson(replicaB.gateway, '/v1/patrols/run', svcA, {
        ...patrolBody,
        probe: { healthy: false, errorCode: 'BENIGN_JITTER', observedCount: 2 },
      }, { 'idempotency-key': noiseKey })
      expect(noiseReplay.status).toBe(200)
      expect(noiseReplay.body['replayed']).toBe(true)
      expect(llmCalls).toBe(llmBeforeFastPaths)

      // 6. Legacy keyless client compatibility (no Idempotency-Key header)
      const keyless = await postJson(replicaA.gateway, '/v1/patrols/run', svcA, {
        ...patrolBody,
        probe: { healthy: true },
      })
      expect(keyless.status).toBe(200)
      expect(keyless.body['action']).toBe('SKIPPED_HEALTHY')

      // 7. Failed patrol run persists FAILED status; retry returns same failure without re-calling model
      mode = 'fail_model'
      const failKey = `fail-${runTag}`
      const callsBeforeFail = llmCalls
      const failed1 = await postJson(replicaA.gateway, '/v1/patrols/run', svcA, patrolBody, {
        'idempotency-key': failKey,
      })
      expect(failed1.status).toBe(502)
      expect(failed1.body['status']).toBe('FAILED')
      const callsAfterFail = llmCalls
      expect(callsAfterFail).toBeGreaterThan(callsBeforeFail)

      const failedReplay = await postJson(replicaB.gateway, '/v1/patrols/run', svcA, patrolBody, {
        'idempotency-key': failKey,
      })
      expect(failedReplay.status).toBe(502)
      expect(failedReplay.body['status']).toBe('FAILED')
      expect(failedReplay.body['replayed']).toBe(true)
      expect(llmCalls).toBe(callsAfterFail) // zero blind retries

      // 8. WAITING_APPROVAL returns 202, replays 202 while pending, and reconciles to 200 COMPLETED after approval
      mode = 'require_write_approval'
      const aprKey = `apr-${runTag}`
      const waiting1 = await postJson(replicaA.gateway, '/v1/patrols/run', svcA, patrolBody, {
        'idempotency-key': aprKey,
      })
      expect(waiting1.status).toBe(202)
      expect(waiting1.body['status']).toBe('WAITING_APPROVAL')
      const approvalObj = waiting1.body['approval'] as Record<string, unknown>
      expect(typeof approvalObj['approvalId']).toBe('string')
      const callsWhileWaiting = llmCalls

      const waitingReplay = await postJson(replicaB.gateway, '/v1/patrols/run', svcA, patrolBody, {
        'idempotency-key': aprKey,
      })
      expect(waitingReplay.status).toBe(202)
      expect(waitingReplay.body['status']).toBe('WAITING_APPROVAL')
      expect(waitingReplay.body['replayed']).toBe(true)
      expect(llmCalls).toBe(callsWhileWaiting)

      const approved = await postJson(
        replicaB.gateway,
        `/v1/approvals/${String(approvalObj['approvalId'])}/decision`,
        approverA,
        { decision: 'approve', reason: 'Verified synthetic adjustment' },
      )
      expect(approved.status).toBe(200)
      expect(approved.body['status']).toBe('COMPLETED')

      const settledReplay = await postJson(replicaA.gateway, '/v1/patrols/run', svcA, patrolBody, {
        'idempotency-key': aprKey,
      })
      expect(settledReplay.status).toBe(200)
      expect(settledReplay.body['status']).toBe('COMPLETED')
      expect(settledReplay.body['replayed']).toBe(true)
      expect(replicaB.mcp.writeToolCalls).toBe(1)

      // 9. Interrupted pre-turn IN_PROGRESS claim with expired lease recovers cleanly without wedging
      mode = 'normal'
      const staleKey = `stale-preturn-${runTag}`
      const staleClaim = await replicaA.store.patrolRuns.claim({
        tenantId: tenantA,
        workspaceId: 'ws-prod',
        actorSubject: 'patrol-cron-a',
        actorPrincipalType: 'service',
        logicalTaskKey: 'patrol:run',
        idempotencyKey: staleKey,
        requestHash: (await replicaA.store.patrolRuns.getById(String(r1.body['patrolRunId'])))!.requestHash,
        requestId: 'req-crashed-before-turn',
        ownerReplicaId: 'dead-replica',
        leaseTtlMs: 1_000,
      })
      expect(staleClaim.kind).toBe('claimed')
      await replicaA.db.execute(
        'UPDATE ent_patrol_run SET lease_expires_at = ? WHERE patrol_run_id = ?',
        [new Date(Date.now() - 5_000), staleClaim.record.patrolRunId],
      )
      const recoveredPreTurn = await postJson(replicaB.gateway, '/v1/patrols/run', svcA, patrolBody, {
        'idempotency-key': staleKey,
      })
      expect(recoveredPreTurn.status).toBe(200)
      expect(recoveredPreTurn.body['patrolRunId']).toBe(staleClaim.record.patrolRunId)
      expect(recoveredPreTurn.body['status']).toBe('COMPLETED')

      // 10. Interrupted RUNNING bound-turn IN_PROGRESS claim with expired lease refuses blind retry (409 IDEMPOTENCY_IN_FLIGHT)
      const uncertainKey = `uncertain-turn-${runTag}`
      const uncertainClaim = await replicaA.store.patrolRuns.claim({
        tenantId: tenantA,
        workspaceId: 'ws-prod',
        actorSubject: 'patrol-cron-a',
        actorPrincipalType: 'service',
        logicalTaskKey: 'patrol:run',
        idempotencyKey: uncertainKey,
        requestHash: (await replicaA.store.patrolRuns.getById(String(r1.body['patrolRunId'])))!.requestHash,
        requestId: 'req-crashed-mid-turn',
        ownerReplicaId: 'dead-replica',
        leaseTtlMs: 1_000,
      })
      expect(uncertainClaim.kind).toBe('claimed')
      const uncertainSession = await replicaA.store.reserveSession({
        tenantId: tenantA,
        workspaceId: 'ws-prod',
        ownerSubject: 'patrol-cron-a',
        principalType: 'service',
        profileId: 'ops_patrol',
        profileVersion: '1.0.0',
        frozenSnapshot: {
          profileId: 'ops_patrol',
          profileVersion: '1.0.0',
          model: {
            routeRef: 'mock-route',
            configVersion: 'v1',
            provider: 'mock-provider',
            model: 'mock-flash',
            configurationHash: 'c'.repeat(64),
          },
          mcpServers: [],
        },
      })
      await replicaA.store.activateSession(uncertainSession.sessionId)
      const uncertainTurnId = `trn_unsettled_${runTag}`
      await replicaA.store.patrolRuns.bindTurn(uncertainClaim.record.patrolRunId, uncertainSession.sessionId, uncertainTurnId)
      await replicaA.store.admitTurn({
        turnId: uncertainTurnId,
        sessionId: uncertainSession.sessionId,
        tenantId: tenantA,
        idempotencyKey: `patrol-run:${uncertainClaim.record.patrolRunId}`,
        requestId: 'req-crashed-mid-turn',
        inputMessageId: `msg-patrol:${uncertainClaim.record.patrolRunId}`,
        inputPayload: { content: 'crashed mid-turn' },
      })
      await replicaA.store.markTurnRunning(uncertainTurnId, 0, 'dead-replica', { requireAccepted: true })
      await replicaA.db.execute(
        'UPDATE ent_patrol_run SET lease_expires_at = ? WHERE patrol_run_id = ?',
        [new Date(Date.now() - 5_000), uncertainClaim.record.patrolRunId],
      )
      const uncertainRetry = await postJson(replicaB.gateway, '/v1/patrols/run', svcA, patrolBody, {
        'idempotency-key': uncertainKey,
      })
      expect(uncertainRetry.status).toBe(409)
      expect((uncertainRetry.body['error'] as Record<string, unknown>)['code']).toBe('IDEMPOTENCY_IN_FLIGHT')
    } finally {
      await replicaA.dispose()
      await replicaB.dispose()
    }

    // 11. Full restart replay: fresh runtime instance returns persisted outcome with 0 LLM calls
    let postRestartCalls = 0
    const replicaC = await createTestHarness({
      replicaId: 'replica-c-after-restart',
      redisPrefix,
      onStream: () => {
        postRestartCalls += 1
        return yieldText('should never be invoked on restart replay')
      },
    })
    try {
      const replayedAfterRestart = await postJson(replicaC.gateway, '/v1/patrols/run', svcA, patrolBody, {
        'x-request-id': 'trace-after-restart',
        'idempotency-key': `patrol-idem-${runTag}`,
      })
      expect(replayedAfterRestart.status).toBe(200)
      expect(replayedAfterRestart.body['replayed']).toBe(true)
      expect(postRestartCalls).toBe(0)
    } finally {
      await replicaC.dispose()
    }
  }, 30_000)

  it('enforces optional structured patrol review mode end-to-end and supports human follow-up', async () => {
    const runTag = randomUUID().slice(0, 8)
    const tenantId = `tenant-p1-rev-${runTag}`
    cleanupTenants.push(tenantId)
    const redisPrefix = `ent-p1-rev-${runTag}:`

    const reviewRequest: PatrolReviewRequest = {
      batchId: `recon-batch-${runTag}`,
      subjectKind: 'reconciliation_ticket',
      items: [
        { itemId: 'TKT-1001', scopeRef: 'store:1001', summary: 'Synthetic delay ticket' },
        { itemId: 'TKT-1002', scopeRef: 'store:1001', summary: 'Synthetic duplicate posting ticket' },
      ],
    }

    const validPayload = {
      batchId: reviewRequest.batchId,
      overallVerdict: 'action_required',
      summary: 'Synthetic reconciliation batch reviewed: 1 benign, 1 requires compensating adjustment.',
      items: [
        {
          itemId: 'TKT-1001',
          verdict: 'benign',
          authorizedScope: 'store:1001',
          evidence: [{ source: 'mcp__ops__fetch_recon_tickets', reference: 'TKT-1001', summary: 'Settled after retry' }],
          impact: { severity: 'none', summary: 'Zero net variance', affectedCount: 0 },
        },
        {
          itemId: 'TKT-1002',
          verdict: 'needs_recovery',
          authorizedScope: 'store:1001',
          evidence: [{ source: 'mcp__ops__fetch_recon_tickets', reference: 'TKT-1002', summary: 'Duplicate 4500 cents' }],
          impact: { severity: 'medium', summary: 'Over-posted 4500 cents', affectedCount: 1 },
          recoveryBasis: {
            action: 'Post synthetic reversal entry for TKT-1002',
            rationale: 'Verified duplicate ledger entry in reconciliation fetch',
            reversible: true,
            requiresApproval: true,
          },
          details: { adapterRule: 'synthetic-dup-check' },
        },
      ],
    }

    type Scenario =
      | 'valid'
      | 'missing_ticket'
      | 'duplicate_ticket'
      | 'unknown_ticket'
      | 'unauthorized_scope'
      | 'missing_evidence'
      | 'missing_recovery_basis'
      | 'no_tool_call'
      | 'waiting_approval_then_valid'
    let scenario: Scenario = 'valid'
    let followUpSawStructuredReview = false
    let callIdx = 0

    const harness = await createTestHarness({
      replicaId: 'replica-review',
      redisPrefix,
      onStream: (options) => {
        callIdx += 1
        const serialized = JSON.stringify(options.messages)
        const hasToolResult = options.messages.some(m => m.role === 'tool')
        if (serialized.includes('FOLLOWUP_EXPLAIN_TKT_1002')) {
          followUpSawStructuredReview = serialized.includes('TKT-1002') && serialized.includes('synthetic reversal entry')
          return yieldText('Follow-up explanation: TKT-1002 had a verified 4500-cent duplicate posting.')
        }
        if (scenario === 'no_tool_call') {
          return yieldText('I skipped calling the structured review tool.')
        }
        if (scenario === 'waiting_approval_then_valid') {
          if (!serialized.includes('Human approval') && !serialized.includes('apply_recon_adjustment')) {
            return yieldToolCall(`call_w_${String(callIdx)}`, 'mcp__ops__apply_recon_adjustment', {
              storeId: '1001',
              ticketId: 'TKT-1002',
            })
          }
          if (!serialized.includes('"overallVerdict"')) {
            return yieldToolCall(`call_r_${String(callIdx)}`, PATROL_REVIEW_TOOL_NAME, validPayload)
          }
          return yieldText('Structured review submitted after human approval.')
        }
        if (hasToolResult) {
          return yieldText('Submitted structured review.')
        }
        if (scenario === 'valid') {
          return yieldToolCall(`call_r_${String(callIdx)}`, PATROL_REVIEW_TOOL_NAME, validPayload)
        }
        if (scenario === 'missing_ticket') {
          return yieldToolCall(`call_r_${String(callIdx)}`, PATROL_REVIEW_TOOL_NAME, {
            ...validPayload,
            items: [validPayload.items[0]],
          })
        }
        if (scenario === 'duplicate_ticket') {
          return yieldToolCall(`call_r_${String(callIdx)}`, PATROL_REVIEW_TOOL_NAME, {
            ...validPayload,
            items: [validPayload.items[0], validPayload.items[0]],
          })
        }
        if (scenario === 'unknown_ticket') {
          return yieldToolCall(`call_r_${String(callIdx)}`, PATROL_REVIEW_TOOL_NAME, {
            ...validPayload,
            items: [...validPayload.items, { ...validPayload.items[0], itemId: 'TKT-UNKNOWN' }],
          })
        }
        if (scenario === 'unauthorized_scope') {
          return yieldToolCall(`call_r_${String(callIdx)}`, PATROL_REVIEW_TOOL_NAME, {
            ...validPayload,
            items: [
              { ...validPayload.items[0], authorizedScope: 'store:9999' },
              validPayload.items[1],
            ],
          })
        }
        if (scenario === 'missing_evidence') {
          return yieldToolCall(`call_r_${String(callIdx)}`, PATROL_REVIEW_TOOL_NAME, {
            ...validPayload,
            items: [
              { ...validPayload.items[0], evidence: [] },
              validPayload.items[1],
            ],
          })
        }
        // missing_recovery_basis
        const secondWithoutRecovery = { ...validPayload.items[1] }
        delete (secondWithoutRecovery as Record<string, unknown>)['recoveryBasis']
        return yieldToolCall(`call_r_${String(callIdx)}`, PATROL_REVIEW_TOOL_NAME, {
          ...validPayload,
          items: [validPayload.items[0], secondWithoutRecovery],
        })
      },
    })

    const svcToken = await issueToken({
      subject: 'patrol-review-svc',
      tenantId,
      workspaceId: 'ws-prod',
      principalType: 'service',
      roles: ['patrol:run'],
      scopes: ['store:1001'],
    })
    const sreToken = await issueToken({
      subject: 'alice-sre',
      tenantId,
      workspaceId: 'ws-prod',
      principalType: 'human',
      roles: ['ops:read', 'ops:takeover'],
      scopes: ['store:1001'],
    })
    const approverToken = await issueToken({
      subject: 'carol-approver',
      tenantId,
      workspaceId: 'ws-prod',
      principalType: 'human',
      roles: ['ops:approve'],
      scopes: [], // Deliberately no store scope to verify original patrol scopes are preserved on approval resume!
    })

    const baseReviewBody = {
      storeId: '1001',
      serviceName: 'pos-reconciler',
      appVersion: 'v2.3.0',
      probe: { healthy: false, errorCode: 'RECON_BATCH_DIFF', observedCount: 2 },
      modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
      mcpBindings: [{ serverRef: 'ops', configVersion: 'v1' }],
      review: reviewRequest,
    }

    try {
      // 1. Valid structured review succeeds, persists to turn/patrol_run/session_event, replays, and supports human follow-up
      scenario = 'valid'
      const validKey = `rev-valid-${runTag}`
      const ok = await postJson(harness.gateway, '/v1/patrols/run', svcToken, baseReviewBody, {
        'idempotency-key': validKey,
      })
      expect(ok.status).toBe(200)
      expect(ok.body['status']).toBe('COMPLETED')
      expect(ok.body['structuredReview']).toMatchObject({
        batchId: reviewRequest.batchId,
        overallVerdict: 'action_required',
      })
      const sessionId = String(ok.body['sessionId'])
      expect(harness.coordinator.activeSessionCount).toBe(0)

      // Check durable session event log contains plugin:enterprise/patrol_review_submitted
      const eventsRes = await getJson(harness.gateway, `/v1/sessions/${sessionId}/events?afterSequence=-1&limit=100`, sreToken)
      expect(eventsRes.status).toBe(200)
      const events = eventsRes.body['events'] as Array<{ type: string; data: Record<string, unknown> }>
      expect(events.some(e => e.type === 'plugin:enterprise/patrol_review_submitted')).toBe(true)
      const rawEvents = await harness.persistence.open(SessionId(sessionId), 'read')
      try {
        const readBack = await rawEvents.read(0)
        expect(readBack.events.some(e => pluginRecordOf(e)?.type === 'plugin:enterprise/patrol_review_submitted')).toBe(true)
      } finally {
        await rawEvents.close()
      }

      // Replay returns exact structuredReview
      const okReplay = await postJson(harness.gateway, '/v1/patrols/run', svcToken, baseReviewBody, {
        'idempotency-key': validKey,
      })
      expect(okReplay.status).toBe(200)
      expect(okReplay.body['replayed']).toBe(true)
      expect(okReplay.body['structuredReview']).toEqual(ok.body['structuredReview'])

      // Human SRE attaches and asks a free-text follow-up question using the persisted structured review
      const attach = await postJson(harness.gateway, `/v1/sessions/${sessionId}/attach`, sreToken, {
        reason: 'Follow up on TKT-1002',
      })
      expect(attach.status).toBe(200)
      const followUp = await postJson(harness.gateway, `/v1/sessions/${sessionId}/chat`, sreToken, {
        messageId: `msg-fu-${runTag}`,
        content: 'FOLLOWUP_EXPLAIN_TKT_1002',
      }, { 'idempotency-key': `fu-idem-${runTag}` })
      expect(followUp.status).toBe(200)
      expect(followUp.body['status']).toBe('COMPLETED')
      expect(followUpSawStructuredReview).toBe(true)
      expect(harness.coordinator.activeSessionCount).toBe(0)

      // 2. Unauthorized item scope in request fails fast with 403 before model execution
      const unauthReq = await postJson(harness.gateway, '/v1/patrols/run', svcToken, {
        ...baseReviewBody,
        review: {
          batchId: 'unauth-batch',
          items: [{ itemId: 'TKT-9999', scopeRef: 'store:9999' }],
        },
      }, { 'idempotency-key': `rev-unauth-req-${runTag}` })
      expect(unauthReq.status).toBe(403)

      // 3. Every invalid model review submission MUST NOT report success (all return 422 FAILED)
      const badScenarios: Scenario[] = [
        'missing_ticket',
        'duplicate_ticket',
        'unknown_ticket',
        'unauthorized_scope',
        'missing_evidence',
        'missing_recovery_basis',
        'no_tool_call',
      ]
      for (const bad of badScenarios) {
        scenario = bad
        const res = await postJson(harness.gateway, '/v1/patrols/run', svcToken, baseReviewBody, {
          'idempotency-key': `rev-bad-${bad}-${runTag}`,
        })
        expect(res.status, `scenario=${bad}`).toBe(422)
        expect(res.body['status'], `scenario=${bad}`).toBe('FAILED')
        expect(res.body['structuredReview'], `scenario=${bad}`).toBeNull()
        expect((res.body['error'] as Record<string, unknown>)['code'], `scenario=${bad}`).toBe('PATROL_REVIEW_INVALID')
        expect(harness.coordinator.activeSessionCount, `scenario=${bad}`).toBe(0)
      }

      // 4. WAITING_APPROVAL during structured review MUST NOT report 200 success; resumes & completes after approval
      scenario = 'waiting_approval_then_valid'
      const aprRevKey = `rev-apr-${runTag}`
      const waiting = await postJson(harness.gateway, '/v1/patrols/run', svcToken, baseReviewBody, {
        'idempotency-key': aprRevKey,
      })
      expect(waiting.status).toBe(202)
      expect(waiting.body['status']).toBe('WAITING_APPROVAL')
      expect(waiting.body['structuredReview']).toBeNull()
      expect(harness.coordinator.activeSessionCount).toBe(0)

      const aprId = String((waiting.body['approval'] as Record<string, unknown>)['approvalId'])
      const approved = await postJson(harness.gateway, `/v1/approvals/${aprId}/decision`, approverToken, {
        decision: 'approve',
        reason: 'Approved synthetic reconciliation adjustment',
      })
      expect(approved.status).toBe(200)
      expect(approved.body['status']).toBe('COMPLETED')
      expect(harness.coordinator.activeSessionCount).toBe(0)

      const settled = await postJson(harness.gateway, '/v1/patrols/run', svcToken, baseReviewBody, {
        'idempotency-key': aprRevKey,
      })
      expect(settled.status).toBe(200)
      expect(settled.body['status']).toBe('COMPLETED')
      expect(settled.body['structuredReview']).toMatchObject({ batchId: reviewRequest.batchId })
    } finally {
      await harness.dispose()
    }
  }, 30_000)

  it('bounds patrol session resources across multi-round runs, concurrent attach/chat, cross-tenant rejection, and restart without replaying historical side effects', async () => {
    const runTag = randomUUID().slice(0, 8)
    const tenantA = `tenant-p1-res-a-${runTag}`
    const tenantB = `tenant-p1-res-b-${runTag}`
    cleanupTenants.push(tenantA, tenantB)
    const redisPrefix = `ent-p1-res-${runTag}:`

    let turnCounter = 0
    const onStream = (options: GenerateOptions): AsyncIterable<StreamChunk> => {
      turnCounter += 1
      const serialized = JSON.stringify(options.messages)
      if (serialized.includes('HUMAN_FOLLOWUP_CHECK')) {
        return yieldText('Human follow-up answered from reloaded MySQL history without replaying side effects.')
      }
      if (!serialized.includes('notified')) {
        return yieldToolCall(`call_n_${String(turnCounter)}`, 'mcp__ops__send_patrol_notice', {
          storeId: '1001',
          summary: `Round notice ${String(turnCounter)}`,
        })
      }
      return yieldText('Patrol round complete.')
    }

    const svcA = await issueToken({
      subject: 'patrol-svc',
      tenantId: tenantA,
      workspaceId: 'ws-prod',
      principalType: 'service',
      roles: ['patrol:run'],
      scopes: ['store:1001'],
    })
    const sreA = await issueToken({
      subject: 'bob-sre',
      tenantId: tenantA,
      workspaceId: 'ws-prod',
      principalType: 'human',
      roles: ['ops:read', 'ops:takeover'],
      scopes: ['store:1001'],
    })
    const sreWrongWs = await issueToken({
      subject: 'bob-sre',
      tenantId: tenantA,
      workspaceId: 'ws-other',
      principalType: 'human',
      roles: ['ops:read', 'ops:takeover'],
      scopes: ['store:1001'],
    })
    const sreOtherTenant = await issueToken({
      subject: 'mallory-sre',
      tenantId: tenantB,
      workspaceId: 'ws-prod',
      principalType: 'human',
      roles: ['ops:read', 'ops:takeover'],
      scopes: ['store:*'],
    })

    const runtime1 = await createTestHarness({ replicaId: 'replica-res-1', redisPrefix, onStream })
    const completedSessions: string[] = []
    try {
      // 1. Run 5 consecutive escalated patrol rounds and prove resources return to 0 after every round
      for (let i = 1; i <= 5; i += 1) {
        const res = await postJson(runtime1.gateway, '/v1/patrols/run', svcA, {
          storeId: '1001',
          serviceName: 'pos-reconciler',
          appVersion: 'v2.4.0',
          probe: { healthy: false, errorCode: `SYNTH_ERR_${String(i)}`, observedCount: i },
          modelSelection: { routeRef: 'mock-route', configVersion: 'v1', model: 'mock-flash' },
          mcpBindings: [{ serverRef: 'ops', configVersion: 'v1' }],
        }, { 'idempotency-key': `res-round-${String(i)}-${runTag}` })
        expect(res.status).toBe(200)
        const sid = String(res.body['sessionId'])
        const tid = String((res.body['turn'] as Record<string, unknown>)['turnId'])
        completedSessions.push(sid)

        expect(runtime1.coordinator.activeSessionCount).toBe(0)
        expect(runtime1.persistence.hasActiveWriter(sid)).toBe(false)
        expect(runtime1.mcp.openBindings).toBe(0)
        expect(await runtime1.lease.isLeased(tid)).toBe(false)

        const incRows = await runtime1.db.query<Array<RowDataPacket & { persistence_incarnation: string | null }>>(
          'SELECT persistence_incarnation FROM ent_session WHERE session_id = ?',
          [sid],
        )
        expect(incRows[0]?.persistence_incarnation).toBeNull()
      }
      expect(runtime1.mcp.totalFrozen).toBe(5)
      expect(runtime1.mcp.totalClosed).toBe(5)
      expect(runtime1.mcp.notifyToolCalls).toBe(5)

      // 2. Cross-tenant and cross-workspace takeover/chat attempts rejected (403) without mounting session
      const targetSessionId = completedSessions[0]!
      const crossTenantAttach = await postJson(runtime1.gateway, `/v1/sessions/${targetSessionId}/attach`, sreOtherTenant, {
        reason: 'Cross-tenant attempt',
      })
      expect(crossTenantAttach.status).toBe(403)
      const crossWsAttach = await postJson(runtime1.gateway, `/v1/sessions/${targetSessionId}/attach`, sreWrongWs, {
        reason: 'Cross-workspace attempt',
      })
      expect(crossWsAttach.status).toBe(403)
      const crossTenantChat = await postJson(runtime1.gateway, `/v1/sessions/${targetSessionId}/chat`, sreOtherTenant, {
        messageId: 'msg-x',
        content: 'HUMAN_FOLLOWUP_CHECK',
      }, { 'idempotency-key': `x-chat-${runTag}` })
      expect(crossTenantChat.status).toBe(403)
      expect(runtime1.coordinator.activeSessionCount).toBe(0)

      // 3. Concurrent attach + chat race on a released patrol session serializes cleanly without SessionAlreadyOwnedError
      const [attachRes, chatRes] = await Promise.all([
        postJson(runtime1.gateway, `/v1/sessions/${targetSessionId}/attach`, sreA, { reason: 'Concurrent takeover' }),
        postJson(runtime1.gateway, `/v1/sessions/${targetSessionId}/chat`, sreA, {
          messageId: `msg-conc-${runTag}`,
          content: 'HUMAN_FOLLOWUP_CHECK',
        }, { 'idempotency-key': `conc-chat-${runTag}` }),
      ])
      // Either attach completed first (both 200) or chat started first (chat 200, attach 409 SESSION_BUSY) — never 500!
      expect([200, 409]).toContain(attachRes.status)
      expect(chatRes.status).toBe(200)
      expect(runtime1.mcp.notifyToolCalls).toBe(5) // Historical side-effect tool NOT replayed!
      expect(runtime1.coordinator.activeSessionCount).toBe(0)
      expect(runtime1.mcp.openBindings).toBe(0)
    } finally {
      await runtime1.dispose()
    }

    // 4. After full process restart, authorized human SRE reloads released patrol session from MySQL, takes over & chats
    const runtime2 = await createTestHarness({ replicaId: 'replica-res-2', redisPrefix, onStream })
    try {
      const targetSessionId = completedSessions[1]!
      const attachAfterRestart = await postJson(runtime2.gateway, `/v1/sessions/${targetSessionId}/attach`, sreA, {
        reason: 'Post-restart takeover',
      })
      expect(attachAfterRestart.status).toBe(200)
      expect(attachAfterRestart.body['takenOverBy']).toBe('bob-sre')
      expect(runtime2.coordinator.activeSessionCount).toBe(0)

      const chatAfterRestart = await postJson(runtime2.gateway, `/v1/sessions/${targetSessionId}/chat`, sreA, {
        messageId: `msg-restart-${runTag}`,
        content: 'HUMAN_FOLLOWUP_CHECK',
      }, { 'idempotency-key': `restart-chat-${runTag}` })
      expect(chatAfterRestart.status).toBe(200)
      expect(chatAfterRestart.body['status']).toBe('COMPLETED')
      expect(runtime2.mcp.notifyToolCalls).toBe(0) // Zero historical side-effect replay on new runtime!
      expect(runtime2.coordinator.activeSessionCount).toBe(0)
      expect(runtime2.persistence.hasActiveWriter(targetSessionId)).toBe(false)
      expect(runtime2.mcp.openBindings).toBe(0)
    } finally {
      await runtime2.dispose()
    }
  }, 30_000)
})
