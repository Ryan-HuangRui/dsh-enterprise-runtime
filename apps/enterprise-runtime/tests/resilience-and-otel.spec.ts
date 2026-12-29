import { randomUUID } from 'node:crypto'
import { createServer, type Server } from 'node:http'
import { Context } from '@deepseek-ai/cordis'
import AgentRegistry from '@deepseek-ai/dsh-agent'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import LlmRuntime, {
  createUserMessage,
  LlmAdapter,
  LlmError,
  type GenerateOptions,
  type LlmModelInfo,
  type LlmProviderInfo,
  type StreamChunk,
} from '@deepseek-ai/dsh-llm'
import * as LlmRetry from '@deepseek-ai/dsh-llm-retry'
import OTel from '@deepseek-ai/dsh-otel'
import { SessionId, type SessionEvent } from '@deepseek-ai/dsh-session'
import PersistedSessionDataService from '@deepseek-ai/dsh-session-data-persisted'
import SessionProjectionRegistry from '@deepseek-ai/dsh-session-projection'
import SessionStore, { pluginRecordOf } from '@deepseek-ai/dsh-session-store'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import ToolRuntime from '@deepseek-ai/dsh-tools'
import {
  EnterpriseCatalogService,
  EnterpriseModelResolver,
  type NacosConfigClient,
} from '@dsh-enterprise/catalog-nacos'
import { recordModelFallback } from '@dsh-enterprise/governance'
import { EnterpriseMysql, MysqlSessionPersistence } from '@dsh-enterprise/store-mysql'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { EnterpriseTelemetryService } from '../src/telemetry.ts'

const MYSQL_URI = process.env.ENT_TEST_MYSQL_URI
  ?? 'mysql://ent_runtime:ent_local_runtime_pw@127.0.0.1:3306/ent_runtime?allowPublicKeyRetrieval=true'

class StubAdapter extends LlmAdapter {
  constructor(
    private readonly providerId: string,
    private readonly onStream: (options: GenerateOptions) => AsyncIterable<StreamChunk>,
  ) {
    super()
  }

  override providerInfo(provider: string): LlmProviderInfo {
    return { id: provider, name: this.providerId }
  }

  override listModels(provider: string): Promise<readonly LlmModelInfo[]> {
    return Promise.resolve([{ id: 'stub', provider, name: 'stub' }])
  }

  override stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    return this.onStream(options)
  }
}

describe('Model 503 retry + cross-route fallback and OTel OTLP export', () => {
  let otlpServer: Server
  let otlpEndpoint: string
  const receivedBodies: string[] = []

  beforeAll(async () => {
    otlpServer = createServer((req, res) => {
      const chunks: Buffer[] = []
      req.on('data', (c: Buffer) => { chunks.push(c) })
      req.on('end', () => {
        receivedBodies.push(Buffer.concat(chunks).toString('utf8'))
        res.writeHead(200, { 'content-type': 'application/json' }).end('{}')
      })
    })
    await new Promise<void>((resolve) => { otlpServer.listen(0, '127.0.0.1', resolve) })
    const addr = otlpServer.address()
    if (addr === null || typeof addr === 'string') throw new Error('Failed to bind OTLP collector')
    otlpEndpoint = `http://127.0.0.1:${String(addr.port)}/v1/logs`
  })

  afterAll(async () => {
    await new Promise<void>((resolve) => { otlpServer.close(() => { resolve() }) })
  })

  it('retries 503 on primary via dsh-llm-retry, fails over to backup route, persists audit, and exports sanitized OTLP', async () => {
    const ctx = new Context()
    let primaryAttempts = 0
    let backupAttempts = 0
    let backupReceivedModel = ''
    let backupReceivedProvider = ''

    const catalogJson = JSON.stringify({
      catalogVersion: 'enterprise-catalog-v1',
      modelRoutes: {
        'primary-route': {
          configVersion: 'v1',
          provider: 'primary-provider',
          baseURL: 'https://primary.invalid/v1',
          allowedModels: ['primary-chat'],
          reasoningEfforts: [],
          retry: { maxRetries: 1, initialDelayMs: 15, maxDelayMs: 30 },
          fallbackRoutes: [{ routeRef: 'backup-route', configVersion: 'v1', model: 'backup-chat' }],
          auth: { headers: { Authorization: 'Bearer primary-secret-never-export' } },
        },
        'backup-route': {
          configVersion: 'v1',
          provider: 'backup-provider',
          baseURL: 'https://backup.invalid/v1',
          allowedModels: ['backup-chat'],
          reasoningEfforts: [],
          retry: { maxRetries: 0, initialDelayMs: 15, maxDelayMs: 30 },
          auth: { headers: { Authorization: 'Bearer backup-secret-never-export' } },
        },
      },
      mcpServers: {},
    })

    const staticClient: NacosConfigClient = {
      getConfig: () => Promise.resolve(catalogJson),
      subscribe: () => () => {},
      close: () => Promise.resolve(),
    }

    try {
      const mysql = new EnterpriseMysql(ctx, { uri: MYSQL_URI, connectionLimit: 4 })
      await mysql.verifySchema()
      new MysqlSessionPersistence(ctx)
      const catalog = new EnterpriseCatalogService(ctx, staticClient)
      await catalog.start()

      const resolver = new EnterpriseModelResolver(ctx, (_agentCtx, route) => {
        if (route.routeRef === 'primary-route') {
          return new StubAdapter(route.provider, async function* () {
            primaryAttempts += 1
            throw new LlmError('503: Service is too busy', 'SERVER', { status: 503 })
          })
        }
        return new StubAdapter(route.provider, async function* (options) {
          backupAttempts += 1
          backupReceivedModel = options.model
          backupReceivedProvider = options.provider
          const text = 'Recovered cleanly on backup route!'
          yield { type: 'block-start', index: 0, blockType: 'text' }
          yield { type: 'text-delta', index: 0, text }
          yield { type: 'block-end', index: 0, block: { type: 'text', text } }
          yield { type: 'usage', usage: { inputTokens: 12, outputTokens: 8 } }
          yield { type: 'finish', reason: { kind: 'stop' } }
        })
      })

      await ctx.plugin(LlmRuntime).await()
      await ctx.plugin(SessionStore).await()
      await ctx.plugin(PersistedSessionDataService).await()
      await ctx.plugin(SessionProjectionRegistry).await()
      await ctx.plugin(SystemPrompt, { includeHarnessIdentity: false, includeRuntimeContext: false, persona: '' }).await()
      await ctx.plugin(ToolRuntime).await()
      await ctx.plugin(NativeToolRegistry).await()
      await ctx.plugin(AgentRegistry).await()
      await ctx.plugin(LlmRetry, {}).await()
      await ctx.plugin(AgentLoop, {}).await()
      await ctx.plugin(OTel, {}).await()

      const telemetry = new EnterpriseTelemetryService(ctx, {
        otel: {
          enabled: true,
          endpoint: otlpEndpoint,
          serviceName: 'dsh-enterprise-runtime-test',
          headers: {},
          scheduledDelayMillis: 100,
          maxExportBatchSize: 16,
        },
      }, { replicaId: 'test-replica-1', runtimeVersion: '0.1.0' })
      expect(telemetry.enabled).toBe(true)

      const binding = resolver.resolve({
        routeRef: 'primary-route',
        configVersion: 'v1',
        model: 'primary-chat',
      })

      const fallbackEvents: Array<{ fromRouteRef: string; toRouteRef: string; failureStatus: number | null }> = []
      const sessionId = `ses_fb_${randomUUID()}`
      const recordedEvents: SessionEvent[] = []
      const offRecorded = ctx.on('session/event', (session, event) => {
        if (session.id === sessionId) recordedEvents.push(event)
      })
      const handle = await ctx.agents.create({
        sessionId: SessionId(sessionId),
        setup: (agentCtx, agent) => {
          agentCtx.tools.restrict({ allow: [] })
          binding.install(agentCtx, agent, {
            onFallback: (evt) => {
              fallbackEvents.push({
                fromRouteRef: evt.fromRouteRef,
                toRouteRef: evt.toRouteRef,
                failureStatus: evt.failureStatus,
              })
              recordModelFallback(agent.session, evt)
            },
          })
          agentCtx.systemPrompt.section({ name: 'test', order: 0, complete: true, text: 'Be brief.' })
        },
      })

      try {
        handle.agent.followup(createUserMessage({
          content: [{ type: 'text', text: 'SUPER_SENSITIVE_USER_PROMPT_NEVER_EXPORT_TO_OTEL' }],
          source: { kind: 'user' },
        }))
        await handle.agent.whenIdle()
        await ctx.sessionPersistence.flush()

        expect(primaryAttempts).toBe(2) // 1 initial + 1 dsh-llm-retry backoff
        expect(backupAttempts).toBe(1) // succeeded on first backup attempt
        expect(backupReceivedProvider).toBe('backup-provider')
        expect(backupReceivedModel).toBe('backup-chat')
        expect(fallbackEvents).toEqual([{
          fromRouteRef: 'primary-route',
          toRouteRef: 'backup-route',
          failureStatus: 503,
        }])

        expect(recordedEvents.some(e => e.type === 'llm/retry')).toBe(true)
        expect(recordedEvents.some(e => pluginRecordOf(e)?.type === 'plugin:enterprise/model_fallback')).toBe(true)
        const assistant = [...recordedEvents].reverse().find(e => e.type === 'assistant/message')
        expect(JSON.stringify(assistant)).toContain('Recovered cleanly on backup route!')
      } finally {
        offRecorded()
        await handle.dispose()
      }

      // Shutdown flushes OTLP HTTP batches to our local test collector
      await telemetry.shutdown()
      const combinedOtlp = receivedBodies.join('\n')
      expect(combinedOtlp).toContain('enterprise.model.fallback')
      expect(combinedOtlp).toContain('enterprise.turn.ended')
      expect(combinedOtlp).toContain('backup-route')
      // Strictly sanitized: zero user prompts or model route credentials in OTLP export!
      expect(combinedOtlp).not.toContain('SUPER_SENSITIVE_USER_PROMPT_NEVER_EXPORT_TO_OTEL')
      expect(combinedOtlp).not.toContain('primary-secret-never-export')
      expect(combinedOtlp).not.toContain('backup-secret-never-export')
    } finally {
      await ctx.fiber.dispose()
    }
  })
})
