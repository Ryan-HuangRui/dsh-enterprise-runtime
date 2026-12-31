/** Closed headless Cordis assembly for the Enterprise Agent Runtime over DSH 0.3.0-rc.5. */

import { readFile } from 'node:fs/promises'
import { hostname } from 'node:os'
import { Context, FiberState, type Fiber } from '@deepseek-ai/cordis'
import AgentRegistry from '@deepseek-ai/dsh-agent'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import BasicCompactionEngine from '@deepseek-ai/dsh-compaction-basic'
import ToolResultPruner from '@deepseek-ai/dsh-compaction-tool-result-pruner'
import WebServer from '@deepseek-ai/dsh-host-webserver'
import LlmRuntime from '@deepseek-ai/dsh-llm'
import * as LlmRetry from '@deepseek-ai/dsh-llm-retry'
import OTel from '@deepseek-ai/dsh-otel'
import * as RepeatToolReminder from '@deepseek-ai/dsh-repeat-tool-reminder'
import PersistedSessionDataService from '@deepseek-ai/dsh-session-data-persisted'
import SessionProjectionRegistry from '@deepseek-ai/dsh-session-projection'
import SessionStore from '@deepseek-ai/dsh-session-store'
import SkillRegistry from '@deepseek-ai/dsh-skill'
import * as SpillPolicy from '@deepseek-ai/dsh-spill-policy'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import TokenMeter from '@deepseek-ai/dsh-token-meter'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import ToolRuntime from '@deepseek-ai/dsh-tools'
import {
  EnterpriseCatalogService,
  EnterpriseDeploymentSource,
  EnterpriseMcpFederation,
  EnterpriseModelResolver,
  EnterpriseSkillCatalog,
  type EnterpriseDeployment,
  type NacosConfigClient,
} from '@dsh-enterprise/catalog-nacos'
import { RedisSpillStore } from '@dsh-enterprise/context-redis'
import { JwtAuthProvider, OidcJwksAuthProvider, ProfileRegistry } from '@dsh-enterprise/core'
import { EnterpriseGovernanceService, RedisTenantQuota } from '@dsh-enterprise/governance'
import { HaRecoveryRunner, RedisTurnLeaseManager, ToolIdempotencyLedger } from '@dsh-enterprise/ha-runner'
import { OpsMemoryService } from '@dsh-enterprise/ops-memory'
import { DockerSandboxExecutor } from '@dsh-enterprise/sandbox-docker'
import {
  EnterpriseMysql,
  MysqlEnterpriseStore,
  MysqlSessionPersistence,
} from '@dsh-enterprise/store-mysql'
import { EnterpriseExecutionCoordinator } from './coordinator.ts'
import { EnterpriseHttpGateway } from './http.ts'
import { EnterpriseTelemetryService } from './telemetry.ts'

/** Running Enterprise Runtime application handles owned by process lifecycle. */
export interface EnterpriseRuntimeApp {
  readonly ctx: Context
  readonly port: number
  readonly replicaId: string
  readonly coordinator: EnterpriseExecutionCoordinator
  readonly gateway: EnterpriseHttpGateway
}

/** Per-replica launch overrides supplied by K8s Downward API or local multi-replica runner. */
export interface EnterpriseRuntimeStartOptions {
  readonly replicaId?: string
  readonly httpPortOverride?: number
}

/**
 * Mount the closed headless DSH 0.3.0-rc.5 core spine alongside `@dsh-enterprise/*` providers.
 * Excludes Web UI, Desktop Host, HMR, and local settings/credentials providers by construction.
 */
export async function createEnterpriseRuntime(
  ctx: Context,
  deployment: EnterpriseDeployment,
  catalogClient: NacosConfigClient,
  options: EnterpriseRuntimeStartOptions = {},
): Promise<EnterpriseRuntimeApp> {
  const replicaId = options.replicaId ?? `${hostname()}-${String(process.pid)}`
  const listenPort = options.httpPortOverride ?? deployment.runtime.http.port

  // 1. Enterprise infrastructure & governance foundation
  const mysql = new EnterpriseMysql(ctx, {
    uri: deployment.runtime.mysql.uri,
    connectionLimit: deployment.runtime.mysql.connectionLimit,
  })
  await mysql.verifySchema()

  const mysqlPersistence = new MysqlSessionPersistence(ctx)
  new MysqlEnterpriseStore(ctx)
  if (deployment.runtime.auth.mode === 'oidc_jwks') {
    new OidcJwksAuthProvider(ctx, deployment.runtime.auth)
  } else {
    new JwtAuthProvider(ctx, deployment.runtime.auth)
  }
  new ProfileRegistry(ctx)

  let spillStore: RedisSpillStore | undefined
  let haRecovery: HaRecoveryRunner | undefined
  if (deployment.runtime.redis !== undefined) {
    const quota = new RedisTenantQuota(ctx, deployment.runtime.redis)
    await quota.connectAndVerify()
    spillStore = new RedisSpillStore(ctx, {
      ...deployment.runtime.redis,
      ttlSeconds: deployment.runtime.context.spillTtlSeconds,
    })
    await spillStore.connectAndVerify()
    const lease = new RedisTurnLeaseManager(ctx, {
      ...deployment.runtime.redis,
      replicaId,
      leaseTtlMs: deployment.runtime.ha.leaseTtlMs,
      heartbeatIntervalMs: deployment.runtime.ha.heartbeatIntervalMs,
    })
    await lease.connectAndVerify()
    haRecovery = new HaRecoveryRunner(ctx, deployment.runtime.ha)
  }
  const opsMemory = new OpsMemoryService(ctx, deployment.runtime.redis)
  await opsMemory.connectAndVerify()
  new DockerSandboxExecutor(ctx, deployment.runtime.sandbox, () => spillStore)

  const governance = new EnterpriseGovernanceService(ctx, deployment.runtime.governance)
  new ToolIdempotencyLedger(ctx, replicaId)
  if (catalogClient instanceof EnterpriseDeploymentSource) {
    const offGovernance = catalogClient.onGovernanceUpdate((next) => {
      governance.updateConfig(next)
      ctx.logger.info('enterprise-governance: applied hot-reloaded governance configuration')
    })
    ctx.effect(() => offGovernance, 'enterprise-governance: unsubscribe nacos updates')
  }

  const catalog = new EnterpriseCatalogService(ctx, catalogClient)
  await catalog.start()
  new EnterpriseModelResolver(ctx)
  new EnterpriseMcpFederation(ctx, deployment.runtime.mcp)

  // 2. DSH 0.3.0-rc.5 unmodified native core spine
  await activatePlugin(ctx.plugin(LlmRuntime), '@deepseek-ai/dsh-llm')
  await activatePlugin(ctx.plugin(SessionStore), '@deepseek-ai/dsh-session-store')
  await activatePlugin(ctx.plugin(PersistedSessionDataService), '@deepseek-ai/dsh-session-data-persisted')
  await activatePlugin(ctx.plugin(SessionProjectionRegistry), '@deepseek-ai/dsh-session-projection')
  await activatePlugin(ctx.plugin(TokenMeter, {}), '@deepseek-ai/dsh-token-meter')
  await activatePlugin(ctx.plugin(ToolResultPruner, {}), '@deepseek-ai/dsh-compaction-tool-result-pruner')
  await activatePlugin(ctx.plugin(BasicCompactionEngine, {}), '@deepseek-ai/dsh-compaction-basic')
  await activatePlugin(ctx.plugin(SystemPrompt, {
    includeHarnessIdentity: false,
    includeRuntimeContext: false,
    persona: '',
  }), '@deepseek-ai/dsh-system-prompt')
  await activatePlugin(ctx.plugin(ToolRuntime), '@deepseek-ai/dsh-tools')
  await activatePlugin(ctx.plugin(NativeToolRegistry), '@deepseek-ai/dsh-tool-registry-native')
  await activatePlugin(ctx.plugin(RepeatToolReminder, {
    thresholds: [3, 5, 8],
  }), '@deepseek-ai/dsh-repeat-tool-reminder')
  if (spillStore !== undefined) {
    await activatePlugin(ctx.plugin(SpillPolicy, {
      maxInlineTokens: deployment.runtime.context.maxInlineTokens,
    }), '@deepseek-ai/dsh-spill-policy')
  }
  await activatePlugin(ctx.plugin(SkillRegistry, {}), '@deepseek-ai/dsh-skill')
  const skillCatalog = new EnterpriseSkillCatalog(ctx, deployment.runtime.skills)
  await skillCatalog.refresh()
  if (catalogClient instanceof EnterpriseDeploymentSource) {
    const offSkills = catalogClient.onSkillsUpdate((next) => {
      void skillCatalog.updateConfig(next)
        .then(() => { ctx.logger.info('enterprise-skills: applied hot-reloaded skills configuration') })
        .catch((error: unknown) => {
          ctx.logger.warn(`enterprise-skills: hot-reload refresh failed: ${error instanceof Error ? error.message : String(error)}`)
        })
    })
    ctx.effect(() => offSkills, 'enterprise-skills: unsubscribe nacos updates')
  }
  await activatePlugin(ctx.plugin(AgentRegistry), '@deepseek-ai/dsh-agent')
  await activatePlugin(ctx.plugin(LlmRetry, {}), '@deepseek-ai/dsh-llm-retry')
  await activatePlugin(ctx.plugin(AgentLoop, {}), '@deepseek-ai/dsh-agent-loop')

  const runtimeVersion = await readAppVersion()
  await activatePlugin(ctx.plugin(OTel, {}), '@deepseek-ai/dsh-otel')
  new EnterpriseTelemetryService(ctx, deployment.runtime.telemetry, { replicaId, runtimeVersion })

  // 3. Execution coordinator & HTTP/SSE gateway
  const coordinator = new EnterpriseExecutionCoordinator(ctx, {
    replicaId,
    maxActiveTurns: deployment.runtime.execution.maxActiveTurns,
    ...(deployment.runtime.execution.maxStepsPerTurn === undefined
      ? {}
      : { maxStepsPerTurnOverride: deployment.runtime.execution.maxStepsPerTurn }),
    patrolLeaseTtlMs: deployment.runtime.ha.leaseTtlMs,
    maxArtifactReadBytes: deployment.runtime.context.maxArtifactReadBytes,
    spillStore,
    mysqlPersistence,
  })
  haRecovery?.start((turn, lease) => coordinator.recoverOrphanedTurn(turn, lease))

  await activatePlugin(ctx.plugin(WebServer, {
    host: deployment.runtime.http.host,
    port: listenPort,
  }), '@deepseek-ai/dsh-host-webserver')

  const gateway = new EnterpriseHttpGateway(ctx, {
    runtimeVersion,
    replicaId,
    heartbeatIntervalMs: deployment.runtime.http.heartbeatIntervalMs,
    eventPageSize: deployment.runtime.http.eventPageSize,
    maxRequestBodyBytes: deployment.runtime.http.maxRequestBodyBytes,
    maxInlineTokens: deployment.runtime.context.maxInlineTokens,
    spillStoreEnabled: spillStore !== undefined,
    ha: {
      enabled: deployment.runtime.ha.enabled && deployment.runtime.redis !== undefined,
      replicaId,
      leaseTtlMs: deployment.runtime.ha.leaseTtlMs,
      maxRecoveryAttempts: deployment.runtime.ha.maxRecoveryAttempts,
    },
    telemetry: {
      otelEnabled: deployment.runtime.telemetry.otel.enabled,
    },
  })
  const unmount = gateway.mount()
  ctx.effect(() => unmount, 'enterprise-runtime: unmount http gateway')

  return {
    ctx,
    port: ctx.webServer.port ?? listenPort,
    replicaId,
    coordinator,
    gateway,
  }
}

/** Await a Cordis fiber and fail closed if required injected services remain missing. */
export async function activatePlugin(fiber: Fiber, label: string): Promise<void> {
  await fiber.await()
  if (fiber.state === FiberState.ACTIVE) return
  const missing = Object.keys(fiber.inject).filter(service => fiber.ctx.get(service) === undefined)
  throw new Error(`Enterprise runtime plugin ${label} failed to activate; missing services: ${missing.join(', ') || 'unknown'}`)
}

async function readAppVersion(): Promise<string> {
  const pkg = JSON.parse(await readFile(new URL('../package.json', import.meta.url), 'utf8')) as { version?: unknown }
  if (typeof pkg.version !== 'string' || pkg.version.length === 0) {
    throw new Error('Enterprise runtime package.json version is invalid')
  }
  return pkg.version
}
