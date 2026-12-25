/** Closed headless Cordis assembly for the Enterprise Agent Runtime over DSH 0.3.0-rc.5. */

import { readFile } from 'node:fs/promises'
import { Context, FiberState, type Fiber } from '@deepseek-ai/cordis'
import AgentRegistry from '@deepseek-ai/dsh-agent'
import AgentLoop from '@deepseek-ai/dsh-agent-loop'
import WebServer from '@deepseek-ai/dsh-host-webserver'
import LlmRuntime from '@deepseek-ai/dsh-llm'
import PersistedSessionDataService from '@deepseek-ai/dsh-session-data-persisted'
import SessionProjectionRegistry from '@deepseek-ai/dsh-session-projection'
import SessionStore from '@deepseek-ai/dsh-session-store'
import SkillRegistry from '@deepseek-ai/dsh-skill'
import * as SpillPolicy from '@deepseek-ai/dsh-spill-policy'
import SystemPrompt from '@deepseek-ai/dsh-system-prompt'
import * as NativeToolRegistry from '@deepseek-ai/dsh-tool-registry-native'
import ToolRuntime from '@deepseek-ai/dsh-tools'
import {
  EnterpriseCatalogService,
  EnterpriseDeploymentSource,
  EnterpriseMcpFederation,
  EnterpriseModelResolver,
  type EnterpriseDeployment,
  type NacosConfigClient,
} from '@dsh-enterprise/catalog-nacos'
import { RedisSpillStore } from '@dsh-enterprise/context-redis'
import { JwtAuthProvider, ProfileRegistry } from '@dsh-enterprise/core'
import { EnterpriseGovernanceService, RedisTenantQuota } from '@dsh-enterprise/governance'
import { OpsMemoryService } from '@dsh-enterprise/ops-memory'
import { DockerSandboxExecutor } from '@dsh-enterprise/sandbox-docker'
import {
  EnterpriseMysql,
  MysqlEnterpriseStore,
  MysqlSessionPersistence,
} from '@dsh-enterprise/store-mysql'
import { EnterpriseExecutionCoordinator } from './coordinator.ts'
import { EnterpriseHttpGateway } from './http.ts'

/** Running Enterprise Runtime application handles owned by process lifecycle. */
export interface EnterpriseRuntimeApp {
  readonly ctx: Context
  readonly port: number
  readonly coordinator: EnterpriseExecutionCoordinator
  readonly gateway: EnterpriseHttpGateway
}

/**
 * Mount the closed headless DSH 0.3.0-rc.5 core spine alongside `@dsh-enterprise/*` providers.
 * Excludes Web UI, Desktop Host, HMR, and local settings/credentials providers by construction.
 */
export async function createEnterpriseRuntime(
  ctx: Context,
  deployment: EnterpriseDeployment,
  catalogClient: NacosConfigClient,
): Promise<EnterpriseRuntimeApp> {
  // 1. Enterprise infrastructure & governance foundation
  const mysql = new EnterpriseMysql(ctx, {
    uri: deployment.runtime.mysql.uri,
    connectionLimit: deployment.runtime.mysql.connectionLimit,
  })
  await mysql.verifySchema()

  new MysqlSessionPersistence(ctx)
  new MysqlEnterpriseStore(ctx)
  new JwtAuthProvider(ctx, deployment.runtime.auth)
  new ProfileRegistry(ctx)

  let spillStore: RedisSpillStore | undefined
  if (deployment.runtime.redis !== undefined) {
    const quota = new RedisTenantQuota(ctx, deployment.runtime.redis)
    await quota.connectAndVerify()
    spillStore = new RedisSpillStore(ctx, {
      ...deployment.runtime.redis,
      ttlSeconds: deployment.runtime.context.spillTtlSeconds,
    })
    await spillStore.connectAndVerify()
  }
  const opsMemory = new OpsMemoryService(ctx, deployment.runtime.redis)
  await opsMemory.connectAndVerify()
  new DockerSandboxExecutor(ctx, deployment.runtime.sandbox, () => spillStore)

  const governance = new EnterpriseGovernanceService(ctx, deployment.runtime.governance)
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
  await activatePlugin(ctx.plugin(SystemPrompt, {
    includeHarnessIdentity: false,
    includeRuntimeContext: false,
    persona: '',
  }), '@deepseek-ai/dsh-system-prompt')
  await activatePlugin(ctx.plugin(ToolRuntime), '@deepseek-ai/dsh-tools')
  await activatePlugin(ctx.plugin(NativeToolRegistry), '@deepseek-ai/dsh-tool-registry-native')
  if (spillStore !== undefined) {
    await activatePlugin(ctx.plugin(SpillPolicy, {
      maxInlineTokens: deployment.runtime.context.maxInlineTokens,
    }), '@deepseek-ai/dsh-spill-policy')
  }
  await activatePlugin(ctx.plugin(SkillRegistry, {}), '@deepseek-ai/dsh-skill')
  await activatePlugin(ctx.plugin(AgentRegistry), '@deepseek-ai/dsh-agent')
  await activatePlugin(ctx.plugin(AgentLoop, {}), '@deepseek-ai/dsh-agent-loop')

  // 3. Execution coordinator & HTTP/SSE gateway
  const coordinator = new EnterpriseExecutionCoordinator(ctx, {
    maxActiveTurns: deployment.runtime.execution.maxActiveTurns,
    maxArtifactReadBytes: deployment.runtime.context.maxArtifactReadBytes,
    spillStore,
  })
  await activatePlugin(ctx.plugin(WebServer, {
    host: deployment.runtime.http.host,
    port: deployment.runtime.http.port,
  }), '@deepseek-ai/dsh-host-webserver')

  const runtimeVersion = await readAppVersion()
  const gateway = new EnterpriseHttpGateway(ctx, {
    runtimeVersion,
    heartbeatIntervalMs: deployment.runtime.http.heartbeatIntervalMs,
    eventPageSize: deployment.runtime.http.eventPageSize,
    maxRequestBodyBytes: deployment.runtime.http.maxRequestBodyBytes,
    maxInlineTokens: deployment.runtime.context.maxInlineTokens,
    spillStoreEnabled: spillStore !== undefined,
  })
  const unmount = gateway.mount()
  ctx.effect(() => unmount, 'enterprise-runtime: unmount http gateway')

  return {
    ctx,
    port: ctx.webServer.port ?? deployment.runtime.http.port,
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
