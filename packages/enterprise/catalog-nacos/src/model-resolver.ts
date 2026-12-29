/** Session-scoped model binding over DSH 0.3.0-rc.5 `llm-pi-ai` with custom model ID support. */

import { createHash, randomUUID } from 'node:crypto'
import { Context, Service } from '@deepseek-ai/cordis'
import { installModelSelection, type Agent } from '@deepseek-ai/dsh-agent'
import {
  LlmAdapter,
  ReasoningEffortId,
  resolveRetryPolicy,
  type GenerateOptions,
  type LlmModelInfo,
  type LlmProviderInfo,
  type LlmResolvedModelInfo,
  type PreparedAdapterCall,
  type ResolvedRetryPolicy,
  type StreamChunk,
} from '@deepseek-ai/dsh-llm'
import { PiAiAdapter } from '@deepseek-ai/dsh-llm-pi-ai'
import { authContextFrom, credentialStoreFrom } from '@deepseek-ai/dsh-llm-pi-ai/src/auth.ts'
import { resolveProfiles } from '@deepseek-ai/dsh-llm-pi-ai/src/config.ts'
import {
  EnterpriseError,
  type FrozenModelSnapshot,
  type ModelSelection,
} from '@dsh-enterprise/core'
import type { SensitiveModelRoute } from './catalog.ts'

/** Notification emitted when a session fails over from one unavailable model route to a fallback route. */
export interface ModelFallbackEvent {
  readonly fromRouteRef: string
  readonly fromConfigVersion: string
  readonly fromModel: string
  readonly toRouteRef: string
  readonly toConfigVersion: string
  readonly toModel: string
  readonly failureCode: string
  readonly failureStatus: number | null
}

/** Optional install callbacks for observing model fallback events on one scoped Agent. */
export interface ModelInstallOptions {
  readonly onFallback?: (event: ModelFallbackEvent) => void
}

/** Resolved session-scoped model binding ready to install inside `AgentRegistry.create({ setup })`. */
export interface ResolvedModelBinding {
  readonly snapshot: FrozenModelSnapshot
  install(agentCtx: Context, agent: Agent, options?: ModelInstallOptions): () => void
}

/** Factory creating a live LlmAdapter for one sensitive model route (overridable in unit tests). */
export type ModelAdapterFactory = (agentCtx: Context, route: SensitiveModelRoute) => LlmAdapter

const DEFAULT_RETRY_POLICY = resolveRetryPolicy({
  mode: 'normal',
  maxRetries: 3,
  backoff: { initialDelayMs: 500, maxDelayMs: 8_000, jitterRatio: 0.1 },
}, 'enterprise-model: default retryPolicy')

const FALLBACK_ELIGIBLE_CODES = new Set([
  'RATE_LIMIT',
  'SERVER',
  'TIMEOUT',
  'TRANSPORT',
  'EMPTY_RESPONSE',
  'QUOTA_EXCEEDED',
])

function buildRouteRetryPolicy(route: SensitiveModelRoute): ResolvedRetryPolicy {
  if (route.retry === undefined) return DEFAULT_RETRY_POLICY
  return resolveRetryPolicy({
    mode: 'normal',
    maxRetries: route.retry.maxRetries,
    backoff: {
      initialDelayMs: route.retry.initialDelayMs,
      maxDelayMs: route.retry.maxDelayMs,
      jitterRatio: 0.1,
    },
  }, `enterprise-model: route "${route.routeRef}" retryPolicy`)
}

/**
 * Construct a pi-ai adapter bound exclusively to one frozen Catalog route.
 * Registers all `allowedModels` explicitly so both built-in and custom gateway model IDs resolve.
 */
export function createEnterprisePiAiAdapter(ctx: Context, route: SensitiveModelRoute): PiAiAdapter {
  const retry = route.retry
  const profiles = resolveProfiles({
    [route.provider]: {
      ...(route.api === undefined ? {} : { api: route.api }),
      baseURL: route.baseURL,
      headers: { ...route.authHeaders },
      models: route.models.map(id => ({ id })),
      retryPolicy: retry === undefined
        ? { mode: 'normal', maxRetries: 3, backoff: { initialDelayMs: 500, maxDelayMs: 8_000, jitterRatio: 0.1 } }
        : {
          mode: 'normal',
          maxRetries: retry.maxRetries,
          backoff: {
            initialDelayMs: retry.initialDelayMs,
            maxDelayMs: retry.maxDelayMs,
            jitterRatio: 0.1,
          },
        },
    },
  })
  const apiKey = extractApiKey(route.authHeaders)
  return new PiAiAdapter({
    profiles: () => profiles,
    resolveApiKey: () => Promise.resolve(apiKey),
    auth: {
      credentials: credentialStoreFrom(ctx),
      authContext: authContextFrom(ctx),
    },
    resolveAttachments: () => ctx.get('attachments'),
    onReplayDegrade: () => {
      ctx.logger.warn('enterprise-model: assistant replay state degraded to provider-neutral conversion')
    },
  })
}

declare module '@deepseek-ai/cordis' {
  interface Context {
    enterpriseModelResolver: EnterpriseModelResolver
  }
}

/** Resolves versioned model selections from `ctx.enterpriseCatalog` into isolated Agent adapters. */
export class EnterpriseModelResolver extends Service {
  static inject = ['enterpriseCatalog']

  constructor(
    ctx: Context,
    private readonly adapterFactory: ModelAdapterFactory = (agentCtx, route) => createEnterprisePiAiAdapter(agentCtx, route),
  ) {
    super(ctx, 'enterpriseModelResolver')
  }

  /** Validate and freeze one model route selection for a new session. */
  resolve(selection: ModelSelection): ResolvedModelBinding {
    const generations = this.ctx.enterpriseCatalog.generations
    const route = generations.modelBinding(selection.routeRef, selection.configVersion)
    if (route === undefined) {
      if (!generations.hasModelRoute(selection.routeRef)) {
        throw new EnterpriseError('MODEL_ROUTE_NOT_FOUND', `Model route "${selection.routeRef}" is unavailable`, false)
      }
      throw new EnterpriseError(
        'CATALOG_VERSION_MISMATCH',
        `Model route "${selection.routeRef}" version "${selection.configVersion}" is unavailable`,
        false,
      )
    }
    if (!route.models.includes(selection.model)) {
      throw new EnterpriseError(
        'MODEL_SELECTION_INVALID',
        `Model "${selection.model}" is not allowed by route "${selection.routeRef}"`,
        false,
      )
    }
    if (selection.reasoningEffort !== undefined && !route.reasoningEfforts.includes(selection.reasoningEffort)) {
      throw new EnterpriseError(
        'MODEL_SELECTION_INVALID',
        `Reasoning effort "${selection.reasoningEffort}" is not supported by route "${selection.routeRef}"`,
        false,
      )
    }

    const resolvedFallbacks: Array<{ readonly route: SensitiveModelRoute; readonly model: string }> = []
    for (const fb of route.fallbackRoutes) {
      const fbRoute = generations.modelBinding(fb.routeRef, fb.configVersion)
      if (fbRoute === undefined) {
        throw new EnterpriseError(
          'MODEL_ROUTE_NOT_FOUND',
          `Fallback model route "${fb.routeRef}@${fb.configVersion}" is unavailable`,
          false,
        )
      }
      if (!fbRoute.models.includes(fb.model)) {
        throw new EnterpriseError(
          'MODEL_SELECTION_INVALID',
          `Fallback model "${fb.model}" is not allowed by route "${fb.routeRef}"`,
          false,
        )
      }
      resolvedFallbacks.push({ route: fbRoute, model: fb.model })
    }

    const configurationHash = createHash('sha256').update(JSON.stringify({
      routeRef: route.routeRef,
      configVersion: route.configVersion,
      provider: route.provider,
      models: route.models,
      reasoningEfforts: route.reasoningEfforts,
      fallbackRoutes: route.fallbackRoutes,
    })).digest('hex')

    const snapshot: FrozenModelSnapshot = Object.freeze({
      ...selection,
      provider: route.provider,
      configurationHash,
    })

    const scopedProvider = `ent-model-${randomUUID()}`
    return Object.freeze({
      snapshot,
      install: (agentCtx: Context, agent: Agent, options?: ModelInstallOptions): (() => void) => {
        const disposers: Array<() => void> = []
        const primaryRetryPolicy = buildRouteRetryPolicy(route)
        const adapter = new ScopedModelAdapter(scopedProvider, {
          actualProvider: route.provider,
          actualModel: selection.model,
          delegate: this.adapterFactory(agentCtx, route),
          retryPolicy: primaryRetryPolicy,
        })
        const registration = agentCtx.llm.registerAdapter([scopedProvider], adapter)
        disposers.push(registration)
        disposers.push(installModelSelection(agentCtx))
        agent.model.select({
          provider: scopedProvider,
          model: selection.model,
          ...(selection.reasoningEffort === undefined
            ? {}
            : { reasoningEffort: ReasoningEffortId(selection.reasoningEffort) }),
        })

        if (resolvedFallbacks.length > 0) {
          let activeRouteRef = route.routeRef
          let activeConfigVersion = route.configVersion
          let activeModel = selection.model
          let nextFallbackIdx = 0

          disposers.push(agentCtx.on('agent/request-error', async (payload, next) => {
            if (payload.agent !== agent || nextFallbackIdx >= resolvedFallbacks.length) {
              return await next()
            }
            const status = payload.failure.status
            const eligible = FALLBACK_ELIGIBLE_CODES.has(payload.failure.code)
              || (status !== undefined && (status === 429 || status >= 500))
            if (!eligible) {
              return await next()
            }

            const target = resolvedFallbacks[nextFallbackIdx]
            if (target === undefined) return await next()
            nextFallbackIdx += 1

            // Retarget the live scoped adapter in place so the immediate agent-loop retry
            // (which reuses the current step's decision.selection) dispatches to the backup route.
            adapter.switchTarget({
              actualProvider: target.route.provider,
              actualModel: target.model,
              delegate: this.adapterFactory(agentCtx, target.route),
              retryPolicy: buildRouteRetryPolicy(target.route),
            })
            registration.replace([scopedProvider])

            const fallbackEvent: ModelFallbackEvent = {
              fromRouteRef: activeRouteRef,
              fromConfigVersion: activeConfigVersion,
              fromModel: activeModel,
              toRouteRef: target.route.routeRef,
              toConfigVersion: target.route.configVersion,
              toModel: target.model,
              failureCode: payload.failure.code,
              failureStatus: status ?? null,
            }
            activeRouteRef = target.route.routeRef
            activeConfigVersion = target.route.configVersion
            activeModel = target.model

            agentCtx.logger.warn(
              `enterprise-model: failing over ${fallbackEvent.fromRouteRef}/${fallbackEvent.fromModel} -> ${fallbackEvent.toRouteRef}/${fallbackEvent.toModel} (code=${fallbackEvent.failureCode})`,
            )
            try {
              options?.onFallback?.(fallbackEvent)
            } catch (error) {
              agentCtx.logger.warn(`enterprise-model: onFallback observer failed: ${String(error)}`)
            }
            return { kind: 'retry' }
          }))
        }

        return () => {
          for (const dispose of disposers.reverse()) dispose()
        }
      },
    })
  }
}

interface ScopedRouteTarget {
  readonly actualProvider: string
  readonly actualModel: string
  readonly delegate: LlmAdapter
  readonly retryPolicy: ResolvedRetryPolicy
}

class ScopedModelAdapter extends LlmAdapter {
  private target: ScopedRouteTarget

  constructor(
    private readonly scopedProvider: string,
    initialTarget: ScopedRouteTarget,
  ) {
    super()
    this.target = initialTarget
  }

  switchTarget(nextTarget: ScopedRouteTarget): void {
    this.target = nextTarget
  }

  override providerInfo(_provider: string): LlmProviderInfo {
    const info = this.target.delegate.providerInfo(this.target.actualProvider)
    return { ...info, id: this.scopedProvider }
  }

  override providerRetryPolicy(_provider: string): ResolvedRetryPolicy | undefined {
    return this.target.delegate.providerRetryPolicy(this.target.actualProvider) ?? this.target.retryPolicy
  }

  override async listModels(_provider: string): Promise<readonly LlmModelInfo[]> {
    const target = this.target
    return (await target.delegate.listModels(target.actualProvider)).map(m => ({ ...m, provider: this.scopedProvider }))
  }

  override async resolveModel(_provider: string, model: string, signal?: AbortSignal): Promise<LlmResolvedModelInfo> {
    const target = this.target
    const resolved = await target.delegate.resolveModel(target.actualProvider, target.actualModel, signal)
    return { ...resolved, id: model, provider: this.scopedProvider }
  }

  override async prepareCall(_provider: string, model: string, signal?: AbortSignal): Promise<PreparedAdapterCall> {
    const target = this.target
    const prepared = await target.delegate.prepareCall(target.actualProvider, target.actualModel, signal)
    return {
      model: { ...prepared.model, id: model, provider: this.scopedProvider },
      stream: options => prepared.stream({
        ...options,
        provider: target.actualProvider,
        model: target.actualModel,
      }),
    }
  }

  override stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    const target = this.target
    return target.delegate.stream({
      ...options,
      provider: target.actualProvider,
      model: target.actualModel,
    })
  }
}

function extractApiKey(headers: Readonly<Record<string, string>>): string {
  for (const [name, value] of Object.entries(headers)) {
    const lower = name.toLowerCase()
    if (lower === 'authorization') return value.replace(/^Bearer\s+/iu, '')
    if (lower === 'apikey' || lower === 'api-key' || lower === 'x-api-key') return value
  }
  // Prevent ambient provider env lookup when a custom gateway header is authoritative.
  return 'catalog-header-auth'
}
