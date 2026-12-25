/** Session-scoped model binding over DSH 0.3.0-rc.5 `llm-pi-ai` with custom model ID support. */

import { createHash, randomUUID } from 'node:crypto'
import { Context, Service } from '@deepseek-ai/cordis'
import { installModelSelection, type Agent } from '@deepseek-ai/dsh-agent'
import {
  LlmAdapter,
  ReasoningEffortId,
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

/** Resolved session-scoped model binding ready to install inside `AgentRegistry.create({ setup })`. */
export interface ResolvedModelBinding {
  readonly snapshot: FrozenModelSnapshot
  install(agentCtx: Context, agent: Agent): () => void
}

/** Factory creating a live LlmAdapter for one sensitive model route (overridable in unit tests). */
export type ModelAdapterFactory = (agentCtx: Context, route: SensitiveModelRoute) => LlmAdapter

/**
 * Construct a pi-ai adapter bound exclusively to one frozen Catalog route.
 * Registers all `allowedModels` explicitly so both built-in and custom gateway model IDs resolve.
 */
export function createEnterprisePiAiAdapter(ctx: Context, route: SensitiveModelRoute): PiAiAdapter {
  const profiles = resolveProfiles({
    [route.provider]: {
      ...(route.api === undefined ? {} : { api: route.api }),
      baseURL: route.baseURL,
      headers: { ...route.authHeaders },
      models: route.models.map(id => ({ id })),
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

    const configurationHash = createHash('sha256').update(JSON.stringify({
      routeRef: route.routeRef,
      configVersion: route.configVersion,
      provider: route.provider,
      models: route.models,
      reasoningEfforts: route.reasoningEfforts,
    })).digest('hex')

    const snapshot: FrozenModelSnapshot = Object.freeze({
      ...selection,
      provider: route.provider,
      configurationHash,
    })

    const scopedProvider = `ent-model-${randomUUID()}`
    return Object.freeze({
      snapshot,
      install: (agentCtx: Context, agent: Agent): (() => void) => {
        const adapter = new ScopedModelAdapter(scopedProvider, route.provider, this.adapterFactory(agentCtx, route))
        const regHandle = agentCtx.llm.registerAdapter([scopedProvider], adapter)
        const disposeNotice = installModelSelection(agentCtx)
        agent.model.select({
          provider: scopedProvider,
          model: selection.model,
          ...(selection.reasoningEffort === undefined
            ? {}
            : { reasoningEffort: ReasoningEffortId(selection.reasoningEffort) }),
        })
        return () => {
          disposeNotice()
          regHandle()
        }
      },
    })
  }
}

class ScopedModelAdapter extends LlmAdapter {
  constructor(
    private readonly scopedProvider: string,
    private readonly actualProvider: string,
    private readonly delegate: LlmAdapter,
  ) {
    super()
  }

  override providerInfo(_provider: string): LlmProviderInfo {
    const info = this.delegate.providerInfo(this.actualProvider)
    return { ...info, id: this.scopedProvider }
  }

  override providerRetryPolicy(_provider: string): ResolvedRetryPolicy | undefined {
    return this.delegate.providerRetryPolicy(this.actualProvider)
  }

  override async listModels(_provider: string): Promise<readonly LlmModelInfo[]> {
    return (await this.delegate.listModels(this.actualProvider)).map(m => ({ ...m, provider: this.scopedProvider }))
  }

  override async resolveModel(_provider: string, model: string, signal?: AbortSignal): Promise<LlmResolvedModelInfo> {
    return { ...await this.delegate.resolveModel(this.actualProvider, model, signal), provider: this.scopedProvider }
  }

  override async prepareCall(_provider: string, model: string, signal?: AbortSignal): Promise<PreparedAdapterCall> {
    const prepared = await this.delegate.prepareCall(this.actualProvider, model, signal)
    return {
      model: { ...prepared.model, provider: this.scopedProvider },
      stream: options => prepared.stream({ ...options, provider: this.actualProvider }),
    }
  }

  override stream(options: GenerateOptions): AsyncIterable<StreamChunk> {
    return this.delegate.stream({ ...options, provider: this.actualProvider })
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
