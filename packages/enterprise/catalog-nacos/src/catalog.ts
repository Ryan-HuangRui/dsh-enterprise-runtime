/** Immutable version-retained Catalog generations and live Nacos Catalog Cordis service. */

import { createHash } from 'node:crypto'
import { Context, Service } from '@deepseek-ai/cordis'
import type { PublicMcpServer, PublicModelRoute } from '@dsh-enterprise/core'
import {
  parseEnterpriseCatalogDocument,
  type EnterpriseCatalogDocument,
  type EnterpriseModelFallbackTarget,
  type EnterpriseModelRetryConfig,
} from './schema.ts'
import type { NacosConfigClient } from './transport.ts'

/** Process-local sensitive model route (never serialized into logs, DB, or public DTOs). */
export interface SensitiveModelRoute extends PublicModelRoute {
  readonly api?: string
  readonly baseURL: string
  readonly retry?: EnterpriseModelRetryConfig
  readonly fallbackRoutes: readonly EnterpriseModelFallbackTarget[]
  readonly authHeaders: Readonly<Record<string, string>>
}

/** Process-local sensitive MCP connection record (never serialized into logs, DB, or public DTOs). */
export interface SensitiveMcpServer extends PublicMcpServer {
  readonly url: string
  readonly connectTimeoutMs: number
  readonly toolCallTimeoutMs: number
  readonly authHeaders: Readonly<Record<string, string>>
}

/** Sanitized current Catalog readiness without secret content. */
export interface EnterpriseCatalogReadiness {
  readonly ready: boolean
  readonly generation?: number
  readonly lastRejectionCode?: 'CATALOG_INVALID' | 'CATALOG_VERSION_MUTATED'
}

/** Atomic result of evaluating one Catalog update. */
export type CatalogAcceptResult =
  | { readonly kind: 'accepted'; readonly generation: number }
  | { readonly kind: 'rejected'; readonly code: 'CATALOG_INVALID' | 'CATALOG_VERSION_MUTATED' }

/** One immutable validated Catalog generation; sensitive maps are private and non-enumerable. */
export class EnterpriseCatalogGeneration {
  readonly modelRoutes: Readonly<Record<string, PublicModelRoute>>
  readonly mcpServers: Readonly<Record<string, PublicMcpServer>>
  readonly #sensitiveModels: ReadonlyMap<string, SensitiveModelRoute>
  readonly #sensitiveMcps: ReadonlyMap<string, SensitiveMcpServer>

  constructor(document: EnterpriseCatalogDocument) {
    const publicModels: Record<string, PublicModelRoute> = {}
    const sensitiveModels = new Map<string, SensitiveModelRoute>()
    for (const [routeRef, route] of Object.entries(document.modelRoutes)) {
      const pub: PublicModelRoute = Object.freeze({
        routeRef,
        configVersion: route.configVersion,
        provider: route.provider,
        models: Object.freeze([...route.allowedModels]),
        reasoningEfforts: Object.freeze([...route.reasoningEfforts]),
      })
      publicModels[routeRef] = pub
      sensitiveModels.set(versionKey(routeRef, route.configVersion), Object.freeze({
        ...pub,
        ...(route.api === undefined ? {} : { api: route.api }),
        baseURL: route.baseURL,
        ...(route.retry === undefined ? {} : { retry: Object.freeze({ ...route.retry }) }),
        fallbackRoutes: Object.freeze(route.fallbackRoutes.map(item => Object.freeze({ ...item }))),
        authHeaders: Object.freeze({ ...route.auth.headers }),
      }))
    }

    const publicMcps: Record<string, PublicMcpServer> = {}
    const sensitiveMcps = new Map<string, SensitiveMcpServer>()
    for (const [serverRef, server] of Object.entries(document.mcpServers)) {
      const pub: PublicMcpServer = Object.freeze({
        serverRef,
        configVersion: server.configVersion,
        transport: server.transport,
      })
      publicMcps[serverRef] = pub
      sensitiveMcps.set(versionKey(serverRef, server.configVersion), Object.freeze({
        ...pub,
        url: server.url,
        connectTimeoutMs: server.connectTimeoutMs,
        toolCallTimeoutMs: server.toolCallTimeoutMs,
        authHeaders: Object.freeze({ ...server.auth.headers }),
      }))
    }

    this.modelRoutes = Object.freeze(publicModels)
    this.mcpServers = Object.freeze(publicMcps)
    this.#sensitiveModels = sensitiveModels
    this.#sensitiveMcps = sensitiveMcps
    Object.freeze(this)
  }

  modelBinding(routeRef: string, configVersion: string): SensitiveModelRoute | undefined {
    return this.#sensitiveModels.get(versionKey(routeRef, configVersion))
  }

  mcpBinding(serverRef: string, configVersion: string): SensitiveMcpServer | undefined {
    return this.#sensitiveMcps.get(versionKey(serverRef, configVersion))
  }
}

interface RetainedRecord<T> {
  readonly value: T
  readonly fingerprint: string
  readonly generation: EnterpriseCatalogGeneration
}

/** Retains immutable versioned bindings across hot-reloads so live sessions stay isolated. */
export class EnterpriseCatalogGenerations {
  #current: EnterpriseCatalogGeneration | undefined
  #generation = 0
  #lastRejectionCode: 'CATALOG_INVALID' | 'CATALOG_VERSION_MUTATED' | undefined
  readonly #models = new Map<string, RetainedRecord<PublicModelRoute>>()
  readonly #mcps = new Map<string, RetainedRecord<PublicMcpServer>>()

  /** Atomically validate and publish one Catalog document; rejects in-place version mutation. */
  accept(source: string): CatalogAcceptResult {
    let candidate: EnterpriseCatalogGeneration
    try {
      candidate = new EnterpriseCatalogGeneration(parseEnterpriseCatalogDocument(source))
    } catch {
      this.#lastRejectionCode = 'CATALOG_INVALID'
      return { kind: 'rejected', code: 'CATALOG_INVALID' }
    }
    if (this.mutatesExistingVersion(candidate)) {
      this.#lastRejectionCode = 'CATALOG_VERSION_MUTATED'
      return { kind: 'rejected', code: 'CATALOG_VERSION_MUTATED' }
    }

    this.#generation += 1
    this.#current = candidate
    this.#lastRejectionCode = undefined
    for (const route of Object.values(candidate.modelRoutes)) {
      this.#models.set(versionKey(route.routeRef, route.configVersion), {
        value: route,
        fingerprint: digest(candidate.modelBinding(route.routeRef, route.configVersion)),
        generation: candidate,
      })
    }
    for (const server of Object.values(candidate.mcpServers)) {
      this.#mcps.set(versionKey(server.serverRef, server.configVersion), {
        value: server,
        fingerprint: digest(candidate.mcpBinding(server.serverRef, server.configVersion)),
        generation: candidate,
      })
    }
    return { kind: 'accepted', generation: this.#generation }
  }

  readiness(): EnterpriseCatalogReadiness {
    return {
      ready: this.#current !== undefined,
      ...(this.#current === undefined ? {} : { generation: this.#generation }),
      ...(this.#lastRejectionCode === undefined ? {} : { lastRejectionCode: this.#lastRejectionCode }),
    }
  }

  currentPublic(): { modelRoutes: readonly PublicModelRoute[]; mcpServers: readonly PublicMcpServer[] } {
    if (this.#current === undefined) return { modelRoutes: [], mcpServers: [] }
    return {
      modelRoutes: Object.values(this.#current.modelRoutes),
      mcpServers: Object.values(this.#current.mcpServers),
    }
  }

  hasModelRoute(routeRef: string): boolean {
    for (const record of this.#models.values()) {
      if (record.value.routeRef === routeRef) return true
    }
    return false
  }

  hasMcpServer(serverRef: string): boolean {
    for (const record of this.#mcps.values()) {
      if (record.value.serverRef === serverRef) return true
    }
    return false
  }

  modelBinding(routeRef: string, configVersion: string): SensitiveModelRoute | undefined {
    return this.#models.get(versionKey(routeRef, configVersion))?.generation.modelBinding(routeRef, configVersion)
  }

  mcpBinding(serverRef: string, configVersion: string): SensitiveMcpServer | undefined {
    return this.#mcps.get(versionKey(serverRef, configVersion))?.generation.mcpBinding(serverRef, configVersion)
  }

  private mutatesExistingVersion(candidate: EnterpriseCatalogGeneration): boolean {
    for (const route of Object.values(candidate.modelRoutes)) {
      const retained = this.#models.get(versionKey(route.routeRef, route.configVersion))
      if (retained !== undefined && retained.fingerprint !== digest(candidate.modelBinding(route.routeRef, route.configVersion))) {
        return true
      }
    }
    for (const server of Object.values(candidate.mcpServers)) {
      const retained = this.#mcps.get(versionKey(server.serverRef, server.configVersion))
      if (retained !== undefined && retained.fingerprint !== digest(candidate.mcpBinding(server.serverRef, server.configVersion))) {
        return true
      }
    }
    return false
  }
}

declare module '@deepseek-ai/cordis' {
  interface Context {
    enterpriseCatalog: EnterpriseCatalogService
  }
}

/** Live Nacos-backed enterprise Catalog service (`ctx.enterpriseCatalog`). */
export class EnterpriseCatalogService extends Service {
  readonly generations: EnterpriseCatalogGenerations = new EnterpriseCatalogGenerations()
  private readonly state: { unsubscribe: (() => void) | undefined; closed: boolean } = {
    unsubscribe: undefined,
    closed: false,
  }

  constructor(ctx: Context, private readonly client: NacosConfigClient) {
    super(ctx, 'enterpriseCatalog')
    ctx.effect(() => async () => { await this.close() }, 'enterprise-catalog: close nacos client')
  }

  /** Fetch initial Catalog document and start md5 background polling. */
  async start(): Promise<void> {
    const initial = await this.client.getConfig()
    const accepted = this.generations.accept(initial)
    if (accepted.kind === 'rejected') {
      throw new Error(`Initial enterprise catalog rejected: ${accepted.code}`)
    }
    if (this.state.closed) return
    this.state.unsubscribe = this.client.subscribe(
      (content) => {
        const result = this.generations.accept(content)
        if (result.kind === 'rejected') {
          this.ctx.logger.warn(`enterprise-catalog: update rejected (${result.code})`)
        } else {
          this.ctx.logger.info(`enterprise-catalog: accepted generation ${String(result.generation)}`)
        }
      },
      () => {
        this.ctx.logger.warn('enterprise-catalog: Nacos poll failed; retaining last-good generation')
      },
    )
  }

  /** Stop polling and close the underlying Nacos client. */
  async close(): Promise<void> {
    if (this.state.closed) return
    this.state.closed = true
    this.state.unsubscribe?.()
    this.state.unsubscribe = undefined
    await this.client.close()
  }
}

function versionKey(ref: string, version: string): string {
  return `${ref}\u0000${version}`
}

function digest(value: unknown): string {
  return createHash('sha256').update(stableJson(value)).digest('hex')
}

function stableJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(stableJson).join(',')}]`
  if (value !== null && typeof value === 'object') {
    return `{${Object.entries(value).sort(([a], [b]) => a.localeCompare(b))
      .map(([k, v]) => `${JSON.stringify(k)}:${stableJson(v)}`).join(',')}}`
  }
  return JSON.stringify(value)
}
