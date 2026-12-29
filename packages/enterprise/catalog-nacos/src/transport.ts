/** Nacos 3 HTTP Client API polling transport and shared deployment/catalog source. */

import {
  parseEnterpriseDeployment,
  serializeCatalogSection,
  staticBootFingerprint,
  type EnterpriseDeployment,
  type EnterpriseGovernanceConfig,
  type EnterpriseSkillsConfig,
} from './schema.ts'

/** Connection settings for the Nacos 3 Client API. */
export interface NacosV3ClientConfig {
  readonly serverAddr: string
  readonly namespace: string
  readonly group: string
  readonly dataId: string
  readonly pollIntervalMs: number
  readonly requestTimeoutMs: number
  readonly username?: string
  readonly password?: string
  readonly accessToken?: string
}

/** Minimal config client interface used by the Catalog provider and tests. */
export interface NacosConfigClient {
  getConfig(): Promise<string>
  subscribe(listener: (content: string) => void, onError?: () => void): () => void
  close(): Promise<void>
}

interface NacosConfigPayload {
  code: number
  data: { content: string; md5: string }
}

interface NacosLoginPayload {
  accessToken: string
  tokenTtl: number
}

/** Nacos 3 Client API reader with md5 polling (`/nacos/v3/client/cs/config`). */
export class NacosV3PollingClient implements NacosConfigClient {
  readonly #base: URL
  readonly #fetch: typeof fetch
  #md5: string | undefined
  #timer: ReturnType<typeof setInterval> | undefined
  #polling = false
  #closed = false
  readonly #closeController = new AbortController()
  readonly #active = new Set<Promise<unknown>>()
  #issuedToken: { value: string; expiresAt: number } | undefined

  constructor(readonly config: NacosV3ClientConfig, fetcher: typeof fetch = fetch) {
    this.#fetch = fetcher
    try {
      const parsed = new URL(config.serverAddr)
      if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') throw new Error('protocol')
      this.#base = parsed
    } catch {
      throw new Error('Nacos server address must be an absolute HTTP(S) URL')
    }
  }

  async getConfig(): Promise<string> {
    const response = await this.track(this.readCurrent())
    this.#md5 = response.data.md5
    return response.data.content
  }

  subscribe(listener: (content: string) => void, onError: () => void = () => {}): () => void {
    if (this.#closed) throw new Error('Nacos configuration client is closed')
    if (this.#timer !== undefined) throw new Error('Nacos configuration polling is already active')
    this.#timer = setInterval(() => { void this.poll(listener, onError) }, this.config.pollIntervalMs)
    this.#timer.unref()
    return () => {
      if (this.#timer !== undefined) clearInterval(this.#timer)
      this.#timer = undefined
    }
  }

  async close(): Promise<void> {
    if (!this.#closed) {
      this.#closed = true
      this.#closeController.abort()
      if (this.#timer !== undefined) clearInterval(this.#timer)
      this.#timer = undefined
    }
    await Promise.allSettled([...this.#active])
    this.#issuedToken = undefined
  }

  private async poll(listener: (content: string) => void, onError: () => void): Promise<void> {
    if (this.#polling) return
    this.#polling = true
    try {
      const response = await this.track(this.readCurrent())
      if (response.data.md5 !== this.#md5) {
        this.#md5 = response.data.md5
        listener(response.data.content)
      }
    } catch {
      if (!this.#closed) safeCallback(onError)
    } finally {
      this.#polling = false
    }
  }

  private async readCurrent(): Promise<NacosConfigPayload> {
    const url = new URL('/nacos/v3/client/cs/config', this.#base)
    url.search = new URLSearchParams({
      dataId: this.config.dataId,
      groupName: this.config.group,
      namespaceId: this.config.namespace,
    }).toString()
    const token = await this.resolveToken()
    let response: Response
    try {
      response = await this.#fetch(url, {
        headers: {
          'User-Agent': 'DSH-Enterprise-Runtime/1',
          ...(token === undefined ? {} : { Authorization: `Bearer ${token}` }),
        },
        signal: AbortSignal.any([
          AbortSignal.timeout(this.config.requestTimeoutMs),
          this.#closeController.signal,
        ]),
      })
    } catch {
      throw new Error('Nacos configuration request failed')
    }
    const body = await parseJsonResponse(response)
    if (!response.ok || !isConfigPayload(body)) throw new Error('Nacos configuration request failed')
    return body
  }

  private async resolveToken(): Promise<string | undefined> {
    if (this.config.accessToken !== undefined) return this.config.accessToken
    if (this.config.username === undefined) return undefined
    if (this.#issuedToken !== undefined && this.#issuedToken.expiresAt > Date.now()) {
      return this.#issuedToken.value
    }
    const url = new URL('/nacos/v3/auth/user/login', this.#base)
    const form = new URLSearchParams({ username: this.config.username, password: this.config.password ?? '' })
    let response: Response
    try {
      response = await this.#fetch(url, {
        method: 'POST',
        headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
        body: form,
        signal: AbortSignal.any([
          AbortSignal.timeout(this.config.requestTimeoutMs),
          this.#closeController.signal,
        ]),
      })
    } catch {
      throw new Error('Nacos authentication failed')
    }
    const body = await parseJsonResponse(response)
    if (!response.ok || !isLoginPayload(body)) throw new Error('Nacos authentication failed')
    this.#issuedToken = {
      value: body.accessToken,
      expiresAt: Date.now() + Math.max(1, body.tokenTtl - 60) * 1000,
    }
    return body.accessToken
  }

  private async track<T>(operation: Promise<T>): Promise<T> {
    this.#active.add(operation)
    try {
      return await operation
    } finally {
      this.#active.delete(operation)
    }
  }
}

/**
 * Shared Nacos deployment source: fetches the full deployment document once at startup,
 * freezes restart-only boot sections, and hot-forwards Catalog-only updates on poll.
 */
export class EnterpriseDeploymentSource implements NacosConfigClient {
  readonly #client: NacosConfigClient
  #deployment: EnterpriseDeployment | undefined
  #bootFingerprint: string | undefined
  #subscribed = false
  #closePromise: Promise<void> | undefined
  readonly #governanceListeners = new Set<(config: EnterpriseGovernanceConfig) => void>()
  readonly #skillsListeners = new Set<(config: EnterpriseSkillsConfig) => void>()

  constructor(
    config: Omit<NacosV3ClientConfig, 'pollIntervalMs' | 'requestTimeoutMs'> & {
      pollIntervalMs?: number
      requestTimeoutMs?: number
    },
    clientFactory: (settings: NacosV3ClientConfig) => NacosConfigClient = settings => new NacosV3PollingClient(settings),
  ) {
    this.#client = clientFactory({
      ...config,
      pollIntervalMs: config.pollIntervalMs ?? 5_000,
      requestTimeoutMs: config.requestTimeoutMs ?? 5_000,
    })
  }

  /** Load and freeze static startup configuration before assembling Cordis services. */
  async load(): Promise<EnterpriseDeployment> {
    if (this.#closePromise !== undefined) throw new Error('Enterprise deployment source is closed')
    if (this.#deployment !== undefined) return this.#deployment
    const deployment = parseEnterpriseDeployment(await this.#client.getConfig())
    this.#deployment = deployment
    this.#bootFingerprint = staticBootFingerprint(deployment)
    return deployment
  }

  /** Reuse the initially loaded Catalog section without issuing a duplicate Nacos request. */
  async getConfig(): Promise<string> {
    return serializeCatalogSection(await this.load())
  }

  /** Subscribe to hot-reloaded `runtime.governance` updates from Nacos polling. */
  onGovernanceUpdate(listener: (config: EnterpriseGovernanceConfig) => void): () => void {
    this.#governanceListeners.add(listener)
    return () => { this.#governanceListeners.delete(listener) }
  }

  /** Subscribe to hot-reloaded `runtime.skills` updates from Nacos polling. */
  onSkillsUpdate(listener: (config: EnterpriseSkillsConfig) => void): () => void {
    this.#skillsListeners.add(listener)
    return () => { this.#skillsListeners.delete(listener) }
  }

  /** Poll Nacos and publish Catalog + Governance + Skills updates while static boot sections remain unchanged. */
  subscribe(listener: (content: string) => void, onError: () => void = () => {}): () => void {
    if (this.#closePromise !== undefined) throw new Error('Enterprise deployment source is closed')
    if (this.#subscribed) throw new Error('Enterprise deployment source is already subscribed')
    this.#subscribed = true
    return this.#client.subscribe((raw) => {
      try {
        const next = parseEnterpriseDeployment(raw)
        if (staticBootFingerprint(next) !== this.#bootFingerprint) {
          throw new Error('Static boot configuration changed; restart required')
        }
        this.#deployment = next
        listener(serializeCatalogSection(next))
        for (const govListener of this.#governanceListeners) {
          safeCallback(() => { govListener(next.runtime.governance) })
        }
        for (const skillListener of this.#skillsListeners) {
          safeCallback(() => { skillListener(next.runtime.skills) })
        }
      } catch {
        safeCallback(onError)
      }
    }, onError)
  }

  /** Stop polling and discard retained credentials from memory. */
  close(): Promise<void> {
    this.#closePromise ??= this.closeOnce()
    return this.#closePromise
  }

  private async closeOnce(): Promise<void> {
    this.#deployment = undefined
    this.#bootFingerprint = undefined
    await this.#client.close()
  }
}

function safeCallback(fn: () => void): void {
  try {
    fn()
  } catch {
    // Poll diagnostics cannot interrupt polling teardown.
  }
}

async function parseJsonResponse(response: Response): Promise<unknown> {
  try {
    return await response.json()
  } catch {
    throw new Error('Nacos response was invalid JSON')
  }
}

function isConfigPayload(value: unknown): value is NacosConfigPayload {
  if (typeof value !== 'object' || value === null) return false
  const record = value as { code?: unknown; data?: unknown }
  if (record.code !== 0 || typeof record.data !== 'object' || record.data === null) return false
  const data = record.data as { content?: unknown; md5?: unknown }
  return typeof data.content === 'string' && typeof data.md5 === 'string' && data.md5.length > 0
}

function isLoginPayload(value: unknown): value is NacosLoginPayload {
  if (typeof value !== 'object' || value === null) return false
  const record = value as { accessToken?: unknown; tokenTtl?: unknown }
  return typeof record.accessToken === 'string'
    && record.accessToken.length > 0
    && typeof record.tokenTtl === 'number'
    && Number.isFinite(record.tokenTtl)
    && record.tokenTtl > 0
}
