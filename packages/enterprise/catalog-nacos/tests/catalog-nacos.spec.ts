import { Context } from '@deepseek-ai/cordis'
import { describe, expect, it, vi } from 'vitest'
import {
  createEnterprisePiAiAdapter,
  EnterpriseCatalogGenerations,
  EnterpriseCatalogService,
  EnterpriseDeploymentSource,
  EnterpriseModelResolver,
  parseEnterpriseDeployment,
  qualifyMcpToolName,
  serializeCatalogSection,
} from '../src/index.ts'

const baseDeploymentYaml = `
enterpriseDeploymentVersion: enterprise-runtime-v1
runtime:
  http:
    host: 127.0.0.1
    port: 8080
  auth:
    mode: jwt
    algorithm: HS256
    issuer: dsh-enterprise-test
    audience: dsh-enterprise-runtime
    hs256Secret: super-secret-jwt-key-2026
  mysql:
    uri: mysql://ent_runtime:db-secret-2026@127.0.0.1:3306/ent_runtime
    connectionLimit: 8
    migrateOnStart: false
  catalog:
    catalogVersion: enterprise-catalog-v1
    modelRoutes:
      deepseek-main:
        configVersion: v1
        provider: deepseek
        baseURL: https://model.internal.test/v1
        allowedModels: [deepseek-flash, deepseek-v4-pro]
        reasoningEfforts: []
        auth:
          headers:
            Authorization: Bearer model-api-secret
      custom-gw:
        configVersion: v1
        provider: internal-gateway
        api: openai-completions
        baseURL: https://gw.internal.test/v1
        allowedModels: [qwen3-ops-32b]
        auth:
          headers:
            x-api-key: gw-secret
    mcpServers:
      logs:
        configVersion: v1
        transport: streamable-http
        url: http://127.0.0.1:19001/mcp
        connectTimeoutMs: 5000
        toolCallTimeoutMs: 15000
        auth:
          headers:
            Authorization: Bearer mcp-logs-secret
      metrics:
        configVersion: v1
        transport: streamable-http
        url: http://127.0.0.1:19002/mcp
        connectTimeoutMs: 5000
        toolCallTimeoutMs: 15000
        auth:
          headers: {}
`

describe('@dsh-enterprise/catalog-nacos', () => {
  it('parses multi-MCP deployment documents, enforces migrateOnStart=false, and rejects placeholders', () => {
    const parsed = parseEnterpriseDeployment(baseDeploymentYaml)
    expect(Object.keys(parsed.runtime.catalog.mcpServers)).toEqual(['logs', 'metrics'])
    expect(parsed.runtime.mysql.migrateOnStart).toBe(false)

    expect(() => parseEnterpriseDeployment(baseDeploymentYaml.replace('migrateOnStart: false', 'migrateOnStart: true')))
      .toThrow('Enterprise deployment document is invalid')
    expect(() => parseEnterpriseDeployment(baseDeploymentYaml.replace('super-secret-jwt-key-2026', 'change-me-please-12345')))
      .toThrow('Enterprise deployment document is invalid')
  })

  it('shares one Nacos fetch, hot-reloads catalog generations, and blocks static boot mutations', async () => {
    let emit: ((raw: string) => void) | undefined
    const mockClient = {
      getConfig: vi.fn(async () => baseDeploymentYaml),
      subscribe: vi.fn((listener: (raw: string) => void) => {
        emit = listener
        return vi.fn()
      }),
      close: vi.fn(async () => {}),
    }
    const source = new EnterpriseDeploymentSource({
      serverAddr: 'http://127.0.0.1:8848',
      namespace: 'ent-local',
      group: 'DEFAULT_GROUP',
      dataId: 'enterprise-runtime.yml',
    }, () => mockClient)

    const initial = await source.load()
    expect(await source.getConfig()).toBe(serializeCatalogSection(initial))
    expect(mockClient.getConfig).toHaveBeenCalledOnce()

    const onUpdate = vi.fn()
    const onError = vi.fn()
    source.subscribe(onUpdate, onError)

    // Catalog-only version bump succeeds
    emit?.(baseDeploymentYaml.replace('configVersion: v1\n        provider: deepseek', 'configVersion: v2\n        provider: deepseek'))
    expect(onUpdate).toHaveBeenCalledOnce()
    expect(onError).not.toHaveBeenCalled()

    // Mutating restart-only mysql.connectionLimit is rejected
    emit?.(baseDeploymentYaml.replace('connectionLimit: 8', 'connectionLimit: 12'))
    expect(onUpdate).toHaveBeenCalledOnce()
    expect(onError).toHaveBeenCalledOnce()

    await source.close()
    expect(mockClient.close).toHaveBeenCalledOnce()
  })

  it('retains immutable versions, rejects in-place version mutation, and never leaks secrets publicly', () => {
    const generations = new EnterpriseCatalogGenerations()
    const parsed = parseEnterpriseDeployment(baseDeploymentYaml)
    const first = generations.accept(serializeCatalogSection(parsed))
    expect(first).toEqual({ kind: 'accepted', generation: 1 })

    const pub = generations.currentPublic()
    expect(pub.mcpServers).toHaveLength(2)
    expect(JSON.stringify(pub)).not.toMatch(/model-api-secret|gw-secret|mcp-logs-secret|internal\.test|19001/u)

    // Mutating same ref+version is rejected
    const mutated = baseDeploymentYaml.replace('Bearer model-api-secret', 'Bearer mutated-secret')
    const rejected = generations.accept(serializeCatalogSection(parseEnterpriseDeployment(mutated)))
    expect(rejected).toEqual({ kind: 'rejected', code: 'CATALOG_VERSION_MUTATED' })

    // Bumping configVersion retains both v1 and v2
    const v2 = baseDeploymentYaml.replace('configVersion: v1\n        provider: deepseek', 'configVersion: v2\n        provider: deepseek')
    expect(generations.accept(serializeCatalogSection(parseEnterpriseDeployment(v2)))).toEqual({
      kind: 'accepted',
      generation: 2,
    })
    expect(generations.modelBinding('deepseek-main', 'v1')?.configVersion).toBe('v1')
    expect(generations.modelBinding('deepseek-main', 'v2')?.configVersion).toBe('v2')
  })

  it('resolves built-in, custom deepseek, and custom openai-compatible gateway models via pi-ai', async () => {
    const ctx = new Context()
    const parsed = parseEnterpriseDeployment(baseDeploymentYaml)
    const catalog = new EnterpriseCatalogService(ctx, {
      getConfig: async () => serializeCatalogSection(parsed),
      subscribe: () => () => {},
      close: async () => {},
    })
    await catalog.start()
    const resolver = new EnterpriseModelResolver(ctx)

    const deepseekRoute = catalog.generations.modelBinding('deepseek-main', 'v1')
    expect(deepseekRoute).toBeDefined()
    const dsAdapter = createEnterprisePiAiAdapter(ctx, deepseekRoute!)
    await expect(dsAdapter.resolveModel('deepseek', 'deepseek-flash')).resolves.toMatchObject({ id: 'deepseek-flash' })
    await expect(dsAdapter.resolveModel('deepseek', 'deepseek-v4-pro')).resolves.toMatchObject({ id: 'deepseek-v4-pro' })

    const customRoute = catalog.generations.modelBinding('custom-gw', 'v1')
    expect(customRoute).toBeDefined()
    const gwAdapter = createEnterprisePiAiAdapter(ctx, customRoute!)
    await expect(gwAdapter.resolveModel('internal-gateway', 'qwen3-ops-32b')).resolves.toMatchObject({ id: 'qwen3-ops-32b' })

    const binding = resolver.resolve({ routeRef: 'deepseek-main', configVersion: 'v1', model: 'deepseek-flash' })
    expect(binding.snapshot.provider).toBe('deepseek')
    expect(JSON.stringify(binding.snapshot)).not.toContain('model-api-secret')

    await ctx.fiber.dispose()
  })

  it('qualifies MCP tool names deterministically within the 64-character wire cap', () => {
    expect(qualifyMcpToolName('logs', 'search_errors')).toBe('mcp__logs__search_errors')
    const longName = qualifyMcpToolName('observability-production-metrics', 'query_store_checkout_latency_percentile_over_window_v2')
    expect(longName.length).toBeLessThanOrEqual(64)
    expect(longName).toMatch(/^mcp__observability-production-metrics__/u)
  })
})
