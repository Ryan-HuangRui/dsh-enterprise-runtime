/** Deployment and Catalog schemas for Nacos 3 (`enterprise-runtime-v1`). */

import { createHash } from 'node:crypto'
import yaml from 'js-yaml'
import { z } from 'zod'

/** Pattern rejecting accidental template/placeholder credentials or locators. */
export const PLACEHOLDER_PATTERN = /(?:^<.*>$|placeholder|change[-_ ]?me|replace[-_ ]?me|example\.invalid|\btodo\b)/iu

const nonEmpty = z.string().trim().min(1)
const headerMap = z.record(nonEmpty, nonEmpty)
const uniqueNonEmpty = z.array(nonEmpty).min(1)
  .refine(values => new Set(values).size === values.length, 'values must be unique')

const modelRetrySchema = z.object({
  maxRetries: z.number().int().min(0).max(10).default(3),
  initialDelayMs: z.number().int().min(10).max(30_000).default(500),
  maxDelayMs: z.number().int().min(10).max(60_000).default(8_000),
}).strict()

const modelFallbackTargetSchema = z.object({
  routeRef: nonEmpty,
  configVersion: nonEmpty,
  model: nonEmpty,
}).strict()

const modelRouteSchema = z.object({
  configVersion: nonEmpty,
  provider: nonEmpty,
  api: nonEmpty.optional(),
  baseURL: z.url(),
  allowedModels: uniqueNonEmpty,
  reasoningEfforts: z.array(z.enum(['low', 'medium', 'high']))
    .refine(values => new Set(values).size === values.length, 'values must be unique')
    .optional()
    .default([]),
  retry: modelRetrySchema.optional(),
  fallbackRoutes: z.array(modelFallbackTargetSchema).default([]),
  auth: z.object({ headers: headerMap }).strict(),
}).strict()

const mcpServerSchema = z.object({
  configVersion: nonEmpty,
  transport: z.literal('streamable-http'),
  url: z.url(),
  connectTimeoutMs: z.number().int().positive().default(5_000),
  toolCallTimeoutMs: z.number().int().positive().default(30_000),
  auth: z.object({ headers: headerMap }).strict(),
}).strict()

/** Schema for a single tool risk classification rule. */
export const toolPolicyRuleSchema = z.object({
  match: nonEmpty,
  risk: z.enum(['READ', 'NOTIFY', 'WRITE', 'DENY']),
  requireApproval: z.boolean().optional(),
  allowedRoles: z.array(nonEmpty).optional(),
  reason: nonEmpty.optional(),
}).strict()

/** Schema for hot-reloadable governance policy, guardrails, redaction, HITL, and tenant quotas. */
export const enterpriseGovernanceConfigSchema = z.object({
  defaultRisk: z.enum(['READ', 'NOTIFY', 'WRITE', 'DENY']).default('READ'),
  rules: z.array(toolPolicyRuleSchema).default([]),
  guardrails: z.object({
    enforceStoreScope: z.boolean().default(true),
    storeIdArgKeys: z.array(nonEmpty).default(['storeId', 'store_id']),
    maxWindowMinutes: z.number().int().positive().default(120),
    maxResultLimit: z.number().int().positive().default(200),
    allowedIndexPrefixes: z.array(nonEmpty).default([]),
  }).strict().default({
    enforceStoreScope: true,
    storeIdArgKeys: ['storeId', 'store_id'],
    maxWindowMinutes: 120,
    maxResultLimit: 200,
    allowedIndexPrefixes: [],
  }),
  redaction: z.object({
    enabled: z.boolean().default(true),
  }).strict().default({ enabled: true }),
  hitl: z.object({
    enabled: z.boolean().default(true),
    approverRoles: z.array(nonEmpty).default(['ops:approve', 'ops:admin']),
    preventSelfApproval: z.boolean().default(true),
    defaultTtlSeconds: z.number().int().min(30).max(86_400).default(3600),
  }).strict().default({
    enabled: true,
    approverRoles: ['ops:approve', 'ops:admin'],
    preventSelfApproval: true,
    defaultTtlSeconds: 3600,
  }),
  quota: z.object({
    enabled: z.boolean().default(true),
    requestsPerMinutePerTenant: z.number().int().positive().default(60),
    maxConcurrentTurnsPerTenant: z.number().int().positive().default(8),
    concurrencyLeaseSeconds: z.number().int().min(10).max(3600).default(300),
  }).strict().default({
    enabled: true,
    requestsPerMinutePerTenant: 60,
    maxConcurrentTurnsPerTenant: 8,
    concurrencyLeaseSeconds: 300,
  }),
}).strict()

/** Schema for network-isolated Docker sandbox settings. */
export const enterpriseSandboxConfigSchema = z.object({
  enabled: z.boolean().default(false),
  image: nonEmpty.default('public.ecr.aws/docker/library/python:3.12-alpine3.20'),
  memoryMb: z.number().int().min(32).max(2048).default(128),
  cpus: z.number().min(0.1).max(4).default(0.5),
  pidsLimit: z.number().int().min(16).max(512).default(64),
  timeoutMs: z.number().int().min(1_000).max(120_000).default(15_000),
  maxOutputBytes: z.number().int().min(1024).max(1_048_576).default(65_536),
}).strict()

/** Schema for Redis spill-store and context budget governance. */
export const enterpriseContextConfigSchema = z.object({
  maxInlineTokens: z.number().int().min(100).max(32_000).default(600),
  spillTtlSeconds: z.number().int().min(60).max(86_400).default(7_200),
  maxArtifactReadBytes: z.number().int().min(1024).max(262_144).default(32_768),
}).strict()

/** Schema for multi-replica HA lease, crash recovery scanning, and side-effect idempotency settings. */
export const enterpriseHaConfigSchema = z.object({
  enabled: z.boolean().default(false),
  leaseTtlMs: z.number().int().min(1_000).max(120_000).default(15_000),
  heartbeatIntervalMs: z.number().int().min(250).max(30_000).default(5_000),
  recoveryScanIntervalMs: z.number().int().min(500).max(60_000).default(5_000),
  maxRecoveryAttempts: z.number().int().min(1).max(10).default(3),
}).strict()

/** Schema for one curated filesystem Skill root with optional allowlist. */
export const enterpriseSkillDirectorySchema = z.object({
  path: nonEmpty,
  allowlist: z.array(nonEmpty).optional(),
}).strict()

/** Schema for hot-reloadable curated Skill catalog mounted onto DSH `ctx.skills`. */
export const enterpriseSkillsConfigSchema = z.object({
  enabled: z.boolean().default(false),
  directories: z.array(enterpriseSkillDirectorySchema).default([]),
  maxReferenceBytes: z.number().int().min(4_096).max(1_048_576).default(262_144),
}).strict()

/** Schema for optional OpenTelemetry OTLP export via official `@deepseek-ai/dsh-otel`. */
export const enterpriseTelemetryConfigSchema = z.object({
  otel: z.object({
    enabled: z.boolean().default(false),
    endpoint: z.url().optional(),
    serviceName: nonEmpty.default('dsh-enterprise-runtime'),
    headers: headerMap.default({}),
    scheduledDelayMillis: z.number().int().min(100).max(60_000).default(5_000),
    maxExportBatchSize: z.number().int().min(1).max(2_048).default(128),
  }).strict().superRefine((value, ctx) => {
    if (value.enabled && (value.endpoint === undefined || PLACEHOLDER_PATTERN.test(value.endpoint))) {
      ctx.addIssue({
        code: 'custom',
        message: 'telemetry.otel.endpoint must be a real URL when enabled',
        path: ['endpoint'],
      })
    }
  }).default({
    enabled: false,
    serviceName: 'dsh-enterprise-runtime',
    headers: {},
    scheduledDelayMillis: 5_000,
    maxExportBatchSize: 128,
  }),
}).strict()

const DEFAULT_GOVERNANCE_CONFIG = enterpriseGovernanceConfigSchema.parse({})
const DEFAULT_SANDBOX_CONFIG = enterpriseSandboxConfigSchema.parse({})
const DEFAULT_CONTEXT_CONFIG = enterpriseContextConfigSchema.parse({})
const DEFAULT_HA_CONFIG = enterpriseHaConfigSchema.parse({})
const DEFAULT_SKILLS_CONFIG = enterpriseSkillsConfigSchema.parse({})
const DEFAULT_TELEMETRY_CONFIG = enterpriseTelemetryConfigSchema.parse({})

/** Schema for the hot-reloadable multi-model and multi-MCP Catalog section. */
export const enterpriseCatalogSchema = z.object({
  catalogVersion: z.literal('enterprise-catalog-v1'),
  modelRoutes: z.record(nonEmpty, modelRouteSchema),
  mcpServers: z.record(nonEmpty, mcpServerSchema),
}).strict().superRefine((value, ctx) => {
  if (Object.keys(value.modelRoutes).length === 0) {
    ctx.addIssue({ code: 'custom', message: 'modelRoutes must not be empty', path: ['modelRoutes'] })
  }
})

const oidcClaimMappingSchema = z.object({
  tenantId: nonEmpty.optional(),
  workspaceId: nonEmpty.optional(),
  principalType: nonEmpty.optional(),
  roles: nonEmpty.optional(),
  scopes: nonEmpty.optional(),
  defaultWorkspaceId: nonEmpty.optional(),
  defaultPrincipalType: z.enum(['human', 'service']).optional(),
}).strict()

const authConfigSchema = z.union([
  z.object({
    mode: z.literal('jwt'),
    algorithm: z.literal('HS256'),
    issuer: nonEmpty,
    audience: nonEmpty,
    hs256Secret: z.string().min(16).refine(v => !PLACEHOLDER_PATTERN.test(v), 'secret must not be a placeholder'),
  }).strict(),
  z.object({
    mode: z.literal('jwt'),
    algorithm: z.literal('RS256'),
    issuer: nonEmpty,
    audience: nonEmpty,
    publicKeyPem: nonEmpty,
  }).strict(),
  z.object({
    mode: z.literal('oidc_jwks'),
    jwksUri: z.url().refine(v => !PLACEHOLDER_PATTERN.test(v), 'jwksUri must not be a placeholder'),
    issuer: nonEmpty,
    audience: nonEmpty,
    algorithms: z.array(z.enum(['RS256', 'ES256', 'PS256'])).min(1).default(['RS256']),
    cooldownDurationMs: z.number().int().min(1_000).max(300_000).default(30_000),
    cacheMaxAgeMs: z.number().int().min(5_000).max(86_400_000).default(600_000),
    claimMapping: oidcClaimMappingSchema.optional(),
  }).strict(),
])

/** Complete Nacos deployment document schema (`enterprise-runtime-v1`). */
export const enterpriseDeploymentSchema = z.object({
  enterpriseDeploymentVersion: z.literal('enterprise-runtime-v1'),
  runtime: z.object({
    http: z.object({
      host: nonEmpty.default('127.0.0.1'),
      port: z.number().int().min(0).max(65_535).default(8080),
      heartbeatIntervalMs: z.number().int().min(100).default(15_000),
      eventPageSize: z.number().int().min(1).max(1_000).default(200),
      maxRequestBodyBytes: z.number().int().positive().default(1024 * 1024),
    }).strict().default({
      host: '127.0.0.1',
      port: 8080,
      heartbeatIntervalMs: 15_000,
      eventPageSize: 200,
      maxRequestBodyBytes: 1024 * 1024,
    }),
    auth: authConfigSchema,
    mysql: z.object({
      uri: nonEmpty.refine(v => !PLACEHOLDER_PATTERN.test(v), 'mysql uri must not be a placeholder'),
      connectionLimit: z.number().int().positive().default(10),
      migrateOnStart: z.literal(false).default(false),
    }).strict(),
    redis: z.object({
      url: nonEmpty.refine(v => !PLACEHOLDER_PATTERN.test(v), 'redis url must not be a placeholder'),
      keyPrefix: nonEmpty.default('ent:'),
      connectTimeoutMs: z.number().int().positive().default(5_000),
    }).strict().optional(),
    sandbox: enterpriseSandboxConfigSchema.default(DEFAULT_SANDBOX_CONFIG),
    context: enterpriseContextConfigSchema.default(DEFAULT_CONTEXT_CONFIG),
    ha: enterpriseHaConfigSchema.default(DEFAULT_HA_CONFIG),
    skills: enterpriseSkillsConfigSchema.default(DEFAULT_SKILLS_CONFIG),
    telemetry: enterpriseTelemetryConfigSchema.default(DEFAULT_TELEMETRY_CONFIG),
    governance: enterpriseGovernanceConfigSchema.default(DEFAULT_GOVERNANCE_CONFIG),
    execution: z.object({
      maxActiveTurns: z.number().int().positive().default(16),
      eventWatchPageSize: z.number().int().positive().default(100),
      maxStepsPerTurn: z.number().int().min(1).max(200).optional(),
    }).strict().default({
      maxActiveTurns: 16,
      eventWatchPageSize: 100,
    }),
    mcp: z.object({
      discoveryTimeoutMs: z.number().int().positive().default(10_000),
      maxToolsPerServer: z.number().int().positive().default(100),
      maxTotalToolsPerSession: z.number().int().positive().default(200),
      maxSchemaBytes: z.number().int().positive().default(256 * 1024),
    }).strict().default({
      discoveryTimeoutMs: 10_000,
      maxToolsPerServer: 100,
      maxTotalToolsPerSession: 200,
      maxSchemaBytes: 256 * 1024,
    }),
    catalog: enterpriseCatalogSchema,
  }).strict(),
}).strict()

/** Parsed validated Tool Policy rule. */
export type EnterpriseToolPolicyRule = z.infer<typeof toolPolicyRuleSchema>

/** Parsed validated Governance configuration. */
export type EnterpriseGovernanceConfig = z.infer<typeof enterpriseGovernanceConfigSchema>

/** Parsed validated Docker Sandbox configuration. */
export type EnterpriseSandboxConfig = z.infer<typeof enterpriseSandboxConfigSchema>

/** Parsed validated Context Spill configuration. */
export type EnterpriseContextConfig = z.infer<typeof enterpriseContextConfigSchema>

/** Parsed validated High-Availability configuration. */
export type EnterpriseHaConfig = z.infer<typeof enterpriseHaConfigSchema>

/** Parsed validated curated Skills configuration. */
export type EnterpriseSkillsConfig = z.infer<typeof enterpriseSkillsConfigSchema>

/** Parsed validated Model Retry configuration. */
export type EnterpriseModelRetryConfig = z.infer<typeof modelRetrySchema>

/** Parsed validated Model Fallback Target configuration. */
export type EnterpriseModelFallbackTarget = z.infer<typeof modelFallbackTargetSchema>

/** Parsed validated OpenTelemetry configuration. */
export type EnterpriseTelemetryConfig = z.infer<typeof enterpriseTelemetryConfigSchema>

/** Parsed validated Catalog document. */
export type EnterpriseCatalogDocument = z.infer<typeof enterpriseCatalogSchema>

/** Parsed validated Deployment document. */
export type EnterpriseDeployment = z.infer<typeof enterpriseDeploymentSchema>

/**
 * Parse and validate a complete YAML or JSON enterprise deployment document.
 * Errors are sanitized so credentials never leak in startup diagnostics.
 * @param source - raw YAML or JSON document from Nacos.
 * @returns validated deployment configuration.
 */
export function parseEnterpriseDeployment(source: string): EnterpriseDeployment {
  try {
    const raw: unknown = yaml.load(source)
    return enterpriseDeploymentSchema.parse(raw)
  } catch {
    throw new Error('Enterprise deployment document is invalid')
  }
}

/**
 * Parse and validate only the hot-reloadable Catalog document.
 * @param source - raw YAML or JSON catalog string.
 * @returns validated catalog document.
 */
export function parseEnterpriseCatalogDocument(source: string): EnterpriseCatalogDocument {
  try {
    const raw: unknown = yaml.load(source)
    return enterpriseCatalogSchema.parse(raw)
  } catch {
    throw new Error('Enterprise catalog document is invalid')
  }
}

/**
 * Compute a deterministic digest of restart-only boot sections (excluding hot-reloadable `catalog`).
 * @param deployment - validated complete deployment document.
 * @returns SHA-256 hex fingerprint.
 */
export function staticBootFingerprint(deployment: EnterpriseDeployment): string {
  return createHash('sha256').update(JSON.stringify({
    http: deployment.runtime.http,
    auth: deployment.runtime.auth,
    mysql: deployment.runtime.mysql,
    redis: deployment.runtime.redis ?? null,
    sandbox: deployment.runtime.sandbox,
    context: deployment.runtime.context,
    ha: deployment.runtime.ha,
    telemetry: deployment.runtime.telemetry,
    execution: deployment.runtime.execution,
    mcp: deployment.runtime.mcp,
  })).digest('hex')
}

/** Serialize only the hot-reloadable Catalog section without boot secrets. */
export function serializeCatalogSection(deployment: EnterpriseDeployment): string {
  return JSON.stringify(deployment.runtime.catalog)
}
