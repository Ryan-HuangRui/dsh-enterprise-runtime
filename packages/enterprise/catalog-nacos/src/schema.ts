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

const jwtAuthSchema = z.discriminatedUnion('algorithm', [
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
    auth: jwtAuthSchema,
    mysql: z.object({
      uri: nonEmpty.refine(v => !PLACEHOLDER_PATTERN.test(v), 'mysql uri must not be a placeholder'),
      connectionLimit: z.number().int().positive().default(10),
      migrateOnStart: z.literal(false).default(false),
    }).strict(),
    execution: z.object({
      maxActiveTurns: z.number().int().positive().default(16),
      eventWatchPageSize: z.number().int().positive().default(100),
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
    execution: deployment.runtime.execution,
    mcp: deployment.runtime.mcp,
  })).digest('hex')
}

/** Serialize only the hot-reloadable Catalog section without boot secrets. */
export function serializeCatalogSection(deployment: EnterpriseDeployment): string {
  return JSON.stringify(deployment.runtime.catalog)
}
