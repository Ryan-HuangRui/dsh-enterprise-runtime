/** Environment bootstrap for Nacos 3 locators, replica identity, and operational log path. */

import { hostname } from 'node:os'
import { isAbsolute } from 'node:path'
import { PLACEHOLDER_PATTERN, type NacosV3ClientConfig } from '@dsh-enterprise/catalog-nacos'

/** Validated startup environment before Cordis services mount. */
export interface EnterpriseBootstrapEnv {
  readonly nacos: Omit<NacosV3ClientConfig, 'pollIntervalMs' | 'requestTimeoutMs'> & {
    readonly pollIntervalMs: number
    readonly requestTimeoutMs: number
  }
  readonly logPath: string
  readonly replicaId: string
  readonly httpPortOverride?: number
}

const DEFAULT_LOG_PATH = '/app/logs/enterprise-runtime.log'
const DEFAULT_POLL_MS = 5_000
const DEFAULT_TIMEOUT_MS = 5_000

/**
 * Parse and validate Nacos 3 locators, optional auth, and absolute log path from process env.
 * Rejects placeholders and ambiguous auth combinations without echoing secret values.
 */
export function resolveEnterpriseBootstrapEnv(env: NodeJS.ProcessEnv): EnterpriseBootstrapEnv {
  const serverAddr = requiredLocator(env, 'ENT_NACOS_SERVER_ADDR')
  const namespace = requiredLocator(env, 'ENT_NACOS_NAMESPACE')
  const group = requiredLocator(env, 'ENT_NACOS_GROUP')
  const dataId = requiredLocator(env, 'ENT_NACOS_DATA_ID')

  try {
    const parsed = new URL(serverAddr)
    if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') throw new Error('protocol')
  } catch {
    throw new Error('ENT_NACOS_SERVER_ADDR must be an absolute HTTP(S) URL')
  }

  const logPath = env.ENT_RUNTIME_LOG_PATH?.trim() || DEFAULT_LOG_PATH
  if (!isAbsolute(logPath)) {
    throw new Error('ENT_RUNTIME_LOG_PATH must be an absolute path')
  }

  const username = env.ENT_NACOS_USERNAME
  const password = env.ENT_NACOS_PASSWORD
  const accessToken = env.ENT_NACOS_ACCESS_TOKEN
  const hasUser = username !== undefined
  const hasPass = password !== undefined
  if (hasUser !== hasPass
    || (accessToken !== undefined && hasUser)
    || [username, password, accessToken].some(v => v !== undefined && (!v.trim() || PLACEHOLDER_PATTERN.test(v)))) {
    throw new Error('Nacos authentication environment configuration is invalid')
  }

  const pollIntervalMs = parsePositiveInt(env.ENT_NACOS_POLL_INTERVAL_MS, DEFAULT_POLL_MS, 'ENT_NACOS_POLL_INTERVAL_MS')
  const requestTimeoutMs = parsePositiveInt(env.ENT_NACOS_REQUEST_TIMEOUT_MS, DEFAULT_TIMEOUT_MS, 'ENT_NACOS_REQUEST_TIMEOUT_MS')
  const replicaId = env.ENT_REPLICA_ID?.trim() || `${hostname()}-${String(process.pid)}`
  const httpPortOverride = parseOptionalPort(env.ENT_RUNTIME_HTTP_PORT)

  return {
    nacos: {
      serverAddr,
      namespace,
      group,
      dataId,
      pollIntervalMs,
      requestTimeoutMs,
      ...(username !== undefined && password !== undefined ? { username, password } : {}),
      ...(accessToken === undefined ? {} : { accessToken }),
    },
    logPath,
    replicaId,
    ...(httpPortOverride === undefined ? {} : { httpPortOverride }),
  }
}

function requiredLocator(env: NodeJS.ProcessEnv, key: string): string {
  const value = env[key]?.trim()
  if (value === undefined || value.length === 0) throw new Error(`${key} is required`)
  if (PLACEHOLDER_PATTERN.test(value)) throw new Error(`${key} must not be a placeholder`)
  return value
}

function parsePositiveInt(raw: string | undefined, fallback: number, name: string): number {
  if (raw === undefined || raw.trim().length === 0) return fallback
  const n = Number(raw)
  if (!Number.isInteger(n) || n < 100) throw new Error(`${name} must be an integer >= 100`)
  return n
}

function parseOptionalPort(raw: string | undefined): number | undefined {
  if (raw === undefined || raw.trim().length === 0) return undefined
  const n = Number(raw)
  if (!Number.isInteger(n) || n < 0 || n > 65_535) {
    throw new Error('ENT_RUNTIME_HTTP_PORT must be an integer between 0 and 65535')
  }
  return n
}
