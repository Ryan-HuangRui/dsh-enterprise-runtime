/** Tool risk classification and deterministic parameter guardrail evaluation. */

import { createHash } from 'node:crypto'
import type { EnterpriseGovernanceConfig, EnterpriseToolPolicyRule } from '@dsh-enterprise/catalog-nacos'
import { PATROL_REVIEW_TOOL_NAME, type ProfileSpec, type TenantContext, type ToolRiskLevel } from '@dsh-enterprise/core'

/** Resolved risk classification and approval requirement for one tool name. */
export interface ResolvedToolPolicy {
  readonly risk: ToolRiskLevel
  readonly requireApproval: boolean
  readonly allowedRoles: readonly string[] | undefined
  readonly reason: string
}

/** Outcome of evaluating deterministic security guardrails against one tool call. */
export type GuardrailEvaluation =
  | { readonly allowed: true; readonly policy: ResolvedToolPolicy }
  | { readonly allowed: false; readonly policy: ResolvedToolPolicy; readonly rule: string; readonly reason: string }

/** Input required to evaluate tool policy and parameter guardrails. */
export interface ToolGuardrailInput {
  readonly toolName: string
  readonly args: Readonly<Record<string, unknown>>
  readonly tenant: TenantContext
  readonly profile: ProfileSpec
  readonly config: EnterpriseGovernanceConfig
}

/**
 * Compute a deterministic SHA-256 hash of canonical sorted-key tool arguments.
 * Used to bind HITL approval tickets to exact approved payloads.
 */
export function canonicalArgsHash(args: unknown): string {
  return createHash('sha256').update(stableStringify(args)).digest('hex')
}

/**
 * Resolve risk classification for `toolName` using exact match first, then longest prefix wildcard (`*`).
 * Falls back to `config.defaultRisk` when no explicit rule matches.
 */
export function classifyToolRisk(toolName: string, config: EnterpriseGovernanceConfig): ResolvedToolPolicy {
  let matched: EnterpriseToolPolicyRule | undefined
  let matchedLen = -1

  for (const rule of config.rules) {
    if (rule.match === toolName) {
      matched = rule
      break
    }
    if (rule.match.endsWith('*')) {
      const prefix = rule.match.slice(0, -1)
      if (toolName.startsWith(prefix) && prefix.length > matchedLen) {
        matched = rule
        matchedLen = prefix.length
      }
    }
  }

  const risk: ToolRiskLevel = matched?.risk ?? config.defaultRisk
  const requireApproval = matched?.requireApproval ?? (risk === 'WRITE')
  const reason = matched?.reason ?? defaultReason(toolName, risk)
  return {
    risk,
    requireApproval: risk === 'READ' || risk === 'DENY' ? false : requireApproval,
    allowedRoles: matched?.allowedRoles,
    reason,
  }
}

/**
 * Evaluate all deterministic security guardrails for one tool call.
 * Guardrails fail closed before any HITL approval ticket is created and also run
 * inside DSH's monotonic `ctx.tools.guard()` hook so no listener can override denial.
 */
export function evaluateToolGuardrails(input: ToolGuardrailInput): GuardrailEvaluation {
  const { toolName, args, tenant, profile, config } = input

  // Profile-owned and patrol structured output tools are always read-equivalent and allowed.
  if (
    (profile.output.mode === 'structured_tool' && toolName === profile.output.toolName)
    || (profile.id === 'ops_patrol' && toolName === PATROL_REVIEW_TOOL_NAME)
  ) {
    return {
      allowed: true,
      policy: { risk: 'READ', requireApproval: false, allowedRoles: undefined, reason: 'Structured output tool' },
    }
  }

  const policy = classifyToolRisk(toolName, config)

  if (policy.risk === 'DENY') {
    return { allowed: false, policy, rule: 'risk_deny', reason: policy.reason }
  }

  // Read-only / evaluation profiles cannot invoke side-effect tools (NOTIFY or WRITE).
  if (profile.id === 'eval_runner' && (policy.risk === 'WRITE' || policy.risk === 'NOTIFY')) {
    return {
      allowed: false,
      policy,
      rule: 'profile_readonly',
      reason: `Profile "${profile.id}" prohibits ${policy.risk} tool "${toolName}"`,
    }
  }

  // Role allowlist when configured on the matched policy rule.
  const isAdmin = tenant.roles.includes('ops:admin')
  if (policy.allowedRoles !== undefined && policy.allowedRoles.length > 0 && !isAdmin) {
    const hasRole = policy.allowedRoles.some(role => tenant.roles.includes(role))
    if (!hasRole) {
      return {
        allowed: false,
        policy,
        rule: 'role_missing',
        reason: `Caller lacks required role (${policy.allowedRoles.join(' | ')}) for tool "${toolName}"`,
      }
    }
  }

  // Store-scope authorization check against JWT `scopes` (`store:<id>` or `store:*`).
  if (config.guardrails.enforceStoreScope && !isAdmin && !tenant.scopes.includes('store:*')) {
    const allowedStores = new Set(
      tenant.scopes
        .filter(scope => scope.startsWith('store:'))
        .map(scope => scope.slice('store:'.length)),
    )
    const referencedStores = extractStringValuesByKeys(args, config.guardrails.storeIdArgKeys)
    for (const storeId of referencedStores) {
      if (!allowedStores.has(storeId)) {
        return {
          allowed: false,
          policy,
          rule: 'store_scope_violation',
          reason: `Caller is not authorized for storeId "${storeId}"`,
        }
      }
    }
  }

  // Query blast-radius guardrails: lookback window cap.
  const windows = extractNumberValuesByKeys(args, ['windowMinutes', 'window_minutes'])
  for (const w of windows) {
    if (w > config.guardrails.maxWindowMinutes) {
      return {
        allowed: false,
        policy,
        rule: 'window_limit_exceeded',
        reason: `Requested windowMinutes (${String(w)}) exceeds governance limit (${String(config.guardrails.maxWindowMinutes)})`,
      }
    }
  }

  // Query blast-radius guardrails: result limit cap.
  const limits = extractNumberValuesByKeys(args, ['limit', 'size', 'maxResults', 'max_results'])
  for (const lim of limits) {
    if (lim > config.guardrails.maxResultLimit) {
      return {
        allowed: false,
        policy,
        rule: 'result_limit_exceeded',
        reason: `Requested result limit (${String(lim)}) exceeds governance limit (${String(config.guardrails.maxResultLimit)})`,
      }
    }
  }

  // Query blast-radius guardrails: log/metric index allowlist & wildcard block.
  const indices = extractStringValuesByKeys(args, ['index', 'indexPattern', 'index_pattern'])
  for (const idx of indices) {
    if (idx === '*' || idx === '_all' || idx.startsWith('*')) {
      return {
        allowed: false,
        policy,
        rule: 'index_wildcard_denied',
        reason: `Broad wildcard index "${idx}" is prohibited by governance policy`,
      }
    }
    if (config.guardrails.allowedIndexPrefixes.length > 0) {
      const ok = config.guardrails.allowedIndexPrefixes.some(prefix => idx.startsWith(prefix))
      if (!ok) {
        return {
          allowed: false,
          policy,
          rule: 'index_not_allowed',
          reason: `Index "${idx}" is outside allowed prefixes`,
        }
      }
    }
  }

  return { allowed: true, policy }
}

function defaultReason(toolName: string, risk: ToolRiskLevel): string {
  switch (risk) {
    case 'READ': return `Read-only tool "${toolName}" permitted`
    case 'NOTIFY': return `Notification tool "${toolName}" governed by policy`
    case 'WRITE': return `Write tool "${toolName}" requires human approval`
    case 'DENY': return `Tool "${toolName}" is denied by governance policy`
  }
}

function extractStringValuesByKeys(obj: unknown, keys: readonly string[]): string[] {
  const keySet = new Set(keys)
  const found: string[] = []
  const walk = (node: unknown): void => {
    if (Array.isArray(node)) {
      for (const item of node) walk(item)
      return
    }
    if (typeof node !== 'object' || node === null) return
    for (const [k, v] of Object.entries(node)) {
      if (keySet.has(k) && (typeof v === 'string' || typeof v === 'number')) {
        const trimmed = String(v).trim()
        if (trimmed.length > 0) found.push(trimmed)
      } else {
        walk(v)
      }
    }
  }
  walk(obj)
  return found
}

function extractNumberValuesByKeys(obj: unknown, keys: readonly string[]): number[] {
  const keySet = new Set(keys)
  const found: number[] = []
  const walk = (node: unknown): void => {
    if (Array.isArray(node)) {
      for (const item of node) walk(item)
      return
    }
    if (typeof node !== 'object' || node === null) return
    for (const [k, v] of Object.entries(node)) {
      if (keySet.has(k) && typeof v === 'number' && Number.isFinite(v)) {
        found.push(v)
      } else {
        walk(v)
      }
    }
  }
  walk(obj)
  return found
}

function stableStringify(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(stableStringify).join(',')}]`
  if (value !== null && typeof value === 'object') {
    const entries = Object.entries(value as Record<string, unknown>)
      .filter(([, v]) => v !== undefined)
      .sort(([a], [b]) => a.localeCompare(b))
    return `{${entries.map(([k, v]) => `${JSON.stringify(k)}:${stableStringify(v)}`).join(',')}}`
  }
  return JSON.stringify(value)
}
