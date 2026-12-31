/** Generic optional structured patrol review contract, JSON schema, and deterministic per-item validator. */

import { z } from 'zod'
import { EnterpriseError } from './errors.ts'
import type { TenantContext } from './tenant.ts'

/** Per-item review verdict supported by the generic structured patrol review contract. */
export type PatrolReviewItemVerdict =
  | 'benign'
  | 'confirmed_anomaly'
  | 'needs_recovery'
  | 'escalate'
  | 'needs_human'

/** Batch-level verdict summarizing all reviewed items in one patrol cycle. */
export type PatrolReviewBatchVerdict =
  | 'ok'
  | 'action_required'
  | 'escalate'
  | 'needs_human'

/** Severity classification of an item's operational impact. */
export type PatrolReviewImpactSeverity =
  | 'none'
  | 'low'
  | 'medium'
  | 'high'
  | 'critical'

/** One review target supplied by the caller/adapter layer (e.g. a synthetic reconciliation ticket). */
export interface PatrolReviewTargetItem {
  /** Stable unique identifier within the batch. */
  readonly itemId: string
  /** Optional authorization scope governing this item (e.g. `store:1001`). */
  readonly scopeRef?: string
  /** Optional concise item summary provided by the caller. */
  readonly summary?: string
  /** Optional opaque adapter-defined attributes (never interpreted by generic runtime). */
  readonly metadata?: Readonly<Record<string, unknown>>
}

/** Optional structured review specification attached to a patrol trigger request. */
export interface PatrolReviewRequest {
  /** Unique batch identifier owned by the caller/adapter layer. */
  readonly batchId: string
  /** Generic category label for reviewed items (defaults to `ticket`). */
  readonly subjectKind?: string
  /** Non-empty list of unique items that must each be reviewed exactly once. */
  readonly items: readonly PatrolReviewTargetItem[]
  /** Verdicts requiring a non-empty `recoveryBasis` (defaults to `['needs_recovery', 'escalate']`). */
  readonly requireRecoveryBasisForVerdicts?: readonly PatrolReviewItemVerdict[]
}

/** One grounded evidence citation attached to a reviewed item. */
export interface PatrolReviewEvidenceItem {
  readonly source: string
  readonly reference: string
  readonly summary: string
}

/** Assessed operational impact for a reviewed item. */
export interface PatrolReviewImpact {
  readonly severity: PatrolReviewImpactSeverity
  readonly summary: string
  readonly affectedCount?: number
  readonly metrics?: Readonly<Record<string, unknown>>
}

/** Grounded recovery or escalation basis required when an item calls for remediation or escalation. */
export interface PatrolReviewRecoveryBasis {
  readonly action: string
  readonly rationale: string
  readonly reversible?: boolean
  readonly requiresApproval?: boolean
  readonly reference?: string
}

/** Validated per-item structured review decision submitted by the agent. */
export interface PatrolReviewItemResult {
  readonly itemId: string
  readonly verdict: PatrolReviewItemVerdict
  readonly authorizedScope: string
  readonly evidence: readonly PatrolReviewEvidenceItem[]
  readonly impact: PatrolReviewImpact
  readonly recoveryBasis?: PatrolReviewRecoveryBasis
  /** Optional adapter-defined structured fields (opaque to generic runtime). */
  readonly details?: Readonly<Record<string, unknown>>
}

/** Validated batch-level structured patrol review submission. */
export interface PatrolReviewSubmission {
  readonly batchId: string
  readonly overallVerdict: PatrolReviewBatchVerdict
  readonly summary: string
  readonly items: readonly PatrolReviewItemResult[]
}

/** Tool name registered on an agent turn when structured patrol review mode is active. */
export const PATROL_REVIEW_TOOL_NAME = 'submit_patrol_review'

/** Default per-item verdicts that require a non-empty `recoveryBasis`. */
export const DEFAULT_RECOVERY_BASIS_VERDICTS: readonly PatrolReviewItemVerdict[] = Object.freeze([
  'needs_recovery',
  'escalate',
])

const nonEmptyShort = z.string().trim().min(1).max(128)
const nonEmptyText = z.string().trim().min(1).max(2_000)

const evidenceItemSchema = z.object({
  source: nonEmptyShort,
  reference: z.string().trim().min(1).max(512),
  summary: nonEmptyText,
}).strict()

const impactSchema = z.object({
  severity: z.enum(['none', 'low', 'medium', 'high', 'critical']),
  summary: nonEmptyText,
  affectedCount: z.number().int().min(0).optional(),
  metrics: z.record(z.string(), z.unknown()).optional(),
}).strict()

const recoveryBasisSchema = z.object({
  action: nonEmptyText,
  rationale: nonEmptyText,
  reversible: z.boolean().optional(),
  requiresApproval: z.boolean().optional(),
  reference: z.string().trim().min(1).max(512).optional(),
}).strict()

const reviewItemResultSchema = z.object({
  itemId: nonEmptyShort,
  verdict: z.enum(['benign', 'confirmed_anomaly', 'needs_recovery', 'escalate', 'needs_human']),
  authorizedScope: nonEmptyShort,
  evidence: z.array(evidenceItemSchema).min(1),
  impact: impactSchema,
  recoveryBasis: recoveryBasisSchema.optional(),
  details: z.record(z.string(), z.unknown()).optional(),
}).strict()

const patrolReviewSubmissionSchema = z.object({
  batchId: nonEmptyShort,
  overallVerdict: z.enum(['ok', 'action_required', 'escalate', 'needs_human']),
  summary: nonEmptyText,
  items: z.array(reviewItemResultSchema).min(1),
}).strict()

/** JSON Schema advertised to models for the `submit_patrol_review` structured output tool. */
export const PATROL_REVIEW_TOOL_PARAMETERS: Readonly<Record<string, unknown>> = Object.freeze({
  type: 'object',
  additionalProperties: false,
  required: ['batchId', 'overallVerdict', 'summary', 'items'],
  properties: {
    batchId: { type: 'string', minLength: 1, description: 'Exact batchId from the patrol review request.' },
    overallVerdict: {
      type: 'string',
      enum: ['ok', 'action_required', 'escalate', 'needs_human'],
      description: 'Overall batch verdict across all reviewed items.',
    },
    summary: { type: 'string', minLength: 1, description: 'Concise evidence-backed batch review summary.' },
    items: {
      type: 'array',
      minItems: 1,
      description: 'Exact-once per-item review results covering every requested itemId.',
      items: {
        type: 'object',
        additionalProperties: false,
        required: ['itemId', 'verdict', 'authorizedScope', 'evidence', 'impact'],
        properties: {
          itemId: { type: 'string', minLength: 1 },
          verdict: {
            type: 'string',
            enum: ['benign', 'confirmed_anomaly', 'needs_recovery', 'escalate', 'needs_human'],
          },
          authorizedScope: {
            type: 'string',
            minLength: 1,
            description: 'Authorized scope token under which this item was evaluated (e.g. store:1001).',
          },
          evidence: {
            type: 'array',
            minItems: 1,
            items: {
              type: 'object',
              additionalProperties: false,
              required: ['source', 'reference', 'summary'],
              properties: {
                source: { type: 'string', minLength: 1 },
                reference: { type: 'string', minLength: 1 },
                summary: { type: 'string', minLength: 1 },
              },
            },
          },
          impact: {
            type: 'object',
            additionalProperties: false,
            required: ['severity', 'summary'],
            properties: {
              severity: { type: 'string', enum: ['none', 'low', 'medium', 'high', 'critical'] },
              summary: { type: 'string', minLength: 1 },
              affectedCount: { type: 'integer', minimum: 0 },
              metrics: { type: 'object', additionalProperties: true },
            },
          },
          recoveryBasis: {
            type: 'object',
            additionalProperties: false,
            required: ['action', 'rationale'],
            properties: {
              action: { type: 'string', minLength: 1 },
              rationale: { type: 'string', minLength: 1 },
              reversible: { type: 'boolean' },
              requiresApproval: { type: 'boolean' },
              reference: { type: 'string', minLength: 1 },
            },
          },
          details: { type: 'object', additionalProperties: true },
        },
      },
    },
  },
})

/**
 * Determine whether `actor` is authorized for `scopeRef` (e.g. `store:1001`).
 * `ops:admin`, global `*`, exact scope match, or prefix wildcard (`<prefix>:*`) are accepted.
 */
export function isPatrolScopeAuthorized(actor: TenantContext, scopeRef: string): boolean {
  const trimmed = scopeRef.trim()
  if (trimmed.length === 0) return false
  if (actor.roles.includes('ops:admin')) return true
  if (actor.scopes.includes('*') || actor.scopes.includes(trimmed)) return true
  const sep = trimmed.indexOf(':')
  if (sep > 0) {
    const prefixWildcard = `${trimmed.slice(0, sep)}:*`
    if (actor.scopes.includes(prefixWildcard)) return true
  }
  return false
}

/**
 * Validate a patrol review request before execution starts:
 * rejects duplicate item IDs (`INVALID_REQUEST` 400) and unauthorized item scopes (`POLICY_DENIED` 403).
 */
export function assertPatrolReviewRequestValid(
  request: PatrolReviewRequest,
  actor: TenantContext,
  defaultScopeRef?: string,
): void {
  if (request.batchId.trim().length === 0) {
    throw new EnterpriseError('INVALID_REQUEST', 'Patrol review batchId must be non-empty', false)
  }
  if (request.items.length === 0) {
    throw new EnterpriseError('INVALID_REQUEST', 'Patrol review items must be non-empty', false)
  }
  const seen = new Set<string>()
  for (const item of request.items) {
    const id = item.itemId.trim()
    if (id.length === 0) {
      throw new EnterpriseError('INVALID_REQUEST', 'Patrol review itemId must be non-empty', false)
    }
    if (seen.has(id)) {
      throw new EnterpriseError(
        'INVALID_REQUEST',
        `Patrol review request contains duplicate itemId "${id}"`,
        false,
        { duplicateItemId: id },
      )
    }
    seen.add(id)
    const effectiveScope = item.scopeRef?.trim() || defaultScopeRef?.trim()
    if (effectiveScope !== undefined && effectiveScope.length > 0 && !isPatrolScopeAuthorized(actor, effectiveScope)) {
      throw new EnterpriseError(
        'POLICY_DENIED',
        `Caller is not authorized for review item "${id}" scope "${effectiveScope}"`,
        false,
        { itemId: id, scopeRef: effectiveScope },
      )
    }
  }
}

/**
 * Validate a model's `submit_patrol_review` payload against the request and caller authorization.
 * Rejects schema errors, batchId mismatch, missing/duplicate/unknown items, unauthorized scopes,
 * missing evidence, missing required recovery basis, and inconsistent batch verdicts.
 * @param rawArgs - raw tool arguments submitted by the model.
 * @param request - authoritative patrol review request for this turn.
 * @param actor - verified caller identity governing authorized scopes.
 * @returns normalized validated {@link PatrolReviewSubmission}.
 * @throws {EnterpriseError} with code `PATROL_REVIEW_INVALID` when any check fails.
 */
export function validatePatrolReviewSubmission(
  rawArgs: unknown,
  request: PatrolReviewRequest,
  actor: TenantContext,
  defaultScopeRef?: string,
): PatrolReviewSubmission {
  const parsedResult = patrolReviewSubmissionSchema.safeParse(rawArgs)
  if (!parsedResult.success) {
    const issues = parsedResult.error.issues.map(i => `${i.path.join('.') || 'root'}: ${i.message}`)
    throw new EnterpriseError(
      'PATROL_REVIEW_INVALID',
      `Structured patrol review payload failed schema validation: ${issues.join('; ')}`,
      false,
      { issues },
    )
  }

  const parsed = parsedResult.data
  if (parsed.batchId !== request.batchId) {
    throw new EnterpriseError(
      'PATROL_REVIEW_INVALID',
      `Structured patrol review batchId "${parsed.batchId}" does not match requested batchId "${request.batchId}"`,
      false,
      { expectedBatchId: request.batchId, actualBatchId: parsed.batchId },
    )
  }

  const expectedById = new Map<string, PatrolReviewTargetItem>()
  for (const item of request.items) {
    expectedById.set(item.itemId, item)
  }

  const seen = new Set<string>()
  const duplicateItemIds: string[] = []
  const unknownItemIds: string[] = []
  for (const item of parsed.items) {
    if (!expectedById.has(item.itemId)) {
      unknownItemIds.push(item.itemId)
      continue
    }
    if (seen.has(item.itemId)) {
      duplicateItemIds.push(item.itemId)
      continue
    }
    seen.add(item.itemId)
  }

  const missingItemIds: string[] = []
  for (const item of request.items) {
    if (!seen.has(item.itemId)) missingItemIds.push(item.itemId)
  }

  if (missingItemIds.length > 0 || duplicateItemIds.length > 0 || unknownItemIds.length > 0) {
    const parts: string[] = []
    if (missingItemIds.length > 0) parts.push(`missing=[${missingItemIds.join(', ')}]`)
    if (duplicateItemIds.length > 0) parts.push(`duplicate=[${duplicateItemIds.join(', ')}]`)
    if (unknownItemIds.length > 0) parts.push(`unknown=[${unknownItemIds.join(', ')}]`)
    throw new EnterpriseError(
      'PATROL_REVIEW_INVALID',
      `Structured patrol review must cover every requested item exactly once (${parts.join('; ')})`,
      false,
      { missingItemIds, duplicateItemIds, unknownItemIds },
    )
  }

  const requireRecoveryFor = new Set<PatrolReviewItemVerdict>(
    request.requireRecoveryBasisForVerdicts ?? DEFAULT_RECOVERY_BASIS_VERDICTS,
  )

  const normalizedItems: PatrolReviewItemResult[] = []
  for (const item of parsed.items) {
    const expected = expectedById.get(item.itemId)
    if (!isPatrolScopeAuthorized(actor, item.authorizedScope)) {
      throw new EnterpriseError(
        'PATROL_REVIEW_INVALID',
        `Structured patrol review item "${item.itemId}" declares unauthorized scope "${item.authorizedScope}"`,
        false,
        { itemId: item.itemId, authorizedScope: item.authorizedScope },
      )
    }
    const expectedScope = expected?.scopeRef?.trim() || defaultScopeRef?.trim()
    if (expectedScope !== undefined && expectedScope.length > 0 && item.authorizedScope !== expectedScope) {
      throw new EnterpriseError(
        'PATROL_REVIEW_INVALID',
        `Structured patrol review item "${item.itemId}" scope "${item.authorizedScope}" does not match expected scope "${expectedScope}"`,
        false,
        { itemId: item.itemId, expectedScope, actualScope: item.authorizedScope },
      )
    }
    if (requireRecoveryFor.has(item.verdict) && item.recoveryBasis === undefined) {
      throw new EnterpriseError(
        'PATROL_REVIEW_INVALID',
        `Structured patrol review item "${item.itemId}" with verdict "${item.verdict}" requires a non-empty recoveryBasis`,
        false,
        { itemId: item.itemId, verdict: item.verdict },
      )
    }
    normalizedItems.push({
      itemId: item.itemId,
      verdict: item.verdict,
      authorizedScope: item.authorizedScope,
      evidence: item.evidence.map(ev => ({
        source: ev.source,
        reference: ev.reference,
        summary: ev.summary,
      })),
      impact: {
        severity: item.impact.severity,
        summary: item.impact.summary,
        ...(item.impact.affectedCount === undefined ? {} : { affectedCount: item.impact.affectedCount }),
        ...(item.impact.metrics === undefined ? {} : { metrics: item.impact.metrics }),
      },
      ...(item.recoveryBasis === undefined
        ? {}
        : {
          recoveryBasis: {
            action: item.recoveryBasis.action,
            rationale: item.recoveryBasis.rationale,
            ...(item.recoveryBasis.reversible === undefined ? {} : { reversible: item.recoveryBasis.reversible }),
            ...(item.recoveryBasis.requiresApproval === undefined
              ? {}
              : { requiresApproval: item.recoveryBasis.requiresApproval }),
            ...(item.recoveryBasis.reference === undefined ? {} : { reference: item.recoveryBasis.reference }),
          },
        }),
      ...(item.details === undefined ? {} : { details: item.details }),
    })
  }

  if (parsed.overallVerdict === 'ok' && normalizedItems.some(i => i.verdict !== 'benign')) {
    throw new EnterpriseError(
      'PATROL_REVIEW_INVALID',
      'Structured patrol review overallVerdict cannot be "ok" when one or more items are non-benign',
      false,
      { overallVerdict: parsed.overallVerdict },
    )
  }

  return {
    batchId: parsed.batchId,
    overallVerdict: parsed.overallVerdict,
    summary: parsed.summary,
    items: normalizedItems,
  }
}

/**
 * Parse a persisted structured patrol review object without re-checking caller-specific scopes.
 * Used when reading back already-committed turn results across callers or restarts.
 */
export function parsePatrolReviewSubmission(raw: unknown): PatrolReviewSubmission | null {
  const parsedResult = patrolReviewSubmissionSchema.safeParse(raw)
  if (!parsedResult.success) return null
  const parsed = parsedResult.data
  return {
    batchId: parsed.batchId,
    overallVerdict: parsed.overallVerdict,
    summary: parsed.summary,
    items: parsed.items.map(item => ({
      itemId: item.itemId,
      verdict: item.verdict,
      authorizedScope: item.authorizedScope,
      evidence: item.evidence.map(ev => ({
        source: ev.source,
        reference: ev.reference,
        summary: ev.summary,
      })),
      impact: {
        severity: item.impact.severity,
        summary: item.impact.summary,
        ...(item.impact.affectedCount === undefined ? {} : { affectedCount: item.impact.affectedCount }),
        ...(item.impact.metrics === undefined ? {} : { metrics: item.impact.metrics }),
      },
      ...(item.recoveryBasis === undefined
        ? {}
        : {
          recoveryBasis: {
            action: item.recoveryBasis.action,
            rationale: item.recoveryBasis.rationale,
            ...(item.recoveryBasis.reversible === undefined ? {} : { reversible: item.recoveryBasis.reversible }),
            ...(item.recoveryBasis.requiresApproval === undefined
              ? {}
              : { requiresApproval: item.recoveryBasis.requiresApproval }),
            ...(item.recoveryBasis.reference === undefined ? {} : { reference: item.recoveryBasis.reference }),
          },
        }),
      ...(item.details === undefined ? {} : { details: item.details }),
    })),
  }
}

/** Build a generic domain-agnostic prompt section describing the required structured review submission. */
export function buildPatrolReviewPromptSection(request: PatrolReviewRequest, defaultScopeRef: string): string {
  const kind = request.subjectKind?.trim() || 'ticket'
  const recoveryVerdicts = request.requireRecoveryBasisForVerdicts ?? DEFAULT_RECOVERY_BASIS_VERDICTS
  const itemLines = request.items.map((item) => {
    const scope = item.scopeRef ?? defaultScopeRef
    const desc = item.summary === undefined ? '' : ` summary=${JSON.stringify(item.summary)}`
    const meta = item.metadata === undefined ? '' : ` metadata=${JSON.stringify(item.metadata)}`
    return `- itemId=${item.itemId} authorizedScope=${scope}${desc}${meta}`
  })
  return [
    `Structured patrol review mode is ACTIVE for batchId="${request.batchId}" (${kind} count=${String(request.items.length)}).`,
    `You MUST review every requested ${kind} exactly once and submit your authoritative result by calling "${PATROL_REVIEW_TOOL_NAME}".`,
    `Required items:\n${itemLines.join('\n')}`,
    `Rules: every itemId must appear exactly once (no missing, duplicate, or unknown itemIds); every item must stay within its authorizedScope; every item must include grounded evidence (source, reference, summary) and impact; any item with verdict in [${recoveryVerdicts.join(', ')}] MUST include recoveryBasis (action, rationale).`,
  ].join('\n')
}
