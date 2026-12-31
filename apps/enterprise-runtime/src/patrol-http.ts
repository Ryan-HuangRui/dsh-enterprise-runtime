/** HTTP request validation and response status mapping for `/v1/patrols/*`. */

import { z } from 'zod'
import { EnterpriseError, type RunPatrolOutcome } from '@dsh-enterprise/core'
import type { RunPatrolInput } from './patrol-service.ts'

const nonEmpty = z.string().trim().min(1).max(128)
const reviewVerdictSchema = z.enum(['benign', 'confirmed_anomaly', 'needs_recovery', 'escalate', 'needs_human'])

const patrolReviewTargetItemSchema = z.object({
  itemId: nonEmpty,
  scopeRef: nonEmpty.optional(),
  summary: z.string().trim().min(1).max(512).optional(),
  metadata: z.record(z.string(), z.unknown()).optional(),
}).strict()

const patrolReviewRequestSchema = z.object({
  batchId: nonEmpty,
  subjectKind: nonEmpty.optional(),
  items: z.array(patrolReviewTargetItemSchema).min(1).max(200),
  requireRecoveryBasisForVerdicts: z.array(reviewVerdictSchema).optional(),
}).strict()

/** Zod schema for `POST /v1/patrols/run` supporting optional logicalTaskKey, review mode, and waitTimeoutMs. */
export const runPatrolBodySchema = z.object({
  storeId: nonEmpty,
  serviceName: nonEmpty,
  appVersion: nonEmpty,
  logicalTaskKey: nonEmpty.optional(),
  waitTimeoutMs: z.number().int().min(0).max(60_000).optional(),
  probe: z.object({
    healthy: z.boolean(),
    errorCode: nonEmpty.optional(),
    observedCount: z.number().int().min(0).optional(),
    prompt: z.string().min(1).optional(),
  }).strict(),
  modelSelection: z.object({
    routeRef: nonEmpty,
    configVersion: nonEmpty,
    model: nonEmpty,
    reasoningEffort: z.enum(['low', 'medium', 'high']).optional(),
  }).strict(),
  mcpBindings: z.array(z.object({
    serverRef: nonEmpty,
    configVersion: nonEmpty,
  }).strict()).optional(),
  review: patrolReviewRequestSchema.optional(),
}).strict()

/** Parsed payload of `POST /v1/patrols/run`. */
export type RunPatrolBody = z.infer<typeof runPatrolBodySchema>

/** Convert validated HTTP body + headers into {@link RunPatrolInput}, separating trace `X-Request-Id` from `Idempotency-Key`. */
export function buildRunPatrolInput(
  body: RunPatrolBody,
  requestId: string,
  idempotencyKeyHeader: string | null,
): RunPatrolInput {
  const idempotencyKey = idempotencyKeyHeader?.trim()
  if (idempotencyKey !== undefined && idempotencyKey.length > 128) {
    throw new EnterpriseError('INVALID_REQUEST', 'Idempotency-Key header exceeds maximum length of 128 characters', false)
  }
  return {
    storeId: body.storeId,
    serviceName: body.serviceName,
    appVersion: body.appVersion,
    ...(body.logicalTaskKey === undefined ? {} : { logicalTaskKey: body.logicalTaskKey }),
    ...(body.waitTimeoutMs === undefined ? {} : { waitTimeoutMs: body.waitTimeoutMs }),
    probe: {
      healthy: body.probe.healthy,
      ...(body.probe.errorCode === undefined ? {} : { errorCode: body.probe.errorCode }),
      ...(body.probe.observedCount === undefined ? {} : { observedCount: body.probe.observedCount }),
      ...(body.probe.prompt === undefined ? {} : { prompt: body.probe.prompt }),
    },
    modelSelection: {
      routeRef: body.modelSelection.routeRef,
      configVersion: body.modelSelection.configVersion,
      model: body.modelSelection.model,
      ...(body.modelSelection.reasoningEffort === undefined
        ? {}
        : { reasoningEffort: body.modelSelection.reasoningEffort }),
    },
    ...(body.mcpBindings === undefined ? {} : { mcpBindings: body.mcpBindings }),
    ...(body.review === undefined
      ? {}
      : {
        review: {
          batchId: body.review.batchId,
          ...(body.review.subjectKind === undefined ? {} : { subjectKind: body.review.subjectKind }),
          items: body.review.items.map(item => ({
            itemId: item.itemId,
            ...(item.scopeRef === undefined ? {} : { scopeRef: item.scopeRef }),
            ...(item.summary === undefined ? {} : { summary: item.summary }),
            ...(item.metadata === undefined ? {} : { metadata: item.metadata }),
          })),
          ...(body.review.requireRecoveryBasisForVerdicts === undefined
            ? {}
            : { requireRecoveryBasisForVerdicts: body.review.requireRecoveryBasisForVerdicts }),
        },
      }),
    requestId,
    ...(idempotencyKey === undefined || idempotencyKey.length === 0 ? {} : { idempotencyKey }),
  }
}

/**
 * Determine HTTP status code for one {@link RunPatrolOutcome}.
 * Ensures `WAITING_APPROVAL` returns 202 and `FAILED` never returns 2xx.
 */
export function httpStatusForPatrolOutcome(outcome: RunPatrolOutcome): number {
  if (outcome.status === 'WAITING_APPROVAL') return 202
  if (outcome.status === 'FAILED') {
    if (outcome.error !== null && outcome.error !== undefined) {
      return new EnterpriseError(outcome.error.code, outcome.error.message, outcome.error.retryable).httpStatus
    }
    return 500
  }
  return 200
}
