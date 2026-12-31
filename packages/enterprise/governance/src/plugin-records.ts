/** Typed DSH PluginRecordMap and MessageSourceMap declarations for enterprise governance audit events. */

import type { Session, SessionSeq } from '@deepseek-ai/dsh-session'
import { appendPluginRecord } from '@deepseek-ai/dsh-session-store'
import type { ApprovalDecisionKind, PatrolReviewSubmission, ToolRiskLevel } from '@dsh-enterprise/core'

/** Payload recorded in `ent_session_event` whenever a tool call is blocked by policy or guardrails. */
export interface PolicyDeniedRecord {
  readonly turnId: string | null
  readonly toolCallId: string
  readonly toolName: string
  readonly riskLevel: ToolRiskLevel
  readonly rule: string
  readonly reason: string
  readonly subject: string
  readonly tenantId: string
}

/** Payload recorded in `ent_session_event` when `tools/post-execute` scrubs sensitive content (zero raw values). */
export interface OutputRedactedRecord {
  readonly turnId: string | null
  readonly toolCallId: string
  readonly toolName: string
  readonly rulesMatched: readonly string[]
  readonly redactionCount: number
}

/** Payload recorded in `ent_session_event` when a turn suspends for durable HITL approval. */
export interface ApprovalRequestedRecord {
  readonly approvalId: string
  readonly turnId: string
  readonly toolCallId: string
  readonly toolName: string
  readonly riskLevel: 'NOTIFY' | 'WRITE'
  readonly argsHash: string
  readonly requestedBy: string
  readonly reason: string
  readonly expiresAt: string
}

/** Payload recorded in `ent_session_event` when an authorized approver decides on a HITL ticket. */
export interface ApprovalResolvedRecord {
  readonly approvalId: string
  readonly turnId: string
  readonly toolCallId: string
  readonly toolName: string
  readonly decision: ApprovalDecisionKind
  readonly decidedBy: string
  readonly decisionReason: string
  readonly executed: boolean
}

/** Payload recorded when a human SRE attaches to and takes over an automated service session. */
export interface SessionAttachedRecord {
  readonly previousOwner: string
  readonly newOwner: string
  readonly reason: string
}

/** Payload recorded when a patrol triggers break-glass escalation past a stale/bursting memory entry. */
export interface PatrolBreakGlassRecord {
  readonly memoryId: string
  readonly serviceName: string
  readonly errorCode: string
  readonly reason: string
}

/** Payload recorded when an HA standby replica recovers an orphaned turn after a peer kill-9 crash. */
export interface HaTurnRecoveredRecord {
  readonly turnId: string
  readonly previousOwnerReplica: string | null
  readonly recoveredByReplica: string
  readonly recoveryAttempt: number
}

/** Payload recorded when a side-effect tool replays its cached result from `ent_tool_idempotency` (0 extra MCP calls). */
export interface ToolIdempotencyHitRecord {
  readonly turnId: string
  readonly toolCallId: string
  readonly toolName: string
  readonly argsHash: string
  readonly idempotencyId: string
}

/** Payload recorded when a session fails over from an unavailable primary model route to a fallback route. */
export interface ModelFallbackRecord {
  readonly fromRouteRef: string
  readonly fromConfigVersion: string
  readonly fromModel: string
  readonly toRouteRef: string
  readonly toConfigVersion: string
  readonly toModel: string
  readonly failureCode: string
  readonly failureStatus: number | null
}

/** Payload recorded when a structured patrol review passes deterministic validation and is committed. */
export interface PatrolReviewSubmittedRecord {
  readonly turnId: string | null
  readonly batchId: string
  readonly overallVerdict: PatrolReviewSubmission['overallVerdict']
  readonly itemCount: number
  readonly review: PatrolReviewSubmission
}

declare module '@deepseek-ai/dsh-session/types' {
  interface PluginRecordMap {
    'plugin:enterprise/policy_denied': PolicyDeniedRecord
    'plugin:enterprise/output_redacted': OutputRedactedRecord
    'plugin:enterprise/approval_requested': ApprovalRequestedRecord
    'plugin:enterprise/approval_resolved': ApprovalResolvedRecord
    'plugin:enterprise/session_attached': SessionAttachedRecord
    'plugin:enterprise/patrol_break_glass': PatrolBreakGlassRecord
    'plugin:enterprise/ha_turn_recovered': HaTurnRecoveredRecord
    'plugin:enterprise/tool_idempotency_hit': ToolIdempotencyHitRecord
    'plugin:enterprise/model_fallback': ModelFallbackRecord
    'plugin:enterprise/patrol_review_submitted': PatrolReviewSubmittedRecord
  }
}

declare module '@deepseek-ai/dsh-llm' {
  interface MessageSourceMap {
    'enterprise-approval': { kind: 'enterprise-approval'; approvalId: string }
    'enterprise-step-wrapup': { kind: 'enterprise-step-wrapup'; form: 'notice'; step: number; maxSteps: number }
  }
}

/** Append an ignorable durable `plugin:enterprise/policy_denied` record to the session log. */
export function recordPolicyDenied(session: Session, data: PolicyDeniedRecord): SessionSeq {
  return appendPluginRecord(session, 'plugin:enterprise/policy_denied', data)
}

/** Append an ignorable durable `plugin:enterprise/output_redacted` record to the session log. */
export function recordOutputRedacted(session: Session, data: OutputRedactedRecord): SessionSeq {
  return appendPluginRecord(session, 'plugin:enterprise/output_redacted', data)
}

/** Append an ignorable durable `plugin:enterprise/approval_requested` record to the session log. */
export function recordApprovalRequested(session: Session, data: ApprovalRequestedRecord): SessionSeq {
  return appendPluginRecord(session, 'plugin:enterprise/approval_requested', data)
}

/** Append an ignorable durable `plugin:enterprise/approval_resolved` record to the session log. */
export function recordApprovalResolved(session: Session, data: ApprovalResolvedRecord): SessionSeq {
  return appendPluginRecord(session, 'plugin:enterprise/approval_resolved', data)
}

/** Append an ignorable durable `plugin:enterprise/session_attached` record to the session log. */
export function recordSessionAttached(session: Session, data: SessionAttachedRecord): SessionSeq {
  return appendPluginRecord(session, 'plugin:enterprise/session_attached', data)
}

/** Append an ignorable durable `plugin:enterprise/patrol_break_glass` record to the session log. */
export function recordPatrolBreakGlass(session: Session, data: PatrolBreakGlassRecord): SessionSeq {
  return appendPluginRecord(session, 'plugin:enterprise/patrol_break_glass', data)
}

/** Append an ignorable durable `plugin:enterprise/ha_turn_recovered` record to the session log. */
export function recordHaTurnRecovered(session: Session, data: HaTurnRecoveredRecord): SessionSeq {
  return appendPluginRecord(session, 'plugin:enterprise/ha_turn_recovered', data)
}

/** Append an ignorable durable `plugin:enterprise/tool_idempotency_hit` record to the session log. */
export function recordToolIdempotencyHit(session: Session, data: ToolIdempotencyHitRecord): SessionSeq {
  return appendPluginRecord(session, 'plugin:enterprise/tool_idempotency_hit', data)
}

/** Append an ignorable durable `plugin:enterprise/model_fallback` record to the session log. */
export function recordModelFallback(session: Session, data: ModelFallbackRecord): SessionSeq {
  return appendPluginRecord(session, 'plugin:enterprise/model_fallback', data)
}

/** Append an ignorable durable `plugin:enterprise/patrol_review_submitted` record to the session log. */
export function recordPatrolReviewSubmitted(session: Session, data: PatrolReviewSubmittedRecord): SessionSeq {
  return appendPluginRecord(session, 'plugin:enterprise/patrol_review_submitted', data)
}
