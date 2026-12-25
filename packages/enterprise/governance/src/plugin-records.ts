/** Typed DSH PluginRecordMap and MessageSourceMap declarations for enterprise governance audit events. */

import type { Session, SessionSeq } from '@deepseek-ai/dsh-session'
import { appendPluginRecord } from '@deepseek-ai/dsh-session-store'
import type { ApprovalDecisionKind, ToolRiskLevel } from '@dsh-enterprise/core'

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

declare module '@deepseek-ai/dsh-session' {
  interface PluginRecordMap {
    'plugin:enterprise/policy_denied': PolicyDeniedRecord
    'plugin:enterprise/output_redacted': OutputRedactedRecord
    'plugin:enterprise/approval_requested': ApprovalRequestedRecord
    'plugin:enterprise/approval_resolved': ApprovalResolvedRecord
  }
}

declare module '@deepseek-ai/dsh-llm' {
  interface MessageSourceMap {
    'enterprise-approval': { kind: 'enterprise-approval'; approvalId: string }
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
