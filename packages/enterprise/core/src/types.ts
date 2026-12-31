/** Shared enterprise domain records, snapshots, and API DTOs. */

import type { EnterpriseErrorDetail } from './errors.ts'
import type { PatrolReviewSubmission } from './patrol-review.ts'
import type { PublicProfileSummary } from './profiles.ts'
import type { PrincipalType } from './tenant.ts'

/** Lifecycle states for an enterprise runtime session. */
export type EnterpriseSessionStatus = 'PROVISIONING' | 'ACTIVE' | 'STALE' | 'CLOSED'

/** Lifecycle states for an enterprise runtime turn. */
export type EnterpriseTurnStatus =
  | 'ACCEPTED'
  | 'RUNNING'
  | 'WAITING_APPROVAL'
  | 'COMPLETED'
  | 'FAILED'
  | 'CANCELLED'

/** Governance risk level assigned to each tool call. */
export type ToolRiskLevel = 'READ' | 'NOTIFY' | 'WRITE' | 'DENY'

/** Lifecycle states for a durable HITL approval ticket. */
export type ApprovalStatus = 'PENDING' | 'APPROVED' | 'EXECUTED' | 'REJECTED' | 'EXPIRED'

/** Decision submitted by an authorized human approver. */
export type ApprovalDecisionKind = 'approve' | 'reject'

/** Durable HITL approval ticket stored in `ent_approval`. */
export interface EnterpriseApprovalRecord {
  readonly approvalId: string
  readonly tenantId: string
  readonly workspaceId: string
  readonly sessionId: string
  readonly turnId: string
  readonly toolCallId: string
  readonly toolName: string
  readonly riskLevel: 'NOTIFY' | 'WRITE'
  readonly arguments: Readonly<Record<string, unknown>>
  readonly argsHash: string
  readonly status: ApprovalStatus
  readonly requestedBy: string
  readonly reason: string
  readonly decidedBy: string | null
  readonly decisionReason: string | null
  readonly executionResult: unknown
  readonly expiresAt: string
  readonly decidedAt: string | null
  readonly executedAt: string | null
  readonly createdAt: string
  readonly updatedAt: string
}

/** Client-selected versioned model route for session creation. */
export interface ModelSelection {
  readonly routeRef: string
  readonly configVersion: string
  readonly model: string
  readonly reasoningEffort?: 'low' | 'medium' | 'high'
}

/** Client-selected versioned MCP server binding for session creation. */
export interface McpBindingSelection {
  readonly serverRef: string
  readonly configVersion: string
}

/** Sanitized frozen model configuration stored on a session (zero credentials or URLs). */
export interface FrozenModelSnapshot extends ModelSelection {
  readonly provider: string
  readonly configurationHash: string
}

/** Sanitized frozen MCP tool summary stored on a session. */
export interface FrozenMcpToolSummary {
  readonly publicName: string
  readonly rawName: string
  readonly description: string
}

/** Sanitized frozen MCP binding stored on a session (zero credentials or URLs). */
export interface FrozenMcpSnapshot {
  readonly serverRef: string
  readonly configVersion: string
  readonly connectionConfigurationHash: string
  readonly toolCatalogHash: string
  readonly toolCount: number
  readonly tools: readonly FrozenMcpToolSummary[]
}

/** Complete sanitized snapshot frozen at session creation time. */
export interface FrozenSessionSnapshot {
  readonly profileId: string
  readonly profileVersion: string
  readonly model: FrozenModelSnapshot
  readonly mcpServers: readonly FrozenMcpSnapshot[]
  readonly skills?: readonly string[]
}

/** Durable enterprise session metadata record. */
export interface EnterpriseSessionRecord {
  readonly sessionId: string
  readonly tenantId: string
  readonly workspaceId: string
  readonly ownerSubject: string
  readonly principalType: PrincipalType
  readonly profileId: string
  readonly profileVersion: string
  readonly status: EnterpriseSessionStatus
  readonly activeTurnId: string | null
  readonly nextSequence: number
  readonly correlationContext: Readonly<Record<string, unknown>> | null
  readonly frozenSnapshot: FrozenSessionSnapshot
  readonly snapshotHash: string
  readonly takenOverBy: string | null
  readonly takenOverAt: string | null
  readonly createdAt: string
  readonly updatedAt: string
}

/** Tool call evidence summary included in terminal turn results. */
export interface TurnToolCallSummary {
  readonly callId: string
  readonly name: string
  readonly arguments: Readonly<Record<string, unknown>>
  readonly status: 'completed' | 'failed'
  readonly result: unknown
}

/** Token usage summary recorded on terminal turn completion. */
export interface TurnUsageSummary {
  readonly inputTokens: number
  readonly outputTokens: number
  readonly totalTokens: number
}

/** Terminal turn result persisted in `ent_turn.final_result` and returned by sync `/chat`. */
export interface TurnResult {
  readonly sessionId: string
  readonly turnId: string
  readonly status: 'COMPLETED' | 'FAILED' | 'CANCELLED'
  readonly output: {
    readonly finalMessage: string
    readonly structuredOutput: Readonly<Record<string, unknown>> | null
  }
  readonly evidence: {
    readonly requestId: string
    readonly eventsFromSeq: number | null
    readonly eventsToSeq: number | null
    readonly toolCalls: readonly TurnToolCallSummary[]
    readonly usage: TurnUsageSummary
  }
  readonly error: EnterpriseErrorDetail | null
  readonly startedAt: string
  readonly completedAt: string
}

/** Durable enterprise turn record. */
export interface EnterpriseTurnRecord {
  readonly turnId: string
  readonly sessionId: string
  readonly tenantId: string
  readonly idempotencyKey: string
  readonly requestHash: string
  readonly requestId: string
  readonly status: EnterpriseTurnStatus
  readonly inputMessageId: string
  readonly inputPayload: Readonly<Record<string, unknown>>
  readonly finalResult: TurnResult | null
  readonly errorCode: string | null
  readonly errorDetail: EnterpriseErrorDetail | null
  readonly startedAt: string | null
  readonly completedAt: string | null
  readonly eventStartSequence: number | null
  readonly eventEndSequence: number | null
  readonly pendingApprovalId: string | null
  readonly ownerReplicaId: string | null
  readonly recoveryAttempts: number
  readonly lastRecoveredAt: string | null
  readonly cancelRequestedAt: string | null
  readonly createdAt: string
}

/** Side-effect tool idempotency ledger states persisted in `ent_tool_idempotency`. */
export type ToolIdempotencyStatus = 'IN_PROGRESS' | 'SUCCEEDED' | 'FAILED'

/** Durable side-effect tool execution ledger record guaranteeing 0 duplicate side effects across failover. */
export interface EnterpriseToolIdempotencyRecord {
  readonly idempotencyId: string
  readonly tenantId: string
  readonly sessionId: string
  readonly turnId: string
  readonly toolName: string
  readonly argsHash: string
  readonly status: ToolIdempotencyStatus
  readonly result: unknown
  readonly ownerReplicaId: string
  readonly createdAt: string
  readonly updatedAt: string
}

/** Sanitized public model route summary advertised by `/v1/capabilities`. */
export interface PublicModelRoute {
  readonly routeRef: string
  readonly configVersion: string
  readonly provider: string
  readonly models: readonly string[]
  readonly reasoningEfforts: readonly ('low' | 'medium' | 'high')[]
}

/** Sanitized public MCP server summary advertised by `/v1/capabilities`. */
export interface PublicMcpServer {
  readonly serverRef: string
  readonly configVersion: string
  readonly transport: 'streamable-http'
}

/** Operations memory entry category enforced by the anti-poisoning Write Gate. */
export type OpsMemoryType = 'KNOWN_NOISE' | 'RUNBOOK_HINT' | 'INCIDENT_PATTERN'

/** Lifecycle states for an ops memory record. */
export type OpsMemoryStatus = 'ACTIVE' | 'EXPIRED' | 'BROKEN_GLASS' | 'REVOKED'

/** Durable structured operations memory record stored in `ent_ops_memory`. */
export interface EnterpriseOpsMemoryRecord {
  readonly memoryId: string
  readonly tenantId: string
  readonly workspaceId: string
  readonly memoryType: OpsMemoryType
  readonly fingerprint: string
  readonly serviceName: string
  readonly errorCode: string
  readonly appVersion: string
  readonly summary: string
  readonly evidenceSessionId: string
  readonly evidenceEventSeq: number
  readonly confidence: number
  readonly burstThreshold: number
  readonly burstWindowSeconds: number
  readonly status: OpsMemoryStatus
  readonly breakGlassReason: string | null
  readonly expiresAt: string
  readonly createdBy: string
  readonly createdAt: string
  readonly updatedAt: string
}

/** Sanitized public sandbox summary advertised by `/v1/capabilities`. */
export interface PublicSandboxSummary {
  readonly enabled: boolean
  readonly provider: 'docker'
  readonly networkMode: 'none'
  readonly readOnlyRootfs: boolean
  readonly timeoutMs: number
}

/** Sanitized public context-spill summary advertised by `/v1/capabilities`. */
export interface PublicContextSummary {
  readonly spillStoreEnabled: boolean
  readonly maxInlineTokens: number
}

/** Sanitized public governance summary advertised by `/v1/capabilities`. */
export interface PublicGovernanceSummary {
  readonly defaultRisk: ToolRiskLevel
  readonly policyRuleCount: number
  readonly redactionEnabled: boolean
  readonly hitlEnabled: boolean
  readonly preventSelfApproval: boolean
  readonly quotaEnabled: boolean
}

/** Sanitized public high-availability failover summary advertised by `/v1/capabilities`. */
export interface PublicHaSummary {
  readonly enabled: boolean
  readonly replicaId: string
  readonly leaseTtlMs: number
  readonly maxRecoveryAttempts: number
}

/** Sanitized public skill summary advertised by `/v1/capabilities` (never exposes host paths). */
export interface PublicSkillSummary {
  readonly name: string
  readonly description: string
  readonly referenceCount: number
}

/** Sanitized public telemetry summary advertised by `/v1/capabilities` (never exposes endpoints or headers). */
export interface PublicTelemetrySummary {
  readonly otelEnabled: boolean
}

/** Sanitized capabilities response returned by `GET /v1/capabilities`. */
export interface CapabilitiesDto {
  readonly runtimeProvider: string
  readonly runtimeVersion: string
  readonly profiles: readonly PublicProfileSummary[]
  readonly modelRoutes: readonly PublicModelRoute[]
  readonly mcpServers: readonly PublicMcpServer[]
  readonly skills?: readonly PublicSkillSummary[]
  readonly governance?: PublicGovernanceSummary
  readonly sandbox?: PublicSandboxSummary
  readonly context?: PublicContextSummary
  readonly ha?: PublicHaSummary
  readonly telemetry?: PublicTelemetrySummary
}

/** Stable SSE / event-page projection item. */
export interface RuntimeEventDto {
  readonly sessionId: string
  readonly turnId: string | null
  readonly sequence: number
  readonly type: string
  readonly time: string
  readonly data: Readonly<Record<string, unknown>>
}

/** Durable execution status for one idempotent patrol run in `ent_patrol_run`. */
export type PatrolRunStatus = 'IN_PROGRESS' | 'WAITING_APPROVAL' | 'COMPLETED' | 'FAILED'

/** Outcome classification of one probe-first patrol evaluation. */
export type PatrolRunAction = 'SKIPPED_HEALTHY' | 'SUPPRESSED_KNOWN_NOISE' | 'ESCALATED_TO_AGENT'

/** Outcome returned by `POST /v1/patrols/run` and persisted in `ent_patrol_run.outcome_json`. */
export interface RunPatrolOutcome {
  readonly patrolRunId?: string | null
  readonly idempotencyKey?: string | null
  readonly replayed?: boolean
  readonly status?: PatrolRunStatus
  readonly action: PatrolRunAction
  readonly llmTokensUsed: number
  readonly breakGlassReason: string | null
  readonly memoryId: string | null
  readonly sessionId: string | null
  readonly turn: TurnResult | null
  readonly approval?: EnterpriseApprovalRecord | null
  readonly structuredReview?: PatrolReviewSubmission | null
  readonly error?: EnterpriseErrorDetail | null
}

/** Durable patrol request idempotency record stored in `ent_patrol_run`. */
export interface EnterprisePatrolRunRecord {
  readonly patrolRunId: string
  readonly tenantId: string
  readonly workspaceId: string
  readonly actorSubject: string
  readonly actorPrincipalType: PrincipalType
  readonly logicalTaskKey: string
  readonly idempotencyKey: string
  readonly requestHash: string
  readonly requestId: string
  readonly status: PatrolRunStatus
  readonly action: PatrolRunAction | null
  readonly sessionId: string | null
  readonly turnId: string | null
  readonly approvalId: string | null
  readonly ownerReplicaId: string | null
  readonly claimEpoch: number
  readonly outcome: RunPatrolOutcome | null
  readonly errorCode: string | null
  readonly errorDetail: EnterpriseErrorDetail | null
  readonly leaseExpiresAt: string | null
  readonly createdAt: string
  readonly updatedAt: string
  readonly completedAt: string | null
}
