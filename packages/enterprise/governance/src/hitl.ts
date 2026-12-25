/** Cordis Governance service: Monotonic ToolGuards, pre-execute HITL suspend, post-execute redaction, and approval authorization. */

import { Context, Service } from '@deepseek-ai/cordis'
import type { Session } from '@deepseek-ai/dsh-session'
import type { PostToolDecision, PreToolDecision, ToolExecution } from '@deepseek-ai/dsh-tools'
import type { EnterpriseGovernanceConfig } from '@dsh-enterprise/catalog-nacos'
import {
  assertTenantAccess,
  EnterpriseError,
  type EnterpriseApprovalRecord,
  type ProfileSpec,
  type PublicGovernanceSummary,
  type TenantContext,
} from '@dsh-enterprise/core'
import {
  recordApprovalRequested,
  recordOutputRedacted,
  recordPolicyDenied,
} from './plugin-records.ts'
import { canonicalArgsHash, evaluateToolGuardrails, type ResolvedToolPolicy } from './policy.ts'
import { redactContentBlocks, redactJsonPayload } from './redactor.ts'

/** One-shot exact-payload permit allowing the runtime to execute a human-approved tool call once. */
export interface ApprovedExecutionPermit {
  readonly approvalId: string
  readonly toolName: string
  readonly argsHash: string
}

/** Pending approval trigger payload handed back to the ExecutionCoordinator for turn suspension. */
export interface PendingApprovalTrigger {
  readonly toolCallId: string
  readonly toolName: string
  readonly riskLevel: 'NOTIFY' | 'WRITE'
  readonly arguments: Readonly<Record<string, unknown>>
  readonly argsHash: string
  readonly reason: string
  readonly expiresAt: Date
}

/** Per-agent governance context bound when mounting or resuming a session's AgentHandle. */
export interface AgentGovernanceBinding {
  readonly sessionId: string
  readonly getTenant: () => TenantContext
  readonly profile: ProfileSpec
  readonly getTurnId: () => string | null
  readonly getSession: () => Session
  readonly onApprovalRequired: (trigger: PendingApprovalTrigger) => Promise<EnterpriseApprovalRecord>
  readonly onPolicyDenied?: (info: {
    readonly toolCallId: string
    readonly toolName: string
    readonly rule: string
    readonly reason: string
  }) => void
}

declare module '@deepseek-ai/cordis' {
  interface Context {
    enterpriseGovernance: EnterpriseGovernanceService
  }
}

/**
 * Runtime governance coordinator (`ctx.enterpriseGovernance`):
 * - Hot-reloadable tool policy, guardrails, redaction, and HITL settings from Nacos
 * - Installs DSH monotonic `tools.guard()`, `tools/pre-execute`, and `tools/post-execute` on every Agent scope
 * - Issues one-shot exact-payload permits for executing human-approved tools safely
 */
export class EnterpriseGovernanceService extends Service {
  private readonly state: { config: EnterpriseGovernanceConfig }
  private readonly permits = new Map<string, ApprovedExecutionPermit>()

  constructor(ctx: Context, initialConfig: EnterpriseGovernanceConfig) {
    super(ctx, 'enterpriseGovernance')
    this.state = { config: initialConfig }
  }

  /** Current active governance configuration. */
  currentConfig(): EnterpriseGovernanceConfig {
    return this.state.config
  }

  /** Atomically apply a hot-reloaded governance configuration from Nacos. */
  updateConfig(next: EnterpriseGovernanceConfig): void {
    this.state.config = next
  }

  /** Sanitized summary safe for `/v1/capabilities` (never includes secrets or internal URLs). */
  publicSummary(quotaEnabled: boolean): PublicGovernanceSummary {
    const cfg = this.state.config
    return Object.freeze({
      defaultRisk: cfg.defaultRisk,
      policyRuleCount: cfg.rules.length,
      redactionEnabled: cfg.redaction.enabled,
      hitlEnabled: cfg.hitl.enabled,
      preventSelfApproval: cfg.hitl.preventSelfApproval,
      quotaEnabled: quotaEnabled && cfg.quota.enabled,
    })
  }

  /**
   * Verify that `actor` is authorized to approve or reject `approval`:
   * 1. Same tenant and workspace (`FORBIDDEN_TENANT` 403)
   * 2. Holds at least one configured approver role (`FORBIDDEN_APPROVAL` 403)
   * 3. Four-eyes separation when `preventSelfApproval` is enabled (`FORBIDDEN_APPROVAL` 403)
   */
  assertApproverAuthorized(actor: TenantContext, approval: EnterpriseApprovalRecord): void {
    assertTenantAccess(actor, approval)
    const cfg = this.state.config.hitl
    const hasRole = cfg.approverRoles.some(role => actor.roles.includes(role))
    if (!hasRole) {
      throw new EnterpriseError(
        'FORBIDDEN_APPROVAL',
        `Approver lacks required role (${cfg.approverRoles.join(' | ')})`,
        false,
      )
    }
    if (cfg.preventSelfApproval && actor.subject === approval.requestedBy) {
      throw new EnterpriseError(
        'FORBIDDEN_APPROVAL',
        'Self-approval is prohibited by four-eyes governance policy',
        false,
      )
    }
  }

  /**
   * Stage a one-shot permit allowing `sessionId` to execute the exact approved `(toolName, argsHash)` once.
   * Returns a disposer clearing the permit if execution aborts before consumption.
   */
  grantApprovedExecutionPermit(sessionId: string, permit: ApprovedExecutionPermit): () => void {
    this.permits.set(sessionId, permit)
    return () => {
      if (this.permits.get(sessionId)?.approvalId === permit.approvalId) {
        this.permits.delete(sessionId)
      }
    }
  }

  /**
   * Install governance hooks onto one scoped Agent context:
   * - Monotonic `agentCtx.tools.guard()` (cannot be overridden by later `pre-execute` listeners)
   * - `tools/pre-execute` (fail-fast guardrail audit + durable HITL suspend)
   * - `tools/post-execute` (deep PII & credential redaction + audit record)
   */
  installOnAgent(agentCtx: Context, binding: AgentGovernanceBinding): () => void {
    const disposers: Array<() => void> = []

    // 1. Monotonic ToolGuard: hard security floor after all pre-execute hooks.
    disposers.push(agentCtx.tools.guard((exec) => {
      const evalResult = evaluateToolGuardrails({
        toolName: exec.name,
        args: toRecord(exec.arguments),
        tenant: binding.getTenant(),
        profile: binding.profile,
        config: this.state.config,
      })
      if (!evalResult.allowed) {
        return {
          reason: `POLICY_DENIED (${evalResult.rule}): ${evalResult.reason}`,
          info: { name: 'PolicyDeniedError', code: 'POLICY_DENIED', reason: evalResult.rule },
        }
      }
      return undefined
    }))

    // 2. tools/pre-execute: fail-fast guardrail audit + one-shot approved execution + HITL suspend.
    disposers.push(agentCtx.on('tools/pre-execute', async (exec, next): Promise<PreToolDecision> => {
      const config = this.state.config
      const tenant = binding.getTenant()
      const args = toRecord(exec.arguments)
      const evalResult = evaluateToolGuardrails({
        toolName: exec.name,
        args,
        tenant,
        profile: binding.profile,
        config,
      })

      if (!evalResult.allowed) {
        this.auditPolicyDenied(binding, exec, evalResult.policy, evalResult.rule, evalResult.reason)
        return {
          kind: 'deny',
          reason: `POLICY_DENIED (${evalResult.rule}): ${evalResult.reason}`,
          info: { name: 'PolicyDeniedError', code: 'POLICY_DENIED', reason: evalResult.rule },
        }
      }

      if (evalResult.policy.requireApproval && config.hitl.enabled) {
        const argsHash = canonicalArgsHash(args)
        const permit = this.permits.get(binding.sessionId)
        if (permit !== undefined && permit.toolName === exec.name && permit.argsHash === argsHash) {
          this.permits.delete(binding.sessionId)
          return await next()
        }

        const riskLevel = evalResult.policy.risk === 'NOTIFY' ? 'NOTIFY' : 'WRITE'
        const expiresAt = new Date(Date.now() + config.hitl.defaultTtlSeconds * 1_000)
        const approval = await binding.onApprovalRequired({
          toolCallId: exec.callId,
          toolName: exec.name,
          riskLevel,
          arguments: args,
          argsHash,
          reason: evalResult.policy.reason,
          expiresAt,
        })

        try {
          recordApprovalRequested(binding.getSession(), {
            approvalId: approval.approvalId,
            turnId: approval.turnId,
            toolCallId: exec.callId,
            toolName: exec.name,
            riskLevel,
            argsHash,
            requestedBy: tenant.subject,
            reason: evalResult.policy.reason,
            expiresAt: approval.expiresAt,
          })
        } catch {
          // Session log append errors should not leak secrets or hide the persisted approval ticket.
        }

        // Stop the current step cleanly so no additional LLM call executes before human decision.
        exec.agent?.cancel({ kind: 'user' })
        return { kind: 'cancel' }
      }

      return await next()
    }))

    // 3. tools/post-execute: deep PII & credential redaction for both success and error results.
    disposers.push(agentCtx.on('tools/post-execute', async (exec, result, next): Promise<PostToolDecision> => {
      if (!this.state.config.redaction.enabled) {
        return await next()
      }
      if (!result.isError) {
        const report = redactJsonPayload(result.value)
        if (report.count > 0) {
          this.auditOutputRedacted(binding, exec, report.rulesMatched, report.count)
          return { kind: 'accept', value: report.redacted }
        }
        return await next()
      }
      const report = redactContentBlocks(result.content)
      if (report.count > 0) {
        this.auditOutputRedacted(binding, exec, report.rulesMatched, report.count)
        return { kind: 'accept', content: report.redacted }
      }
      return await next()
    }))

    return () => {
      for (const dispose of disposers.reverse()) dispose()
    }
  }

  private auditPolicyDenied(
    binding: AgentGovernanceBinding,
    exec: ToolExecution,
    policy: ResolvedToolPolicy,
    rule: string,
    reason: string,
  ): void {
    try {
      recordPolicyDenied(binding.getSession(), {
        turnId: binding.getTurnId(),
        toolCallId: exec.callId,
        toolName: exec.name,
        riskLevel: policy.risk,
        rule,
        reason,
        subject: binding.getTenant().subject,
        tenantId: binding.getTenant().tenantId,
      })
    } catch {
      // Audit recording failure cannot relax a policy denial.
    }
    binding.onPolicyDenied?.({
      toolCallId: exec.callId,
      toolName: exec.name,
      rule,
      reason,
    })
  }

  private auditOutputRedacted(
    binding: AgentGovernanceBinding,
    exec: ToolExecution,
    rulesMatched: readonly string[],
    redactionCount: number,
  ): void {
    try {
      recordOutputRedacted(binding.getSession(), {
        turnId: binding.getTurnId(),
        toolCallId: exec.callId,
        toolName: exec.name,
        rulesMatched,
        redactionCount,
      })
    } catch {
      // Audit recording failure cannot restore redacted sensitive data.
    }
  }
}

function toRecord(value: unknown): Readonly<Record<string, unknown>> {
  if (typeof value === 'object' && value !== null && !Array.isArray(value)) {
    return value as Record<string, unknown>
  }
  return {}
}
