/** Side-effect tool idempotency ledger installed on DSH `tools/execute` waterfall (0 duplicate side effects). */

import { Context, Service } from '@deepseek-ai/cordis'
import type { Session } from '@deepseek-ai/dsh-session'
import type { ToolExecutionResult } from '@deepseek-ai/dsh-tools'
import type { TenantContext } from '@dsh-enterprise/core'
import {
  canonicalArgsHash,
  classifyToolRisk,
  recordToolIdempotencyHit,
  redactJsonPayload,
  type RedactedJsonValue,
} from '@dsh-enterprise/governance'
import type {} from '@dsh-enterprise/store-mysql'

/** Per-agent context binding for side-effect tool idempotency tracking. */
export interface AgentIdempotencyBinding {
  readonly sessionId: string
  readonly getTenant: () => TenantContext
  readonly getTurnId: () => string | null
  readonly getSession: () => Session
}

declare module '@deepseek-ai/cordis' {
  interface Context {
    enterpriseIdempotency: ToolIdempotencyLedger
  }
}

/**
 * Guarantees at-most-once / cached-once execution for `NOTIFY` and `WRITE` tools within a Turn (`ctx.enterpriseIdempotency`).
 * Uses MySQL unique key `(tenant_id, session_id, turn_id, tool_name, args_hash)` — deliberately excluding
 * LLM-generated `tool_call_id` so cross-replica recovery replays still hit the ledger and never double-execute.
 */
export class ToolIdempotencyLedger extends Service {
  static inject = ['enterpriseStore', 'enterpriseGovernance']

  private readonly replicaId: string

  constructor(ctx: Context, replicaId: string) {
    super(ctx, 'enterpriseIdempotency')
    this.replicaId = replicaId
  }

  /**
   * Install the `tools/execute` around-dispatch idempotency wrapper on one scoped Agent context.
   * Only intercepts tools classified as `NOTIFY` or `WRITE`; `READ` tools pass straight through.
   */
  installOnAgent(agentCtx: Context, binding: AgentIdempotencyBinding): () => void {
    return agentCtx.on('tools/execute', async (exec, next): Promise<ToolExecutionResult> => {
      const govConfig = this.ctx.enterpriseGovernance.currentConfig()
      const policy = classifyToolRisk(exec.name, govConfig)
      if (policy.risk !== 'NOTIFY' && policy.risk !== 'WRITE') {
        return await next()
      }

      const turnId = binding.getTurnId()
      if (turnId === null) {
        return await next()
      }

      const tenant = binding.getTenant()
      const argsHash = canonicalArgsHash(exec.arguments)
      const claim = await this.ctx.enterpriseStore.claimToolIdempotency({
        tenantId: tenant.tenantId,
        sessionId: binding.sessionId,
        turnId,
        toolName: exec.name,
        argsHash,
        ownerReplicaId: this.replicaId,
      })

      if (claim.kind === 'existing') {
        const existing = claim.record
        if (existing.status === 'SUCCEEDED') {
          try {
            recordToolIdempotencyHit(binding.getSession(), {
              turnId,
              toolCallId: exec.callId,
              toolName: exec.name,
              argsHash,
              idempotencyId: existing.idempotencyId,
            })
          } catch {
            // Audit record failure must never cause a duplicate side-effect execution.
          }
          const cachedValue = (existing.result ?? { replayed: true }) as RedactedJsonValue
          return {
            isError: false,
            value: cachedValue,
            content: [{
              type: 'text',
              text: typeof cachedValue === 'string' ? cachedValue : JSON.stringify(cachedValue),
            }],
          }
        }
        if (existing.status === 'IN_PROGRESS') {
          const msg = `IDEMPOTENCY_IN_FLIGHT: side-effect tool "${exec.name}" has an uncertain in-flight execution (${existing.idempotencyId}) from replica "${existing.ownerReplicaId}"; refusing blind duplicate execution.`
          return {
            isError: true,
            error: {
              message: msg,
              info: { name: 'IdempotencyInFlightError', code: 'IDEMPOTENCY_IN_FLIGHT' },
            },
            content: [{ type: 'text', text: `Error: ${msg}` }],
          }
        }
        // Prior attempt explicitly FAILED before committing a side effect; do not silently replay failure here,
        // return the recorded failure so the model knows it already failed in this turn.
        const failMsg = `Side-effect tool "${exec.name}" previously failed in turn "${turnId}" (${existing.idempotencyId}).`
        return {
          isError: true,
          error: { message: failMsg },
          content: [{ type: 'text', text: `Error: ${failMsg}` }],
        }
      }

      const result = await next()
      if (!result.isError) {
        const scrubbed = govConfig.redaction.enabled
          ? redactJsonPayload(result.value).redacted
          : result.value
        await this.ctx.enterpriseStore.completeToolIdempotency(claim.record.idempotencyId, 'SUCCEEDED', scrubbed)
      } else {
        await this.ctx.enterpriseStore.completeToolIdempotency(
          claim.record.idempotencyId,
          'FAILED',
          { error: result.error.message },
        ).catch(() => undefined)
      }
      return result
    })
  }
}
