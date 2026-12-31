/** Enterprise Session & Turn execution coordinator over DSH 0.3.0-rc.5 AgentLoop, MySQL persistence, and Governance. */

import { randomUUID } from 'node:crypto'
import { Context, Service } from '@deepseek-ai/cordis'
import type { AgentHandle } from '@deepseek-ai/dsh-agent'
import { createUserMessage, ToolCallId } from '@deepseek-ai/dsh-llm'
import { SessionId, type SessionEvent, type SessionOrigin } from '@deepseek-ai/dsh-session'
import type { ToolDefinition } from '@deepseek-ai/dsh-tools'
import type { FrozenMcpFederationBinding } from '@dsh-enterprise/catalog-nacos'
import { createReadArtifactTool, type RedisSpillStore } from '@dsh-enterprise/context-redis'
import {
  assertTenantAccess,
  EnterpriseError,
  PATROL_REVIEW_TOOL_NAME,
  resolveToolResultStatus,
  type ApprovalDecisionKind,
  type ApprovalStatus,
  type EnterpriseApprovalRecord,
  type EnterprisePatrolRunRecord,
  type EnterpriseSessionRecord,
  type EnterpriseTurnRecord,
  type FrozenSessionSnapshot,
  type McpBindingSelection,
  type ModelSelection,
  type RunPatrolOutcome,
  type RuntimeEventDto,
  type TenantContext,
  type TurnResult,
  type TurnToolCallSummary,
  type TurnUsageSummary,
} from '@dsh-enterprise/core'
import {
  recordApprovalResolved,
  recordHaTurnRecovered,
  recordModelFallback,
  recordPatrolBreakGlass,
  recordPolicyDenied,
  recordSessionAttached,
  redactJsonPayload,
} from '@dsh-enterprise/governance'
import type { ActiveTurnLease } from '@dsh-enterprise/ha-runner'
import type {} from '@dsh-enterprise/ops-memory'
import { createRunSandboxPythonTool } from '@dsh-enterprise/sandbox-docker'
import type { MysqlSessionPersistence } from '@dsh-enterprise/store-mysql'
import {
  createPatrolReviewTool,
  EnterprisePatrolRunner,
  extractServerPatrolReviewContext,
  reconstructPatrolReviewActor,
  verifyPatrolReviewCompletion,
  type PatrolReviewTurnState,
  type RunPatrolInput,
  type ServerPatrolReviewContext,
} from './patrol-service.ts'
import { SessionLockQueue, waitWithTimeout } from './session-locks.ts'

export type { RunPatrolInput, RunPatrolOutcome }

/** Request payload for creating one tenant-owned enterprise session. */
export interface CreateSessionInput {
  /** Optional server-reserved session identifier (used by fenced patrol runs). */
  readonly sessionId?: string
  readonly profile: string
  readonly modelSelection: ModelSelection
  readonly mcpBindings?: readonly McpBindingSelection[]
  readonly skillBindings?: readonly string[]
  readonly correlationContext?: Readonly<Record<string, unknown>>
}

/** Request payload for submitting one idempotent turn. */
export interface SubmitTurnInput {
  /** Optional server-reserved turn identifier (used by fenced patrol runs). */
  readonly turnId?: string
  readonly requestId: string
  readonly idempotencyKey: string
  readonly messageId: string
  readonly content: string
  readonly metadata?: Readonly<Record<string, unknown>>
  /** Trusted server-owned structured patrol review context (never set from client HTTP metadata). */
  readonly serverPatrolReview?: ServerPatrolReviewContext
  /** Optional patrol claim fencing verified atomically inside `admitTurn`. */
  readonly patrolFencing?: {
    readonly patrolRunId: string
    readonly claimEpoch: number
  }
}

/** Request payload for approving or rejecting a pending HITL approval ticket. */
export interface DecideApprovalInput {
  readonly decision: ApprovalDecisionKind
  readonly reason?: string
  readonly waitTimeoutMs?: number
}

/** Non-blocking or terminal outcome returned by waiting on an admitted turn. */
export type TurnWaitOutcome =
  | { readonly kind: 'settled'; readonly result: TurnResult }
  | { readonly kind: 'waiting_approval'; readonly approval: EnterpriseApprovalRecord }

/** Outcome of submitting a human decision on a suspended HITL turn. */
export interface DecideApprovalOutcome {
  readonly approval: EnterpriseApprovalRecord
  readonly turn: TurnResult | null
  readonly status: 'COMPLETED' | 'FAILED' | 'CANCELLED' | 'RUNNING' | 'WAITING_APPROVAL'
}

/** Live stream observer registered by an SSE connection. */
export type TurnEventListener = (event: RuntimeEventDto) => void

interface LiveSessionState {
  record: EnterpriseSessionRecord
  readonly handle: AgentHandle
  readonly agentCtx: Context
  readonly mcpBinding: FrozenMcpFederationBinding
  readonly releaseWhenIdle: boolean
  activeTenant: TenantContext
  activeRefs: number
  structuredOutput: Readonly<Record<string, unknown>> | null
  activePatrolReview: ServerPatrolReviewContext | null
  readonly patrolReviewState: PatrolReviewTurnState
  currentTurnId: string | null
}

interface ActiveTurnTracker {
  readonly turnId: string
  readonly sessionId: string
  readonly requestId: string
  readonly startedAt: string
  readonly completion: Promise<TurnWaitOutcome>
  readonly resolve: (outcome: TurnWaitOutcome) => void
  readonly toolCalls: TurnToolCallSummary[]
  readonly toolCallMeta: Map<string, { readonly name: string; readonly args: Readonly<Record<string, unknown>> }>
  readonly releaseQuota: () => Promise<void>
  readonly lease: ActiveTurnLease | undefined
  readonly serverPatrolReview: ServerPatrolReviewContext | null
  disposeTurnTools: (() => void) | undefined
  pendingApproval: EnterpriseApprovalRecord | null
  finalMessage: string
  usage: TurnUsageSummary
  eventStartSeq: number | null
  eventEndSeq: number | null
  cancelled: boolean
  error: EnterpriseError | null
}

declare module '@deepseek-ai/cordis' {
  interface Context {
    enterpriseCoordinator: EnterpriseExecutionCoordinator
  }
}

/** Owns live Agent handles, stateless MySQL rehydration, governance hooks, HITL suspend/resume, and shutdown drain. */
export class EnterpriseExecutionCoordinator extends Service {
  static inject = [
    'agents',
    'sessionPersistence',
    'enterpriseProfiles',
    'enterpriseCatalog',
    'enterpriseModelResolver',
    'enterpriseMcp',
    'enterpriseStore',
    'enterpriseGovernance',
    'enterpriseIdempotency',
  ]

  private readonly sessions = new Map<string, LiveSessionState>()
  private readonly sessionLocks = new SessionLockQueue()
  private readonly activeTurns = new Map<string, ActiveTurnTracker>()
  private readonly listeners = new Map<string, Set<TurnEventListener>>()
  private readonly inflightMutations = new Set<Promise<unknown>>()
  private readonly idleWaiters = new Set<() => void>()
  private readonly state = { draining: false }
  private readonly patrolRunner: EnterprisePatrolRunner

  constructor(
    ctx: Context,
    private readonly config: {
      readonly replicaId: string
      readonly maxActiveTurns: number
      readonly maxStepsPerTurnOverride?: number
      readonly patrolLeaseTtlMs?: number
      readonly maxArtifactReadBytes: number
      readonly spillStore: RedisSpillStore | undefined
      readonly mysqlPersistence: MysqlSessionPersistence
    },
  ) {
    super(ctx, 'enterpriseCoordinator')
    this.patrolRunner = new EnterprisePatrolRunner(ctx, {
      replicaId: config.replicaId,
      leaseTtlMs: config.patrolLeaseTtlMs ?? 15_000,
      assertAccepting: () => { this.assertAccepting() },
      trackMutation: fn => this.trackMutation(fn),
      createSession: (tenant, input) => this.createSession(tenant, input),
      reclaimIdlePatrolWriter: sessionId => this.sessionLocks.run(sessionId, async () => {
        return await this.config.mysqlPersistence.reclaimIdleWriter(sessionId)
      }),
      recordBreakGlass: (sessionId, payload) => {
        const live = this.sessions.get(sessionId)
        if (live !== undefined) {
          recordPatrolBreakGlass(live.handle.agent.session, payload)
        }
      },
      submitPatrolTurn: (tenant, sessionId, input) => this.submitTurn(tenant, sessionId, input),
      recoverAcceptedPatrolTurn: (turn, lease) => this.trackMutation(() => this.recoverOrphanedTurn(turn, lease)),
      releasePatrolSessionIfIdle: sessionId => this.releasePatrolSessionIfIdle(sessionId),
    })
    this.installEventBridges()
    ctx.effect(() => async () => { await this.disposeAllSessions() }, 'enterprise-coordinator: dispose live sessions')
  }

  /** Whether shutdown draining has started and new writes are rejected. */
  get draining(): boolean {
    return this.state.draining
  }

  /** Current count of live mounted Agent handles in process memory (drops to 0 when suspended). */
  get activeSessionCount(): number {
    return this.sessions.size
  }

  /** Stop admitting new sessions and turns synchronously. */
  beginDrain(): void {
    this.state.draining = true
  }

  /** Wait until every in-flight mutation and active turn has settled. */
  async waitForIdle(): Promise<void> {
    while (this.inflightMutations.size > 0 || this.activeTurns.size > 0) {
      await new Promise<void>((resolve) => { this.idleWaiters.add(resolve) })
    }
  }

  /** Create a tenant-isolated session with frozen Profile, Model, and multi-MCP bindings. */
  async createSession(tenant: TenantContext, input: CreateSessionInput): Promise<EnterpriseSessionRecord> {
    this.assertAccepting()
    return await this.trackMutation(async () => {
      const profile = this.ctx.enterpriseProfiles.require(input.profile)
      if (!profile.allowedPrincipalTypes.includes(tenant.principalType)) {
        throw new EnterpriseError(
          'FORBIDDEN_PRINCIPAL',
          `Principal type "${tenant.principalType}" is not allowed to use profile "${profile.id}"`,
          false,
        )
      }

      const mcpSelections = input.mcpBindings ?? []
      if (profile.mcp.mode === 'none' && mcpSelections.length > 0) {
        throw new EnterpriseError('PROFILE_INPUT_INVALID', `Profile "${profile.id}" does not allow MCP bindings`, false)
      }
      if (profile.mcp.mode === 'required' && mcpSelections.length === 0) {
        throw new EnterpriseError('PROFILE_INPUT_INVALID', `Profile "${profile.id}" requires at least one MCP binding`, false)
      }
      if (mcpSelections.length > profile.mcp.maxServers) {
        throw new EnterpriseError(
          'PROFILE_INPUT_INVALID',
          `Profile "${profile.id}" permits at most ${String(profile.mcp.maxServers)} MCP servers`,
          false,
        )
      }
      if (profile.mcp.allowedServerRefs !== undefined) {
        for (const sel of mcpSelections) {
          if (!profile.mcp.allowedServerRefs.includes(sel.serverRef)) {
            throw new EnterpriseError(
              'PROFILE_INPUT_INVALID',
              `MCP server "${sel.serverRef}" is not permitted by profile "${profile.id}"`,
              false,
            )
          }
        }
      }

      const skillsAllowed = profile.skills?.enabled !== false
      if (!skillsAllowed && (input.skillBindings?.length ?? 0) > 0) {
        throw new EnterpriseError('PROFILE_INPUT_INVALID', `Profile "${profile.id}" does not allow skill bindings`, false)
      }
      const skillCatalog = this.ctx.get('enterpriseSkills')
      const resolvedSkills = skillsAllowed && skillCatalog !== undefined
        ? skillCatalog.resolveSessionSkills(input.skillBindings)
        : []

      const modelBinding = this.ctx.enterpriseModelResolver.resolve(input.modelSelection)
      const mcpBinding = await this.ctx.enterpriseMcp.freeze(mcpSelections)

      const frozenSnapshot: FrozenSessionSnapshot = Object.freeze({
        profileId: profile.id,
        profileVersion: profile.version,
        model: modelBinding.snapshot,
        mcpServers: mcpBinding.snapshots,
        ...(resolvedSkills.length === 0 ? {} : { skills: resolvedSkills }),
      })

      const sessionId = input.sessionId ?? `ses_${randomUUID()}`
      let reserved = false
      let mounted: LiveSessionState | undefined
      try {
        const record = await this.ctx.enterpriseStore.reserveSession({
          sessionId,
          tenantId: tenant.tenantId,
          workspaceId: tenant.workspaceId,
          ownerSubject: tenant.subject,
          principalType: tenant.principalType,
          profileId: profile.id,
          profileVersion: profile.version,
          ...(input.correlationContext === undefined ? {} : { correlationContext: input.correlationContext }),
          frozenSnapshot,
        })
        reserved = true

        mounted = await this.mountAgent(record, tenant, 'create', modelBinding, mcpBinding)
        await this.config.mysqlPersistence.flushSession(sessionId)
        const activeRecord = await this.ctx.enterpriseStore.activateSession(sessionId)
        mounted.record = activeRecord
        this.sessions.set(sessionId, mounted)
        return activeRecord
      } catch (error) {
        if (mounted !== undefined) {
          this.sessions.delete(sessionId)
          await mounted.handle.dispose().catch(() => undefined)
          await this.config.mysqlPersistence.closeWriter(sessionId).catch(() => undefined)
          await mounted.mcpBinding.close().catch(() => undefined)
        } else {
          await mcpBinding.close().catch(() => undefined)
        }
        if (reserved) {
          await this.ctx.enterpriseStore.closeSession(sessionId).catch(() => undefined)
        }
        throw error
      }
    })
  }

  /** Fetch one session record after verifying tenant + workspace ownership. */
  async getSession(tenant: TenantContext, sessionId: string): Promise<EnterpriseSessionRecord> {
    const record = await this.ctx.enterpriseStore.getSession(sessionId)
    if (record === undefined) throw new EnterpriseError('SESSION_NOT_FOUND', 'Session not found', false)
    assertTenantAccess(tenant, record)
    return record
  }

  /** List sessions owned by the caller's tenant and workspace. */
  async listSessions(tenant: TenantContext, limit: number = 50): Promise<readonly EnterpriseSessionRecord[]> {
    return await this.ctx.enterpriseStore.listSessions(tenant.tenantId, tenant.workspaceId, limit)
  }

  /** Read paginated durable events for one tenant-owned session. */
  async listEvents(
    tenant: TenantContext,
    sessionId: string,
    afterSequence: number,
    limit: number,
  ): Promise<readonly RuntimeEventDto[]> {
    await this.getSession(tenant, sessionId)
    return await this.ctx.enterpriseStore.readEvents(sessionId, afterSequence, limit)
  }

  /** Fetch one turn record after verifying owning session tenant access. */
  async getTurn(tenant: TenantContext, turnId: string): Promise<EnterpriseTurnRecord> {
    const turn = await this.ctx.enterpriseStore.getTurn(turnId)
    if (turn === undefined) throw new EnterpriseError('TURN_NOT_FOUND', 'Turn not found', false)
    await this.getSession(tenant, turn.sessionId)
    return turn
  }

  /** List approval tickets owned by the caller's tenant and workspace. */
  async listApprovals(
    tenant: TenantContext,
    status?: ApprovalStatus,
    limit: number = 50,
  ): Promise<readonly EnterpriseApprovalRecord[]> {
    return await this.ctx.enterpriseStore.listApprovals(tenant.tenantId, tenant.workspaceId, status, limit)
  }

  /** Fetch one approval ticket after verifying tenant + workspace ownership. */
  async getApproval(tenant: TenantContext, approvalId: string): Promise<EnterpriseApprovalRecord> {
    const approval = await this.ctx.enterpriseStore.getApproval(approvalId)
    if (approval === undefined) throw new EnterpriseError('APPROVAL_NOT_FOUND', 'Approval ticket not found', false)
    assertTenantAccess(tenant, approval)
    return approval
  }

  /**
   * Allow an authorized human SRE (`ops:takeover` or `ops:admin`) to attach to and take over
   * an existing session (such as an automated `ops_patrol` service session) for interactive follow-up.
   */
  async attachSession(
    actor: TenantContext,
    sessionId: string,
    reason: string,
  ): Promise<EnterpriseSessionRecord> {
    this.assertAccepting()
    return await this.trackMutation(async () => {
      return await this.sessionLocks.run(sessionId, async () => {
        const session = await this.getSession(actor, sessionId)
        if (actor.principalType !== 'human') {
          throw new EnterpriseError('FORBIDDEN_TAKEOVER', 'Only human principals may attach to take over a session', false)
        }
        const hasTakeoverRole = actor.roles.includes('ops:takeover') || actor.roles.includes('ops:admin')
        if (!hasTakeoverRole) {
          throw new EnterpriseError('FORBIDDEN_TAKEOVER', 'Caller lacks ops:takeover or ops:admin role', false)
        }
        if (session.status !== 'ACTIVE' || session.activeTurnId !== null) {
          throw new EnterpriseError('SESSION_BUSY', 'Session must be ACTIVE with no running turn before attach takeover', true)
        }

        const live = await this.ensureSessionMountedLocked(session, actor)
        live.activeRefs += 1
        try {
          recordSessionAttached(live.handle.agent.session, {
            previousOwner: session.takenOverBy ?? session.ownerSubject,
            newOwner: actor.subject,
            reason,
          })
          await this.config.mysqlPersistence.flushSession(sessionId)
          const updated = await this.ctx.enterpriseStore.attachSession(sessionId, actor.subject)
          live.record = updated
          return updated
        } finally {
          live.activeRefs = Math.max(0, live.activeRefs - 1)
          await this.evictIfPatrolIdleLocked(sessionId)
        }
      })
    })
  }

  /**
   * Execute or idempotently replay a probe-first patrol cycle (`POST /v1/patrols/run`).
   * Supports durable `Idempotency-Key` deduplication and optional structured per-item review mode.
   */
  async runPatrol(actor: TenantContext, input: RunPatrolInput): Promise<RunPatrolOutcome> {
    return await this.patrolRunner.runPatrol(actor, input)
  }

  /** Fetch one persisted patrol run record after verifying tenant + workspace ownership. */
  async getPatrolRun(actor: TenantContext, patrolRunId: string): Promise<EnterprisePatrolRunRecord> {
    return await this.patrolRunner.getPatrolRun(actor, patrolRunId)
  }

  /**
   * Admit an idempotent turn, enforce Redis tenant quotas, transparently rehydrate from MySQL if needed,
   * and start asynchronous Agent execution.
   */
  async submitTurn(
    tenant: TenantContext,
    sessionId: string,
    input: SubmitTurnInput,
  ): Promise<{ turn: EnterpriseTurnRecord; replayed: boolean; wait: () => Promise<TurnWaitOutcome> }> {
    this.assertAccepting()
    const session = await this.getSession(tenant, sessionId)
    if (this.activeTurns.size >= this.config.maxActiveTurns) {
      throw new EnterpriseError('RUNTIME_CAPACITY_EXCEEDED', 'Maximum active turns reached', true)
    }

    const releaseQuota = await this.acquireTenantQuota(tenant.tenantId, `slot_${randomUUID()}`)
    let quotaHandedOff = false
    let lease: ActiveTurnLease | undefined
    let leaseHandedOff = false
    let unstartedTurnId: string | undefined
    try {
      const admitted = await this.ctx.enterpriseStore.admitTurn({
        ...(input.turnId === undefined ? {} : { turnId: input.turnId }),
        sessionId: session.sessionId,
        tenantId: tenant.tenantId,
        idempotencyKey: input.idempotencyKey,
        requestId: input.requestId,
        inputMessageId: input.messageId,
        inputPayload: {
          content: input.content,
          ...(input.metadata === undefined ? {} : { metadata: input.metadata }),
          ...(input.serverPatrolReview === undefined ? {} : { __patrolReviewContext: input.serverPatrolReview }),
        },
        ...(input.patrolFencing === undefined ? {} : { patrolFencing: input.patrolFencing }),
      })

      if (admitted.replayed) {
        await releaseQuota()
        const existingTracker = this.activeTurns.get(admitted.turn.turnId)
        return {
          turn: admitted.turn,
          replayed: true,
          wait: async (): Promise<TurnWaitOutcome> => {
            if (admitted.turn.finalResult !== null) {
              return { kind: 'settled', result: admitted.turn.finalResult }
            }
            if (admitted.turn.status === 'WAITING_APPROVAL' && admitted.turn.pendingApprovalId !== null) {
              const apr = await this.ctx.enterpriseStore.getApproval(admitted.turn.pendingApprovalId)
              if (apr !== undefined) return { kind: 'waiting_approval', approval: apr }
            }
            if (existingTracker !== undefined) return await existingTracker.completion
            const refreshed = await this.ctx.enterpriseStore.getTurn(admitted.turn.turnId)
            if (refreshed?.finalResult !== null && refreshed?.finalResult !== undefined) {
              return { kind: 'settled', result: refreshed.finalResult }
            }
            throw new EnterpriseError('RUNTIME_INTERNAL_ERROR', 'Turn is no longer active in this instance', true)
          },
        }
      }

      unstartedTurnId = admitted.turn.turnId

      const leaseManager = this.ctx.get('enterpriseLease')
      if (leaseManager !== undefined) {
        lease = await leaseManager.tryAcquire(admitted.turn.turnId)
        if (lease === undefined) {
          throw new EnterpriseError('SESSION_BUSY', 'Unable to acquire distributed turn lease', true)
        }
      }

      const serverPatrolReview = input.serverPatrolReview ?? null
      const { live, tracker, startSeq } = await this.sessionLocks.run(sessionId, async () => {
        const mounted = await this.ensureSessionMountedLocked(session, tenant)
        const trk = this.createTurnTracker(
          admitted.turn.turnId,
          sessionId,
          input.requestId,
          releaseQuota,
          lease,
          serverPatrolReview,
        )
        mounted.activeRefs += 1
        mounted.currentTurnId = admitted.turn.turnId
        mounted.structuredOutput = null
        resetPatrolReviewState(mounted.patrolReviewState)
        if (serverPatrolReview !== null) {
          this.armPatrolReviewTool(mounted, trk, serverPatrolReview)
        }
        const seq = Number(mounted.handle.agent.session.seq)
        trk.eventStartSeq = seq
        try {
          const started = await this.ctx.enterpriseStore.markTurnRunning(
            admitted.turn.turnId,
            seq,
            this.config.replicaId,
            { requireAccepted: true },
          )
          if (!started) {
            throw new EnterpriseError('SESSION_BUSY', 'Turn was already claimed by another replica', true)
          }
        } catch (error) {
          trk.disposeTurnTools?.()
          mounted.activePatrolReview = null
          mounted.currentTurnId = null
          mounted.activeRefs = Math.max(0, mounted.activeRefs - 1)
          await this.evictIfPatrolIdleLocked(sessionId, mounted)
          throw error
        }
        this.activeTurns.set(admitted.turn.turnId, trk)
        return { live: mounted, tracker: trk, startSeq: seq }
      })
      unstartedTurnId = undefined
      quotaHandedOff = true
      leaseHandedOff = true

      this.emitToListeners(sessionId, {
        sessionId,
        turnId: admitted.turn.turnId,
        sequence: startSeq,
        type: 'accepted',
        time: tracker.startedAt,
        data: { turnId: admitted.turn.turnId, status: 'RUNNING' },
      })

      void this.driveTurn(live, tracker, createUserMessage({
        content: [{ type: 'text', text: input.content }],
        source: { kind: 'user' },
      }))

      return {
        turn: {
          ...admitted.turn,
          status: 'RUNNING',
          startedAt: tracker.startedAt,
          ownerReplicaId: this.config.replicaId,
        },
        replayed: false,
        wait: () => tracker.completion,
      }
    } catch (error) {
      if (unstartedTurnId !== undefined) {
        const domainErr = error instanceof EnterpriseError
          ? error
          : new EnterpriseError('RUNTIME_INTERNAL_ERROR', 'Turn startup failed before execution', true)
        await this.ctx.enterpriseStore
          .abortUnstartedTurn(session.sessionId, unstartedTurnId, domainErr.toDetail())
          .catch(() => undefined)
      }
      if (!leaseHandedOff && lease !== undefined) await lease.release().catch(() => undefined)
      if (!quotaHandedOff) await releaseQuota()
      throw error
    }
  }

  /**
   * Process an authorized human approver's `approve` or `reject` decision on a suspended HITL ticket:
   * - Verifies tenant isolation, approver role, and four-eyes separation
   * - Atomically resolves `ent_approval` and transitions `ent_turn` back to `RUNNING`
   * - Rehydrates the suspended Session from MySQL (`ctx.agents.resume`) even across process restarts
   * - On `approve`: executes the exact frozen `(toolName, arguments)` via a one-shot permit + post-execute redaction
   * - Resumes the Agent to produce the final response and settles the turn
   */
  async decideApproval(
    approver: TenantContext,
    approvalId: string,
    input: DecideApprovalInput,
  ): Promise<DecideApprovalOutcome> {
    this.assertAccepting()
    return await this.trackMutation(async () => {
      const approval = await this.ctx.enterpriseStore.getApproval(approvalId)
      if (approval === undefined) {
        throw new EnterpriseError('APPROVAL_NOT_FOUND', 'Approval ticket not found', false)
      }
      this.ctx.enterpriseGovernance.assertApproverAuthorized(approver, approval)
      if (approval.status !== 'PENDING') {
        throw new EnterpriseError(
          'APPROVAL_ALREADY_RESOLVED',
          `Approval ticket is already resolved (status=${approval.status})`,
          false,
        )
      }

      const session = await this.getSession(approver, approval.sessionId)
      const turn = await this.ctx.enterpriseStore.getTurn(approval.turnId)
      if (turn === undefined) {
        throw new EnterpriseError('TURN_NOT_FOUND', 'Owning turn for approval was not found', false)
      }
      if (this.activeTurns.size >= this.config.maxActiveTurns) {
        throw new EnterpriseError('RUNTIME_CAPACITY_EXCEEDED', 'Maximum active turns reached', true)
      }

      const decisionReason = input.reason?.trim() || (input.decision === 'approve' ? 'Approved by operator' : 'Rejected by operator')
      // Enforce and acquire tenant quota BEFORE acquiring Redis turn lease or resolving the approval in MySQL,
      // so 429 TENANT_QUOTA_EXCEEDED keeps the ticket PENDING/retryable and never leaks leases or slots.
      const releaseQuota = await this.acquireTenantQuota(session.tenantId, `apr_${approvalId}`)
      let quotaHandedOff = false
      const leaseManager = this.ctx.get('enterpriseLease')
      let lease: ActiveTurnLease | undefined
      let leaseHandedOff = false
      let mountedLive: LiveSessionState | undefined
      let mountedTracker: ActiveTurnTracker | undefined
      let turnDriven = false
      try {
        if (leaseManager !== undefined) {
          lease = await leaseManager.tryAcquire(turn.turnId)
          if (lease === undefined) {
            throw new EnterpriseError('SESSION_BUSY', 'Turn is currently leased by another replica', true)
          }
        }

        let currentApproval = await this.ctx.enterpriseStore.resolveApproval({
          approvalId,
          decision: input.decision,
          decidedBy: approver.subject,
          decisionReason,
        })
        const serverPatrolReview = extractServerPatrolReviewContext(turn.inputPayload) ?? null
        // Never inherit approver's extra roles/scopes when resuming a patrol review turn.
        const executionTenant = serverPatrolReview === null
          ? approver
          : reconstructPatrolReviewActor(serverPatrolReview)
        const prepared = await this.sessionLocks.run(session.sessionId, async () => {
          // Cross-replica takeover after crash: caller already holds exclusive Redis turn lease.
          if (lease !== undefined && !this.config.mysqlPersistence.hasActiveWriter(session.sessionId)) {
            await this.config.mysqlPersistence.reclaimStaleWriter(session.sessionId)
          }
          const live = await this.ensureSessionMountedLocked(session, executionTenant)
          const tracker = this.createTurnTracker(
            turn.turnId,
            session.sessionId,
            turn.requestId,
            releaseQuota,
            lease,
            serverPatrolReview,
          )
          live.activeRefs += 1
          live.currentTurnId = turn.turnId
          live.structuredOutput = null
          resetPatrolReviewState(live.patrolReviewState)
          if (serverPatrolReview !== null) {
            this.armPatrolReviewTool(live, tracker, serverPatrolReview)
          }
          const startSeq = turn.eventStartSequence ?? Number(live.handle.agent.session.seq)
          tracker.eventStartSeq = startSeq
          try {
            await this.ctx.enterpriseStore.markTurnRunning(turn.turnId, startSeq, this.config.replicaId)
          } catch (error) {
            tracker.disposeTurnTools?.()
            live.activePatrolReview = null
            live.currentTurnId = null
            live.activeRefs = Math.max(0, live.activeRefs - 1)
            await this.evictIfPatrolIdleLocked(session.sessionId, live)
            throw error
          }
          this.activeTurns.set(turn.turnId, tracker)
          return { live, tracker }
        })
        mountedLive = prepared.live
        mountedTracker = prepared.tracker
        const { live, tracker } = prepared
        quotaHandedOff = true
        leaseHandedOff = true

        let followupText: string
        if (input.decision === 'approve') {
          const revokePermit = this.ctx.enterpriseGovernance.grantApprovedExecutionPermit(session.sessionId, {
            approvalId,
            toolName: approval.toolName,
            argsHash: approval.argsHash,
          })
          try {
            const batch = await live.agentCtx.tools.execute({
              calls: [{
                type: 'tool-call',
                id: ToolCallId(approval.toolCallId),
                name: approval.toolName,
                arguments: JSON.stringify(approval.arguments),
              }],
              signal: AbortSignal.timeout(60_000),
              agent: live.handle.agent,
            })
            const outcome = batch.results[0]?.result
            const execFailed = outcome === undefined || outcome.isError
            const contentSummary = outcome === undefined
              ? 'Tool returned no result'
              : outcome.content
                .filter((b): b is { type: 'text'; text: string } => b.type === 'text')
                .map(b => b.text)
                .join('\n')
            const resultPayload = !execFailed && 'value' in outcome ? outcome.value : contentSummary

            tracker.toolCalls.push({
              callId: approval.toolCallId,
              name: approval.toolName,
              arguments: approval.arguments,
              status: execFailed ? 'failed' : 'completed',
              result: resultPayload,
            })

            currentApproval = await this.ctx.enterpriseStore.markApprovalExecuted(approvalId, {
              status: execFailed ? 'failed' : 'completed',
              output: resultPayload,
            })

            recordApprovalResolved(live.handle.agent.session, {
              approvalId,
              turnId: turn.turnId,
              toolCallId: approval.toolCallId,
              toolName: approval.toolName,
              decision: 'approve',
              decidedBy: approver.subject,
              decisionReason,
              executed: true,
            })

            followupText = [
              `Human approval ${approvalId} was APPROVED by ${approver.subject} (${decisionReason}).`,
              `The runtime executed approved tool "${approval.toolName}" with frozen arguments ${JSON.stringify(approval.arguments)}.`,
              `Execution status: ${execFailed ? 'failed' : 'completed'}.`,
              `Sanitized tool output: ${typeof resultPayload === 'string' ? resultPayload : JSON.stringify(resultPayload)}`,
              'Do NOT call this write tool again; summarize the outcome clearly for the user.',
            ].join('\n')
          } finally {
            revokePermit()
          }
        } else {
          recordApprovalResolved(live.handle.agent.session, {
            approvalId,
            turnId: turn.turnId,
            toolCallId: approval.toolCallId,
            toolName: approval.toolName,
            decision: 'reject',
            decidedBy: approver.subject,
            decisionReason,
            executed: false,
          })

          followupText = [
            `Human approval ${approvalId} for tool "${approval.toolName}" was REJECTED by ${approver.subject}.`,
            `Rejection reason: ${decisionReason}.`,
            'Do NOT retry or invoke this tool; acknowledge the rejection and suggest safe next steps.',
          ].join('\n')
        }

        const followupMessage = createUserMessage({
          content: [{ type: 'text', text: followupText }],
          source: { kind: 'enterprise-approval', approvalId },
        })
        turnDriven = true
        void this.driveTurn(live, tracker, followupMessage)

        const waitMs = input.waitTimeoutMs ?? 30_000
        if (waitMs === 0) {
          return { approval: currentApproval, turn: null, status: 'RUNNING' }
        }
        const waited = await waitWithTimeout(tracker.completion, waitMs)
        if (waited === undefined) {
          return { approval: currentApproval, turn: null, status: 'RUNNING' }
        }
        if (waited.kind === 'waiting_approval') {
          return { approval: waited.approval, turn: null, status: 'WAITING_APPROVAL' }
        }
        return {
          approval: currentApproval,
          turn: waited.result,
          status: waited.result.status,
        }
      } catch (error) {
        if (!turnDriven && mountedLive !== undefined && mountedTracker !== undefined) {
          mountedTracker.disposeTurnTools?.()
          mountedLive.activePatrolReview = null
          mountedLive.currentTurnId = null
          mountedLive.activeRefs = Math.max(0, mountedLive.activeRefs - 1)
          this.activeTurns.delete(mountedTracker.turnId)
          await lease?.release().catch(() => undefined)
          await releaseQuota().catch(() => undefined)
          await this.releasePatrolSessionIfIdle(session.sessionId).catch(() => undefined)
          this.notifyIdleWaiters()
        } else {
          if (!leaseHandedOff && lease !== undefined) await lease.release().catch(() => undefined)
          if (!quotaHandedOff) await releaseQuota()
        }
        throw error
      }
    })
  }

  /**
   * Take over and complete an orphaned `ACCEPTED` or `RUNNING` turn whose previous owning replica crashed (`kill -9`).
   * When `lease` is provided (HA mode), this method owns releasing `lease` on every exit path.
   */
  async recoverOrphanedTurn(turn: EnterpriseTurnRecord, lease?: ActiveTurnLease): Promise<void> {
    if (this.state.draining || this.activeTurns.has(turn.turnId)) {
      await lease?.release().catch(() => undefined)
      return
    }
    const latest = await this.ctx.enterpriseStore.getTurn(turn.turnId)
    if (latest === undefined || (latest.status !== 'RUNNING' && latest.status !== 'ACCEPTED')) {
      await lease?.release().catch(() => undefined)
      return
    }
    const session = await this.ctx.enterpriseStore.getSession(latest.sessionId)
    if (session === undefined) {
      await lease?.release().catch(() => undefined)
      return
    }

    let releaseQuota: (() => Promise<void>) | undefined
    let quotaHandedOff = false
    let leaseHandedOff = false
    try {
      const acquiredQuota = await this.acquireTenantQuota(session.tenantId, `ha_${turn.turnId}_${randomUUID()}`)
      releaseQuota = acquiredQuota
      const previousOwner = latest.ownerReplicaId
      const wasUnstartedAccepted = latest.status === 'ACCEPTED'
      const recoveredTurn = await this.ctx.enterpriseStore.markTurnRecovered(turn.turnId, this.config.replicaId)
      const storeFromContext = typeof session.correlationContext?.['storeId'] === 'string'
        ? session.correlationContext['storeId']
        : undefined
      const recoveryTenant: TenantContext = Object.freeze({
        tenantId: session.tenantId,
        workspaceId: session.workspaceId,
        subject: session.takenOverBy ?? session.ownerSubject,
        principalType: session.principalType,
        roles: ['ops:read', 'patrol:run'],
        scopes: storeFromContext === undefined ? ['store:*'] : [`store:${storeFromContext}`],
      })
      const serverPatrolReview = extractServerPatrolReviewContext(latest.inputPayload) ?? null
      const effectiveRecoveryTenant = serverPatrolReview === null
        ? recoveryTenant
        : reconstructPatrolReviewActor(serverPatrolReview)
      const { live, tracker } = await this.sessionLocks.run(session.sessionId, async () => {
        await this.config.mysqlPersistence.reclaimStaleWriter(session.sessionId)
        const mounted = await this.ensureSessionMountedLocked(session, effectiveRecoveryTenant)
        recordHaTurnRecovered(mounted.handle.agent.session, {
          turnId: turn.turnId,
          previousOwnerReplica: previousOwner,
          recoveredByReplica: this.config.replicaId,
          recoveryAttempt: recoveredTurn.recoveryAttempts,
        })
        const trk = this.createTurnTracker(
          turn.turnId,
          session.sessionId,
          latest.requestId,
          acquiredQuota,
          lease,
          serverPatrolReview,
        )
        mounted.activeRefs += 1
        mounted.currentTurnId = turn.turnId
        mounted.structuredOutput = null
        resetPatrolReviewState(mounted.patrolReviewState)
        if (serverPatrolReview !== null) {
          this.armPatrolReviewTool(mounted, trk, serverPatrolReview)
        }
        trk.eventStartSeq = latest.eventStartSequence ?? Number(mounted.handle.agent.session.seq)
        this.activeTurns.set(turn.turnId, trk)
        return { live: mounted, tracker: trk }
      })
      quotaHandedOff = true
      leaseHandedOff = true

      const originalPrompt = typeof latest.inputPayload['content'] === 'string'
        ? latest.inputPayload['content']
        : ''
      const promptText = wasUnstartedAccepted
        ? originalPrompt
        : [
          `[HA crash recovery by replica ${this.config.replicaId}, attempt ${String(recoveredTurn.recoveryAttempts)}]`,
          'The previous runtime replica crashed before completing this turn.',
          'Continue and complete the original request below. Side-effect tools already executed in this turn are guarded by the runtime idempotency ledger and replay cached results safely.',
          `Original request: ${originalPrompt}`,
        ].join('\n')

      this.ctx.logger.info(
        `enterprise-ha: replica "${this.config.replicaId}" recovering ${latest.status} turn ${turn.turnId} (session=${session.sessionId}, prevOwner=${previousOwner ?? 'unknown'}, attempt=${String(recoveredTurn.recoveryAttempts)})`,
      )

      void this.driveTurn(live, tracker, createUserMessage({
        content: [{ type: 'text', text: promptText }],
        source: { kind: 'user' },
      }))
      await tracker.completion
    } catch (error) {
      if (!leaseHandedOff) await lease?.release().catch(() => undefined)
      if (!quotaHandedOff && releaseQuota !== undefined) await releaseQuota().catch(() => undefined)
      throw error
    }
  }

  /** Request cooperative cancellation for an active turn owned by the caller's tenant. */
  async cancelTurn(tenant: TenantContext, turnId: string): Promise<{ turnId: string; status: string }> {
    const turn = await this.getTurn(tenant, turnId)
    await this.ctx.enterpriseStore.requestTurnCancel(turnId)
    const tracker = this.activeTurns.get(turnId)
    if (tracker !== undefined) {
      tracker.cancelled = true
      const live = this.sessions.get(tracker.sessionId)
      live?.handle.agent.cancel({ kind: 'user' })
    }
    return { turnId: turn.turnId, status: tracker === undefined ? turn.status : 'CANCELLING' }
  }

  /** Subscribe an SSE observer to live events for `sessionId`. */
  subscribeSessionEvents(sessionId: string, listener: TurnEventListener): () => void {
    let bucket = this.listeners.get(sessionId)
    if (bucket === undefined) {
      bucket = new Set()
      this.listeners.set(sessionId, bucket)
    }
    bucket.add(listener)
    return () => {
      bucket.delete(listener)
      if (bucket.size === 0) {
        this.listeners.delete(sessionId)
        if (this.sessions.get(sessionId)?.releaseWhenIdle === true) {
          void this.trackMutation(() => this.releasePatrolSessionIfIdle(sessionId))
        }
      }
    }
  }

  /**
   * Ensure `session` is mounted in process memory, transparently rehydrating from MySQL when absent.
   * Callers MUST already hold `withSessionLock(record.sessionId)`.
   */
  private async ensureSessionMountedLocked(
    record: EnterpriseSessionRecord,
    tenant: TenantContext,
  ): Promise<LiveSessionState> {
    const existing = this.sessions.get(record.sessionId)
    if (existing !== undefined) {
      existing.activeTenant = tenant
      return existing
    }
    const modelSelection: ModelSelection = {
      routeRef: record.frozenSnapshot.model.routeRef,
      configVersion: record.frozenSnapshot.model.configVersion,
      model: record.frozenSnapshot.model.model,
      ...(record.frozenSnapshot.model.reasoningEffort === undefined
        ? {}
        : { reasoningEffort: record.frozenSnapshot.model.reasoningEffort }),
    }
    const mcpSelections: McpBindingSelection[] = record.frozenSnapshot.mcpServers.map(s => ({
      serverRef: s.serverRef,
      configVersion: s.configVersion,
    }))
    const modelBinding = this.ctx.enterpriseModelResolver.resolve(modelSelection)
    const mcpBinding = await this.ctx.enterpriseMcp.freeze(mcpSelections)
    try {
      const mounted = await this.mountAgent(record, tenant, 'resume', modelBinding, mcpBinding)
      this.sessions.set(record.sessionId, mounted)
      return mounted
    } catch (error) {
      await mcpBinding.close().catch(() => undefined)
      throw error
    }
  }

  private async mountAgent(
    record: EnterpriseSessionRecord,
    tenant: TenantContext,
    mode: 'create' | 'resume',
    modelBinding: ReturnType<Context['enterpriseModelResolver']['resolve']>,
    mcpBinding: FrozenMcpFederationBinding,
    sessionMeta?: {
      readonly parentSession: string
      readonly origin: SessionOrigin
      readonly delegationDepth: number
    },
  ): Promise<LiveSessionState> {
    const profile = this.ctx.enterpriseProfiles.require(record.profileId)
    const sessionId = record.sessionId
    const stateBox: { state?: LiveSessionState; agentCtx?: Context } = {}

    const setup = (agentCtx: Context, agent: AgentHandle['agent']): void => {
      stateBox.agentCtx = agentCtx
      const disposers: Array<() => void> = []
      disposers.push(agentCtx.tools.restrict({ allow: [] }))
      disposers.push(modelBinding.install(agentCtx, agent, {
        onFallback: (event) => {
          recordModelFallback(agent.session, event)
        },
      }))
      disposers.push(agentCtx.systemPrompt.suppressRuntimeContext())
      const frozenSkills = record.frozenSnapshot.skills ?? []
      const skillCatalog = this.ctx.get('enterpriseSkills')
      const skillCatalogPrompt = skillCatalog !== undefined && frozenSkills.length > 0
        ? skillCatalog.buildCatalogPrompt(frozenSkills)
        : undefined
      const fullSystemPrompt = skillCatalogPrompt === undefined
        ? profile.systemPrompt
        : `${profile.systemPrompt}\n\n${skillCatalogPrompt}`

      disposers.push(agentCtx.systemPrompt.section({
        name: 'enterprise:profile',
        order: 0,
        complete: true,
        text: fullSystemPrompt,
      }))

      const disposeMcp = mcpBinding.install(agentCtx)

      if (skillCatalog !== undefined && frozenSkills.length > 0) {
        disposers.push(agentCtx.tools.register(skillCatalog.createLoadSkillTool(frozenSkills)))
        disposers.push(agentCtx.tools.register(skillCatalog.createReadSkillReferenceTool(frozenSkills)))
      }

      if (this.config.spillStore !== undefined) {
        disposers.push(agentCtx.tools.register(
          createReadArtifactTool(this.config.spillStore, sessionId, this.config.maxArtifactReadBytes),
        ))
      }

      const sandbox = this.ctx.get('enterpriseSandbox')
      if (profile.sandbox.enabled && sandbox !== undefined && sandbox.publicSummary().enabled) {
        disposers.push(agentCtx.tools.register(createRunSandboxPythonTool(sandbox, sessionId)))
      }

      if ((record.profileId === 'ops_rca' || record.profileId === 'ops_patrol') && (sessionMeta?.delegationDepth ?? 0) === 0) {
        disposers.push(agentCtx.tools.register(this.createInvestigateStoresParallelTool(
          record,
          () => stateBox.state?.activeTenant ?? tenant,
          () => stateBox.state?.currentTurnId ?? null,
          () => agent.session,
        )))
      }

      if (profile.output.mode === 'structured_tool') {
        const spec = profile.output
        const structuredTool: ToolDefinition = {
          name: spec.toolName,
          description: spec.description,
          parameters: spec.parameters,
          output: {
            schema: {},
            render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
          },
          execute: (args) => {
            const validated = spec.validate(args)
            if (stateBox.state !== undefined) {
              stateBox.state.structuredOutput = validated
            }
            return Promise.resolve(validated)
          },
          presentCall: () => ({ card: 'generic', title: spec.toolName, kind: 'other' }),
        }
        disposers.push(agentCtx.tools.register(structuredTool))
      }

      // Prevent nested spill-policy loops on bounded reader tools (`read_artifact`, `load_skill`)
      // while preserving `tools/post-execute` PII/secret redaction inside `next()`.
      disposers.push(agentCtx.on('tools/post-execute', async (exec, result, next) => {
        const decision = await next()
        if (
          decision.kind !== 'accept'
          || result.isError
          || (exec.name !== 'read_artifact' && exec.name !== 'load_skill')
        ) {
          return decision
        }
        const scrubbed = this.ctx.enterpriseGovernance.currentConfig().redaction.enabled
          ? redactJsonPayload(result.value).redacted
          : result.value
        return {
          kind: 'accept',
          value: scrubbed,
          ...(decision.additionalContexts === undefined ? {} : { additionalContexts: decision.additionalContexts }),
        }
      }))

      // Install Slice 2 Governance: Monotonic ToolGuard, HITL suspend, and post-execute redaction.
      disposers.push(this.ctx.enterpriseGovernance.installOnAgent(agentCtx, {
        sessionId,
        getTenant: () => stateBox.state?.activeTenant ?? tenant,
        profile,
        getTurnId: () => stateBox.state?.currentTurnId ?? null,
        getSession: () => agent.session,
        onApprovalRequired: async (trigger) => {
          const currentTurnId = stateBox.state?.currentTurnId
          if (currentTurnId === null || currentTurnId === undefined) {
            throw new EnterpriseError('RUNTIME_INTERNAL_ERROR', 'No active turn available to suspend for approval', true)
          }
          const activeTenant = stateBox.state?.activeTenant ?? tenant
          const approval = await this.ctx.enterpriseStore.createApprovalAndSuspendTurn({
            tenantId: record.tenantId,
            workspaceId: record.workspaceId,
            sessionId,
            turnId: currentTurnId,
            toolCallId: trigger.toolCallId,
            toolName: trigger.toolName,
            riskLevel: trigger.riskLevel,
            arguments: trigger.arguments,
            argsHash: trigger.argsHash,
            requestedBy: activeTenant.subject,
            reason: trigger.reason,
            expiresAt: trigger.expiresAt,
            eventEndSequence: Math.max(0, Number(agent.session.seq) - 1),
          })
          const tracker = this.activeTurns.get(currentTurnId)
          if (tracker !== undefined) {
            tracker.pendingApproval = approval
          }
          return approval
        },
        onPolicyDenied: (info) => {
          const currentTurnId = stateBox.state?.currentTurnId ?? null
          this.emitToListeners(sessionId, {
            sessionId,
            turnId: currentTurnId,
            sequence: Math.max(0, Number(agent.session.seq) - 1),
            type: 'policy_denied',
            time: new Date().toISOString(),
            data: info,
          })
        },
      }))

      // Install Slice 4 side-effect tool idempotency ledger on `tools/execute`.
      disposers.push(this.ctx.enterpriseIdempotency.installOnAgent(agentCtx, {
        sessionId,
        getTenant: () => stateBox.state?.activeTenant ?? tenant,
        getTurnId: () => stateBox.state?.currentTurnId ?? null,
        getSession: () => agent.session,
      }))

      // Enforce declarative per-turn step budget with Soft Wrap-Up on the final step
      // (so the model synthesizes a complete answer instead of stopping abruptly) plus hard ceiling.
      const maxSteps = this.config.maxStepsPerTurnOverride ?? profile.limits.maxStepsPerTurn
      const resolveRequiredStructuredTool = (): string | null => {
        if (profile.output.mode === 'structured_tool') {
          return stateBox.state?.structuredOutput === null ? profile.output.toolName : null
        }
        if (
          stateBox.state?.activePatrolReview !== null
          && stateBox.state?.activePatrolReview !== undefined
          && stateBox.state.patrolReviewState.submission === null
        ) {
          return PATROL_REVIEW_TOOL_NAME
        }
        return null
      }
      let wrapUpActive = false

      disposers.push(agentCtx.on('tools/pre-execute', async (exec, next) => {
        const requiredTool = resolveRequiredStructuredTool()
        if (wrapUpActive && exec.name !== requiredTool) {
          return {
            kind: 'deny',
            reason: `STEP_BUDGET_WRAPUP: Final step (${String(maxSteps)}/${String(maxSteps)}) reached; external tool calls are disabled. Synthesize your final answer now.`,
            info: { name: 'StepBudgetWrapUpError', code: 'STEP_BUDGET_WRAPUP' },
          }
        }
        return await next()
      }, { prepend: true }))

      disposers.push(agentCtx.on('agent/pre-step', async (payload, next) => {
        if (payload.step === 1) wrapUpActive = false
        if (payload.step > maxSteps) {
          return { kind: 'reject' }
        }
        if (maxSteps >= 2 && payload.step === maxSteps) {
          wrapUpActive = true
          const decision = await next()
          if (decision.kind !== 'enter') return decision
          const requiredTool = resolveRequiredStructuredTool()
          const wrapUpPrompt = requiredTool !== null
            ? `[Step budget final step (${String(payload.step)}/${String(maxSteps)})]: Stop external exploration and immediately call "${requiredTool}" with your authoritative structured verdict based on collected evidence.`
            : `[Step budget final step (${String(payload.step)}/${String(maxSteps)})]: External tool calls are disabled for this final step. Synthesize a complete, structured final answer using only the evidence gathered so far—clearly separating verified facts, conclusions, and remaining gaps—and let the user know they can send a follow-up message on this session to continue.`
          const noticeMsg = createUserMessage({
            content: [{ type: 'text', text: wrapUpPrompt }],
            source: { kind: 'enterprise-step-wrapup', form: 'notice', step: payload.step, maxSteps },
          })
          return { ...decision, messages: [...decision.messages, noticeMsg] }
        }
        return await next()
      }))

      agentCtx.effect(() => async () => {
        for (const dispose of disposers.reverse()) dispose()
        await disposeMcp()
      }, `enterprise-session:${sessionId}`)
    }

    const agentHandle = mode === 'create'
      ? await this.ctx.agents.create({
        sessionId: SessionId(sessionId),
        ...(sessionMeta === undefined
          ? {}
          : {
            meta: {
              parentSession: SessionId(sessionMeta.parentSession),
              origin: sessionMeta.origin,
              delegationDepth: sessionMeta.delegationDepth,
            },
          }),
        setup,
      })
      : await this.ctx.agents.resume({ resumeSessionId: SessionId(sessionId), setup })

    const agentCtx = stateBox.agentCtx
    if (agentCtx === undefined) {
      await agentHandle.dispose().catch(() => undefined)
      throw new Error('Agent setup did not capture scoped context')
    }

    const live: LiveSessionState = {
      record,
      handle: agentHandle,
      agentCtx,
      mcpBinding,
      releaseWhenIdle: record.profileId === 'ops_patrol',
      activeTenant: tenant,
      activeRefs: 0,
      structuredOutput: null,
      activePatrolReview: null,
      patrolReviewState: { submission: null, structuredOutput: null, error: null },
      currentTurnId: null,
    }
    stateBox.state = live
    return live
  }

  private armPatrolReviewTool(
    live: LiveSessionState,
    tracker: ActiveTurnTracker,
    reviewContext: ServerPatrolReviewContext,
  ): void {
    live.activePatrolReview = reviewContext
    tracker.disposeTurnTools = live.agentCtx.tools.register(createPatrolReviewTool({
      reviewContext,
      getTurnId: () => live.currentTurnId,
      getSession: () => live.handle.agent.session,
      state: live.patrolReviewState,
    }))
  }

  private createInvestigateStoresParallelTool(
    parentRecord: EnterpriseSessionRecord,
    getActiveTenant: () => TenantContext,
    getTurnId: () => string | null,
    getSession: () => AgentHandle['agent']['session'],
  ): ToolDefinition {
    return {
      name: 'investigate_stores_parallel',
      description:
        'Spawn isolated child subagent sessions (delegationDepth=1) in parallel to investigate multiple retail stores. Each child receives strictly narrowed store:<id> scopes; unauthorized stores fail with policy_denied without impacting sibling stores.',
      parameters: {
        type: 'object',
        additionalProperties: false,
        required: ['storeIds', 'question'],
        properties: {
          storeIds: {
            type: 'array',
            items: { type: 'string', minLength: 1 },
            minItems: 1,
            maxItems: 8,
            description: 'Store IDs to investigate in parallel.',
          },
          question: {
            type: 'string',
            minLength: 1,
            description: 'Investigation task delegated to each authorized store subagent.',
          },
          maxConcurrency: {
            type: 'integer',
            minimum: 1,
            maximum: 4,
            description: 'Maximum concurrent child subagents (default 3).',
          },
        },
      },
      output: {
        schema: {},
        render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
      },
      execute: async (rawArgs) => {
        const input = rawArgs as { storeIds?: unknown; question?: unknown; maxConcurrency?: unknown }
        if (!Array.isArray(input.storeIds) || input.storeIds.length === 0) {
          throw new EnterpriseError('INVALID_REQUEST', 'storeIds must be a non-empty array of strings', false)
        }
        const uniqueStores = [...new Set(
          input.storeIds
            .filter((item): item is string => typeof item === 'string' && item.trim().length > 0)
            .map(item => item.trim()),
        )].slice(0, 8)
        if (uniqueStores.length === 0) {
          throw new EnterpriseError('INVALID_REQUEST', 'storeIds must contain at least one non-empty store id', false)
        }
        const question = typeof input.question === 'string' ? input.question.trim() : ''
        if (question.length === 0) {
          throw new EnterpriseError('INVALID_REQUEST', 'question must be a non-empty string', false)
        }
        const maxConcurrency = typeof input.maxConcurrency === 'number' && Number.isInteger(input.maxConcurrency)
          ? Math.max(1, Math.min(4, input.maxConcurrency))
          : 3

        const activeTenant = getActiveTenant()
        const isAdmin = activeTenant.roles.includes('ops:admin')
        const hasWildcard = activeTenant.scopes.includes('store:*')

        const settled = await runBoundedSettled(uniqueStores, maxConcurrency, async (storeId) => {
          const authorized = isAdmin || hasWildcard || activeTenant.scopes.includes(`store:${storeId}`)
          if (!authorized) {
            const reason = `Caller is not authorized for storeId "${storeId}"`
            try {
              recordPolicyDenied(getSession(), {
                turnId: getTurnId(),
                toolCallId: `subagent:${storeId}`,
                toolName: 'investigate_stores_parallel',
                riskLevel: 'READ',
                rule: 'store_scope_violation',
                reason,
                subject: activeTenant.subject,
                tenantId: activeTenant.tenantId,
              })
            } catch {
              // Audit record error cannot relax store-scope enforcement.
            }
            return {
              storeId,
              childSessionId: null,
              status: 'policy_denied' as const,
              summary: null,
              error: `POLICY_DENIED (store_scope_violation): ${reason}`,
            }
          }
          return await this.runChildStoreInvestigation(parentRecord, activeTenant, storeId, question)
        })

        const results = settled.map((item, idx) => {
          if (item.status === 'fulfilled') return item.value
          return {
            storeId: uniqueStores[idx] ?? 'unknown',
            childSessionId: null,
            status: 'failed' as const,
            summary: null,
            error: item.reason instanceof Error ? item.reason.message : String(item.reason),
          }
        })

        return {
          parentSessionId: parentRecord.sessionId,
          totalStores: uniqueStores.length,
          succeeded: results.filter(r => r.status === 'completed').length,
          denied: results.filter(r => r.status === 'policy_denied').length,
          failed: results.filter(r => r.status === 'failed').length,
          results,
        }
      },
      presentCall: () => ({ card: 'generic', title: 'investigate_stores_parallel', kind: 'other' }),
    }
  }

  private async runChildStoreInvestigation(
    parentRecord: EnterpriseSessionRecord,
    parentTenant: TenantContext,
    storeId: string,
    question: string,
  ): Promise<{
    readonly storeId: string
    readonly childSessionId: string
    readonly status: 'completed' | 'failed'
    readonly summary: string | null
    readonly error: string | null
  }> {
    const childTenant: TenantContext = Object.freeze({
      tenantId: parentTenant.tenantId,
      workspaceId: parentTenant.workspaceId,
      subject: parentTenant.subject,
      principalType: parentTenant.principalType,
      roles: ['ops:read'],
      scopes: [`store:${storeId}`],
    })

    const modelSelection: ModelSelection = {
      routeRef: parentRecord.frozenSnapshot.model.routeRef,
      configVersion: parentRecord.frozenSnapshot.model.configVersion,
      model: parentRecord.frozenSnapshot.model.model,
      ...(parentRecord.frozenSnapshot.model.reasoningEffort === undefined
        ? {}
        : { reasoningEffort: parentRecord.frozenSnapshot.model.reasoningEffort }),
    }
    const mcpSelections: McpBindingSelection[] = parentRecord.frozenSnapshot.mcpServers.map(s => ({
      serverRef: s.serverRef,
      configVersion: s.configVersion,
    }))
    const modelBinding = this.ctx.enterpriseModelResolver.resolve(modelSelection)
    const mcpBinding = await this.ctx.enterpriseMcp.freeze(mcpSelections)

    const childSessionId = `ses_${randomUUID()}`
    let reserved = false
    let mounted: LiveSessionState | undefined
    try {
      const childRecord = await this.ctx.enterpriseStore.reserveSession({
        sessionId: childSessionId,
        tenantId: childTenant.tenantId,
        workspaceId: childTenant.workspaceId,
        ownerSubject: childTenant.subject,
        principalType: childTenant.principalType,
        profileId: parentRecord.profileId,
        profileVersion: parentRecord.profileVersion,
        parentSession: parentRecord.sessionId,
        origin: 'subagent',
        delegationDepth: 1,
        correlationContext: {
          parentSessionId: parentRecord.sessionId,
          storeId,
          delegationOrigin: 'subagent',
        },
        frozenSnapshot: parentRecord.frozenSnapshot,
      })
      reserved = true

      mounted = await this.mountAgent(childRecord, childTenant, 'create', modelBinding, mcpBinding, {
        parentSession: parentRecord.sessionId,
        origin: 'subagent',
        delegationDepth: 1,
      })
      await this.config.mysqlPersistence.flushSession(childSessionId)
      const activeChild = await this.ctx.enterpriseStore.activateSession(childSessionId)
      mounted.record = activeChild
      this.sessions.set(childSessionId, mounted)

      const admitted = await this.submitTurn(childTenant, childSessionId, {
        requestId: `sub_${randomUUID()}`,
        idempotencyKey: `sub-${parentRecord.sessionId}-${storeId}-${randomUUID()}`,
        messageId: `msg-sub-${randomUUID()}`,
        content: `[Subagent investigation for store ${storeId}] ${question}`,
      })
      const outcome = await admitted.wait()
      if (outcome.kind === 'waiting_approval') {
        return {
          storeId,
          childSessionId,
          status: 'failed',
          summary: null,
          error: `Subagent attempted gated action requiring approval (${outcome.approval.approvalId})`,
        }
      }
      if (outcome.result.status !== 'COMPLETED') {
        return {
          storeId,
          childSessionId,
          status: 'failed',
          summary: outcome.result.output.finalMessage || null,
          error: outcome.result.error?.message ?? `Subagent exited with status ${outcome.result.status}`,
        }
      }
      return {
        storeId,
        childSessionId,
        status: 'completed',
        summary: outcome.result.output.finalMessage,
        error: null,
      }
    } catch (error) {
      if (mounted === undefined) {
        await mcpBinding.close().catch(() => undefined)
      }
      if (reserved) {
        await this.ctx.enterpriseStore.closeSession(childSessionId).catch(() => undefined)
      }
      throw error
    } finally {
      await this.evictLiveSession(childSessionId)
    }
  }

  private createTurnTracker(
    turnId: string,
    sessionId: string,
    requestId: string,
    releaseQuota: () => Promise<void>,
    lease: ActiveTurnLease | undefined,
    serverPatrolReview: ServerPatrolReviewContext | null = null,
  ): ActiveTurnTracker {
    const deferred = Promise.withResolvers<TurnWaitOutcome>()
    return {
      turnId,
      sessionId,
      requestId,
      startedAt: new Date().toISOString(),
      completion: deferred.promise,
      resolve: deferred.resolve,
      toolCalls: [],
      toolCallMeta: new Map(),
      releaseQuota,
      lease,
      serverPatrolReview,
      disposeTurnTools: undefined,
      pendingApproval: null,
      finalMessage: '',
      usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
      eventStartSeq: null,
      eventEndSeq: null,
      cancelled: false,
      error: null,
    }
  }

  private async acquireTenantQuota(tenantId: string, slotId: string): Promise<() => Promise<void>> {
    const quota = this.ctx.get('enterpriseQuota')
    if (quota === undefined) return async () => {}
    return await quota.enforceAndAcquireTurn(
      tenantId,
      slotId,
      this.ctx.enterpriseGovernance.currentConfig().quota,
    )
  }

  private async driveTurn(
    live: LiveSessionState,
    tracker: ActiveTurnTracker,
    message: ReturnType<typeof createUserMessage>,
  ): Promise<void> {
    const agent = live.handle.agent
    const profile = this.ctx.enterpriseProfiles.require(live.record.profileId)
    let outcomeToResolve: TurnWaitOutcome | undefined
    let forceEvict = false
    try {
      agent.followup(message)
      await agent.whenIdle()
      await this.config.mysqlPersistence.flushSession(tracker.sessionId)

      // Durable HITL suspend: release live in-memory AgentHandle and MCP connections immediately.
      if (tracker.pendingApproval !== null) {
        const approval = tracker.pendingApproval
        const seq = Math.max(tracker.eventStartSeq ?? 0, Number(agent.session.seq) - 1)
        this.emitToListeners(tracker.sessionId, {
          sessionId: tracker.sessionId,
          turnId: tracker.turnId,
          sequence: seq,
          type: 'approval_required',
          time: approval.createdAt,
          data: {
            turnId: tracker.turnId,
            status: 'WAITING_APPROVAL',
            approval,
          },
        })
        forceEvict = true
        outcomeToResolve = { kind: 'waiting_approval', approval }
        return
      }

      const completedAt = new Date().toISOString()
      const endSeq = Math.max(tracker.eventStartSeq ?? 0, Number(agent.session.seq) - 1)
      tracker.eventEndSeq = endSeq

      let status: TurnResult['status'] = 'COMPLETED'
      let errorDetail = tracker.error?.toDetail() ?? null
      let validatedStructuredOutput: Readonly<Record<string, unknown>> | null = live.structuredOutput

      if (tracker.cancelled) {
        status = 'CANCELLED'
        errorDetail = null
        validatedStructuredOutput = null
      } else if (tracker.error !== null) {
        status = 'FAILED'
        validatedStructuredOutput = null
      } else if (profile.output.mode === 'structured_tool' && live.structuredOutput === null) {
        status = 'FAILED'
        validatedStructuredOutput = null
        errorDetail = new EnterpriseError(
          'PROFILE_INPUT_INVALID',
          `Profile "${profile.id}" requires calling "${profile.output.toolName}" before turn completion`,
          false,
        ).toDetail()
      } else if (tracker.serverPatrolReview !== null) {
        const checked = verifyPatrolReviewCompletion(
          tracker.serverPatrolReview,
          live.patrolReviewState,
        )
        if (checked.ok) {
          validatedStructuredOutput = checked.structuredOutput
        } else {
          status = 'FAILED'
          validatedStructuredOutput = null
          errorDetail = checked.error
        }
      }

      const result: TurnResult = {
        sessionId: tracker.sessionId,
        turnId: tracker.turnId,
        status,
        output: {
          finalMessage: tracker.finalMessage,
          structuredOutput: validatedStructuredOutput,
        },
        evidence: {
          requestId: tracker.requestId,
          eventsFromSeq: tracker.eventStartSeq,
          eventsToSeq: tracker.eventEndSeq,
          toolCalls: [...tracker.toolCalls],
          usage: { ...tracker.usage },
        },
        error: errorDetail,
        startedAt: tracker.startedAt,
        completedAt,
      }

      await this.ctx.enterpriseStore.completeTurn(tracker.sessionId, tracker.turnId, result, endSeq)
      const terminalEventType = status === 'COMPLETED'
        ? 'turn_completed'
        : status === 'CANCELLED'
          ? 'turn_cancelled'
          : 'turn_failed'
      this.emitToListeners(tracker.sessionId, {
        sessionId: tracker.sessionId,
        turnId: tracker.turnId,
        sequence: endSeq,
        type: terminalEventType,
        time: completedAt,
        data: { turnId: tracker.turnId, status, result },
      })
      outcomeToResolve = { kind: 'settled', result }
    } catch (error) {
      const domainError = error instanceof EnterpriseError
        ? error
        : new EnterpriseError('RUNTIME_INTERNAL_ERROR', 'Turn execution failed unexpectedly', true)
      const failed = buildFailedResult(tracker.sessionId, tracker.turnId, tracker.requestId, domainError, tracker.startedAt)
      const endSeq = Math.max(tracker.eventStartSeq ?? 0, Number(agent.session.seq) - 1)
      await this.ctx.enterpriseStore.completeTurn(tracker.sessionId, tracker.turnId, failed, endSeq).catch(() => undefined)
      this.emitToListeners(tracker.sessionId, {
        sessionId: tracker.sessionId,
        turnId: tracker.turnId,
        sequence: endSeq,
        type: 'turn_failed',
        time: failed.completedAt,
        data: { turnId: tracker.turnId, status: 'FAILED', error: failed.error },
      })
      outcomeToResolve = { kind: 'settled', result: failed }
    } finally {
      try {
        tracker.disposeTurnTools?.()
        if (live.currentTurnId === tracker.turnId) {
          live.activePatrolReview = null
          resetPatrolReviewState(live.patrolReviewState)
          live.currentTurnId = null
        }
        live.activeRefs = Math.max(0, live.activeRefs - 1)
        this.activeTurns.delete(tracker.turnId)
        // Evict ONLY this exact live instance BEFORE releasing the turn lease or awaiting quota cleanup,
        // so a concurrently resumed HITL session (or delayed releaseQuota) can never be destroyed.
        if (forceEvict) {
          await this.evictSessionInstance(tracker.sessionId, live, false).catch(() => undefined)
        } else if (live.releaseWhenIdle) {
          await this.evictSessionInstance(tracker.sessionId, live, true).catch(() => undefined)
        }
        await tracker.lease?.release().catch(() => undefined)
        await tracker.releaseQuota().catch(() => undefined)
      } finally {
        if (outcomeToResolve !== undefined) {
          tracker.resolve(outcomeToResolve)
        }
        this.notifyIdleWaiters()
      }
    }
  }

  private async releasePatrolSessionIfIdle(sessionId: string): Promise<void> {
    await this.sessionLocks.run(sessionId, async () => {
      await this.evictIfPatrolIdleLocked(sessionId)
    })
  }

  private async evictSessionInstance(
    sessionId: string,
    expectedLive: LiveSessionState,
    requireNoListeners: boolean,
  ): Promise<void> {
    await this.sessionLocks.run(sessionId, async () => {
      const current = this.sessions.get(sessionId)
      if (current !== expectedLive) return
      if (current.currentTurnId !== null || current.activeRefs > 0) return
      if (requireNoListeners && (this.listeners.get(sessionId)?.size ?? 0) > 0) return
      await this.evictLiveSessionLocked(sessionId)
    })
  }

  private async evictIfPatrolIdleLocked(sessionId: string, expectedLive?: LiveSessionState): Promise<void> {
    const live = this.sessions.get(sessionId)
    if (live === undefined || !live.releaseWhenIdle) return
    if (expectedLive !== undefined && live !== expectedLive) return
    if (live.currentTurnId !== null || live.activeRefs > 0) return
    if ((this.listeners.get(sessionId)?.size ?? 0) > 0) return
    await this.evictLiveSessionLocked(sessionId)
  }

  private async evictLiveSession(sessionId: string): Promise<void> {
    await this.sessionLocks.run(sessionId, async () => {
      await this.evictLiveSessionLocked(sessionId)
    })
  }

  private async evictLiveSessionLocked(sessionId: string): Promise<void> {
    const live = this.sessions.get(sessionId)
    if (live === undefined) return
    this.sessions.delete(sessionId)
    await live.handle.dispose().catch(() => undefined)
    await this.config.mysqlPersistence.closeWriter(sessionId).catch(() => undefined)
    await live.mcpBinding.close().catch(() => undefined)
  }

  private installEventBridges(): void {
    this.ctx.on('agent/assistant-stream', ({ agent, frame }) => {
      const live = this.sessions.get(agent.id)
      if (live?.currentTurnId === null || live === undefined) return
      if (frame.type !== 'chunk') return
      if (frame.chunk.type !== 'text-delta') return
      this.emitToListeners(agent.id, {
        sessionId: agent.id,
        turnId: live.currentTurnId,
        sequence: Math.max(0, Number(agent.session.seq) - 1),
        type: 'assistant_delta',
        time: new Date(frame.time).toISOString(),
        data: { delta: frame.chunk.text },
      })
    })

    this.ctx.on('session/event', (session, event) => {
      const live = this.sessions.get(session.id)
      if (live?.currentTurnId === null || live === undefined) return
      const tracker = this.activeTurns.get(live.currentTurnId)
      if (tracker === undefined) return
      this.foldSessionEvent(live, tracker, event)
    })
  }

  private foldSessionEvent(live: LiveSessionState, tracker: ActiveTurnTracker, event: SessionEvent): void {
    const time = new Date(event.time).toISOString()
    if (event.type === 'turn/start') {
      this.emitToListeners(live.record.sessionId, {
        sessionId: live.record.sessionId,
        turnId: tracker.turnId,
        sequence: event.seq,
        type: 'turn_started',
        time,
        data: { turn: event.data.turn },
      })
      return
    }

    if (event.type === 'tool/call') {
      const parsedArgs = parseToolArguments(event.data.arguments)
      tracker.toolCallMeta.set(event.data.callId, { name: event.data.name, args: parsedArgs })
      this.emitToListeners(live.record.sessionId, {
        sessionId: live.record.sessionId,
        turnId: tracker.turnId,
        sequence: event.seq,
        type: 'tool_call',
        time,
        data: { callId: event.data.callId, name: event.data.name, arguments: parsedArgs },
      })
      return
    }

    if (event.type === 'tool/result') {
      const { summary, sseEvent } = projectToolResultEvent({
        sessionId: live.record.sessionId,
        turnId: tracker.turnId,
        event,
        meta: tracker.toolCallMeta.get(event.data.message.toolCallId),
      })
      tracker.toolCalls.push(summary)
      this.emitToListeners(live.record.sessionId, sseEvent)
      return
    }

    if (event.type === 'assistant/message') {
      const text = extractAssistantText(event.data)
      if (text.length > 0) tracker.finalMessage = text
      const usage = extractUsage(event.data)
      if (usage !== undefined) {
        tracker.usage = {
          inputTokens: tracker.usage.inputTokens + usage.inputTokens,
          outputTokens: tracker.usage.outputTokens + usage.outputTokens,
          totalTokens: tracker.usage.totalTokens + usage.totalTokens,
        }
      }
      return
    }

    if (event.type === 'turn/end') {
      const reason = event.data.reason
      if (reason.kind === 'error') {
        tracker.error = new EnterpriseError('MODEL_UPSTREAM_ERROR', 'Model request failed', true)
      } else if (reason.kind === 'aborted' && tracker.pendingApproval === null) {
        tracker.cancelled = true
      } else if (reason.kind === 'blocked') {
        const profile = this.ctx.enterpriseProfiles.require(live.record.profileId)
        const maxSteps = this.config.maxStepsPerTurnOverride ?? profile.limits.maxStepsPerTurn
        const notice = `\n\n[Stopped: reached maxStepsPerTurn (${String(maxSteps)}). Send a follow-up message on this session to continue from collected evidence.]`
        tracker.finalMessage = `${tracker.finalMessage}${notice}`
        this.emitToListeners(live.record.sessionId, {
          sessionId: live.record.sessionId,
          turnId: tracker.turnId,
          sequence: event.seq,
          type: 'assistant_delta',
          time,
          data: { delta: notice },
        })
      }
    }
  }

  private emitToListeners(sessionId: string, event: RuntimeEventDto): void {
    const listeners = this.listeners.get(sessionId)
    if (listeners === undefined) return
    for (const listener of listeners) {
      try {
        listener(event)
      } catch {
        // Observer errors cannot disrupt durable turn execution.
      }
    }
  }

  private async disposeAllSessions(): Promise<void> {
    const sessionIds = [...this.sessions.keys()]
    this.listeners.clear()
    await Promise.allSettled(sessionIds.map(id => this.evictLiveSession(id)))
  }

  private assertAccepting(): void {
    if (this.state.draining) {
      throw new EnterpriseError('RUNTIME_NOT_READY', 'Runtime is draining and rejecting new writes', true)
    }
  }

  private async trackMutation<T>(fn: () => Promise<T>): Promise<T> {
    const task = fn()
    this.inflightMutations.add(task)
    try {
      return await task
    } finally {
      this.inflightMutations.delete(task)
      this.notifyIdleWaiters()
    }
  }

  private notifyIdleWaiters(): void {
    if (this.inflightMutations.size === 0 && this.activeTurns.size === 0) {
      for (const resolve of this.idleWaiters) resolve()
      this.idleWaiters.clear()
    }
  }
}

function resetPatrolReviewState(state: PatrolReviewTurnState): void {
  state.submission = null
  state.structuredOutput = null
  state.error = null
}

function parseToolArguments(raw: string): Readonly<Record<string, unknown>> {
  try {
    const parsed: unknown = JSON.parse(raw)
    if (typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed)) {
      return parsed as Record<string, unknown>
    }
  } catch {
    // Non-object or malformed tool arguments fall back to an empty record for evidence summaries.
  }
  return {}
}

function extractAssistantText(data: unknown): string {
  if (typeof data !== 'object' || data === null) return ''
  const record = data as { message?: { content?: unknown }; content?: unknown; stream?: unknown }
  const blocks = Array.isArray(record.message?.content)
    ? record.message.content
    : Array.isArray(record.content)
      ? record.content
      : undefined
  if (blocks !== undefined) {
    const joined = blocks
      .filter((b): b is { type: 'text'; text: string } =>
        typeof b === 'object' && b !== null
        && (b as { type?: unknown }).type === 'text'
        && typeof (b as { text?: unknown }).text === 'string')
      .map(b => b.text)
      .join('')
    if (joined.length > 0) return joined
  }
  if (Array.isArray(record.stream)) {
    const deltas: string[] = []
    for (const item of record.stream) {
      if (typeof item === 'object' && item !== null) {
        const chunk = (item as { chunk?: unknown }).chunk
        if (typeof chunk === 'object' && chunk !== null && (chunk as { type?: unknown }).type === 'text-delta') {
          const text = (chunk as { text?: unknown }).text
          if (typeof text === 'string') deltas.push(text)
        }
      }
    }
    return deltas.join('')
  }
  return ''
}

interface StreamUsageChunk {
  readonly chunk?: {
    readonly type?: unknown
    readonly usage?: {
      readonly inputTokens?: number
      readonly outputTokens?: number
      readonly totalTokens?: number
    }
  }
}

function extractUsage(data: unknown): TurnUsageSummary | undefined {
  if (typeof data !== 'object' || data === null) return undefined
  const record = data as { usage?: unknown; stream?: unknown }
  const candidate = record.usage
  if (typeof candidate === 'object' && candidate !== null) {
    const u = candidate as { inputTokens?: unknown; outputTokens?: unknown; totalTokens?: unknown }
    if (typeof u.inputTokens === 'number' && typeof u.outputTokens === 'number') {
      return {
        inputTokens: u.inputTokens,
        outputTokens: u.outputTokens,
        totalTokens: typeof u.totalTokens === 'number' ? u.totalTokens : u.inputTokens + u.outputTokens,
      }
    }
  }
  if (Array.isArray(record.stream)) {
    for (let i = record.stream.length - 1; i >= 0; i -= 1) {
      const entry = record.stream[i] as StreamUsageChunk | undefined
      if (entry?.chunk?.type === 'usage' && entry.chunk.usage !== undefined) {
        const inp = entry.chunk.usage.inputTokens ?? 0
        const out = entry.chunk.usage.outputTokens ?? 0
        return { inputTokens: inp, outputTokens: out, totalTokens: entry.chunk.usage.totalTokens ?? inp + out }
      }
    }
  }
  return undefined
}

function buildFailedResult(
  sessionId: string,
  turnId: string,
  requestId: string,
  error: EnterpriseError,
  startedAt: string = new Date().toISOString(),
): TurnResult {
  return {
    sessionId,
    turnId,
    status: 'FAILED',
    output: { finalMessage: '', structuredOutput: null },
    evidence: {
      requestId,
      eventsFromSeq: null,
      eventsToSeq: null,
      toolCalls: [],
      usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
    },
    error: error.toDetail(),
    startedAt,
    completedAt: new Date().toISOString(),
  }
}

/**
 * Project one DSH `tool/result` session event into both the terminal `turn.evidence.toolCalls` summary
 * and the live SSE `tool_result` event using DSH `message.isError` and optional `data.error` semantics.
 * @param params - owning session/turn metadata, cached tool-call arguments, and the DSH `tool/result` event.
 * @returns projected terminal summary and live SSE event carrying consistent `'completed' | 'failed'` status.
 */
export function projectToolResultEvent(params: {
  readonly sessionId: string
  readonly turnId: string
  readonly event: SessionEvent<'tool/result'>
  readonly meta?: { readonly name: string; readonly args: Readonly<Record<string, unknown>> } | undefined
}): { readonly summary: TurnToolCallSummary; readonly sseEvent: RuntimeEventDto } {
  const status = resolveToolResultStatus(params.event.data)
  const msg = params.event.data.message
  const toolName = params.meta?.name ?? 'unknown'
  const rawArgs = params.meta?.args ?? {}
  return {
    summary: {
      callId: msg.toolCallId,
      name: toolName,
      arguments: rawArgs,
      status,
      result: msg.content,
    },
    sseEvent: {
      sessionId: params.sessionId,
      turnId: params.turnId,
      sequence: params.event.seq,
      type: 'tool_result',
      time: new Date(params.event.time).toISOString(),
      data: {
        callId: msg.toolCallId,
        name: toolName,
        status,
      },
    },
  }
}

async function runBoundedSettled<T, R>(
  items: readonly T[],
  maxConcurrency: number,
  worker: (item: T, index: number) => Promise<R>,
): Promise<PromiseSettledResult<R>[]> {
  const results = new Array<PromiseSettledResult<R>>(items.length)
  let nextIndex = 0
  const runners = Array.from({ length: Math.min(maxConcurrency, items.length) }, async () => {
    while (nextIndex < items.length) {
      const idx = nextIndex
      nextIndex += 1
      const item = items[idx]
      if (item === undefined) continue
      try {
        const value = await worker(item, idx)
        results[idx] = { status: 'fulfilled', value }
      } catch (reason: unknown) {
        results[idx] = { status: 'rejected', reason }
      }
    }
  })
  await Promise.all(runners)
  return results
}
