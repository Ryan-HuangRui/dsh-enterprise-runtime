/** Entry-level idempotent patrol orchestration and structured patrol review helpers. */

import { randomUUID } from 'node:crypto'
import type { Context } from '@deepseek-ai/cordis'
import type { Session } from '@deepseek-ai/dsh-session'
import type { ToolDefinition } from '@deepseek-ai/dsh-tools'
import {
  assertPatrolReviewRequestValid,
  assertTenantAccess,
  buildPatrolReviewPromptSection,
  EnterpriseError,
  parsePatrolReviewSubmission,
  PATROL_REVIEW_TOOL_NAME,
  PATROL_REVIEW_TOOL_PARAMETERS,
  validatePatrolReviewSubmission,
  type EnterpriseApprovalRecord,
  type EnterpriseErrorDetail,
  type EnterprisePatrolRunRecord,
  type EnterpriseSessionRecord,
  type EnterpriseTurnRecord,
  type McpBindingSelection,
  type ModelSelection,
  type PatrolReviewRequest,
  type PatrolReviewSubmission,
  type PrincipalType,
  type RunPatrolOutcome,
  type TenantContext,
  type TurnResult,
} from '@dsh-enterprise/core'
import { recordPatrolReviewSubmitted } from '@dsh-enterprise/governance'
import type { ActiveTurnLease } from '@dsh-enterprise/ha-runner'
import { computeCanonicalJsonHash } from '@dsh-enterprise/store-mysql'
import { waitWithTimeout } from './session-locks.ts'

/** Deterministic probe payload submitted by an automated patrol trigger (`POST /v1/patrols/run`). */
export interface RunPatrolInput {
  readonly storeId: string
  readonly serviceName: string
  readonly appVersion: string
  readonly probe: {
    readonly healthy: boolean
    readonly errorCode?: string
    readonly observedCount?: number
    readonly prompt?: string
  }
  readonly modelSelection: ModelSelection
  readonly mcpBindings?: readonly McpBindingSelection[]
  readonly requestId: string
  /** Caller-supplied `Idempotency-Key` header enabling durable deduplication; omitted for legacy keyless clients. */
  readonly idempotencyKey?: string
  /** Optional logical task namespace isolating independent patrol jobs under the same key. */
  readonly logicalTaskKey?: string
  /** Optional structured patrol review contract enforcing exact-once per-item review submission. */
  readonly review?: PatrolReviewRequest
  /** Maximum wait window in milliseconds when coalescing onto an in-flight execution (default 30_000). */
  readonly waitTimeoutMs?: number
}

/**
 * Trusted server-owned patrol review context frozen into `ent_turn.input_payload.__patrolReviewContext`.
 * Never read from client-supplied `metadata` and never widened by approver roles/scopes on resume.
 */
export interface ServerPatrolReviewContext {
  readonly review: PatrolReviewRequest
  readonly defaultScopeRef: string
  readonly actor: {
    readonly subject: string
    readonly tenantId: string
    readonly workspaceId: string
    readonly principalType: PrincipalType
    readonly roles: readonly string[]
    readonly scopes: readonly string[]
  }
}

/** Coordinator hooks consumed by {@link EnterprisePatrolRunner}. */
export interface PatrolCoordinatorAdapter {
  readonly replicaId: string
  readonly leaseTtlMs: number
  assertAccepting(): void
  trackMutation<T>(fn: () => Promise<T>): Promise<T>
  createSession(
    tenant: TenantContext,
    input: {
      readonly sessionId?: string
      readonly profile: string
      readonly modelSelection: ModelSelection
      readonly mcpBindings?: readonly McpBindingSelection[]
      readonly correlationContext?: Readonly<Record<string, unknown>>
    },
  ): Promise<EnterpriseSessionRecord>
  reclaimIdlePatrolWriter(sessionId: string): Promise<boolean>
  recordBreakGlass(sessionId: string, payload: {
    readonly memoryId: string
    readonly serviceName: string
    readonly errorCode: string
    readonly reason: string
  }): void
  submitPatrolTurn(
    tenant: TenantContext,
    sessionId: string,
    input: {
      readonly turnId?: string
      readonly requestId: string
      readonly idempotencyKey: string
      readonly messageId: string
      readonly content: string
      readonly serverPatrolReview?: ServerPatrolReviewContext
      readonly patrolFencing?: {
        readonly patrolRunId: string
        readonly claimEpoch: number
      }
    },
  ): Promise<{
    readonly turn: EnterpriseTurnRecord
    readonly replayed: boolean
    readonly wait: () => Promise<
      | { readonly kind: 'settled'; readonly result: TurnResult }
      | { readonly kind: 'waiting_approval'; readonly approval: EnterpriseApprovalRecord }
    >
  }>
  recoverAcceptedPatrolTurn(turn: EnterpriseTurnRecord, lease?: ActiveTurnLease): Promise<void>
  releasePatrolSessionIfIdle(sessionId: string): Promise<void>
}

const DEFAULT_IN_FLIGHT_WAIT_MS = 30_000
const POLL_INTERVAL_MS = 100

class PatrolFencingLostError extends Error {
  constructor() {
    super('Patrol claim fencing epoch was superseded by another owner')
    this.name = 'PatrolFencingLostError'
  }
}

function isFencingLostError(error: unknown): boolean {
  return error instanceof EnterpriseError
    && error.code === 'IDEMPOTENCY_IN_FLIGHT'
    && error.details?.['fencingLost'] === true
}

/**
 * Owns entry-level durable request idempotency (`ent_patrol_run`), monotonic `claim_epoch` fencing,
 * probe-first short-circuits, optional structured patrol review enforcement, and crash/retry reconciliation.
 */
export class EnterprisePatrolRunner {
  private readonly inFlightRuns = new Map<string, Promise<RunPatrolOutcome>>()
  private readonly activeRenewTimers = new Set<ReturnType<typeof setInterval>>()

  constructor(
    private readonly ctx: Context,
    private readonly coordinator: PatrolCoordinatorAdapter,
  ) {
    ctx.effect(() => () => {
      for (const timer of this.activeRenewTimers) clearInterval(timer)
      this.activeRenewTimers.clear()
    }, 'enterprise-patrol-runner: clear renew timers')
  }

  /** Fetch and reconcile one durable patrol run record after enforcing tenant + workspace ownership. */
  async getPatrolRun(actor: TenantContext, patrolRunId: string): Promise<EnterprisePatrolRunRecord> {
    const record = await this.ctx.enterpriseStore.patrolRuns.getById(patrolRunId)
    if (record === undefined) {
      throw new EnterpriseError('PATROL_RUN_NOT_FOUND', 'Patrol run not found', false)
    }
    assertTenantAccess(actor, record)
    if ((record.status === 'IN_PROGRESS' || record.status === 'WAITING_APPROVAL') && record.turnId !== null) {
      return await this.reconcileRecordFromTurn(record)
    }
    return record
  }

  /** Execute or idempotently replay a patrol request from `POST /v1/patrols/run`. */
  async runPatrol(actor: TenantContext, input: RunPatrolInput): Promise<RunPatrolOutcome> {
    this.coordinator.assertAccepting()
    if (actor.principalType !== 'service' && !actor.roles.includes('ops:admin')) {
      throw new EnterpriseError('FORBIDDEN_PRINCIPAL', 'Patrol triggers require a service principal', false)
    }
    const canPatrol = actor.roles.includes('patrol:run') || actor.roles.includes('ops:admin')
    if (!canPatrol) {
      throw new EnterpriseError('FORBIDDEN_PRINCIPAL', 'Caller lacks patrol:run or ops:admin role', false)
    }
    if (input.review !== undefined) {
      assertPatrolReviewRequestValid(input.review, actor, `store:${input.storeId}`)
      if (input.probe.healthy) {
        throw new EnterpriseError(
          'INVALID_REQUEST',
          'Structured patrol review cannot be combined with probe.healthy=true; omit review for healthy probe short-circuit or set probe.healthy=false to review requested items',
          false,
        )
      }
    }

    const idempotencyKey = input.idempotencyKey?.trim()
    if (idempotencyKey === undefined || idempotencyKey.length === 0) {
      // Legacy keyless client compatibility: run directly without claiming ent_patrol_run.
      return await this.executePatrolCore(actor, input, null, () => false, () => {}, () => {}, () => {})
    }

    const logicalTaskKey = input.logicalTaskKey?.trim()
      || (input.review === undefined ? 'patrol:run' : 'patrol:review')
    const requestHash = computePatrolRequestHash(input)
    const claim = await this.ctx.enterpriseStore.patrolRuns.claim({
      tenantId: actor.tenantId,
      workspaceId: actor.workspaceId,
      actorSubject: actor.subject,
      actorPrincipalType: actor.principalType,
      logicalTaskKey,
      idempotencyKey,
      requestHash,
      requestId: input.requestId,
      ownerReplicaId: this.coordinator.replicaId,
      leaseTtlMs: this.coordinator.leaseTtlMs,
    })

    if (claim.kind === 'claimed') {
      return await this.runClaimed(actor, input, claim.record)
    }
    return await this.handleExistingClaim(actor, input, claim.record)
  }

  private async runClaimed(
    actor: TenantContext,
    input: RunPatrolInput,
    record: EnterprisePatrolRunRecord,
  ): Promise<RunPatrolOutcome> {
    const task = this.coordinator.trackMutation(async (): Promise<RunPatrolOutcome> => {
      const execState: {
        leaseLost: boolean
        localCreatedSessionId: string | null
        turnBoundToRun: string | null
        turnStarted: boolean
      } = {
        leaseLost: false,
        localCreatedSessionId: null,
        turnBoundToRun: null,
        turnStarted: false,
      }

      const leaseInterval = Math.max(250, Math.floor(this.coordinator.leaseTtlMs / 3))
      const renewTimer = setInterval(() => {
        const store = this.ctx.get('enterpriseStore')
        if (store === undefined) {
          clearInterval(renewTimer)
          this.activeRenewTimers.delete(renewTimer)
          return
        }
        void store.patrolRuns
          .renewLease(record.patrolRunId, this.coordinator.replicaId, record.claimEpoch, this.coordinator.leaseTtlMs)
          .then((renewed) => {
            if (!renewed) {
              execState.leaseLost = true
              clearInterval(renewTimer)
              this.activeRenewTimers.delete(renewTimer)
            }
          })
          .catch(() => {
            // Transient renewal error: next fencing check or heartbeat decides ownership safely.
          })
      }, leaseInterval)
      renewTimer.unref()
      this.activeRenewTimers.add(renewTimer)

      try {
        return await this.executePatrolCore(
          actor,
          input,
          record,
          () => execState.leaseLost,
          (sid) => { execState.localCreatedSessionId = sid },
          (tid) => { execState.turnBoundToRun = tid },
          () => { execState.turnStarted = true },
        )
      } catch (error) {
        if (execState.localCreatedSessionId !== null) {
          await this.coordinator.releasePatrolSessionIfIdle(execState.localCreatedSessionId).catch(() => undefined)
        }

        // Fencing lost: never overwrite the winning owner's record; reconcile from DB instead.
        if (error instanceof PatrolFencingLostError || isFencingLostError(error)) {
          const latest = await this.ctx.enterpriseStore.patrolRuns.getById(record.patrolRunId).catch(() => undefined)
          if (latest !== undefined) {
            return await this.handleExistingClaim(actor, input, latest, true)
          }
          throw buildInFlightError(record, true)
        }

        // If a turn was already bound, never blindly write FAILED over unknown or active turn work.
        if (execState.turnBoundToRun !== null) {
          const fallbackRun: EnterprisePatrolRunRecord = { ...record, turnId: execState.turnBoundToRun }
          let latestRun: EnterprisePatrolRunRecord | undefined
          try {
            latestRun = await this.ctx.enterpriseStore.patrolRuns.getById(record.patrolRunId)
          } catch (_readErr) {
            // Transient DB read failure: outcome is unknown; keep IN_PROGRESS pending reconciliation.
            throw buildInFlightError(fallbackRun, true)
          }

          const effectiveRun = latestRun ?? fallbackRun
          const turnIdToInspect = effectiveRun.turnId ?? execState.turnBoundToRun
          let turn: EnterpriseTurnRecord | undefined
          try {
            turn = await this.ctx.enterpriseStore.getTurn(turnIdToInspect)
          } catch (_turnReadErr) {
            // Transient DB read failure: turn state is unknown; keep IN_PROGRESS pending reconciliation.
            throw buildInFlightError(effectiveRun, true)
          }

          if (turn !== undefined) {
            if (turn.status === 'RUNNING' || turn.status === 'ACCEPTED') {
              throw buildInFlightError(effectiveRun, true)
            }
            try {
              const reconciled = await this.reconcileRecordFromTurn(effectiveRun, input.review, actor, `store:${input.storeId}`)
              if (reconciled.status === 'COMPLETED' || reconciled.status === 'FAILED' || reconciled.status === 'WAITING_APPROVAL') {
                return materializePersistedOutcome(reconciled, false)
              }
            } catch (_reconcileErr) {
              // Transient error during reconciliation: keep IN_PROGRESS rather than writing FAILED.
              throw buildInFlightError(effectiveRun, true)
            }
            throw buildInFlightError(effectiveRun, true)
          }

          // Confirmed no ent_turn row exists; still never mark FAILED if submitPatrolTurn had already returned started.
          if (execState.turnStarted) {
            throw buildInFlightError(effectiveRun, true)
          }
        }

        const domainError = error instanceof EnterpriseError
          ? error
          : new EnterpriseError('RUNTIME_INTERNAL_ERROR', 'Patrol execution failed unexpectedly', true)
        const latest = await this.ctx.enterpriseStore.patrolRuns.getById(record.patrolRunId).catch(() => undefined)
        const failedOutcome: RunPatrolOutcome = {
          patrolRunId: record.patrolRunId,
          idempotencyKey: record.idempotencyKey,
          replayed: false,
          status: 'FAILED',
          action: latest?.action ?? 'ESCALATED_TO_AGENT',
          llmTokensUsed: 0,
          breakGlassReason: null,
          memoryId: null,
          sessionId: latest?.sessionId ?? null,
          turn: null,
          approval: null,
          structuredReview: null,
          error: domainError.toDetail(),
        }
        const persisted = await this.ctx.enterpriseStore.patrolRuns
          .fail(record.patrolRunId, failedOutcome, domainError.toDetail(), record.claimEpoch)
          .catch(() => undefined)
        if (persisted !== undefined && persisted.claimEpoch !== record.claimEpoch) {
          return await this.handleExistingClaim(actor, input, persisted, true)
        }
        if (persisted !== undefined && persisted.status === 'COMPLETED') {
          return materializePersistedOutcome(persisted, true)
        }
        return failedOutcome
      } finally {
        clearInterval(renewTimer)
        this.activeRenewTimers.delete(renewTimer)
      }
    })

    this.inFlightRuns.set(record.patrolRunId, task)
    try {
      return await task
    } finally {
      if (this.inFlightRuns.get(record.patrolRunId) === task) {
        this.inFlightRuns.delete(record.patrolRunId)
      }
    }
  }

  private async handleExistingClaim(
    actor: TenantContext,
    input: RunPatrolInput,
    initial: EnterprisePatrolRunRecord,
    skipLocalInFlight: boolean = false,
  ): Promise<RunPatrolOutcome> {
    const waitBudgetMs = input.waitTimeoutMs ?? DEFAULT_IN_FLIGHT_WAIT_MS
    const defaultScopeRef = `store:${input.storeId}`
    const localInFlight = skipLocalInFlight ? undefined : this.inFlightRuns.get(initial.patrolRunId)
    if (localInFlight !== undefined) {
      const settled = await waitWithTimeout(localInFlight, waitBudgetMs)
      if (settled !== undefined) {
        return { ...settled, replayed: true }
      }
      const latest = await this.ctx.enterpriseStore.patrolRuns.getById(initial.patrolRunId) ?? initial
      throw buildInFlightError(latest)
    }

    let current = initial
    const deadline = Date.now() + Math.max(0, waitBudgetMs)

    for (;;) {
      if ((current.status === 'IN_PROGRESS' || current.status === 'WAITING_APPROVAL') && current.turnId !== null) {
        current = await this.reconcileRecordFromTurn(current, input.review, actor, defaultScopeRef)
      }

      if (current.status === 'COMPLETED' || current.status === 'FAILED' || current.status === 'WAITING_APPROVAL') {
        return materializePersistedOutcome(current, true)
      }

      // Pre-turn crash recovery: atomically increment claim_epoch and take over expired slot without creating duplicate sessions.
      if (isLeaseExpired(current.leaseExpiresAt)) {
        if (current.turnId === null) {
          const takenOver = await this.ctx.enterpriseStore.patrolRuns.tryTakeoverExpiredPreTurn(
            current.patrolRunId,
            this.coordinator.replicaId,
            this.coordinator.leaseTtlMs,
          )
          if (takenOver !== undefined) {
            return await this.runClaimed(actor, input, takenOver)
          }
        } else {
          const turn = await this.ctx.enterpriseStore.getTurn(current.turnId)
          if (turn === undefined) {
            // Crash between bindTurn and admitTurn: ent_turn never committed; safe atomic pre-turn takeover.
            const takenOver = await this.ctx.enterpriseStore.patrolRuns.tryTakeoverExpiredPreTurn(
              current.patrolRunId,
              this.coordinator.replicaId,
              this.coordinator.leaseTtlMs,
            )
            if (takenOver !== undefined) {
              return await this.runClaimed(actor, input, takenOver)
            }
          } else if (turn.status === 'ACCEPTED') {
            // Crash between admitTurn (ACCEPTED) and markTurnRunning: guaranteed zero model/tool execution.
            // Acquire exclusive Redis turn lease before starting recovery so an active replica is never interrupted.
            const leaseManager = this.ctx.get('enterpriseLease')
            if (leaseManager === undefined) {
              void this.coordinator.recoverAcceptedPatrolTurn(turn).catch(() => undefined)
            } else {
              const acquiredLease = await leaseManager.tryAcquire(turn.turnId).catch(() => undefined)
              if (acquiredLease !== undefined) {
                void this.coordinator.recoverAcceptedPatrolTurn(turn, acquiredLease).catch(() => undefined)
              }
            }
          } else {
            // Bound RUNNING turn with expired patrol lease and no active Redis turn lease -> refuse blind retry.
            const leaseManager = this.ctx.get('enterpriseLease')
            const stillLeased = leaseManager === undefined
              ? false
              : await leaseManager.isLeased(current.turnId).catch(() => false)
            if (!stillLeased) {
              throw buildInFlightError(current, true)
            }
          }
        }
      }

      if (Date.now() >= deadline) {
        throw buildInFlightError(current)
      }

      await delay(Math.min(POLL_INTERVAL_MS, Math.max(10, deadline - Date.now())))
      const refreshed = await this.ctx.enterpriseStore.patrolRuns.getById(current.patrolRunId)
      if (refreshed === undefined) {
        throw new EnterpriseError('PATROL_RUN_NOT_FOUND', 'Patrol run disappeared while awaiting completion', true)
      }
      current = refreshed
    }
  }

  private async executePatrolCore(
    actor: TenantContext,
    input: RunPatrolInput,
    claim: EnterprisePatrolRunRecord | null,
    isLeaseLost: () => boolean,
    onLocalSessionCreated: (sessionId: string) => void,
    onTurnBound: (turnId: string) => void,
    onTurnStarted: () => void,
  ): Promise<RunPatrolOutcome> {
    const defaultScopeRef = `store:${input.storeId}`
    const claimEpoch = claim?.claimEpoch
    const baseMeta = claim === null
      ? {}
      : {
        patrolRunId: claim.patrolRunId,
        idempotencyKey: claim.idempotencyKey,
        replayed: false,
      }

    // Fast path 1: healthy store (only when structured review is NOT requested) -> 0 LLM tokens, 0 sessions.
    if (input.review === undefined && input.probe.healthy && (claim === null || claim.sessionId === null)) {
      const outcome: RunPatrolOutcome = {
        ...baseMeta,
        status: 'COMPLETED',
        action: 'SKIPPED_HEALTHY',
        llmTokensUsed: 0,
        breakGlassReason: null,
        memoryId: null,
        sessionId: null,
        turn: null,
        approval: null,
        structuredReview: null,
        error: null,
      }
      if (claim !== null) {
        await this.ctx.enterpriseStore.patrolRuns.complete(claim.patrolRunId, outcome, claimEpoch)
      }
      return outcome
    }

    const errorCode = input.probe.errorCode ?? 'ANOMALY_DETECTED'
    const observedCount = input.probe.observedCount ?? 1
    const opsMemory = this.ctx.get('enterpriseOpsMemory')
    let breakGlassReason: string | null = null
    let breakGlassMemoryId: string | null = null
    let breakGlassDetail = ''

    // Fast path 2: OpsMemory known-noise suppression (skipped when explicit structured review is requested).
    if (input.review === undefined && opsMemory !== undefined && (claim === null || claim.sessionId === null)) {
      const evaluated = await opsMemory.evaluateNoiseSuppression({
        tenantId: actor.tenantId,
        workspaceId: actor.workspaceId,
        serviceName: input.serviceName,
        errorCode,
        currentAppVersion: input.appVersion,
        observedCount,
      })
      if (evaluated.kind === 'suppressed') {
        const outcome: RunPatrolOutcome = {
          ...baseMeta,
          status: 'COMPLETED',
          action: 'SUPPRESSED_KNOWN_NOISE',
          llmTokensUsed: 0,
          breakGlassReason: null,
          memoryId: evaluated.memory.memoryId,
          sessionId: null,
          turn: null,
          approval: null,
          structuredReview: null,
          error: null,
        }
        if (claim !== null) {
          await this.ctx.enterpriseStore.patrolRuns.complete(claim.patrolRunId, outcome, claimEpoch)
        }
        return outcome
      }
      if (evaluated.kind === 'break_glass') {
        breakGlassReason = evaluated.reason
        breakGlassMemoryId = evaluated.memory.memoryId
        breakGlassDetail = evaluated.detail
      }
    }

    // Step 1: Fenced session reservation BEFORE creating ent_session so ent_patrol_run and ent_session stay consistent.
    let sessionId: string
    if (claim !== null) {
      if (isLeaseLost()) throw new PatrolFencingLostError()
      if (claim.sessionId === null) {
        const candidateSessionId = `ses_${randomUUID()}`
        const bound = await this.ctx.enterpriseStore.patrolRuns.bindSession(
          claim.patrolRunId,
          candidateSessionId,
          claimEpoch,
        )
        if (!bound) throw new PatrolFencingLostError()
        const refreshed = await this.ctx.enterpriseStore.patrolRuns.getById(claim.patrolRunId)
        if (refreshed === undefined || refreshed.claimEpoch !== claimEpoch || refreshed.sessionId === null) {
          throw new PatrolFencingLostError()
        }
        sessionId = refreshed.sessionId
      } else {
        sessionId = claim.sessionId
      }
    } else {
      sessionId = `ses_${randomUUID()}`
    }

    // Step 2: Create session if absent, or safely reclaim idle stale writer on expired pre-turn takeover.
    const existingSession = await this.ctx.enterpriseStore.getSession(sessionId)
    if (existingSession === undefined) {
      if (claim !== null && claimEpoch !== undefined) {
        const stillOwned = await this.ctx.enterpriseStore.patrolRuns.renewLease(
          claim.patrolRunId,
          this.coordinator.replicaId,
          claimEpoch,
          this.coordinator.leaseTtlMs,
        )
        if (!stillOwned || isLeaseLost()) throw new PatrolFencingLostError()
      }
      const session = await this.coordinator.createSession(actor, {
        sessionId,
        profile: 'ops_patrol',
        modelSelection: input.modelSelection,
        ...(input.mcpBindings === undefined ? {} : { mcpBindings: input.mcpBindings }),
        correlationContext: {
          trigger: 'patrol',
          storeId: input.storeId,
          serviceName: input.serviceName,
          appVersion: input.appVersion,
          errorCode,
          observedCount,
          ...(claim === null ? {} : { patrolRunId: claim.patrolRunId }),
          ...(input.review === undefined ? {} : { reviewBatchId: input.review.batchId }),
          ...(breakGlassReason === null ? {} : { breakGlassReason }),
        },
      })
      sessionId = session.sessionId
      onLocalSessionCreated(sessionId)
      if (breakGlassReason !== null && breakGlassMemoryId !== null) {
        this.coordinator.recordBreakGlass(sessionId, {
          memoryId: breakGlassMemoryId,
          serviceName: input.serviceName,
          errorCode,
          reason: breakGlassDetail,
        })
      }
    } else if (
      (existingSession.status === 'ACTIVE' || existingSession.status === 'PROVISIONING')
      && existingSession.activeTurnId === null
    ) {
      // Pre-turn takeover of an idle session created by an expired replica (including PROVISIONING crash before activateSession):
      // verify fencing epoch, clear stale incarnation only when active_turn_id IS NULL, and finish activation if needed.
      if (claim !== null && claimEpoch !== undefined) {
        const stillOwned = await this.ctx.enterpriseStore.patrolRuns.renewLease(
          claim.patrolRunId,
          this.coordinator.replicaId,
          claimEpoch,
          this.coordinator.leaseTtlMs,
        )
        if (!stillOwned || isLeaseLost()) throw new PatrolFencingLostError()
      }
      await this.coordinator.reclaimIdlePatrolWriter(sessionId)
      if (existingSession.status === 'PROVISIONING') {
        await this.ctx.enterpriseStore.activateSession(sessionId)
      }
    }

    const basePrompt = input.probe.prompt?.trim() || [
      `Automated patrol escalation for store ${input.storeId} (service=${input.serviceName}, appVersion=${input.appVersion}).`,
      `Detected errorCode=${errorCode} with observedCount=${String(observedCount)}.`,
      ...(breakGlassReason === null ? [] : [`Break-glass reason: ${breakGlassReason} (${breakGlassDetail}).`]),
      'Fetch relevant batch/reconciliation data via bound MCP tools, run deterministic analysis in the sandbox if spilled, and summarize root cause.',
    ].join(' ')

    const prompt = input.review === undefined
      ? basePrompt
      : `${basePrompt}\n\n${buildPatrolReviewPromptSection(input.review, defaultScopeRef)}`

    const turnIdempotencyKey = claim === null ? `patrol-${randomUUID()}` : `patrol-run:${claim.patrolRunId}`
    const turnMessageId = claim === null ? `msg-patrol-${randomUUID()}` : `msg-patrol:${claim.patrolRunId}`
    const candidateTurnId = `trn_${randomUUID()}`

    // Step 3: Fenced pre-turn reservation in ent_patrol_run BEFORE admitting/starting any turn or model call.
    if (claim !== null) {
      if (isLeaseLost()) throw new PatrolFencingLostError()
      const turnBound = await this.ctx.enterpriseStore.patrolRuns.bindTurn(
        claim.patrolRunId,
        sessionId,
        candidateTurnId,
        claimEpoch,
      )
      if (!turnBound) throw new PatrolFencingLostError()
      onTurnBound(candidateTurnId)
    }

    const serverPatrolReview: ServerPatrolReviewContext | undefined = input.review === undefined
      ? undefined
      : {
        review: input.review,
        defaultScopeRef,
        actor: {
          subject: actor.subject,
          tenantId: actor.tenantId,
          workspaceId: actor.workspaceId,
          principalType: actor.principalType,
          roles: [...actor.roles],
          scopes: [...actor.scopes],
        },
      }

    const admitted = await this.coordinator.submitPatrolTurn(actor, sessionId, {
      turnId: candidateTurnId,
      requestId: input.requestId,
      idempotencyKey: turnIdempotencyKey,
      messageId: turnMessageId,
      content: prompt,
      ...(serverPatrolReview === undefined ? {} : { serverPatrolReview }),
      ...(claim === null || claimEpoch === undefined
        ? {}
        : { patrolFencing: { patrolRunId: claim.patrolRunId, claimEpoch } }),
    }).catch(async (error: unknown) => {
      await this.coordinator.releasePatrolSessionIfIdle(sessionId).catch(() => undefined)
      throw error
    })
    onTurnStarted()

    const waited = await admitted.wait()
    if (waited.kind === 'waiting_approval') {
      const waitingOutcome: RunPatrolOutcome = {
        ...baseMeta,
        status: 'WAITING_APPROVAL',
        action: 'ESCALATED_TO_AGENT',
        llmTokensUsed: 0,
        breakGlassReason,
        memoryId: breakGlassMemoryId,
        sessionId,
        turn: null,
        approval: waited.approval,
        structuredReview: null,
        error: null,
      }
      if (claim !== null) {
        await this.ctx.enterpriseStore.patrolRuns.markWaitingApproval(
          claim.patrolRunId,
          sessionId,
          admitted.turn.turnId,
          waited.approval.approvalId,
          waitingOutcome,
          claimEpoch,
        )
      }
      return waitingOutcome
    }

    const settledOutcome = buildSettledOutcome({
      baseMeta,
      sessionId,
      turnResult: waited.result,
      breakGlassReason,
      memoryId: breakGlassMemoryId,
      reviewRequest: input.review,
      actor,
      defaultScopeRef,
    })

    if (claim !== null) {
      if (settledOutcome.status === 'COMPLETED') {
        const persisted = await this.ctx.enterpriseStore.patrolRuns.complete(claim.patrolRunId, settledOutcome, claimEpoch)
        if (persisted.claimEpoch !== claimEpoch) return materializePersistedOutcome(persisted, true)
      } else {
        const errDetail = settledOutcome.error ?? new EnterpriseError(
          'RUNTIME_INTERNAL_ERROR',
          `Patrol turn ended with status ${waited.result.status}`,
          false,
        ).toDetail()
        const persisted = await this.ctx.enterpriseStore.patrolRuns.fail(claim.patrolRunId, settledOutcome, errDetail, claimEpoch)
        if (persisted.claimEpoch !== claimEpoch) return materializePersistedOutcome(persisted, true)
      }
    }

    return settledOutcome
  }

  private async reconcileRecordFromTurn(
    record: EnterprisePatrolRunRecord,
    reviewRequest?: PatrolReviewRequest,
    actor?: TenantContext,
    defaultScopeRef?: string,
  ): Promise<EnterprisePatrolRunRecord> {
    if (record.turnId === null) return record
    let turn = await this.ctx.enterpriseStore.getTurn(record.turnId)
    if (turn === undefined) return record

    const priorOutcome = record.outcome
    const breakGlassReason = priorOutcome?.breakGlassReason ?? null
    const memoryId = priorOutcome?.memoryId ?? null

    // Handle WAITING_APPROVAL: check for expiration first so expired tickets never report 202 forever.
    if (turn.status === 'WAITING_APPROVAL' && turn.pendingApprovalId !== null) {
      const approval = await this.ctx.enterpriseStore.getApproval(turn.pendingApprovalId)
      if (approval !== undefined) {
        const expired = approval.status === 'EXPIRED'
          || (approval.status === 'PENDING' && new Date(approval.expiresAt).getTime() <= Date.now())
        if (expired) {
          await this.ctx.enterpriseStore.expirePendingApproval(approval.approvalId)
          turn = await this.ctx.enterpriseStore.getTurn(record.turnId) ?? turn
        } else {
          const waitingOutcome: RunPatrolOutcome = {
            patrolRunId: record.patrolRunId,
            idempotencyKey: record.idempotencyKey,
            replayed: false,
            status: 'WAITING_APPROVAL',
            action: 'ESCALATED_TO_AGENT',
            llmTokensUsed: 0,
            breakGlassReason,
            memoryId,
            sessionId: turn.sessionId,
            turn: null,
            approval,
            structuredReview: null,
            error: null,
          }
          return await this.ctx.enterpriseStore.patrolRuns.markWaitingApproval(
            record.patrolRunId,
            turn.sessionId,
            turn.turnId,
            approval.approvalId,
            waitingOutcome,
          )
        }
      }
    }

    // Handle already-decided approval whose resumed turn is actively RUNNING (never return stale 202 WAITING_APPROVAL).
    if (record.status === 'WAITING_APPROVAL' && turn.status === 'RUNNING') {
      const updated = await this.ctx.enterpriseStore.patrolRuns.markInProgressFromWaitingApproval(
        record.patrolRunId,
        turn.ownerReplicaId,
        this.coordinator.leaseTtlMs,
      )
      return updated ?? record
    }

    if (turn.finalResult !== null && (turn.status === 'COMPLETED' || turn.status === 'FAILED' || turn.status === 'CANCELLED')) {
      const serverCtx = extractServerPatrolReviewContext(turn.inputPayload)
      const effectiveReview = reviewRequest ?? serverCtx?.review
      const effectiveActor = serverCtx === undefined ? actor : reconstructPatrolReviewActor(serverCtx)
      const effectiveDefaultScope = defaultScopeRef ?? serverCtx?.defaultScopeRef
      const settledOutcome = buildSettledOutcome({
        baseMeta: {
          patrolRunId: record.patrolRunId,
          idempotencyKey: record.idempotencyKey,
          replayed: false,
        },
        sessionId: turn.sessionId,
        turnResult: turn.finalResult,
        breakGlassReason,
        memoryId,
        reviewRequest: effectiveReview,
        actor: effectiveActor,
        defaultScopeRef: effectiveDefaultScope,
      })
      if (settledOutcome.status === 'COMPLETED') {
        return await this.ctx.enterpriseStore.patrolRuns.complete(record.patrolRunId, settledOutcome)
      }
      const errDetail = settledOutcome.error ?? new EnterpriseError(
        'RUNTIME_INTERNAL_ERROR',
        `Patrol turn ended with status ${turn.status}`,
        false,
      ).toDetail()
      return await this.ctx.enterpriseStore.patrolRuns.fail(record.patrolRunId, settledOutcome, errDetail)
    }

    return record
  }
}

/**
 * Extract the trusted server-owned patrol review context from `ent_turn.input_payload.__patrolReviewContext`.
 * Deliberately ignores untrusted client `metadata` from regular `/chat` or `/chat/stream` requests.
 */
export function extractServerPatrolReviewContext(
  inputPayload: Readonly<Record<string, unknown>>,
): ServerPatrolReviewContext | undefined {
  const raw = inputPayload['__patrolReviewContext']
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) return undefined
  const rec = raw as Record<string, unknown>
  const review = rec['review']
  const defaultScopeRef = rec['defaultScopeRef']
  const actor = rec['actor']
  if (
    typeof review !== 'object' || review === null || Array.isArray(review)
    || typeof defaultScopeRef !== 'string' || defaultScopeRef.trim().length === 0
    || typeof actor !== 'object' || actor === null || Array.isArray(actor)
  ) {
    return undefined
  }
  const r = review as Partial<PatrolReviewRequest>
  const a = actor as Record<string, unknown>
  if (
    typeof r.batchId !== 'string' || !Array.isArray(r.items)
    || typeof a['subject'] !== 'string'
    || typeof a['tenantId'] !== 'string'
    || typeof a['workspaceId'] !== 'string'
    || (a['principalType'] !== 'human' && a['principalType'] !== 'service')
    || !Array.isArray(a['roles'])
    || !Array.isArray(a['scopes'])
  ) {
    return undefined
  }
  return {
    review: r as PatrolReviewRequest,
    defaultScopeRef,
    actor: {
      subject: a['subject'],
      tenantId: a['tenantId'],
      workspaceId: a['workspaceId'],
      principalType: a['principalType'],
      roles: a['roles'].filter((v): v is string => typeof v === 'string'),
      scopes: a['scopes'].filter((v): v is string => typeof v === 'string'),
    },
  }
}

/** Reconstruct an immutable `TenantContext` strictly from the original frozen server-side patrol grant. */
export function reconstructPatrolReviewActor(context: ServerPatrolReviewContext): TenantContext {
  return Object.freeze({
    subject: context.actor.subject,
    tenantId: context.actor.tenantId,
    workspaceId: context.actor.workspaceId,
    principalType: context.actor.principalType,
    roles: Object.freeze([...context.actor.roles]),
    scopes: Object.freeze([...context.actor.scopes]),
  })
}

/** Mutable per-turn capture slot shared between {@link createPatrolReviewTool} and turn finalization. */
export interface PatrolReviewTurnState {
  submission: PatrolReviewSubmission | null
  structuredOutput: Readonly<Record<string, unknown>> | null
  error: EnterpriseError | null
}

/** Build the temporary per-turn `submit_patrol_review` tool enforcing single valid submission and deterministic validation. */
export function createPatrolReviewTool(params: {
  readonly reviewContext: ServerPatrolReviewContext
  readonly getTurnId: () => string | null
  readonly getSession: () => Session
  readonly state: PatrolReviewTurnState
}): ToolDefinition {
  const { reviewContext, getTurnId, getSession, state } = params
  const frozenActor = reconstructPatrolReviewActor(reviewContext)
  return {
    name: PATROL_REVIEW_TOOL_NAME,
    description:
      'Submit the authoritative structured patrol review covering every requested item exactly once with authorized scope, evidence, impact, and required recovery basis. May only be validly submitted once per turn.',
    parameters: PATROL_REVIEW_TOOL_PARAMETERS,
    output: {
      schema: {},
      render: (_args, value) => [{ type: 'text', text: JSON.stringify(value) }],
    },
    execute: (args) => {
      if (state.submission !== null) {
        return Promise.reject(new EnterpriseError(
          'PATROL_REVIEW_INVALID',
          'Structured patrol review has already been validly submitted for this turn; do not call submit_patrol_review again and provide a concise final summary.',
          false,
        ))
      }
      try {
        const validated = validatePatrolReviewSubmission(
          args,
          reviewContext.review,
          frozenActor,
          reviewContext.defaultScopeRef,
        )
        state.submission = validated
        state.structuredOutput = toStructuredRecord(validated)
        state.error = null
        recordPatrolReviewSubmitted(getSession(), {
          turnId: getTurnId(),
          batchId: validated.batchId,
          overallVerdict: validated.overallVerdict,
          itemCount: validated.items.length,
          review: validated,
        })
        return Promise.resolve(validated)
      } catch (error) {
        state.submission = null
        state.structuredOutput = null
        state.error = error instanceof EnterpriseError
          ? error
          : new EnterpriseError('PATROL_REVIEW_INVALID', 'Structured patrol review submission failed validation', false)
        return Promise.reject(state.error)
      }
    },
    presentCall: () => ({ card: 'generic', title: PATROL_REVIEW_TOOL_NAME, kind: 'other' }),
  }
}

/**
 * Re-verify structured patrol review submission at turn completion so missing or invalid output
 * always marks the turn `FAILED` with `structuredOutput: null`.
 */
export function verifyPatrolReviewCompletion(
  reviewContext: ServerPatrolReviewContext,
  state: PatrolReviewTurnState,
):
  | { readonly ok: true; readonly structuredOutput: Readonly<Record<string, unknown>> }
  | { readonly ok: false; readonly error: EnterpriseErrorDetail } {
  if (state.submission === null) {
    return {
      ok: false,
      error: (state.error ?? new EnterpriseError(
        'PATROL_REVIEW_INVALID',
        `Structured patrol review requires calling "${PATROL_REVIEW_TOOL_NAME}" with a valid payload before completion`,
        false,
      )).toDetail(),
    }
  }
  try {
    const verified = validatePatrolReviewSubmission(
      state.submission,
      reviewContext.review,
      reconstructPatrolReviewActor(reviewContext),
      reviewContext.defaultScopeRef,
    )
    return { ok: true, structuredOutput: toStructuredRecord(verified) }
  } catch (error) {
    const err = error instanceof EnterpriseError
      ? error
      : new EnterpriseError('PATROL_REVIEW_INVALID', 'Structured patrol review failed validation', false)
    return { ok: false, error: err.toDetail() }
  }
}

function toStructuredRecord(submission: PatrolReviewSubmission): Readonly<Record<string, unknown>> {
  return {
    batchId: submission.batchId,
    overallVerdict: submission.overallVerdict,
    summary: submission.summary,
    items: submission.items,
  }
}

/** Compute the canonical SHA-256 request digest covering all effective patrol inputs (excluding `X-Request-Id`). */
export function computePatrolRequestHash(input: RunPatrolInput): string {
  return computeCanonicalJsonHash({
    storeId: input.storeId,
    serviceName: input.serviceName,
    appVersion: input.appVersion,
    probe: {
      healthy: input.probe.healthy,
      errorCode: input.probe.errorCode ?? null,
      observedCount: input.probe.observedCount ?? null,
      prompt: input.probe.prompt ?? null,
    },
    modelSelection: {
      routeRef: input.modelSelection.routeRef,
      configVersion: input.modelSelection.configVersion,
      model: input.modelSelection.model,
      reasoningEffort: input.modelSelection.reasoningEffort ?? null,
    },
    mcpBindings: (input.mcpBindings ?? []).map(b => ({
      serverRef: b.serverRef,
      configVersion: b.configVersion,
    })),
    review: input.review ?? null,
  })
}

function buildSettledOutcome(params: {
  readonly baseMeta: { readonly patrolRunId?: string; readonly idempotencyKey?: string; readonly replayed?: boolean }
  readonly sessionId: string
  readonly turnResult: TurnResult
  readonly breakGlassReason: string | null
  readonly memoryId: string | null
  readonly reviewRequest: PatrolReviewRequest | undefined
  readonly actor: TenantContext | undefined
  readonly defaultScopeRef: string | undefined
}): RunPatrolOutcome {
  const { baseMeta, sessionId, turnResult, breakGlassReason, memoryId, reviewRequest, actor, defaultScopeRef } = params
  let structuredReview: PatrolReviewSubmission | null = null
  let finalStatus: 'COMPLETED' | 'FAILED' = turnResult.status === 'COMPLETED' ? 'COMPLETED' : 'FAILED'
  let errorDetail: EnterpriseErrorDetail | null = turnResult.error

  if (turnResult.status === 'CANCELLED' && errorDetail === null) {
    errorDetail = new EnterpriseError('RUNTIME_INTERNAL_ERROR', 'Patrol turn was cancelled', false).toDetail()
  }

  if (reviewRequest !== undefined) {
    if (finalStatus === 'COMPLETED') {
      const rawStructured = turnResult.output.structuredOutput
      if (rawStructured === null) {
        finalStatus = 'FAILED'
        errorDetail = new EnterpriseError(
          'PATROL_REVIEW_INVALID',
          'Structured patrol review mode requires a validated submit_patrol_review output',
          false,
        ).toDetail()
      } else if (actor !== undefined) {
        try {
          structuredReview = validatePatrolReviewSubmission(rawStructured, reviewRequest, actor, defaultScopeRef)
        } catch (error) {
          finalStatus = 'FAILED'
          errorDetail = error instanceof EnterpriseError
            ? error.toDetail()
            : new EnterpriseError('PATROL_REVIEW_INVALID', 'Structured patrol review failed validation', false).toDetail()
        }
      } else {
        const parsed = parsePatrolReviewSubmission(rawStructured)
        if (parsed === null) {
          finalStatus = 'FAILED'
          errorDetail = new EnterpriseError(
            'PATROL_REVIEW_INVALID',
            'Persisted structured patrol review payload failed schema validation',
            false,
          ).toDetail()
        } else {
          structuredReview = parsed
        }
      }
    }
  } else if (finalStatus === 'COMPLETED' && turnResult.output.structuredOutput !== null) {
    structuredReview = null
  }

  return {
    ...baseMeta,
    status: finalStatus,
    action: 'ESCALATED_TO_AGENT',
    llmTokensUsed: turnResult.evidence.usage.totalTokens,
    breakGlassReason,
    memoryId,
    sessionId,
    turn: turnResult,
    approval: null,
    structuredReview,
    error: finalStatus === 'COMPLETED' ? null : errorDetail,
  }
}

function materializePersistedOutcome(record: EnterprisePatrolRunRecord, replayed: boolean): RunPatrolOutcome {
  if (record.outcome !== null) {
    return {
      ...record.outcome,
      patrolRunId: record.patrolRunId,
      idempotencyKey: record.idempotencyKey,
      status: record.status,
      replayed,
      ...(record.status === 'FAILED' && record.errorDetail !== null ? { error: record.errorDetail } : {}),
    }
  }
  return {
    patrolRunId: record.patrolRunId,
    idempotencyKey: record.idempotencyKey,
    replayed,
    status: record.status,
    action: record.action ?? 'ESCALATED_TO_AGENT',
    llmTokensUsed: 0,
    breakGlassReason: null,
    memoryId: null,
    sessionId: record.sessionId,
    turn: null,
    approval: null,
    structuredReview: null,
    error: record.errorDetail,
  }
}

function buildInFlightError(record: EnterprisePatrolRunRecord, interrupted = false): EnterpriseError {
  return new EnterpriseError(
    'IDEMPOTENCY_IN_FLIGHT',
    interrupted
      ? 'Patrol execution was interrupted with an unsettled turn; inspect patrolRunId/turnId rather than blindly retrying'
      : 'Patrol execution with this Idempotency-Key is currently in progress',
    !interrupted,
    {
      patrolRunId: record.patrolRunId,
      idempotencyKey: record.idempotencyKey,
      status: record.status,
      sessionId: record.sessionId,
      turnId: record.turnId,
    },
  )
}

function isLeaseExpired(leaseExpiresAt: string | null): boolean {
  if (leaseExpiresAt === null) return false
  return new Date(leaseExpiresAt).getTime() <= Date.now()
}

async function delay(ms: number): Promise<void> {
  await new Promise<void>((resolve) => { setTimeout(resolve, ms) })
}
