/** Enterprise Session & Turn execution coordinator over DSH 0.3.0-rc.5 AgentLoop and MySQL persistence. */

import { randomUUID } from 'node:crypto'
import { Context, Service } from '@deepseek-ai/cordis'
import type { AgentHandle } from '@deepseek-ai/dsh-agent'
import { createUserMessage } from '@deepseek-ai/dsh-llm'
import { SessionId, type SessionEvent } from '@deepseek-ai/dsh-session'
import type { ToolDefinition } from '@deepseek-ai/dsh-tools'
import type { FrozenMcpFederationBinding } from '@dsh-enterprise/catalog-nacos'
import {
  assertTenantAccess,
  EnterpriseError,
  type EnterpriseSessionRecord,
  type EnterpriseTurnRecord,
  type FrozenSessionSnapshot,
  type McpBindingSelection,
  type ModelSelection,
  type RuntimeEventDto,
  type TenantContext,
  type TurnResult,
  type TurnToolCallSummary,
  type TurnUsageSummary,
} from '@dsh-enterprise/core'

/** Request payload for creating one tenant-owned enterprise session. */
export interface CreateSessionInput {
  readonly profile: string
  readonly modelSelection: ModelSelection
  readonly mcpBindings?: readonly McpBindingSelection[]
  readonly correlationContext?: Readonly<Record<string, unknown>>
}

/** Request payload for submitting one idempotent turn. */
export interface SubmitTurnInput {
  readonly requestId: string
  readonly idempotencyKey: string
  readonly messageId: string
  readonly content: string
  readonly metadata?: Readonly<Record<string, unknown>>
}

/** Live stream observer registered by an SSE connection. */
export type TurnEventListener = (event: RuntimeEventDto) => void

interface LiveSessionState {
  readonly record: EnterpriseSessionRecord
  readonly handle: AgentHandle
  readonly mcpBinding: FrozenMcpFederationBinding
  structuredOutput: Readonly<Record<string, unknown>> | null
  currentTurnId: string | null
}

interface ActiveTurnTracker {
  readonly turnId: string
  readonly sessionId: string
  readonly requestId: string
  readonly startedAt: string
  readonly completion: Promise<TurnResult>
  readonly resolve: (result: TurnResult) => void
  readonly toolCalls: TurnToolCallSummary[]
  readonly toolCallMeta: Map<string, { readonly name: string; readonly args: Readonly<Record<string, unknown>> }>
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

/** Owns live Agent handles, turn admission, SSE fan-out, and graceful shutdown draining. */
export class EnterpriseExecutionCoordinator extends Service {
  static inject = [
    'agents',
    'sessionPersistence',
    'enterpriseProfiles',
    'enterpriseCatalog',
    'enterpriseModelResolver',
    'enterpriseMcp',
    'enterpriseStore',
  ]

  private readonly sessions = new Map<string, LiveSessionState>()
  private readonly activeTurns = new Map<string, ActiveTurnTracker>()
  private readonly listeners = new Map<string, Set<TurnEventListener>>()
  private readonly inflightMutations = new Set<Promise<unknown>>()
  private readonly idleWaiters = new Set<() => void>()
  private readonly state = { draining: false }

  constructor(
    ctx: Context,
    private readonly config: { readonly maxActiveTurns: number },
  ) {
    super(ctx, 'enterpriseCoordinator')
    this.installEventBridges()
    ctx.effect(() => async () => { await this.disposeAllSessions() }, 'enterprise-coordinator: dispose live sessions')
  }

  /** Whether shutdown draining has started and new writes are rejected. */
  get draining(): boolean {
    return this.state.draining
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

      const modelBinding = this.ctx.enterpriseModelResolver.resolve(input.modelSelection)
      const mcpBinding = await this.ctx.enterpriseMcp.freeze(mcpSelections)

      const frozenSnapshot: FrozenSessionSnapshot = Object.freeze({
        profileId: profile.id,
        profileVersion: profile.version,
        model: modelBinding.snapshot,
        mcpServers: mcpBinding.snapshots,
      })

      const sessionId = `ses_${randomUUID()}`
      let reserved = false
      let agentHandle: AgentHandle | undefined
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

        const liveStateBox: { state?: LiveSessionState } = {}
        agentHandle = await this.ctx.agents.create({
          sessionId: SessionId(sessionId),
          setup: (agentCtx, agent) => {
            const disposers: Array<() => void> = []
            disposers.push(agentCtx.tools.restrict({ allow: [] }))
            disposers.push(modelBinding.install(agentCtx, agent))
            disposers.push(agentCtx.systemPrompt.suppressRuntimeContext())
            disposers.push(agentCtx.systemPrompt.section({
              name: 'enterprise:profile',
              order: 0,
              complete: true,
              text: profile.systemPrompt,
            }))

            const disposeMcp = mcpBinding.install(agentCtx)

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
                  if (liveStateBox.state !== undefined) {
                    liveStateBox.state.structuredOutput = validated
                  }
                  return Promise.resolve(validated)
                },
                presentCall: () => ({ card: 'generic', title: spec.toolName, kind: 'other' }),
              }
              disposers.push(agentCtx.tools.register(structuredTool))
            }

            // Enforce declarative per-turn step limit without modifying DSH agent-loop.
            disposers.push(agentCtx.on('agent/pre-step', async (payload, next) => {
              if (payload.step > profile.limits.maxStepsPerTurn) {
                return { kind: 'reject' }
              }
              return await next()
            }))

            agentCtx.effect(() => async () => {
              for (const dispose of disposers.reverse()) dispose()
              await disposeMcp()
            }, `enterprise-session:${sessionId}`)
          },
        })

        const activeRecord = await this.ctx.enterpriseStore.activateSession(sessionId)
        const state: LiveSessionState = {
          record: activeRecord,
          handle: agentHandle,
          mcpBinding,
          structuredOutput: null,
          currentTurnId: null,
        }
        liveStateBox.state = state
        this.sessions.set(sessionId, state)
        return record.status === 'ACTIVE' ? record : activeRecord
      } catch (error) {
        if (agentHandle !== undefined) {
          await agentHandle.dispose().catch(() => undefined)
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
  async listSessions(tenant: TenantContext, limit = 50): Promise<readonly EnterpriseSessionRecord[]> {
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

  /**
   * Admit an idempotent turn and start asynchronous execution on the live Agent.
   * Returns immediately with the admitted turn plus an optional promise for terminal completion.
   */
  async submitTurn(
    tenant: TenantContext,
    sessionId: string,
    input: SubmitTurnInput,
  ): Promise<{ turn: EnterpriseTurnRecord; replayed: boolean; wait: () => Promise<TurnResult> }> {
    this.assertAccepting()
    const session = await this.getSession(tenant, sessionId)
    if (this.activeTurns.size >= this.config.maxActiveTurns) {
      throw new EnterpriseError('RUNTIME_CAPACITY_EXCEEDED', 'Maximum active turns reached', true)
    }

    const admitted = await this.ctx.enterpriseStore.admitTurn({
      sessionId: session.sessionId,
      tenantId: tenant.tenantId,
      idempotencyKey: input.idempotencyKey,
      requestId: input.requestId,
      inputMessageId: input.messageId,
      inputPayload: {
        content: input.content,
        ...(input.metadata === undefined ? {} : { metadata: input.metadata }),
      },
    })

    if (admitted.replayed) {
      const existingTracker = this.activeTurns.get(admitted.turn.turnId)
      return {
        turn: admitted.turn,
        replayed: true,
        wait: async () => {
          if (admitted.turn.finalResult !== null) return admitted.turn.finalResult
          if (existingTracker !== undefined) return await existingTracker.completion
          const refreshed = await this.ctx.enterpriseStore.getTurn(admitted.turn.turnId)
          if (refreshed?.finalResult !== null && refreshed?.finalResult !== undefined) return refreshed.finalResult
          throw new EnterpriseError('RUNTIME_INTERNAL_ERROR', 'Turn is no longer active in this instance', true)
        },
      }
    }

    const live = this.sessions.get(sessionId)
    if (live === undefined) {
      const failedResult = buildFailedResult(
        sessionId,
        admitted.turn.turnId,
        input.requestId,
        new EnterpriseError('SESSION_BUSY', 'Session is not mounted on this runtime instance', true),
      )
      await this.ctx.enterpriseStore.completeTurn(sessionId, admitted.turn.turnId, failedResult, session.nextSequence)
      throw new EnterpriseError('SESSION_BUSY', 'Session is not mounted on this runtime instance', true)
    }

    const deferred = Promise.withResolvers<TurnResult>()
    const startedAt = new Date().toISOString()
    const tracker: ActiveTurnTracker = {
      turnId: admitted.turn.turnId,
      sessionId,
      requestId: input.requestId,
      startedAt,
      completion: deferred.promise,
      resolve: deferred.resolve,
      toolCalls: [],
      toolCallMeta: new Map(),
      finalMessage: '',
      usage: { inputTokens: 0, outputTokens: 0, totalTokens: 0 },
      eventStartSeq: null,
      eventEndSeq: null,
      cancelled: false,
      error: null,
    }
    this.activeTurns.set(admitted.turn.turnId, tracker)
    live.currentTurnId = admitted.turn.turnId
    live.structuredOutput = null

    const startSeq = Number(live.handle.agent.session.seq)
    tracker.eventStartSeq = startSeq
    await this.ctx.enterpriseStore.markTurnRunning(admitted.turn.turnId, startSeq)

    this.emitToListeners(sessionId, {
      sessionId,
      turnId: admitted.turn.turnId,
      sequence: startSeq,
      type: 'accepted',
      time: startedAt,
      data: { turnId: admitted.turn.turnId, status: 'RUNNING' },
    })

    void this.driveTurn(live, tracker, input)
    return {
      turn: { ...admitted.turn, status: 'RUNNING', startedAt },
      replayed: false,
      wait: () => tracker.completion,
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
      if (bucket.size === 0) this.listeners.delete(sessionId)
    }
  }

  private async driveTurn(
    live: LiveSessionState,
    tracker: ActiveTurnTracker,
    input: SubmitTurnInput,
  ): Promise<void> {
    const agent = live.handle.agent
    const profile = this.ctx.enterpriseProfiles.require(live.record.profileId)
    try {
      agent.followup(createUserMessage({
        content: [{ type: 'text', text: input.content }],
        source: { kind: 'user' },
      }))
      await agent.whenIdle()
      await this.ctx.sessionPersistence.flush()

      const completedAt = new Date().toISOString()
      const endSeq = Math.max(tracker.eventStartSeq ?? 0, Number(agent.session.seq) - 1)
      tracker.eventEndSeq = endSeq

      let status: TurnResult['status'] = 'COMPLETED'
      let errorDetail = tracker.error?.toDetail() ?? null

      if (tracker.cancelled) {
        status = 'CANCELLED'
        errorDetail = null
      } else if (tracker.error !== null) {
        status = 'FAILED'
      } else if (profile.output.mode === 'structured_tool' && live.structuredOutput === null) {
        status = 'FAILED'
        errorDetail = new EnterpriseError(
          'PROFILE_INPUT_INVALID',
          `Profile "${profile.id}" requires calling "${profile.output.toolName}" before turn completion`,
          false,
        ).toDetail()
      }

      const result: TurnResult = {
        sessionId: tracker.sessionId,
        turnId: tracker.turnId,
        status,
        output: {
          finalMessage: tracker.finalMessage,
          structuredOutput: live.structuredOutput,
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
      tracker.resolve(result)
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
      tracker.resolve(failed)
    } finally {
      live.currentTurnId = null
      this.activeTurns.delete(tracker.turnId)
      this.notifyIdleWaiters()
    }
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
      const isErr = event.data.error !== undefined
      const msg = event.data.message
      const meta = tracker.toolCallMeta.get(msg.toolCallId)
      const toolName = meta?.name ?? 'unknown'
      const rawArgs = meta?.args ?? {}
      tracker.toolCalls.push({
        callId: msg.toolCallId,
        name: toolName,
        arguments: rawArgs,
        status: isErr ? 'failed' : 'completed',
        result: msg.content,
      })
      this.emitToListeners(live.record.sessionId, {
        sessionId: live.record.sessionId,
        turnId: tracker.turnId,
        sequence: event.seq,
        type: 'tool_result',
        time,
        data: {
          callId: msg.toolCallId,
          name: toolName,
          status: isErr ? 'failed' : 'completed',
        },
      })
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
      } else if (reason.kind === 'aborted') {
        tracker.cancelled = true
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
    const handles = [...this.sessions.values()]
    this.sessions.clear()
    await Promise.allSettled(handles.map(async (item) => {
      await item.handle.dispose()
      await item.mcpBinding.close()
    }))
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
  const record = data as { content?: unknown; stream?: unknown }
  if (Array.isArray(record.content)) {
    const joined = record.content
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
