/** Authenticated HTTP and SSE gateway mounted on DSH WebServer. */

import type { IncomingMessage, ServerResponse } from 'node:http'
import { Readable } from 'node:stream'
import type { ReadableStream as NodeReadableStream } from 'node:stream/web'
import type { Context } from '@deepseek-ai/cordis'
import { z } from 'zod'
import {
  EnterpriseError,
  mapErrorToHttp,
  type ApprovalStatus,
  type CapabilitiesDto,
  type OpsMemoryStatus,
  type PublicHaSummary,
  type PublicTelemetrySummary,
  type RuntimeEventDto,
} from '@dsh-enterprise/core'

/** Configuration for {@link EnterpriseHttpGateway}. */
export interface EnterpriseHttpConfig {
  readonly runtimeVersion: string
  readonly replicaId: string
  readonly heartbeatIntervalMs: number
  readonly eventPageSize: number
  readonly maxRequestBodyBytes: number
  readonly maxInlineTokens: number
  readonly spillStoreEnabled: boolean
  readonly ha: PublicHaSummary
  readonly telemetry: PublicTelemetrySummary
}

const nonEmpty = z.string().trim().min(1).max(128)
const createSessionBodySchema = z.object({
  profile: nonEmpty,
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
  skillBindings: z.array(nonEmpty).optional(),
  correlationContext: z.record(z.string(), z.unknown()).optional(),
}).strict()

const chatBodySchema = z.object({
  messageId: nonEmpty,
  content: z.string().min(1),
  metadata: z.record(z.string(), z.unknown()).optional(),
  waitTimeoutMs: z.number().int().min(0).max(60_000).default(30_000),
}).strict()

const approvalDecisionBodySchema = z.object({
  decision: z.enum(['approve', 'reject']),
  reason: z.string().trim().max(500).optional(),
  waitTimeoutMs: z.number().int().min(0).max(60_000).default(30_000),
}).strict()

const attachSessionBodySchema = z.object({
  reason: z.string().trim().max(500).default('Human SRE takeover'),
}).strict()

const runPatrolBodySchema = z.object({
  storeId: nonEmpty,
  serviceName: nonEmpty,
  appVersion: nonEmpty,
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
}).strict()

const writeOpsMemoryBodySchema = z.object({
  memoryType: z.enum(['KNOWN_NOISE', 'RUNBOOK_HINT', 'INCIDENT_PATTERN']),
  serviceName: nonEmpty,
  errorCode: nonEmpty,
  appVersion: nonEmpty,
  summary: z.string().trim().min(1).max(1024),
  evidenceSessionId: nonEmpty,
  evidenceEventSeq: z.number().int().min(0),
  confidence: z.number().min(0).max(1).optional(),
  ttlSeconds: z.number().int().min(1).max(604_800).optional(),
  burstThreshold: z.number().int().min(1).max(100_000).optional(),
  burstWindowSeconds: z.number().int().min(60).max(86_400).optional(),
}).strict()

const APPROVAL_STATUSES = new Set<ApprovalStatus>(['PENDING', 'APPROVED', 'EXECUTED', 'REJECTED', 'EXPIRED'])
const OPS_MEMORY_STATUSES = new Set<OpsMemoryStatus>(['ACTIVE', 'EXPIRED', 'BROKEN_GLASS', 'REVOKED'])

/** Pure Fetch-compatible HTTP & SSE gateway for the Enterprise Runtime API. */
export class EnterpriseHttpGateway {
  constructor(
    private readonly ctx: Context,
    private readonly config: EnterpriseHttpConfig,
  ) {}

  /** Register this gateway as the fallback handler on `ctx.webServer`. */
  mount(): () => void {
    return this.ctx.webServer.registerFallback({
      auth: 'anonymous',
      handler: async (req, res) => {
        await this.handleNodeHttp(req, res)
      },
    })
  }

  /** Dispatch one Fetch Request through JWT auth, tenant checks, and JSON/SSE response mapping. */
  async fetch(request: Request): Promise<Response> {
    const url = new URL(request.url)
    const requestId = request.headers.get('x-request-id')
    try {
      if (request.method === 'GET' && url.pathname === '/health/live') {
        return jsonResponse({ status: 'UP' }, 200)
      }
      if (request.method === 'GET' && url.pathname === '/health/ready') {
        return await this.handleReady()
      }

      const tenant = await this.ctx.enterpriseAuth.verify(request)
      const reqId = requireHeader(request, 'x-request-id')

      if (request.method === 'GET' && url.pathname === '/v1/capabilities') {
        return jsonResponse(this.buildCapabilities(), 200)
      }
      if (request.method === 'POST' && url.pathname === '/v1/sessions') {
        const body = await parseJsonBody(request, createSessionBodySchema, this.config.maxRequestBodyBytes)
        const session = await this.ctx.enterpriseCoordinator.createSession(tenant, {
          profile: body.profile,
          modelSelection: {
            routeRef: body.modelSelection.routeRef,
            configVersion: body.modelSelection.configVersion,
            model: body.modelSelection.model,
            ...(body.modelSelection.reasoningEffort === undefined
              ? {}
              : { reasoningEffort: body.modelSelection.reasoningEffort }),
          },
          ...(body.mcpBindings === undefined ? {} : { mcpBindings: body.mcpBindings }),
          ...(body.skillBindings === undefined ? {} : { skillBindings: body.skillBindings }),
          ...(body.correlationContext === undefined ? {} : { correlationContext: body.correlationContext }),
        })
        return jsonResponse(session, 201)
      }
      if (request.method === 'GET' && url.pathname === '/v1/sessions') {
        const limit = parseOptionalInt(url.searchParams.get('limit'), 50, 1, 200)
        const sessions = await this.ctx.enterpriseCoordinator.listSessions(tenant, limit)
        return jsonResponse({ sessions }, 200)
      }

      const sessionMatch = /^\/v1\/sessions\/([^/]+)$/u.exec(url.pathname)
      if (request.method === 'GET' && sessionMatch?.[1] !== undefined) {
        const session = await this.ctx.enterpriseCoordinator.getSession(tenant, decodeURIComponent(sessionMatch[1]))
        return jsonResponse(session, 200)
      }

      const streamMatch = /^\/v1\/sessions\/([^/]+)\/chat\/stream$/u.exec(url.pathname)
      if (request.method === 'POST' && streamMatch?.[1] !== undefined) {
        const sessionId = decodeURIComponent(streamMatch[1])
        return await this.handleStreamChat(request, tenant, sessionId, reqId)
      }

      const attachMatch = /^\/v1\/sessions\/([^/]+)\/attach$/u.exec(url.pathname)
      if (request.method === 'POST' && attachMatch?.[1] !== undefined) {
        const body = await parseJsonBody(request, attachSessionBodySchema, this.config.maxRequestBodyBytes)
        const updated = await this.ctx.enterpriseCoordinator.attachSession(
          tenant,
          decodeURIComponent(attachMatch[1]),
          body.reason,
        )
        return jsonResponse(updated, 200)
      }

      const chatMatch = /^\/v1\/sessions\/([^/]+)\/chat$/u.exec(url.pathname)
      if (request.method === 'POST' && chatMatch?.[1] !== undefined) {
        const sessionId = decodeURIComponent(chatMatch[1])
        return await this.handleChat(request, tenant, sessionId, reqId)
      }

      const eventsMatch = /^\/v1\/sessions\/([^/]+)\/events$/u.exec(url.pathname)
      if (request.method === 'GET' && eventsMatch?.[1] !== undefined) {
        const sessionId = decodeURIComponent(eventsMatch[1])
        const afterSequence = parseOptionalInt(url.searchParams.get('afterSequence'), -1, -1, Number.MAX_SAFE_INTEGER)
        const limit = parseOptionalInt(url.searchParams.get('limit'), this.config.eventPageSize, 1, 1_000)
        const events = await this.ctx.enterpriseCoordinator.listEvents(tenant, sessionId, afterSequence, limit)
        return jsonResponse({ sessionId, events }, 200)
      }

      const cancelMatch = /^\/v1\/turns\/([^/]+)\/cancel$/u.exec(url.pathname)
      if (request.method === 'POST' && cancelMatch?.[1] !== undefined) {
        const res = await this.ctx.enterpriseCoordinator.cancelTurn(tenant, decodeURIComponent(cancelMatch[1]))
        return jsonResponse(res, 202)
      }

      const turnMatch = /^\/v1\/turns\/([^/]+)$/u.exec(url.pathname)
      if (request.method === 'GET' && turnMatch?.[1] !== undefined) {
        const turn = await this.ctx.enterpriseCoordinator.getTurn(tenant, decodeURIComponent(turnMatch[1]))
        return jsonResponse(turn, 200)
      }

      if (request.method === 'GET' && url.pathname === '/v1/approvals') {
        const limit = parseOptionalInt(url.searchParams.get('limit'), 50, 1, 200)
        const rawStatus = url.searchParams.get('status')
        let status: ApprovalStatus | undefined
        if (rawStatus !== null && rawStatus.trim().length > 0) {
          if (!APPROVAL_STATUSES.has(rawStatus as ApprovalStatus)) {
            throw new EnterpriseError('INVALID_REQUEST', 'Invalid approval status filter', false)
          }
          status = rawStatus as ApprovalStatus
        }
        const approvals = await this.ctx.enterpriseCoordinator.listApprovals(tenant, status, limit)
        return jsonResponse({ approvals }, 200)
      }

      const approvalDecisionMatch = /^\/v1\/approvals\/([^/]+)\/decision$/u.exec(url.pathname)
      if (request.method === 'POST' && approvalDecisionMatch?.[1] !== undefined) {
        const body = await parseJsonBody(request, approvalDecisionBodySchema, this.config.maxRequestBodyBytes)
        const outcome = await this.ctx.enterpriseCoordinator.decideApproval(
          tenant,
          decodeURIComponent(approvalDecisionMatch[1]),
          {
            decision: body.decision,
            waitTimeoutMs: body.waitTimeoutMs,
            ...(body.reason === undefined ? {} : { reason: body.reason }),
          },
        )
        return jsonResponse(outcome, outcome.status === 'RUNNING' || outcome.status === 'WAITING_APPROVAL' ? 202 : 200)
      }

      const approvalMatch = /^\/v1\/approvals\/([^/]+)$/u.exec(url.pathname)
      if (request.method === 'GET' && approvalMatch?.[1] !== undefined) {
        const approval = await this.ctx.enterpriseCoordinator.getApproval(tenant, decodeURIComponent(approvalMatch[1]))
        return jsonResponse(approval, 200)
      }

      if (request.method === 'POST' && url.pathname === '/v1/patrols/run') {
        const body = await parseJsonBody(request, runPatrolBodySchema, this.config.maxRequestBodyBytes)
        const outcome = await this.ctx.enterpriseCoordinator.runPatrol(tenant, {
          storeId: body.storeId,
          serviceName: body.serviceName,
          appVersion: body.appVersion,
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
          requestId: reqId,
        })
        return jsonResponse(outcome, 200)
      }

      if (request.method === 'GET' && url.pathname === '/v1/ops-memory') {
        const limit = parseOptionalInt(url.searchParams.get('limit'), 50, 1, 200)
        const rawStatus = url.searchParams.get('status')
        let status: OpsMemoryStatus | undefined
        if (rawStatus !== null && rawStatus.trim().length > 0) {
          if (!OPS_MEMORY_STATUSES.has(rawStatus as OpsMemoryStatus)) {
            throw new EnterpriseError('INVALID_REQUEST', 'Invalid ops-memory status filter', false)
          }
          status = rawStatus as OpsMemoryStatus
        }
        const memories = await this.ctx.enterpriseOpsMemory.listMemory(tenant, status, limit)
        return jsonResponse({ memories }, 200)
      }

      if (request.method === 'POST' && url.pathname === '/v1/ops-memory') {
        const body = await parseJsonBody(request, writeOpsMemoryBodySchema, this.config.maxRequestBodyBytes)
        const written = await this.ctx.enterpriseOpsMemory.writeMemory(tenant, {
          memoryType: body.memoryType,
          serviceName: body.serviceName,
          errorCode: body.errorCode,
          appVersion: body.appVersion,
          summary: body.summary,
          evidenceSessionId: body.evidenceSessionId,
          evidenceEventSeq: body.evidenceEventSeq,
          ...(body.confidence === undefined ? {} : { confidence: body.confidence }),
          ...(body.ttlSeconds === undefined ? {} : { ttlSeconds: body.ttlSeconds }),
          ...(body.burstThreshold === undefined ? {} : { burstThreshold: body.burstThreshold }),
          ...(body.burstWindowSeconds === undefined ? {} : { burstWindowSeconds: body.burstWindowSeconds }),
        })
        return jsonResponse(written, 201)
      }

      throw new EnterpriseError('INVALID_REQUEST', 'Unknown Enterprise Runtime API operation', false)
    } catch (error) {
      if (!(error instanceof EnterpriseError)) {
        this.ctx.logger.error(error instanceof Error ? error : new Error(String(error)))
      }
      const mapped = mapErrorToHttp(requestId, error)
      const extraHeaders: Record<string, string> = {}
      if (error instanceof EnterpriseError && error.code === 'TENANT_QUOTA_EXCEEDED') {
        const retryAfter = error.details?.retryAfterSeconds
        if (typeof retryAfter === 'number' && Number.isFinite(retryAfter)) {
          extraHeaders['retry-after'] = String(Math.max(1, Math.ceil(retryAfter)))
        }
      }
      return jsonResponse(mapped.body, mapped.status, extraHeaders)
    }
  }

  private async handleReady(): Promise<Response> {
    if (this.ctx.enterpriseCoordinator.draining) {
      return jsonResponse({ status: 'DOWN', checks: { carrier: 'DOWN' } }, 503)
    }
    const mysqlReady = await this.ctx.enterpriseMysql.readiness()
    const catalogReady = this.ctx.enterpriseCatalog.generations.readiness()
    const profilesReady = this.ctx.enterpriseProfiles.listPublic().length > 0
    const quota = this.ctx.get('enterpriseQuota')
    const redisReady = quota === undefined ? { ready: true } : await quota.readiness()
    const sandbox = this.ctx.get('enterpriseSandbox')
    const sandboxReady = sandbox === undefined ? { ready: true } : await sandbox.readiness()
    const allUp = mysqlReady.ready && catalogReady.ready && profilesReady && redisReady.ready && sandboxReady.ready
    return jsonResponse({
      status: allUp ? 'UP' : 'DOWN',
      checks: {
        mysql: mysqlReady.ready ? 'UP' : 'DOWN',
        ...(quota === undefined ? {} : { redis: redisReady.ready ? 'UP' : 'DOWN' }),
        ...(sandbox !== undefined && sandbox.publicSummary().enabled
          ? { sandbox: sandboxReady.ready ? 'UP' : 'DOWN' }
          : {}),
        catalog: catalogReady.ready ? 'UP' : 'DOWN',
        profiles: profilesReady ? 'UP' : 'DOWN',
      },
      replicaId: this.config.replicaId,
      activeSessions: this.ctx.enterpriseCoordinator.activeSessionCount,
      ...(catalogReady.generation === undefined ? {} : { catalogGeneration: catalogReady.generation }),
    }, allUp ? 200 : 503)
  }

  private buildCapabilities(): CapabilitiesDto {
    const pub = this.ctx.enterpriseCatalog.generations.currentPublic()
    const sandbox = this.ctx.get('enterpriseSandbox')
    const skills = this.ctx.get('enterpriseSkills')
    return {
      runtimeProvider: 'dsh-enterprise',
      runtimeVersion: this.config.runtimeVersion,
      profiles: this.ctx.enterpriseProfiles.listPublic(),
      modelRoutes: pub.modelRoutes,
      mcpServers: pub.mcpServers,
      ...(skills === undefined ? {} : { skills: skills.listPublic() }),
      governance: this.ctx.enterpriseGovernance.publicSummary(this.ctx.get('enterpriseQuota') !== undefined),
      ...(sandbox === undefined ? {} : { sandbox: sandbox.publicSummary() }),
      context: {
        spillStoreEnabled: this.config.spillStoreEnabled,
        maxInlineTokens: this.config.maxInlineTokens,
      },
      ha: this.config.ha,
      telemetry: this.config.telemetry,
    }
  }

  private async handleChat(
    request: Request,
    tenant: Awaited<ReturnType<Context['enterpriseAuth']['verify']>>,
    sessionId: string,
    requestId: string,
  ): Promise<Response> {
    const idempotencyKey = requireHeader(request, 'idempotency-key')
    const body = await parseJsonBody(request, chatBodySchema, this.config.maxRequestBodyBytes)
    const prefer = request.headers.get('prefer')?.trim()
    if (prefer !== undefined && prefer !== '' && prefer !== 'respond-async') {
      throw new EnterpriseError('INVALID_REQUEST', 'Unsupported Prefer header value', false)
    }

    const admitted = await this.ctx.enterpriseCoordinator.submitTurn(tenant, sessionId, {
      requestId,
      idempotencyKey,
      messageId: body.messageId,
      content: body.content,
      ...(body.metadata === undefined ? {} : { metadata: body.metadata }),
    })

    if (prefer === 'respond-async' || body.waitTimeoutMs === 0) {
      return jsonResponse({
        sessionId,
        turnId: admitted.turn.turnId,
        status: admitted.turn.status,
        acceptedAt: admitted.turn.createdAt,
      }, 202)
    }

    const settled = await waitWithTimeout(admitted.wait(), body.waitTimeoutMs)
    if (settled !== undefined) {
      if (settled.kind === 'waiting_approval') {
        return jsonResponse({
          sessionId,
          turnId: admitted.turn.turnId,
          status: 'WAITING_APPROVAL',
          approval: settled.approval,
        }, 202)
      }
      return jsonResponse(settled.result, 200)
    }
    return jsonResponse({
      sessionId,
      turnId: admitted.turn.turnId,
      status: 'RUNNING',
      acceptedAt: admitted.turn.createdAt,
    }, 202)
  }

  private async handleStreamChat(
    request: Request,
    tenant: Awaited<ReturnType<Context['enterpriseAuth']['verify']>>,
    sessionId: string,
    requestId: string,
  ): Promise<Response> {
    const idempotencyKey = requireHeader(request, 'idempotency-key')
    const body = await parseJsonBody(request, chatBodySchema, this.config.maxRequestBodyBytes)
    const lastEventIdHeader = request.headers.get('last-event-id')
    const afterSeq = lastEventIdHeader === null
      ? null
      : parseOptionalInt(lastEventIdHeader, -1, 0, Number.MAX_SAFE_INTEGER)

    const encoder = new TextEncoder()
    const buffered: RuntimeEventDto[] = []
    let enqueueLive: ((event: RuntimeEventDto) => void) | undefined
    let closed = false

    const unsubscribe = this.ctx.enterpriseCoordinator.subscribeSessionEvents(sessionId, (event) => {
      if (closed) return
      if (enqueueLive !== undefined) enqueueLive(event)
      else buffered.push(event)
    })

    let admitted: Awaited<ReturnType<Context['enterpriseCoordinator']['submitTurn']>>
    try {
      admitted = await this.ctx.enterpriseCoordinator.submitTurn(tenant, sessionId, {
        requestId,
        idempotencyKey,
        messageId: body.messageId,
        content: body.content,
        ...(body.metadata === undefined ? {} : { metadata: body.metadata }),
      })
    } catch (error) {
      unsubscribe()
      throw error
    }

    const turnId = admitted.turn.turnId
    const replayEvents = afterSeq === null
      ? []
      : await this.ctx.enterpriseCoordinator.listEvents(tenant, sessionId, afterSeq, this.config.eventPageSize)

    const heartbeatMs = this.config.heartbeatIntervalMs
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        const heartbeatRef: { timer?: ReturnType<typeof setInterval> } = {}
        const finish = (): void => {
          if (closed) return
          closed = true
          if (heartbeatRef.timer !== undefined) clearInterval(heartbeatRef.timer)
          unsubscribe()
          try { controller.close() } catch { /* stream already closed by client */ }
        }

        const sendEvent = (event: RuntimeEventDto): void => {
          if (closed) return
          if (event.turnId !== null && event.turnId !== turnId) return
          const payload = `id: ${String(event.sequence)}\nevent: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`
          try {
            controller.enqueue(encoder.encode(payload))
          } catch {
            finish()
            return
          }
          if (
            event.type === 'turn_completed'
            || event.type === 'turn_failed'
            || event.type === 'turn_cancelled'
            || event.type === 'approval_required'
          ) {
            finish()
          }
        }

        for (const replayed of replayEvents) sendEvent(replayed)

        if (admitted.turn.finalResult !== null) {
          const finalType = admitted.turn.finalResult.status === 'COMPLETED'
            ? 'turn_completed'
            : admitted.turn.finalResult.status === 'CANCELLED'
              ? 'turn_cancelled'
              : 'turn_failed'
          sendEvent({
            sessionId,
            turnId,
            sequence: admitted.turn.eventEndSequence ?? 0,
            type: finalType,
            time: admitted.turn.finalResult.completedAt,
            data: { turnId, status: admitted.turn.finalResult.status, result: admitted.turn.finalResult },
          })
          return
        }

        for (const item of buffered) sendEvent(item)
        buffered.length = 0
        enqueueLive = sendEvent

        heartbeatRef.timer = setInterval(() => {
          if (closed) return
          const beat = `event: heartbeat\ndata: ${JSON.stringify({ sessionId, turnId, time: new Date().toISOString() })}\n\n`
          try { controller.enqueue(encoder.encode(beat)) } catch { finish() }
        }, heartbeatMs)
        heartbeatRef.timer.unref()

        // Client disconnect closes only the SSE observer — never cancels the durable Turn.
        request.signal.addEventListener('abort', finish, { once: true })
      },
      cancel() {
        closed = true
        unsubscribe()
      },
    })

    return new Response(stream, {
      status: 200,
      headers: {
        'content-type': 'text/event-stream; charset=utf-8',
        'cache-control': 'no-cache',
        connection: 'keep-alive',
      },
    })
  }

  private async handleNodeHttp(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const controller = new AbortController()
    res.once('close', () => {
      if (!res.writableEnded) controller.abort()
    })

    const method = req.method ?? 'GET'
    const host = req.headers.host ?? '127.0.0.1'
    const url = new URL(req.url ?? '/', `http://${host}`)
    const headers = new Headers()
    for (const [key, value] of Object.entries(req.headers)) {
      if (typeof value === 'string') headers.set(key, value)
      else if (Array.isArray(value)) headers.set(key, value.join(', '))
    }

    let bodyText: string | undefined
    if (method !== 'GET' && method !== 'HEAD') {
      const chunks: Buffer[] = []
      let total = 0
      for await (const chunk of req) {
        const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array)
        total += buf.length
        if (total > this.config.maxRequestBodyBytes) {
          const err = mapErrorToHttp(
            headers.get('x-request-id'),
            new EnterpriseError('INVALID_REQUEST', 'Request body exceeds configured byte limit', false),
          )
          res.writeHead(err.status, { 'content-type': 'application/json; charset=utf-8' })
          res.end(JSON.stringify(err.body))
          return
        }
        chunks.push(buf)
      }
      bodyText = Buffer.concat(chunks).toString('utf8')
    }

    const request = new Request(url, {
      method,
      headers,
      signal: controller.signal,
      ...(bodyText === undefined ? {} : { body: bodyText }),
    })

    const response = await this.fetch(request)
    const outHeaders: Record<string, string> = {}
    response.headers.forEach((value, key) => { outHeaders[key] = value })
    res.writeHead(response.status, outHeaders)
    if (response.body === null) {
      res.end()
      return
    }
    const nodeStream = Readable.fromWeb(response.body as unknown as NodeReadableStream)
    nodeStream.on('error', () => {
      if (!res.writableEnded) res.end()
    })
    nodeStream.pipe(res)
  }
}

function jsonResponse(payload: unknown, status: number, extraHeaders: Record<string, string> = {}): Response {
  return new Response(JSON.stringify(payload), {
    status,
    headers: { 'content-type': 'application/json; charset=utf-8', ...extraHeaders },
  })
}

function requireHeader(request: Request, name: string): string {
  const value = request.headers.get(name)?.trim()
  if (value === undefined || value.length === 0) {
    throw new EnterpriseError('INVALID_REQUEST', `Required header "${name}" is missing`, false)
  }
  return value
}

async function parseJsonBody<T>(request: Request, schema: z.ZodType<T>, maxBytes: number): Promise<T> {
  const text = await request.text()
  if (Buffer.byteLength(text, 'utf8') > maxBytes) {
    throw new EnterpriseError('INVALID_REQUEST', 'Request body exceeds maximum size', false)
  }
  let parsed: unknown
  try {
    parsed = JSON.parse(text)
  } catch {
    throw new EnterpriseError('INVALID_REQUEST', 'Request body must be valid JSON', false)
  }
  const result = schema.safeParse(parsed)
  if (!result.success) {
    throw new EnterpriseError('INVALID_REQUEST', 'Request body failed schema validation', false)
  }
  return result.data
}

function parseOptionalInt(raw: string | null, fallback: number, min: number, max: number): number {
  if (raw === null || raw.trim().length === 0) return fallback
  const n = Number(raw)
  if (!Number.isInteger(n) || n < min || n > max) {
    throw new EnterpriseError('INVALID_REQUEST', `Numeric parameter must be an integer between ${String(min)} and ${String(max)}`, false)
  }
  return n
}

async function waitWithTimeout<T>(promise: Promise<T>, timeoutMs: number): Promise<T | undefined> {
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    return await Promise.race([
      promise,
      new Promise<undefined>((resolve) => { timer = setTimeout(() => { resolve(undefined) }, timeoutMs) }),
    ])
  } finally {
    if (timer !== undefined) clearTimeout(timer)
  }
}
