/** Sanitized enterprise lifecycle OTLP telemetry bridge over official `@deepseek-ai/dsh-otel`. */

import { Context, Service } from '@deepseek-ai/cordis'
import type { EventLogReporter, OTelEventScalar } from '@deepseek-ai/dsh-otel'
import type { Session, SessionEvent } from '@deepseek-ai/dsh-session'
import { pluginRecordOf } from '@deepseek-ai/dsh-session-store'
import type { EnterpriseTelemetryConfig } from '@dsh-enterprise/catalog-nacos'

/** Static process identity attributes attached to exported OTel records. */
export interface EnterpriseTelemetryIdentity {
  readonly replicaId: string
  readonly runtimeVersion: string
}

declare module '@deepseek-ai/cordis' {
  interface Context {
    enterpriseTelemetry: EnterpriseTelemetryService
  }
}

/**
 * Exports strictly sanitized enterprise operational events (never prompts, responses, PII, or secrets)
 * via official `@deepseek-ai/dsh-otel` (`ctx.otel.createEventReporter`) when `telemetry.otel.enabled` is true.
 */
export class EnterpriseTelemetryService extends Service {
  static inject = ['otel']

  private readonly state: {
    reporter: EventLogReporter | undefined
    closed: boolean
  } = {
    reporter: undefined,
    closed: false,
  }
  private readonly replicaId: string

  constructor(
    ctx: Context,
    config: EnterpriseTelemetryConfig,
    identity: EnterpriseTelemetryIdentity,
  ) {
    super(ctx, 'enterpriseTelemetry')
    this.replicaId = identity.replicaId

    const otelCfg = config.otel
    if (otelCfg.enabled && otelCfg.endpoint !== undefined) {
      this.state.reporter = ctx.otel.createEventReporter({
        exporter: {
          url: otelCfg.endpoint,
          headers: { ...otelCfg.headers },
        },
        resourceAttributes: {
          'service.name': otelCfg.serviceName,
          'service.version': identity.runtimeVersion,
          'service.instance.id': identity.replicaId,
        },
        scope: {
          name: 'dsh-enterprise-runtime',
          version: identity.runtimeVersion,
        },
        processor: {
          scheduledDelayMillis: otelCfg.scheduledDelayMillis,
          maxExportBatchSize: otelCfg.maxExportBatchSize,
        },
        onFailure: (message) => {
          ctx.logger.warn(`enterprise-telemetry: ${message}`)
        },
      })

      const offSessionEvents = ctx.on('session/event', (session, event) => {
        this.handleSessionEvent(session, event)
      })
      ctx.effect(() => async () => {
        offSessionEvents()
        await this.shutdown()
      }, 'enterprise-telemetry: shutdown otel reporter')
    }
  }

  /** Whether OTLP export is actively enabled on this replica. */
  get enabled(): boolean {
    return this.state.reporter !== undefined
  }

  /** Drain buffered OTel event batches cleanly on graceful shutdown. */
  async shutdown(): Promise<void> {
    if (this.state.closed) return
    this.state.closed = true
    const reporter = this.state.reporter
    this.state.reporter = undefined
    if (reporter !== undefined) {
      await reporter.shutdown(AbortSignal.timeout(5_000)).catch(() => undefined)
    }
  }

  private handleSessionEvent(session: Session, event: SessionEvent): void {
    const reporter = this.state.reporter
    if (reporter === undefined || this.state.closed) return

    const baseAttrs: Record<string, OTelEventScalar> = {
      'dsh.replica_id': this.replicaId,
      'dsh.session_id': session.id,
      'dsh.event_seq': Number(event.seq),
    }

    if (event.type === 'turn/end') {
      reporter.emit({
        eventName: 'enterprise.turn.ended',
        body: `Turn ${String(event.data.turn)} ended (${event.data.reason.kind})`,
        timestamp: event.time,
        attributes: {
          ...baseAttrs,
          'dsh.turn_number': event.data.turn,
          'dsh.turn_end_reason': event.data.reason.kind,
        },
      })
      return
    }

    const pluginRecord = pluginRecordOf(event)
    if (pluginRecord === undefined) return
    const data = asRecord(pluginRecord.data)
    if (data === undefined) return

    if (pluginRecord.type === 'plugin:enterprise/model_fallback') {
      const fromRoute = readStr(data['fromRouteRef'])
      const fromModel = readStr(data['fromModel'])
      const toRoute = readStr(data['toRouteRef'])
      const toModel = readStr(data['toModel'])
      const failureCode = readStr(data['failureCode'])
      reporter.emit({
        eventName: 'enterprise.model.fallback',
        body: `Model fallback ${fromRoute}/${fromModel} -> ${toRoute}/${toModel}`,
        timestamp: event.time,
        attributes: {
          ...baseAttrs,
          'dsh.from_route': fromRoute,
          'dsh.from_model': fromModel,
          'dsh.to_route': toRoute,
          'dsh.to_model': toModel,
          'dsh.failure_code': failureCode,
        },
      })
      return
    }

    if (pluginRecord.type === 'plugin:enterprise/policy_denied') {
      const toolName = readStr(data['toolName'])
      const rule = readStr(data['rule'])
      reporter.emit({
        eventName: 'enterprise.governance.policy_denied',
        body: `Tool ${toolName} denied by ${rule}`,
        timestamp: event.time,
        attributes: {
          ...baseAttrs,
          'dsh.tool_name': toolName,
          'dsh.policy_rule': rule,
          'dsh.risk_level': readStr(data['riskLevel']),
          'dsh.tenant_id': readStr(data['tenantId']),
        },
      })
      return
    }

    if (pluginRecord.type === 'plugin:enterprise/output_redacted') {
      const toolName = readStr(data['toolName'])
      const count = readNum(data['redactionCount'])
      reporter.emit({
        eventName: 'enterprise.governance.output_redacted',
        body: `Redacted ${String(count)} sensitive matches from ${toolName}`,
        timestamp: event.time,
        attributes: {
          ...baseAttrs,
          'dsh.tool_name': toolName,
          'dsh.redaction_count': count,
        },
      })
      return
    }

    if (
      pluginRecord.type === 'plugin:enterprise/approval_requested'
      || pluginRecord.type === 'plugin:enterprise/approval_resolved'
    ) {
      const toolName = readStr(data['toolName'])
      reporter.emit({
        eventName: pluginRecord.type === 'plugin:enterprise/approval_requested'
          ? 'enterprise.hitl.approval_requested'
          : 'enterprise.hitl.approval_resolved',
        body: `${pluginRecord.type} for ${toolName}`,
        timestamp: event.time,
        attributes: {
          ...baseAttrs,
          'dsh.approval_id': readStr(data['approvalId']),
          'dsh.tool_name': toolName,
        },
      })
      return
    }

    if (
      pluginRecord.type === 'plugin:enterprise/ha_turn_recovered'
      || pluginRecord.type === 'plugin:enterprise/tool_idempotency_hit'
    ) {
      const turnId = readStr(data['turnId'])
      reporter.emit({
        eventName: pluginRecord.type === 'plugin:enterprise/ha_turn_recovered'
          ? 'enterprise.ha.turn_recovered'
          : 'enterprise.ha.idempotency_hit',
        body: `${pluginRecord.type} for turn ${turnId}`,
        timestamp: event.time,
        attributes: {
          ...baseAttrs,
          'dsh.turn_id': turnId,
        },
      })
    }
  }
}

function asRecord(value: unknown): Readonly<Record<string, unknown>> | undefined {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
    ? value as Record<string, unknown>
    : undefined
}

function readStr(value: unknown): string {
  return typeof value === 'string' ? value : ''
}

function readNum(value: unknown): number {
  return typeof value === 'number' && Number.isFinite(value) ? value : 0
}
