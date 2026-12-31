/** Background HA orphaned-turn scanner that acquires expired Redis leases and hands turns to recovery. */

import { Context, Service } from '@deepseek-ai/cordis'
import type { EnterpriseHaConfig } from '@dsh-enterprise/catalog-nacos'
import type { EnterpriseTurnRecord } from '@dsh-enterprise/core'
import type {} from '@dsh-enterprise/store-mysql'
import type { ActiveTurnLease } from './lease.ts'

/** Callback supplied by the ExecutionCoordinator to resume one fenced orphaned turn. */
export type RecoverOrphanedTurnHandler = (
  turn: EnterpriseTurnRecord,
  lease: ActiveTurnLease,
) => Promise<void>

declare module '@deepseek-ai/cordis' {
  interface Context {
    enterpriseHaRecovery: HaRecoveryRunner
  }
}

/**
 * Multi-replica crash recovery scanner (`ctx.enterpriseHaRecovery`).
 * Periodically inspects MySQL for `RUNNING` turns whose Redis lease has expired (e.g. peer `kill -9`),
 * atomically claims the fencing lease, and delegates stateless MySQL resumption to the coordinator.
 */
export class HaRecoveryRunner extends Service {
  static inject = ['enterpriseStore', 'enterpriseLease']

  private readonly cfg: EnterpriseHaConfig
  private readonly state: {
    timer: ReturnType<typeof setInterval> | undefined
    scanning: boolean
    stopped: boolean
    handler: RecoverOrphanedTurnHandler | undefined
  } = {
    timer: undefined,
    scanning: false,
    stopped: false,
    handler: undefined,
  }
  private readonly inFlight = new Set<Promise<void>>()

  constructor(ctx: Context, config: EnterpriseHaConfig) {
    super(ctx, 'enterpriseHaRecovery')
    this.cfg = config
    ctx.effect(() => async () => { await this.stop() }, 'enterprise-ha-recovery: stop scanner')
  }

  /** Start periodic orphaned-turn scanning when `ha.enabled` is true. */
  start(handler: RecoverOrphanedTurnHandler): void {
    this.state.handler = handler
    if (!this.cfg.enabled || this.state.stopped) return
    if (this.state.timer !== undefined) return
    this.state.timer = setInterval(() => {
      void this.scanOnce()
    }, this.cfg.recoveryScanIntervalMs)
    this.state.timer.unref()
  }

  /** Execute one deterministic scan cycle (also callable directly in integration tests). */
  async scanOnce(): Promise<number> {
    if (this.state.stopped || this.state.scanning || this.state.handler === undefined) return 0
    this.state.scanning = true
    let claimedCount = 0
    try {
      const candidates = await this.ctx.enterpriseStore.listRecoverableTurns(
        this.cfg.maxRecoveryAttempts,
        20,
        this.cfg.leaseTtlMs,
      )
      for (const turn of candidates) {
        if (this.isStopped()) break
        const lease = await this.ctx.enterpriseLease.tryAcquire(turn.turnId)
        if (lease === undefined) continue
        claimedCount += 1
        const handler = this.state.handler
        const task = (async () => {
          try {
            await handler(turn, lease)
          } catch (error) {
            this.ctx.logger.error(
              `enterprise-ha: recovery failed for turn ${turn.turnId}: ${error instanceof Error ? error.message : String(error)}`,
            )
            await lease.release().catch(() => undefined)
          }
        })()
        this.inFlight.add(task)
        void task.finally(() => { this.inFlight.delete(task) })
      }
      return claimedCount
    } catch (error) {
      this.ctx.logger.warn(
        `enterprise-ha: scan failed: ${error instanceof Error ? error.message : String(error)}`,
      )
      return claimedCount
    } finally {
      this.state.scanning = false
    }
  }

  private isStopped(): boolean {
    return this.state.stopped
  }

  /** Stop scanning new turns and wait for any already-claimed recoveries to settle. */
  async stop(): Promise<void> {
    this.state.stopped = true
    if (this.state.timer !== undefined) {
      clearInterval(this.state.timer)
      this.state.timer = undefined
    }
    await Promise.allSettled([...this.inFlight])
  }
}
