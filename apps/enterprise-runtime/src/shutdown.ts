/** Bounded two-phase SIGTERM drain without calling process.exit(). */

import type { EnterpriseRuntimeApp } from './runtime.ts'

/** Default drain budget inside a 60s Kubernetes termination grace period. */
export const DEFAULT_DRAIN_WAIT_MS = 45_000

/** Process-compatible SIGTERM host interface for unit tests. */
export interface SigtermHost {
  on(event: 'SIGTERM', listener: () => void): unknown
  off(event: 'SIGTERM', listener: () => void): unknown
}

/**
 * Stop admitting new sessions/turns, await in-flight mutations up to `drainWaitMs`,
 * then dispose the root Cordis context cleanly.
 */
export async function drainAndDispose(
  app: EnterpriseRuntimeApp,
  drainWaitMs: number = DEFAULT_DRAIN_WAIT_MS,
): Promise<void> {
  try {
    app.coordinator.beginDrain()
    const recovery = app.ctx.get('enterpriseHaRecovery')
    await withBudget(
      Promise.all([
        app.coordinator.waitForIdle(),
        recovery === undefined ? Promise.resolve() : recovery.stop(),
      ]),
      drainWaitMs,
    )
  } finally {
    await app.ctx.fiber.dispose()
  }
}

/** Install one idempotent SIGTERM drain listener returning a disposer and shutdown handle. */
export function installSigtermDrain(
  host: SigtermHost,
  app: EnterpriseRuntimeApp,
  drainWaitMs: number = DEFAULT_DRAIN_WAIT_MS,
): { dispose(): void; task(): Promise<void> | undefined } {
  let shutdown: Promise<void> | undefined
  const onSigterm = (): void => {
    shutdown ??= drainAndDispose(app, drainWaitMs)
    void shutdown.catch((error: unknown) => {
      app.ctx.logger.error(error instanceof Error ? error : new Error('Enterprise runtime shutdown failed'))
    })
  }
  host.on('SIGTERM', onSigterm)
  return {
    dispose: () => { host.off('SIGTERM', onSigterm) },
    task: () => shutdown,
  }
}

async function withBudget(promise: Promise<unknown>, budgetMs: number): Promise<void> {
  if (budgetMs <= 0) return
  let timer: ReturnType<typeof setTimeout> | undefined
  try {
    await Promise.race([
      promise,
      new Promise<void>((resolve) => { timer = setTimeout(resolve, budgetMs) }),
    ])
  } finally {
    if (timer !== undefined) clearTimeout(timer)
  }
}
