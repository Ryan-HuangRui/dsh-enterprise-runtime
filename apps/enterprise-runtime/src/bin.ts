#!/usr/bin/env node
/** Headless production entry for dsh-enterprise-runtime (Nacos 3 + MySQL 8 + JWT). */

import { Context } from '@deepseek-ai/cordis'
import { EnterpriseDeploymentSource } from '@dsh-enterprise/catalog-nacos'
import { resolveEnterpriseBootstrapEnv } from './bootstrap.ts'
import { installStructuredLogging } from './logging.ts'
import { createEnterpriseRuntime } from './runtime.ts'
import { installSigtermDrain } from './shutdown.ts'

/** Load deployment configuration from Nacos 3, assemble the runtime, and handle SIGTERM drain. */
export async function main(env: NodeJS.ProcessEnv = process.env): Promise<void> {
  const bootstrap = resolveEnterpriseBootstrapEnv(env)
  const ctx = new Context()
  await installStructuredLogging(ctx, bootstrap.logPath)
  const source = new EnterpriseDeploymentSource(bootstrap.nacos)
  let sourceOwnedByContext = false
  try {
    const deployment = await source.load()
    const app = await createEnterpriseRuntime(ctx, deployment, source, {
      replicaId: bootstrap.replicaId,
      ...(bootstrap.httpPortOverride === undefined ? {} : { httpPortOverride: bootstrap.httpPortOverride }),
    })
    sourceOwnedByContext = true
    installSigtermDrain(process, app)
    ctx.logger.info(`dsh-enterprise-runtime ready on port ${String(app.port)} (replica=${bootstrap.replicaId})`)
  } catch (error: unknown) {
    ctx.logger.error(error instanceof Error ? error : new Error('Enterprise runtime startup failed'))
    if (!sourceOwnedByContext) await source.close().catch(() => undefined)
    await ctx.fiber.dispose().catch(() => undefined)
    throw new Error('dsh-enterprise-runtime startup failed')
  }
}

if (import.meta.main) {
  main().catch(() => {
    process.stderr.write('dsh-enterprise-runtime startup failed\n')
    process.exitCode = 1
  })
}
