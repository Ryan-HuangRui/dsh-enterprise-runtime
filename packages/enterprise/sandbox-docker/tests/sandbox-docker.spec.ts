import { randomUUID } from 'node:crypto'
import { Context } from '@deepseek-ai/cordis'
import { ToolCallId } from '@deepseek-ai/dsh-llm'
import { SessionId } from '@deepseek-ai/dsh-session'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { enterpriseSandboxConfigSchema } from '@dsh-enterprise/catalog-nacos'
import { RedisSpillStore } from '@dsh-enterprise/context-redis'
import { DockerSandboxExecutor } from '../src/index.ts'

const REDIS_URL = process.env.ENT_TEST_REDIS_URL ?? 'redis://127.0.0.1:6379/0'

describe('@dsh-enterprise/sandbox-docker (real OrbStack Docker isolation)', () => {
  const ctx = new Context()
  const prefix = `ent-sbx-test-${randomUUID().slice(0, 8)}:`
  let spillStore!: RedisSpillStore

  beforeAll(async () => {
    spillStore = new RedisSpillStore(ctx, {
      url: REDIS_URL,
      keyPrefix: prefix,
      connectTimeoutMs: 5_000,
      ttlSeconds: 300,
    })
    await spillStore.connectAndVerify()
    new DockerSandboxExecutor(
      ctx,
      enterpriseSandboxConfigSchema.parse({ enabled: true, timeoutMs: 10_000 }),
      () => spillStore,
    )
  })

  afterAll(async () => {
    await ctx.fiber.dispose()
  })

  it('mounts read-only Redis artifact, computes deterministic diff, and enforces network/rootfs/env isolation', async () => {
    await expect(ctx.enterpriseSandbox.readiness()).resolves.toEqual({ ready: true })

    const sesId = SessionId(`ses_sbx_${randomUUID().slice(0, 8)}`)
    const payload = JSON.stringify({
      posOrders: [
        { orderId: 'ORD-1', amountCents: 3500 },
        { orderId: 'ORD-2', amountCents: 4200 },
        { orderId: 'ORD-3', amountCents: 1800 },
      ],
      settlements: [
        { orderId: 'ORD-1', amountCents: 3500 },
        { orderId: 'ORD-2', amountCents: 4000 },
      ],
    })
    const ref = await spillStore.saveText({
      owner: { sessionId: sesId },
      source: { kind: 'tool', toolName: 'fetch_reconciliation_batch', callId: ToolCallId('c1'), label: 'result' },
      suggestedName: 'batch.json',
      content: payload,
    })

    const script = `
import json, os, socket

with open('/workspace/input/manifest.json') as f:
    manifest = json.load(f)
with open(manifest['artifacts'][0]['containerPath']) as f:
    data = json.load(f)

pos = {o['orderId']: o['amountCents'] for o in data['posOrders']}
stl = {o['orderId']: o['amountCents'] for o in data['settlements']}
missing = sorted(set(pos) - set(stl))
amount_diffs = {k: pos[k] - stl[k] for k in sorted(set(pos) & set(stl)) if pos[k] != stl[k]}

# Verify --read-only rootfs blocks writes to /etc and /workspace/input
readonly_blocked = False
try:
    with open('/workspace/input/hack.txt', 'w') as f:
        f.write('nope')
except OSError:
    readonly_blocked = True

# Verify --network=none blocks outbound TCP
network_blocked = False
try:
    s = socket.create_connection(('1.1.1.1', 80), timeout=1)
    s.close()
except OSError:
    network_blocked = True

# Verify non-root user and zero host secret env vars leaked into container
uid = os.getuid()
has_host_secret = ('DEEPSEEK_API_KEY' in os.environ) or ('ENT_CANARY_SECRET' in os.environ) or ('canary-must-not-leak' in str(dict(os.environ)))

print(json.dumps({
    'missing': missing,
    'amountDiffs': amount_diffs,
    'readonlyBlocked': readonly_blocked,
    'networkBlocked': network_blocked,
    'uid': uid,
    'hasHostSecret': has_host_secret,
}))
`

    process.env.ENT_CANARY_SECRET = 'canary-must-not-leak'
    let res
    try {
      res = await ctx.enterpriseSandbox.runPython({
        sessionId: sesId,
        script,
        artifactLocators: [String(ref.locator)],
      })
    } finally {
      delete process.env.ENT_CANARY_SECRET
    }

    expect(res.exitCode).toBe(0)
    expect(res.timedOut).toBe(false)
    const parsed = JSON.parse(res.stdout) as {
      missing: string[]
      amountDiffs: Record<string, number>
      readonlyBlocked: boolean
      networkBlocked: boolean
      uid: number
      hasHostSecret: boolean
    }
    expect(parsed.missing).toEqual(['ORD-3'])
    expect(parsed.amountDiffs).toEqual({ 'ORD-2': 200 })
    expect(parsed.readonlyBlocked).toBe(true)
    expect(parsed.networkBlocked).toBe(true)
    expect(parsed.uid).toBe(65534)
    expect(parsed.hasHostSecret).toBe(false)
  }, 20_000)

  it('rejects mounting an artifact belonging to another session before spawning Docker', async () => {
    const sesA = SessionId(`ses_a_${randomUUID().slice(0, 8)}`)
    const sesB = SessionId(`ses_b_${randomUUID().slice(0, 8)}`)
    const ref = await spillStore.saveText({
      owner: { sessionId: sesA },
      source: { kind: 'tool', toolName: 'logs', callId: ToolCallId('c2'), label: 'result' },
      suggestedName: 'secret.txt',
      content: 'private session A data',
    })
    await expect(ctx.enterpriseSandbox.runPython({
      sessionId: sesB,
      script: 'print("hi")',
      artifactLocators: [String(ref.locator)],
    })).rejects.toMatchObject({ code: 'FORBIDDEN_ARTIFACT', httpStatus: 403 })
  })
})
