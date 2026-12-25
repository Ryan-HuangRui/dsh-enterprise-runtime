import { randomUUID } from 'node:crypto'
import { Context } from '@deepseek-ai/cordis'
import { ToolCallId } from '@deepseek-ai/dsh-llm'
import { SessionId } from '@deepseek-ai/dsh-session'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { createReadArtifactTool, RedisSpillStore } from '../src/index.ts'

const REDIS_URL = process.env.ENT_TEST_REDIS_URL ?? 'redis://127.0.0.1:6379/0'

describe('@dsh-enterprise/context-redis', () => {
  const ctx = new Context()
  const prefix = `ent-spill-test-${randomUUID().slice(0, 8)}:`
  let store!: RedisSpillStore

  beforeAll(async () => {
    store = new RedisSpillStore(ctx, {
      url: REDIS_URL,
      keyPrefix: prefix,
      connectTimeoutMs: 5_000,
      ttlSeconds: 300,
    })
    await store.connectAndVerify()
  })

  afterAll(async () => {
    await ctx.fiber.dispose()
  })

  it('persists oversized text via DSH SpillStore Seam, slices with grep, and blocks cross-session reads', async () => {
    const sesA = SessionId(`ses_a_${randomUUID().slice(0, 8)}`)
    const sesB = SessionId(`ses_b_${randomUUID().slice(0, 8)}`)
    const lines = Array.from({ length: 200 }, (_, i) =>
      i % 25 === 0 ? `LINE ${String(i)} ERROR POS_SYNC_TIMEOUT store=1001` : `LINE ${String(i)} INFO OK store=1001`,
    )
    const content = lines.join('\n')

    // Access via ctx.spillStore (verifying Cordis Service proxy compatibility)
    const ref = await ctx.spillStore.saveText({
      owner: { sessionId: sesA },
      source: { kind: 'tool', toolName: 'mcp__logs__search_store_logs', callId: ToolCallId('call_1'), label: 'result' },
      suggestedName: '../../evil/logs.txt',
      content,
    })

    expect(String(ref.locator)).toMatch(new RegExp(`^artifact://${sesA}/art_[a-f0-9]+/logs\\.txt$`))
    expect(ref.bytes).toBe(Buffer.byteLength(content, 'utf8'))
    expect(ref.retrievalHint).toContain('read_artifact')

    // Slice & grep within owning session succeeds
    const slice = await store.readArtifactSlice(sesA, String(ref.locator), {
      grepPattern: 'POS_SYNC_TIMEOUT',
      offsetLines: 1,
      limitLines: 3,
    })
    expect(slice.totalLines).toBe(200)
    expect(slice.matchedLines).toBe(8)
    expect(slice.returnedLines).toBe(3)
    expect(slice.content).toContain('LINE 25 ERROR POS_SYNC_TIMEOUT')

    // Cross-session read rejected with FORBIDDEN_ARTIFACT (403)
    await expect(store.readRawArtifact(sesB, String(ref.locator))).rejects.toMatchObject({
      code: 'FORBIDDEN_ARTIFACT',
      httpStatus: 403,
    })

    // Missing artifact rejected with ARTIFACT_NOT_FOUND (404)
    await expect(store.readRawArtifact(sesA, `artifact://${sesA}/art_missing0000/logs.txt`)).rejects.toMatchObject({
      code: 'ARTIFACT_NOT_FOUND',
      httpStatus: 404,
    })

    // read_artifact tool executes cleanly
    const tool = createReadArtifactTool(store, sesA, 16_384)
    const toolOut = await tool.execute({ locator: String(ref.locator), limitLines: 2 }, {} as never) as { returnedLines: number }
    expect(toolOut.returnedLines).toBe(2)
  })
})
