#!/usr/bin/env node
/**
 * Deterministic OpenAI-compatible SSE mock LLM server for Slice 1 offline E2E verification.
 * Inspects bound tool schemas on each request:
 * - If multi-MCP tools (`mcp__logs__search_store_logs` & `mcp__metrics__query_store_metrics`) are present
 *   and no tool results exist yet, emits BOTH tool calls in one step, then summarizes their outputs.
 * - If `submit_eval_result` is present and not yet called, invokes it with a valid structured verdict.
 */

import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'

const PORT = Number(process.env.ENT_LAB_MOCK_LLM_PORT ?? '18088')
const API_KEY = process.env.ENT_LOCAL_MODEL_API_KEY ?? 'ent-local-mock-model-key'

interface ChatRequestBody {
  model?: string
  messages?: Array<{ role?: string; content?: unknown; tool_call_id?: string }>
  tools?: Array<{ function?: { name?: string } }>
}

function writeSse(res: ServerResponse, payload: unknown): void {
  res.write(`data: ${JSON.stringify(payload)}\n\n`)
}

function sendToolCalls(res: ServerResponse, model: string, calls: Array<{ id: string; name: string; args: Record<string, unknown> }>): void {
  res.writeHead(200, { 'content-type': 'text/event-stream; charset=utf-8', 'cache-control': 'no-cache' })
  calls.forEach((call, index) => {
    writeSse(res, {
      id: `chatcmpl-mock-${Date.now()}`,
      object: 'chat.completion.chunk',
      created: Math.floor(Date.now() / 1000),
      model,
      choices: [{
        index: 0,
        delta: {
          role: index === 0 ? 'assistant' : undefined,
          tool_calls: [{
            index,
            id: call.id,
            type: 'function',
            function: { name: call.name, arguments: JSON.stringify(call.args) },
          }],
        },
        finish_reason: null,
      }],
    })
  })
  writeSse(res, {
    id: `chatcmpl-mock-${Date.now()}`,
    object: 'chat.completion.chunk',
    created: Math.floor(Date.now() / 1000),
    model,
    choices: [{ index: 0, delta: {}, finish_reason: 'tool_calls' }],
    usage: { prompt_tokens: 42, completion_tokens: 28, total_tokens: 70 },
  })
  res.write('data: [DONE]\n\n')
  res.end()
}

function sendText(res: ServerResponse, model: string, text: string): void {
  res.writeHead(200, { 'content-type': 'text/event-stream; charset=utf-8', 'cache-control': 'no-cache' })
  const chunks = text.match(/.{1,18}/gu) ?? [text]
  chunks.forEach((chunk, index) => {
    writeSse(res, {
      id: `chatcmpl-mock-${Date.now()}`,
      object: 'chat.completion.chunk',
      created: Math.floor(Date.now() / 1000),
      model,
      choices: [{
        index: 0,
        delta: { ...(index === 0 ? { role: 'assistant' } : {}), content: chunk },
        finish_reason: null,
      }],
    })
  })
  writeSse(res, {
    id: `chatcmpl-mock-${Date.now()}`,
    object: 'chat.completion.chunk',
    created: Math.floor(Date.now() / 1000),
    model,
    choices: [{ index: 0, delta: {}, finish_reason: 'stop' }],
    usage: { prompt_tokens: 60, completion_tokens: 24, total_tokens: 84 },
  })
  res.write('data: [DONE]\n\n')
  res.end()
}

const server = createServer((req: IncomingMessage, res: ServerResponse) => {
  void (async () => {
    if (req.method !== 'POST' || !(req.url ?? '').endsWith('/chat/completions')) {
      res.writeHead(404).end('not found')
      return
    }
    if (req.headers.authorization !== `Bearer ${API_KEY}`) {
      res.writeHead(401, { 'content-type': 'application/json' }).end(JSON.stringify({ error: { message: 'invalid api key' } }))
      return
    }
    const buffers: Buffer[] = []
    for await (const chunk of req) buffers.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array))
    const body = JSON.parse(Buffer.concat(buffers).toString('utf8')) as ChatRequestBody
    const model = body.model ?? 'deepseek-flash'
    const messages = body.messages ?? []
    const toolNames = new Set((body.tools ?? []).map(t => t.function?.name).filter((n): n is string => typeof n === 'string'))

    // Find whether tools were already called in the latest turn (after the most recent user message)
    let lastUserIdx = -1
    for (let i = messages.length - 1; i >= 0; i -= 1) {
      if (messages[i]?.role === 'user') { lastUserIdx = i; break }
    }
    const turnMessages = messages.slice(lastUserIdx + 1)
    const hasToolResults = turnMessages.some(m => m.role === 'tool')

    if (!hasToolResults && toolNames.has('submit_eval_result')) {
      sendToolCalls(res, model, [{
        id: `call_eval_${Date.now()}`,
        name: 'submit_eval_result',
        args: {
          verdict: 'pass',
          confidence: 0.96,
          summary: 'Store 1001 sync timeout root cause verified against synthetic logs and metrics.',
          evidence: ['POS_SYNC_TIMEOUT', 'checkoutP99Ms=1420'],
          metrics: { recall: 1.0 },
        },
      }])
      return
    }

    if (!hasToolResults && toolNames.has('mcp__logs__search_store_logs') && toolNames.has('mcp__metrics__query_store_metrics')) {
      const userPrompt = JSON.stringify(messages[lastUserIdx]?.content ?? '')
      const storeMatch = /\b(100\d)\b/u.exec(userPrompt)
      const storeId = storeMatch?.[1] ?? '1001'
      sendToolCalls(res, model, [
        { id: `call_logs_${Date.now()}`, name: 'mcp__logs__search_store_logs', args: { storeId, level: 'ERROR' } },
        { id: `call_metrics_${Date.now()}`, name: 'mcp__metrics__query_store_metrics', args: { storeId, windowMinutes: 15 } },
      ])
      return
    }

    if (toolNames.has('submit_eval_result')) {
      sendText(res, model, 'Evaluation verdict submitted via submit_eval_result.')
      return
    }

    sendText(res, model, 'RCA complete: Store 1001 experienced POS_SYNC_TIMEOUT with checkoutP99Ms=1420ms and errorRatePct=2.4%.')
  })()
})

server.listen(PORT, '127.0.0.1', () => {
  process.stdout.write(`${JSON.stringify({ type: 'ready', baseURL: `http://127.0.0.1:${String(PORT)}/v1` })}\n`)
})

const stop = (): void => { server.close(); process.exit(0) }
process.on('SIGINT', stop)
process.on('SIGTERM', stop)
