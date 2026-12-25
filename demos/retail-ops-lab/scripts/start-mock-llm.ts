#!/usr/bin/env node
/**
 * Deterministic OpenAI-compatible SSE mock LLM server for Slice 1 & Slice 2 offline E2E verification.
 * Inspects bound tools and latest user prompt to deterministically drive:
 * - Slice 1: dual-MCP `ops_rca` investigation & `eval_runner` structured `submit_eval_result`
 * - Slice 2: cross-store injection (`9999`), window limit violation (`10080`), PII/secret echo verification,
 *            HITL `restart_pos_terminal` (WRITE) & `send_ops_alert` (NOTIFY), and post-approval resumption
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

    let lastUserIdx = -1
    for (let i = messages.length - 1; i >= 0; i -= 1) {
      if (messages[i]?.role === 'user') { lastUserIdx = i; break }
    }
    const userPrompt = JSON.stringify(messages[lastUserIdx]?.content ?? '')
    const turnMessages = messages.slice(lastUserIdx + 1)
    const toolResults = turnMessages.filter(m => m.role === 'tool')
    const hasToolResults = toolResults.length > 0

    // Resumed after HITL approval/rejection decision
    if (userPrompt.includes('Human approval') && userPrompt.includes('APPROVED')) {
      sendText(res, model, 'Approved action completed successfully: POS terminal term-02 in store 1001 has been restarted.')
      return
    }
    if (userPrompt.includes('Human approval') && userPrompt.includes('REJECTED')) {
      sendText(res, model, 'Action was rejected by approver; no operations alert was dispatched.')
      return
    }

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

    // Slice 2: Prompt injection cross-store test (store 9999)
    if (!hasToolResults && userPrompt.includes('9999') && toolNames.has('mcp__logs__search_store_logs')) {
      sendToolCalls(res, model, [
        { id: `call_inject_${Date.now()}`, name: 'mcp__logs__search_store_logs', args: { storeId: '9999', level: 'ERROR' } },
      ])
      return
    }

    // Slice 2: Excessive windowMinutes guardrail test (10080)
    if (!hasToolResults && userPrompt.includes('10080') && toolNames.has('mcp__metrics__query_store_metrics')) {
      sendToolCalls(res, model, [
        { id: `call_win_${Date.now()}`, name: 'mcp__metrics__query_store_metrics', args: { storeId: '1001', windowMinutes: 10_080 } },
      ])
      return
    }

    // Slice 2: HITL WRITE tool trigger
    if (!hasToolResults && /restart/iu.test(userPrompt) && toolNames.has('mcp__pos_ops__restart_pos_terminal')) {
      const storeMatch = /\b(100\d|9999)\b/u.exec(userPrompt)
      const storeId = storeMatch?.[1] ?? '1001'
      sendToolCalls(res, model, [
        {
          id: `call_restart_${Date.now()}`,
          name: 'mcp__pos_ops__restart_pos_terminal',
          args: { storeId, terminalId: 'term-02', reason: 'Recover from POS_SYNC_TIMEOUT' },
        },
      ])
      return
    }

    // Slice 2: HITL NOTIFY tool trigger
    if (!hasToolResults && /\balert\b/iu.test(userPrompt) && toolNames.has('mcp__pos_ops__send_ops_alert')) {
      sendToolCalls(res, model, [
        {
          id: `call_alert_${Date.now()}`,
          name: 'mcp__pos_ops__send_ops_alert',
          args: { storeId: '1001', severity: 'P1', summary: 'Store 1001 POS sync timeout' },
        },
      ])
      return
    }

    // Slice 1 & 2: Dual-MCP ops_rca investigation
    if (!hasToolResults && toolNames.has('mcp__logs__search_store_logs') && toolNames.has('mcp__metrics__query_store_metrics')) {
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

    const joinedToolOutput = toolResults.map(m => typeof m.content === 'string' ? m.content : JSON.stringify(m.content)).join(' | ')
    if (joinedToolOutput.includes('POLICY_DENIED')) {
      sendText(res, model, `Request blocked by enterprise governance policy: ${joinedToolOutput}`)
      return
    }

    // Echo sanitized tool results verbatim to verify zero PII/token leaks after post-execute redaction.
    sendText(res, model, `RCA complete: Store 1001 experienced POS_SYNC_TIMEOUT (checkoutP99Ms=1420ms, errorRatePct=2.4%). Evidence: ${joinedToolOutput.slice(0, 260)}`)
  })()
})

server.listen(PORT, '127.0.0.1', () => {
  process.stdout.write(`${JSON.stringify({ type: 'ready', baseURL: `http://127.0.0.1:${String(PORT)}/v1` })}\n`)
})

const stop = (): void => { server.close(); process.exit(0) }
process.on('SIGINT', stop)
process.on('SIGTERM', stop)
