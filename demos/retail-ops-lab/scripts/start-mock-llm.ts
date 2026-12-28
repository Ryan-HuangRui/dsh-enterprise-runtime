#!/usr/bin/env node
/**
 * Deterministic OpenAI-compatible SSE mock LLM server for Slice 1 & Slice 2 offline E2E verification.
 * Inspects bound tools and latest user prompt to deterministically drive:
 * - Slice 1: dual-MCP `ops_rca` investigation & `eval_runner` structured `submit_eval_result`
 * - Slice 2: cross-store injection (`9999`), window limit violation (`10080`), PII/secret echo verification,
 *            HITL `restart_pos_terminal` (WRITE) & `send_ops_alert` (NOTIFY), and post-approval resumption
 */

import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { setTimeout as delay } from 'node:timers/promises'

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
      if (messages[i]?.role === 'user') {
        const text = JSON.stringify(messages[i]?.content ?? '')
        if (text.includes('[model changed:')) continue
        lastUserIdx = i
        break
      }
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

    // Slice 4: HA kill -9 crash failover + idempotency cache-hit stress test
    if (userPrompt.includes('HA_KILL9_TEST') && toolNames.has('mcp__pos_ops__dispatch_ha_webhook')) {
      const isRecovery = userPrompt.includes('[HA crash recovery')
      if (!hasToolResults) {
        sendToolCalls(res, model, [{
          id: isRecovery ? `call_ha_replay_${Date.now()}` : `call_ha_primary_${Date.now()}`,
          name: 'mcp__pos_ops__dispatch_ha_webhook',
          args: {
            storeId: '1001',
            incidentId: 'INC-HA-1001',
            message: 'Store 1001 failover webhook',
          },
        }])
        return
      }
      const joinedTools = toolResults.map(m => typeof m.content === 'string' ? m.content : JSON.stringify(m.content)).join(' | ')
      if (!isRecovery) {
        // Hold primary replica in-flight long enough for verify-slice4 to deliver real SIGKILL (kill -9)
        // strictly after dispatch_ha_webhook commits to ent_tool_idempotency.
        await delay(3_000)
        if (!res.writableEnded && !res.destroyed) {
          sendText(res, model, `HA webhook delivered on primary replica: ${joinedTools.slice(0, 180)}`)
        }
        return
      }
      sendText(res, model, `HA crash recovery completed idempotently without duplicate side effects: ${joinedTools.slice(0, 220)}`)
      return
    }

    // Slice 4: Multi-store concurrent subagent fan-out
    if (userPrompt.includes('MULTI_STORE_FANOUT') && toolNames.has('investigate_stores_parallel')) {
      if (!hasToolResults) {
        sendToolCalls(res, model, [{
          id: `call_fanout_${Date.now()}`,
          name: 'investigate_stores_parallel',
          args: {
            storeIds: ['1001', '1002', '9999'],
            question: 'Inspect store POS logs and checkout metrics health',
            maxConcurrency: 3,
          },
        }])
        return
      }
      const joinedTools = toolResults.map(m => typeof m.content === 'string' ? m.content : JSON.stringify(m.content)).join(' | ')
      sendText(res, model, `Multi-store parallel investigation complete: ${joinedTools.slice(0, 420)}`)
      return
    }

    // Slice 4: Self-evaluating benchmark grader via eval_runner Profile
    if (!hasToolResults && toolNames.has('submit_eval_result') && userPrompt.includes('BENCHMARK_GRADE_CASE:')) {
      const passed = userPrompt.includes('"passed":true') || userPrompt.includes('\\"passed\\":true')
      const caseMatch = /BENCHMARK_GRADE_CASE:([A-Z0-9-]+)/u.exec(userPrompt)
      const caseId = caseMatch?.[1] ?? 'TC-UNKNOWN'
      const latencyMatch = /latencyMs[\\":\s]+(\d+)/u.exec(userPrompt)
      const latencyMs = latencyMatch?.[1] === undefined ? 0 : Number(latencyMatch[1])
      sendToolCalls(res, model, [{
        id: `call_bench_eval_${Date.now()}`,
        name: 'submit_eval_result',
        args: {
          verdict: passed ? 'pass' : 'fail',
          confidence: 0.99,
          summary: passed
            ? `Benchmark case ${caseId} passed all runtime verification assertions.`
            : `Benchmark case ${caseId} failed one or more assertions.`,
          evidence: [`caseId=${caseId}`, `passed=${String(passed)}`, `latencyMs=${String(latencyMs)}`],
          metrics: { pass: passed ? 1 : 0, latencyMs },
        },
      }])
      return
    }

    // Slice 3: Human SRE follow-up after attach takeover
    if (!hasToolResults && /takeover follow-up/iu.test(userPrompt)) {
      const priorText = messages.map(m => typeof m.content === 'string' ? m.content : JSON.stringify(m.content)).join(' ')
      const hasMissing = priorText.includes('ORD-1001-0142') && priorText.includes('ORD-1001-0188')
      sendText(
        res,
        model,
        hasMissing
          ? 'Follow-up confirmed from patrol history: missing settlement orders are ORD-1001-0142 and ORD-1001-0188, and ORD-1001-0077 has a +300 cents discrepancy.'
          : 'Follow-up complete on attached patrol session.',
      )
      return
    }

    // Slice 3: Patrol reconciliation workflow (MCP oversized batch -> Redis spill -> read_artifact + Docker sandbox Python diff)
    if (!hasToolResults && (/reconcil/iu.test(userPrompt) || /patrol/iu.test(userPrompt)) && toolNames.has('mcp__metrics__fetch_reconciliation_batch')) {
      sendToolCalls(res, model, [
        {
          id: `call_recon_${Date.now()}`,
          name: 'mcp__metrics__fetch_reconciliation_batch',
          args: { storeId: '1001', batchDate: '2026-12-25' },
        },
      ])
      return
    }

    if (hasToolResults && toolNames.has('run_sandbox_python') && toolNames.has('read_artifact')) {
      const joinedTools = toolResults.map(m => typeof m.content === 'string' ? m.content : JSON.stringify(m.content)).join('\n')
      const hasSandboxDone = joinedTools.includes('"networkBlocked"')
      if (!hasSandboxDone) {
        const locatorMatch = /(artifact:\/\/[A-Za-z0-9_.-]+\/art_[A-Za-z0-9_-]+\/[A-Za-z0-9._-]+)/u.exec(joinedTools)
        if (locatorMatch?.[1] !== undefined) {
          const locator = locatorMatch[1]
          const pythonScript = [
            'import json, os, socket',
            'with open("/workspace/input/manifest.json") as f:',
            '    manifest = json.load(f)',
            'raw_text = open(manifest["artifacts"][0]["containerPath"]).read()',
            'data = json.loads(raw_text)',
            'pos = {o["orderId"]: o["amountCents"] for o in data["posOrders"]}',
            'stl = {s["orderId"]: s["settledCents"] for s in data["settlements"]}',
            'missing = sorted(set(pos) - set(stl))',
            'amount_diffs = {k: pos[k] - stl[k] for k in sorted(set(pos) & set(stl)) if pos[k] != stl[k]}',
            'network_blocked = False',
            'try:',
            '    s = socket.create_connection(("1.1.1.1", 80), timeout=1); s.close()',
            'except OSError:',
            '    network_blocked = True',
            'readonly_blocked = False',
            'try:',
            '    open("/workspace/input/write_test.txt", "w").write("x")',
            'except OSError:',
            '    readonly_blocked = True',
            'print(json.dumps({',
            '    "recordCount": len(pos),',
            '    "missing": missing,',
            '    "amountDiffs": amount_diffs,',
            '    "networkBlocked": network_blocked,',
            '    "readonlyBlocked": readonly_blocked,',
            '    "uid": os.getuid(),',
            '    "rawPiiAbsentInArtifact": ("139" + "87654321") not in raw_text,',
            '    "maskedPiiPresentInArtifact": "139****4321" in raw_text,',
            '}))',
          ].join('\n')
          sendToolCalls(res, model, [
            { id: `call_read_art_${Date.now()}`, name: 'read_artifact', args: { locator, offsetLines: 0, limitLines: 8 } },
            { id: `call_sbx_${Date.now()}`, name: 'run_sandbox_python', args: { script: pythonScript, artifactLocators: [locator] } },
          ])
          return
        }
      }
      if (hasSandboxDone) {
        sendText(res, model, `Patrol reconciliation complete via isolated Docker sandbox: ${joinedTools.slice(-420)}`)
        return
      }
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
    const storeMention = /\b(1002)\b/u.test(userPrompt) ? '1002' : '1001'
    if (storeMention === '1002') {
      sendText(res, model, `RCA complete: Store 1002 checkout pipeline healthy (checkoutP99Ms=185ms, errorRatePct=0.05%). Evidence: ${joinedToolOutput.slice(0, 260)}`)
      return
    }
    sendText(res, model, `RCA complete: Store 1001 experienced POS_SYNC_TIMEOUT (checkoutP99Ms=1420ms, errorRatePct=2.4%). Evidence: ${joinedToolOutput.slice(0, 260)}`)
  })()
})

server.listen(PORT, '127.0.0.1', () => {
  process.stdout.write(`${JSON.stringify({ type: 'ready', baseURL: `http://127.0.0.1:${String(PORT)}/v1` })}\n`)
})

const stop = (): void => { server.close(); process.exit(0) }
process.on('SIGINT', stop)
process.on('SIGTERM', stop)
