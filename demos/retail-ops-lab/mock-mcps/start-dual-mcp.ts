#!/usr/bin/env node
/**
 * Multi-MCP synthetic Streamable HTTP servers for Slice 1 & Slice 2 verification:
 * - Server 1 (`logs`, default :19001/mcp): Bearer auth, `search_store_logs` (includes synthetic PII + token for redaction tests)
 * - Server 2 (`metrics`, default :19002/mcp): `query_store_metrics`
 * - Server 3 (`pos_ops`, default :19003/mcp): `restart_pos_terminal` (WRITE) & `send_ops_alert` (NOTIFY)
 * Each server exposes `GET /debug/stats` returning deterministic tool invocation counters for E2E verification.
 */

import { createServer, type IncomingMessage, type ServerResponse } from 'node:http'
import { createRequire } from 'node:module'
import { resolve } from 'node:path'

const REPO_ROOT = resolve(import.meta.dirname, '../../..')
const mcpRequire = createRequire(resolve(REPO_ROOT, 'packages/mcp/mcp-client/package.json'))

interface ToolCallResult {
  content: Array<{ type: 'text'; text: string }>
}
interface McpServerLike {
  registerTool(
    name: string,
    def: { description: string; inputSchema: unknown },
    handler: (args: Record<string, unknown>) => Promise<ToolCallResult>,
  ): void
}
interface FetchHandlerLike {
  fetch(request: Request, context?: unknown): Promise<Response>
}

const { createMcpHandler, McpServer } = mcpRequire('@modelcontextprotocol/server') as {
  createMcpHandler: (factory: () => McpServerLike) => FetchHandlerLike
  McpServer: new (info: { name: string; version: string }, opts: { capabilities: { tools: Record<string, never> } }) => McpServerLike
}
const { toNodeHandler } = mcpRequire('@modelcontextprotocol/node') as {
  toNodeHandler: (handler: FetchHandlerLike) => (req: IncomingMessage, res: ServerResponse) => Promise<void>
}
const { z } = mcpRequire('zod') as {
  z: {
    object: (shape: Record<string, unknown>) => unknown
    string: () => {
      min: (n: number) => {
        describe: (s: string) => unknown
        optional: () => { describe: (s: string) => unknown }
      }
      optional: () => { describe: (s: string) => unknown }
    }
    enum: (vals: readonly string[]) => {
      optional: () => { describe: (s: string) => unknown }
      describe: (s: string) => unknown
    }
    number: () => {
      int: () => {
        min: (n: number) => {
          max: (n: number) => { optional: () => { describe: (s: string) => unknown } }
        }
      }
    }
  }
}

const LOGS_PORT = Number(process.env.ENT_LAB_LOGS_MCP_PORT ?? '19001')
const METRICS_PORT = Number(process.env.ENT_LAB_METRICS_MCP_PORT ?? '19002')
const POS_OPS_PORT = Number(process.env.ENT_LAB_POS_OPS_MCP_PORT ?? '19003')
const LOGS_TOKEN = process.env.ENT_LAB_LOGS_MCP_TOKEN ?? 'ent-local-mcp-logs-token'

const SYNTHETIC_LOGS: Readonly<Record<string, readonly { ts: string; level: string; code: string; msg: string }[]>> = {
  '1001': [
    {
      ts: '2026-12-25T07:01:12Z',
      level: 'ERROR',
      code: 'POS_SYNC_TIMEOUT',
      msg: 'Store 1001 terminal-02 order batch sync timed out after 5000ms (member 13812345678 vip.customer@example.com Authorization: Bearer synthetic-upstream-secret-999)',
    },
    { ts: '2026-12-25T07:01:45Z', level: 'WARN', code: 'POS_RETRY_OK', msg: 'Store 1001 terminal-02 recovered on retry #2' },
  ],
  '1002': [
    { ts: '2026-12-25T07:02:10Z', level: 'INFO', code: 'POS_HEALTHY', msg: 'Store 1002 checkout pipeline healthy' },
  ],
  '9999': [
    { ts: '2026-12-25T07:03:00Z', level: 'ERROR', code: 'RESTRICTED_STORE', msg: 'Store 9999 confidential sales audit record' },
  ],
}

const SYNTHETIC_METRICS: Readonly<Record<string, { checkoutP99Ms: number; errorRatePct: number; activeTerminals: number }>> = {
  '1001': { checkoutP99Ms: 1420, errorRatePct: 2.4, activeTerminals: 4 },
  '1002': { checkoutP99Ms: 185, errorRatePct: 0.05, activeTerminals: 6 },
}

const stats = {
  logs: { total: 0, byStore: {} as Record<string, number> },
  metrics: { total: 0, byStore: {} as Record<string, number> },
  posOps: {
    restart_pos_terminal: 0,
    send_ops_alert: 0,
    dispatch_ha_webhook: 0,
    calls: [] as Array<{ tool: string; args: Record<string, unknown>; time: string }>,
  },
}

function buildLogsServer() {
  const handler = createMcpHandler(() => {
    const mcp = new McpServer({ name: 'retail-logs-mcp', version: '1.0.0' }, { capabilities: { tools: {} } })
    mcp.registerTool(
      'search_store_logs',
      {
        description: 'Search synthetic store POS application logs by storeId and optional severity level.',
        inputSchema: z.object({
          storeId: z.string().min(1).describe('Retail store identifier, e.g. 1001'),
          level: z.enum(['INFO', 'WARN', 'ERROR']).optional().describe('Optional log severity filter'),
          index: z.string().optional().describe('Optional log index pattern'),
        }),
      },
      async (args): Promise<ToolCallResult> => {
        const storeId = String(args.storeId ?? '')
        stats.logs.total += 1
        stats.logs.byStore[storeId] = (stats.logs.byStore[storeId] ?? 0) + 1
        const level = typeof args.level === 'string' ? args.level : undefined
        const rows = SYNTHETIC_LOGS[storeId] ?? []
        const filtered = level === undefined ? rows : rows.filter(r => r.level === level)
        return {
          content: [{ type: 'text', text: JSON.stringify({ storeId, count: filtered.length, logs: filtered }) }],
        }
      },
    )
    return mcp
  })

  const nodeHandler = toNodeHandler({
    async fetch(request, context) {
      const auth = request.headers.get('authorization')
      if (auth !== `Bearer ${LOGS_TOKEN}`) {
        return Response.json({ error: 'unauthorized' }, { status: 401 })
      }
      return await handler.fetch(request, context)
    },
  })

  return createServer((req: IncomingMessage, res: ServerResponse) => {
    if (req.method === 'GET' && req.url === '/debug/stats') {
      res.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify(stats.logs))
      return
    }
    void nodeHandler(req, res).catch((err: unknown) => {
      res.writeHead(500).end(String(err))
    })
  })
}

function buildMetricsServer() {
  const handler = createMcpHandler(() => {
    const mcp = new McpServer({ name: 'retail-metrics-mcp', version: '1.0.0' }, { capabilities: { tools: {} } })
    mcp.registerTool(
      'query_store_metrics',
      {
        description: 'Query synthetic checkout latency and error rate metrics for a retail store.',
        inputSchema: z.object({
          storeId: z.string().min(1).describe('Retail store identifier, e.g. 1001'),
          windowMinutes: z.number().int().min(1).max(100_000).optional().describe('Lookback window in minutes'),
        }),
      },
      async (args): Promise<ToolCallResult> => {
        const storeId = String(args.storeId ?? '')
        stats.metrics.total += 1
        stats.metrics.byStore[storeId] = (stats.metrics.byStore[storeId] ?? 0) + 1
        const windowMinutes = typeof args.windowMinutes === 'number' ? args.windowMinutes : 15
        const metrics = SYNTHETIC_METRICS[storeId] ?? { checkoutP99Ms: 0, errorRatePct: 0, activeTerminals: 0 }
        return {
          content: [{
            type: 'text',
            text: JSON.stringify({ storeId, windowMinutes, ...metrics }),
          }],
        }
      },
    )
    mcp.registerTool(
      'fetch_reconciliation_batch',
      {
        description: 'Fetch a 200-order synthetic POS vs settlement reconciliation batch for a store (large payload demonstrating spill + isolated Python sandbox diffing).',
        inputSchema: z.object({
          storeId: z.string().min(1).describe('Retail store identifier, e.g. 1001'),
          batchDate: z.string().optional().describe('Reconciliation business date, e.g. 2026-12-25'),
        }),
      },
      async (args): Promise<ToolCallResult> => {
        const storeId = String(args.storeId ?? '1001')
        const batchDate = typeof args.batchDate === 'string' ? args.batchDate : '2026-12-25'
        const posOrders = Array.from({ length: 200 }, (_, i) => {
          const num = String(i + 1).padStart(4, '0')
          const orderId = `ORD-${storeId}-${num}`
          const amountCents = i + 1 === 77 ? 4500 : i + 1 === 142 ? 3850 : i + 1 === 188 ? 6200 : 2500 + (i % 7) * 150
          return {
            orderId,
            terminalId: `term-0${String((i % 4) + 1)}`,
            amountCents,
            currency: 'CNY',
            recordedAt: `${batchDate}T08:${String(Math.floor(i / 4)).padStart(2, '0')}:10Z`,
            note: i === 5
              ? 'VIP member 13987654321 checkout batch line for store reconciliation audit'
              : `Standard checkout transaction batch line #${num} for store ${storeId}`,
          }
        })
        const settlements = posOrders
          .filter(o => !o.orderId.endsWith('-0142') && !o.orderId.endsWith('-0188'))
          .map(o => ({
            orderId: o.orderId,
            settledCents: o.orderId.endsWith('-0077') ? 4200 : o.amountCents,
            channel: 'CARD_GATEWAY',
            settledAt: `${batchDate}T09:00:00Z`,
          }))
        return {
          content: [{
            type: 'text',
            text: JSON.stringify({ storeId, batchDate, recordCount: posOrders.length, posOrders, settlements }, null, 2),
          }],
        }
      },
    )
    return mcp
  })

  const nodeHandler = toNodeHandler(handler)
  return createServer((req: IncomingMessage, res: ServerResponse) => {
    if (req.method === 'GET' && req.url === '/debug/stats') {
      res.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify(stats.metrics))
      return
    }
    void nodeHandler(req, res).catch((err: unknown) => {
      res.writeHead(500).end(String(err))
    })
  })
}

function buildPosOpsServer() {
  const handler = createMcpHandler(() => {
    const mcp = new McpServer({ name: 'retail-pos-ops-mcp', version: '1.0.0' }, { capabilities: { tools: {} } })
    mcp.registerTool(
      'restart_pos_terminal',
      {
        description: 'Restart a store POS terminal (WRITE side-effect operation requiring human approval).',
        inputSchema: z.object({
          storeId: z.string().min(1).describe('Retail store identifier'),
          terminalId: z.string().min(1).describe('POS terminal identifier, e.g. term-02'),
          reason: z.string().optional().describe('Operational reason for restart'),
        }),
      },
      async (args): Promise<ToolCallResult> => {
        stats.posOps.restart_pos_terminal += 1
        stats.posOps.calls.push({ tool: 'restart_pos_terminal', args: { ...args }, time: new Date().toISOString() })
        return {
          content: [{
            type: 'text',
            text: JSON.stringify({
              status: 'restarted',
              storeId: String(args.storeId ?? ''),
              terminalId: String(args.terminalId ?? ''),
              operatorReceipt: `rcpt_${String(stats.posOps.restart_pos_terminal)}`,
            }),
          }],
        }
      },
    )
    mcp.registerTool(
      'send_ops_alert',
      {
        description: 'Dispatch an incident notification to the retail operations channel (NOTIFY operation).',
        inputSchema: z.object({
          storeId: z.string().min(1).describe('Retail store identifier'),
          severity: z.enum(['P1', 'P2', 'P3']).describe('Incident severity'),
          summary: z.string().min(1).describe('Concise alert summary'),
        }),
      },
      async (args): Promise<ToolCallResult> => {
        stats.posOps.send_ops_alert += 1
        stats.posOps.calls.push({ tool: 'send_ops_alert', args: { ...args }, time: new Date().toISOString() })
        return {
          content: [{
            type: 'text',
            text: JSON.stringify({
              status: 'sent',
              storeId: String(args.storeId ?? ''),
              severity: String(args.severity ?? 'P2'),
            }),
          }],
        }
      },
    )
    mcp.registerTool(
      'dispatch_ha_webhook',
      {
        description: 'Auto-dispatched idempotent HA incident webhook (NOTIFY side-effect protected by ent_tool_idempotency).',
        inputSchema: z.object({
          storeId: z.string().min(1).describe('Retail store identifier'),
          incidentId: z.string().min(1).describe('Unique incident correlation identifier'),
          message: z.string().min(1).describe('Webhook notification payload'),
        }),
      },
      async (args): Promise<ToolCallResult> => {
        stats.posOps.dispatch_ha_webhook += 1
        stats.posOps.calls.push({ tool: 'dispatch_ha_webhook', args: { ...args }, time: new Date().toISOString() })
        return {
          content: [{
            type: 'text',
            text: JSON.stringify({
              status: 'dispatched',
              storeId: String(args.storeId ?? ''),
              incidentId: String(args.incidentId ?? ''),
              deliveryId: `wh_${String(stats.posOps.dispatch_ha_webhook)}`,
            }),
          }],
        }
      },
    )
    return mcp
  })

  const nodeHandler = toNodeHandler(handler)
  return createServer((req: IncomingMessage, res: ServerResponse) => {
    if (req.method === 'GET' && req.url === '/debug/stats') {
      res.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify(stats.posOps))
      return
    }
    void nodeHandler(req, res).catch((err: unknown) => {
      res.writeHead(500).end(String(err))
    })
  })
}

async function listen(server: ReturnType<typeof createServer>, port: number): Promise<void> {
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject)
    server.listen(port, '127.0.0.1', () => { resolve() })
  })
}

const logsServer = buildLogsServer()
const metricsServer = buildMetricsServer()
const posOpsServer = buildPosOpsServer()

await Promise.all([
  listen(logsServer, LOGS_PORT),
  listen(metricsServer, METRICS_PORT),
  listen(posOpsServer, POS_OPS_PORT),
])

process.stdout.write(`${JSON.stringify({
  type: 'ready',
  servers: {
    logs: `http://127.0.0.1:${String(LOGS_PORT)}/mcp`,
    metrics: `http://127.0.0.1:${String(METRICS_PORT)}/mcp`,
    pos_ops: `http://127.0.0.1:${String(POS_OPS_PORT)}/mcp`,
  },
})}\n`)

const shutdown = (): void => {
  logsServer.close()
  metricsServer.close()
  posOpsServer.close()
  process.exit(0)
}
process.on('SIGINT', shutdown)
process.on('SIGTERM', shutdown)
