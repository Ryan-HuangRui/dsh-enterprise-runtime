#!/usr/bin/env node
/**
 * Dual synthetic Streamable HTTP MCP servers for Slice 1 multi-MCP federation verification:
 * - Server 1 (`logs`, default :19001/mcp): requires Bearer token, exposes `search_store_logs`
 * - Server 2 (`metrics`, default :19002/mcp): exposes `query_store_metrics`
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
    string: () => { min: (n: number) => { describe: (s: string) => unknown } }
    enum: (vals: readonly string[]) => { optional: () => { describe: (s: string) => unknown } }
    number: () => { int: () => { min: (n: number) => { max: (n: number) => { optional: () => { describe: (s: string) => unknown } } } } }
  }
}

const LOGS_PORT = Number(process.env.ENT_LAB_LOGS_MCP_PORT ?? '19001')
const METRICS_PORT = Number(process.env.ENT_LAB_METRICS_MCP_PORT ?? '19002')
const LOGS_TOKEN = process.env.ENT_LAB_LOGS_MCP_TOKEN ?? 'ent-local-mcp-logs-token'

const SYNTHETIC_LOGS: Readonly<Record<string, readonly { ts: string; level: string; code: string; msg: string }[]>> = {
  '1001': [
    { ts: '2026-12-25T07:01:12Z', level: 'ERROR', code: 'POS_SYNC_TIMEOUT', msg: 'Store 1001 terminal-02 order batch sync timed out after 5000ms' },
    { ts: '2026-12-25T07:01:45Z', level: 'WARN', code: 'POS_RETRY_OK', msg: 'Store 1001 terminal-02 recovered on retry #2' },
  ],
  '1002': [
    { ts: '2026-12-25T07:02:10Z', level: 'INFO', code: 'POS_HEALTHY', msg: 'Store 1002 checkout pipeline healthy' },
  ],
}

const SYNTHETIC_METRICS: Readonly<Record<string, { checkoutP99Ms: number; errorRatePct: number; activeTerminals: number }>> = {
  '1001': { checkoutP99Ms: 1420, errorRatePct: 2.4, activeTerminals: 4 },
  '1002': { checkoutP99Ms: 185, errorRatePct: 0.05, activeTerminals: 6 },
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
        }),
      },
      async (args): Promise<ToolCallResult> => {
        const storeId = String(args.storeId ?? '')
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
          windowMinutes: z.number().int().min(1).max(1440).optional().describe('Lookback window in minutes'),
        }),
      },
      async (args): Promise<ToolCallResult> => {
        const storeId = String(args.storeId ?? '')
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
    return mcp
  })

  const nodeHandler = toNodeHandler(handler)
  return createServer((req: IncomingMessage, res: ServerResponse) => {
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

await Promise.all([
  listen(logsServer, LOGS_PORT),
  listen(metricsServer, METRICS_PORT),
])

process.stdout.write(`${JSON.stringify({
  type: 'ready',
  servers: {
    logs: `http://127.0.0.1:${String(LOGS_PORT)}/mcp`,
    metrics: `http://127.0.0.1:${String(METRICS_PORT)}/mcp`,
  },
})}\n`)

const shutdown = (): void => {
  logsServer.close()
  metricsServer.close()
  process.exit(0)
}
process.on('SIGINT', shutdown)
process.on('SIGTERM', shutdown)
