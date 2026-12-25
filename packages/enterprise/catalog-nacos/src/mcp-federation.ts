/** Multi-MCP Streamable HTTP federation with session-frozen tool catalogs and namespace isolation. */

import { createHash } from 'node:crypto'
import { Context, Service } from '@deepseek-ai/cordis'
import { Client, StreamableHTTPClientTransport, type Tool } from '@modelcontextprotocol/client'
import type { ToolDefinition } from '@deepseek-ai/dsh-tools'
import {
  EnterpriseError,
  type FrozenMcpSnapshot,
  type FrozenMcpToolSummary,
  type McpBindingSelection,
} from '@dsh-enterprise/core'
import type { SensitiveMcpServer } from './catalog.ts'

/** Limits applied during multi-MCP tool discovery. */
export interface McpFederationLimits {
  readonly discoveryTimeoutMs: number
  readonly maxToolsPerServer: number
  readonly maxTotalToolsPerSession: number
  readonly maxSchemaBytes: number
}

/** Frozen multi-MCP binding staged for one session. */
export interface FrozenMcpFederationBinding {
  readonly snapshots: readonly FrozenMcpSnapshot[]
  readonly toolNames: readonly string[]
  install(agentCtx: Context): () => Promise<void>
  close(): Promise<void>
}

interface DiscoveredServerConnection {
  readonly serverRef: string
  readonly snapshot: FrozenMcpSnapshot
  readonly tools: readonly ToolDefinition[]
  close(): Promise<void>
}

const MAX_PUBLIC_TOOL_NAME = 64

/**
 * Build a deterministic server-qualified tool name (`mcp__<serverRef>__<rawName>`).
 * Keeps names within the 64-char DeepSeek/OpenAI function-name limit with hash disambiguation.
 */
export function qualifyMcpToolName(serverRef: string, rawName: string): string {
  const safeServer = serverRef.replace(/[^A-Za-z0-9_-]/gu, '_')
  const safeRaw = rawName.replace(/[^A-Za-z0-9_-]/gu, '_')
  const base = `mcp__${safeServer}__${safeRaw}`
  if (base.length <= MAX_PUBLIC_TOOL_NAME) return base
  const suffix = createHash('sha256').update(`${serverRef}\u0000${rawName}`).digest('hex').slice(0, 8)
  return `${base.slice(0, MAX_PUBLIC_TOOL_NAME - 9)}_${suffix}`
}

declare module '@deepseek-ai/cordis' {
  interface Context {
    enterpriseMcp: EnterpriseMcpFederation
  }
}

/** Discovers, validates, and freezes multiple Streamable HTTP MCP servers per session. */
export class EnterpriseMcpFederation extends Service {
  static inject = ['enterpriseCatalog']

  constructor(ctx: Context, private readonly limits: McpFederationLimits) {
    super(ctx, 'enterpriseMcp')
  }

  /**
   * Resolve and freeze all selected MCP servers in parallel.
   * Rolls back all opened connections if any server fails discovery or validation.
   */
  async freeze(
    selections: readonly McpBindingSelection[],
    signal?: AbortSignal,
  ): Promise<FrozenMcpFederationBinding> {
    if (selections.length === 0) {
      return {
        snapshots: [],
        toolNames: [],
        install: () => async () => {},
        close: () => Promise.resolve(),
      }
    }

    const seenRefs = new Set<string>()
    const resolvedServers: SensitiveMcpServer[] = []
    const generations = this.ctx.enterpriseCatalog.generations
    for (const sel of selections) {
      if (seenRefs.has(sel.serverRef)) {
        throw new EnterpriseError('PROFILE_INPUT_INVALID', `Duplicate MCP server binding "${sel.serverRef}"`, false)
      }
      seenRefs.add(sel.serverRef)
      const record = generations.mcpBinding(sel.serverRef, sel.configVersion)
      if (record === undefined) {
        if (!generations.hasMcpServer(sel.serverRef)) {
          throw new EnterpriseError('MCP_SERVER_NOT_FOUND', `MCP server "${sel.serverRef}" is unavailable`, false)
        }
        throw new EnterpriseError(
          'CATALOG_VERSION_MISMATCH',
          `MCP server "${sel.serverRef}" version "${sel.configVersion}" is unavailable`,
          false,
        )
      }
      resolvedServers.push(record)
    }

    const settled = await Promise.allSettled(
      resolvedServers.map(server => this.discoverOne(server, signal)),
    )
    const connections: DiscoveredServerConnection[] = []
    let firstError: unknown
    for (const item of settled) {
      if (item.status === 'fulfilled') connections.push(item.value)
      else firstError ??= item.reason
    }
    if (firstError !== undefined) {
      await Promise.allSettled(connections.map(conn => conn.close()))
      if (firstError instanceof EnterpriseError) throw firstError
      throw new EnterpriseError('MCP_DISCOVERY_FAILED', 'One or more MCP servers failed tool discovery', true)
    }

    const totalTools = connections.reduce((sum, conn) => sum + conn.tools.length, 0)
    if (totalTools > this.limits.maxTotalToolsPerSession) {
      await Promise.allSettled(connections.map(conn => conn.close()))
      throw new EnterpriseError(
        'PROFILE_INPUT_INVALID',
        `Combined MCP tool count (${String(totalTools)}) exceeds session limit (${String(this.limits.maxTotalToolsPerSession)})`,
        false,
      )
    }

    const allTools: ToolDefinition[] = []
    const seenToolNames = new Set<string>()
    for (const conn of connections) {
      for (const tool of conn.tools) {
        if (seenToolNames.has(tool.name)) {
          await Promise.allSettled(connections.map(c => c.close()))
          throw new EnterpriseError('MCP_DISCOVERY_FAILED', `Duplicate qualified MCP tool "${tool.name}"`, false)
        }
        seenToolNames.add(tool.name)
        allTools.push(tool)
      }
    }

    let closed = false
    const closeAll = async (): Promise<void> => {
      if (closed) return
      closed = true
      await Promise.allSettled(connections.map(conn => conn.close()))
    }

    return {
      snapshots: Object.freeze(connections.map(c => c.snapshot)),
      toolNames: Object.freeze(allTools.map(t => t.name)),
      close: closeAll,
      install: (agentCtx: Context): (() => Promise<void>) => {
        const disposers = allTools.map(tool => agentCtx.tools.register(tool))
        return async () => {
          for (const dispose of disposers.reverse()) dispose()
          await closeAll()
        }
      },
    }
  }

  private async discoverOne(
    server: SensitiveMcpServer,
    signal?: AbortSignal,
  ): Promise<DiscoveredServerConnection> {
    const client = new Client({ name: 'dsh-enterprise-runtime', version: '0.1.0' })
    const transport = new StreamableHTTPClientTransport(new URL(server.url), {
      requestInit: { headers: { ...server.authHeaders } },
    })
    const timeoutSignal = AbortSignal.timeout(Math.min(server.connectTimeoutMs, this.limits.discoveryTimeoutMs))
    const combinedSignal = signal === undefined ? timeoutSignal : AbortSignal.any([signal, timeoutSignal])

    try {
      await withAbort(client.connect(transport), combinedSignal, `MCP connect timed out for "${server.serverRef}"`)
      const listed = await withAbort(
        client.listTools(),
        combinedSignal,
        `MCP listTools timed out for "${server.serverRef}"`,
      )
      const rawTools = listed.tools
      if (rawTools.length > this.limits.maxToolsPerServer) {
        throw new EnterpriseError(
          'PROFILE_INPUT_INVALID',
          `MCP server "${server.serverRef}" exposes ${String(rawTools.length)} tools (max ${String(this.limits.maxToolsPerServer)})`,
          false,
        )
      }

      const tools: ToolDefinition[] = []
      const summaries: FrozenMcpToolSummary[] = []
      const sortedRaw = [...rawTools].sort((a, b) => a.name.localeCompare(b.name))
      for (const rawTool of sortedRaw) {
        const schema = normalizeInputSchema(rawTool, server.serverRef, this.limits.maxSchemaBytes)
        const publicName = qualifyMcpToolName(server.serverRef, rawTool.name)
        const description = rawTool.description?.trim() || `Invoke ${rawTool.name} on MCP server ${server.serverRef}`
        summaries.push(Object.freeze({ publicName, rawName: rawTool.name, description }))
        tools.push(buildToolDefinition(server, client, publicName, rawTool.name, description, schema))
      }

      const connectionConfigurationHash = createHash('sha256').update(JSON.stringify({
        serverRef: server.serverRef,
        configVersion: server.configVersion,
        transport: server.transport,
      })).digest('hex')

      const toolCatalogHash = createHash('sha256').update(JSON.stringify(
        sortedRaw.map(t => ({ name: t.name, description: t.description ?? '', inputSchema: t.inputSchema })),
      )).digest('hex')

      const snapshot: FrozenMcpSnapshot = Object.freeze({
        serverRef: server.serverRef,
        configVersion: server.configVersion,
        connectionConfigurationHash,
        toolCatalogHash,
        toolCount: tools.length,
        tools: Object.freeze(summaries),
      })

      return {
        serverRef: server.serverRef,
        snapshot,
        tools: Object.freeze(tools),
        close: async () => {
          await client.close().catch(() => undefined)
        },
      }
    } catch (error) {
      await client.close().catch(() => undefined)
      if (error instanceof EnterpriseError) throw error
      throw new EnterpriseError('MCP_DISCOVERY_FAILED', `Failed to discover tools on MCP server "${server.serverRef}"`, true)
    }
  }
}

function normalizeInputSchema(tool: Tool, serverRef: string, maxSchemaBytes: number): Record<string, unknown> {
  const raw: unknown = tool.inputSchema
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw) || !('type' in raw) || raw.type !== 'object') {
    throw new EnterpriseError(
      'MCP_DISCOVERY_FAILED',
      `MCP tool "${serverRef}/${tool.name}" exposes a non-object inputSchema`,
      false,
    )
  }
  const cloned = structuredClone(raw) as Record<string, unknown>
  delete cloned.$schema
  const serialized = JSON.stringify(cloned)
  if (Buffer.byteLength(serialized, 'utf8') > maxSchemaBytes) {
    throw new EnterpriseError(
      'PROFILE_INPUT_INVALID',
      `MCP tool "${serverRef}/${tool.name}" input schema exceeds ${String(maxSchemaBytes)} bytes`,
      false,
    )
  }
  return cloned
}

function buildToolDefinition(
  server: SensitiveMcpServer,
  client: Client,
  publicName: string,
  rawName: string,
  description: string,
  parameters: Record<string, unknown>,
): ToolDefinition {
  return {
    name: publicName,
    description,
    parameters,
    output: {
      schema: {},
      render: (_args, value) => [{ type: 'text', text: typeof value === 'string' ? value : JSON.stringify(value) }],
    },
    async execute(args, exec): Promise<unknown> {
      const timeout = AbortSignal.timeout(server.toolCallTimeoutMs)
      const combined = AbortSignal.any([exec.signal, timeout])
      try {
        const callArgs = typeof args === 'object' && args !== null ? (args as Record<string, unknown>) : {}
        const result = await withAbort(
          client.callTool({ name: rawName, arguments: callArgs }),
          combined,
          `MCP tool "${publicName}" timed out`,
        )
        const content = Array.isArray(result.content) ? result.content : []
        const textParts: string[] = []
        for (const item of content) {
          if (item.type === 'text' && typeof item.text === 'string') textParts.push(item.text)
        }
        if (result.isError === true) {
          throw new Error(sanitizeMcpMessage(textParts.join('\n') || `MCP tool ${publicName} returned an error`, server))
        }
        if (result.structuredContent !== undefined) return result.structuredContent
        if (textParts.length === 1) return textParts[0]
        if (textParts.length > 1) return textParts.join('\n')
        return content
      } catch (error) {
        const rawMsg = error instanceof Error ? error.message : 'MCP tool call failed'
        throw new Error(sanitizeMcpMessage(rawMsg, server))
      }
    },
    presentCall: () => ({ card: 'generic', title: `${server.serverRef}: ${rawName}`, kind: 'other' }),
  }
}

function sanitizeMcpMessage(message: string, server: SensitiveMcpServer): string {
  let clean = message.replaceAll(server.url, '[mcp-endpoint]')
  for (const val of Object.values(server.authHeaders)) {
    if (val.length > 0) clean = clean.replaceAll(val, '[redacted]')
  }
  return clean
}

async function withAbort<T>(promise: Promise<T>, signal: AbortSignal, timeoutMessage: string): Promise<T> {
  if (signal.aborted) throw new Error(timeoutMessage)
  return await new Promise<T>((resolve, reject) => {
    const onAbort = (): void => { reject(new Error(timeoutMessage)) }
    signal.addEventListener('abort', onAbort, { once: true })
    promise.then(
      (value) => { signal.removeEventListener('abort', onAbort); resolve(value) },
      (error: unknown) => { signal.removeEventListener('abort', onAbort); reject(error instanceof Error ? error : new Error(String(error))) },
    )
  })
}
