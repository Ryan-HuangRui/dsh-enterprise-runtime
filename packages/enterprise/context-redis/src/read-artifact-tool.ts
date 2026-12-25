/** Model-facing `read_artifact` tool for slicing session-owned Redis spill artifacts safely. */

import type { ToolDefinition } from '@deepseek-ai/dsh-tools'
import type { RedisSpillStore } from './spill-store.ts'

/** Parameters JSON Schema for the `read_artifact` tool. */
export const READ_ARTIFACT_PARAMETERS: Readonly<Record<string, unknown>> = Object.freeze({
  type: 'object',
  required: ['locator'],
  properties: {
    locator: {
      type: 'string',
      description: 'Opaque artifact locator returned by spill storage (e.g. artifact://ses_.../art_.../file.txt).',
    },
    offsetLines: {
      type: 'integer',
      minimum: 0,
      description: 'Zero-based starting line offset (default 0).',
    },
    limitLines: {
      type: 'integer',
      minimum: 1,
      maximum: 500,
      description: 'Maximum lines to return in one read (default 80).',
    },
    grepPattern: {
      type: 'string',
      description: 'Optional case-insensitive substring filter applied before slicing.',
    },
  },
  additionalProperties: false,
})

/**
 * Create a session-scoped `read_artifact` tool bound exclusively to `sessionId`.
 * Attempts to read another session's artifact fail closed with `FORBIDDEN_ARTIFACT`.
 */
export function createReadArtifactTool(
  spillStore: RedisSpillStore,
  sessionId: string,
  maxBytes: number,
): ToolDefinition {
  return {
    name: 'read_artifact',
    description: 'Read a bounded line slice (with optional substring filter) from a spilled artifact owned by the current session.',
    parameters: READ_ARTIFACT_PARAMETERS,
    output: {
      schema: {},
      render: (_args, value) => [{ type: 'text', text: typeof value === 'string' ? value : JSON.stringify(value) }],
    },
    async execute(rawArgs): Promise<unknown> {
      const args = typeof rawArgs === 'object' && rawArgs !== null ? (rawArgs as Record<string, unknown>) : {}
      const locator = typeof args.locator === 'string' ? args.locator : ''
      if (locator.length === 0) throw new Error('locator is required')
      const offsetLines = typeof args.offsetLines === 'number' ? args.offsetLines : undefined
      const limitLines = typeof args.limitLines === 'number' ? args.limitLines : undefined
      const grepPattern = typeof args.grepPattern === 'string' ? args.grepPattern : undefined
      return await spillStore.readArtifactSlice(sessionId, locator, {
        ...(offsetLines === undefined ? {} : { offsetLines }),
        ...(limitLines === undefined ? {} : { limitLines }),
        ...(grepPattern === undefined ? {} : { grepPattern }),
        maxBytes,
      })
    },
    presentCall: (rawArgs) => {
      const args = typeof rawArgs === 'object' && rawArgs !== null ? (rawArgs as Record<string, unknown>) : {}
      return {
        card: 'generic',
        title: `read_artifact: ${typeof args.locator === 'string' ? args.locator : 'artifact'}`,
        kind: 'read',
      }
    },
  }
}
