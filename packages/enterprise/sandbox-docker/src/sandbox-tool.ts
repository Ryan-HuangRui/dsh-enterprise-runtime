/** Model-facing `run_sandbox_python` tool executing deterministic scripts in a network-isolated Docker container. */

import type { ToolDefinition } from '@deepseek-ai/dsh-tools'
import type { SandboxExecutor } from './docker-sandbox.ts'

/** Parameters JSON Schema for the `run_sandbox_python` tool. */
export const RUN_SANDBOX_PYTHON_PARAMETERS: Readonly<Record<string, unknown>> = Object.freeze({
  type: 'object',
  required: ['script'],
  properties: {
    script: {
      type: 'string',
      description: 'Python 3 script to execute inside the network-isolated (--network=none) read-only sandbox container. Mounted session artifacts appear under /workspace/input/ and are indexed in /workspace/input/manifest.json.',
    },
    artifactLocators: {
      type: 'array',
      items: { type: 'string' },
      description: 'Optional session-owned artifact:// locators to mount read-only at /workspace/input/.',
    },
    timeoutMs: {
      type: 'integer',
      minimum: 500,
      maximum: 120_000,
      description: 'Optional execution timeout override (bounded by runtime max timeout).',
    },
  },
  additionalProperties: false,
})

/**
 * Create a session-scoped `run_sandbox_python` tool bound to `sessionId` and `sandbox`.
 * Only mounted for Profiles with `profile.sandbox.enabled === true`.
 */
export function createRunSandboxPythonTool(
  sandbox: SandboxExecutor,
  sessionId: string,
): ToolDefinition {
  return {
    name: 'run_sandbox_python',
    description: 'Run a deterministic Python 3 analysis or reconciliation script inside a network-isolated (--network=none, --read-only, non-root) ephemeral container with optional read-only mounted session artifacts.',
    parameters: RUN_SANDBOX_PYTHON_PARAMETERS,
    output: {
      schema: {},
      render: (_args, value) => [{ type: 'text', text: typeof value === 'string' ? value : JSON.stringify(value) }],
    },
    async execute(rawArgs, exec): Promise<unknown> {
      const args = typeof rawArgs === 'object' && rawArgs !== null ? (rawArgs as Record<string, unknown>) : {}
      const script = typeof args.script === 'string' ? args.script : ''
      const artifactLocators = Array.isArray(args.artifactLocators)
        ? args.artifactLocators.filter((v): v is string => typeof v === 'string')
        : []
      const timeoutMs = typeof args.timeoutMs === 'number' ? args.timeoutMs : undefined
      return await sandbox.runPython({
        sessionId,
        script,
        artifactLocators,
        ...(timeoutMs === undefined ? {} : { timeoutMs }),
        signal: exec.signal,
      })
    },
    presentCall: () => ({
      card: 'generic',
      title: 'run_sandbox_python (isolated --network=none)',
      kind: 'execute',
    }),
  }
}
