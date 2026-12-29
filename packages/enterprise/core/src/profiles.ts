/** Declarative multi-scenario Profile specifications and extensible ProfileRegistry service. */

import { Context, Service } from '@deepseek-ai/cordis'
import { z } from 'zod'
import { EnterpriseError } from './errors.ts'
import type { PrincipalType } from './tenant.ts'

/** Output contract declared by a Profile. */
export type ProfileOutputSpec =
  | { readonly mode: 'free_text' }
  | {
    readonly mode: 'structured_tool'
    readonly toolName: string
    readonly description: string
    readonly parameters: Readonly<Record<string, unknown>>
    readonly validate: (args: unknown) => Record<string, unknown>
  }

/** Complete declarative specification for one enterprise Agent scenario. */
export interface ProfileSpec {
  /** Stable scenario identifier (e.g. `ops_rca`, `eval_runner`, `ops_patrol`). */
  readonly id: string
  /** Semantic version frozen into each session snapshot. */
  readonly version: string
  /** Human-readable summary exposed in `/v1/capabilities`. */
  readonly description: string
  /** Base system prompt injected into the scoped Agent context. */
  readonly systemPrompt: string
  /** Principal types permitted to create sessions with this Profile. */
  readonly allowedPrincipalTypes: readonly PrincipalType[]
  /** Multi-MCP federation policy for this Profile. */
  readonly mcp: {
    readonly mode: 'none' | 'optional' | 'required'
    readonly maxServers: number
    readonly allowedServerRefs?: readonly string[]
  }
  /** Output contract enforced on Turn completion. */
  readonly output: ProfileOutputSpec
  /** Per-turn execution safeguards. */
  readonly limits: {
    readonly maxStepsPerTurn: number
  }
  /** Memory isolation settings (consumed by Slice 3 Ops Memory). */
  readonly memory: {
    readonly readEnabled: boolean
    readonly writeEnabled: boolean
  }
  /** Sandbox execution policy (consumed by Slice 3 Docker Sandbox). */
  readonly sandbox: {
    readonly enabled: boolean
  }
  /** Optional progressive Skill catalog policy (defaults to enabled when omitted). */
  readonly skills?: {
    readonly enabled: boolean
  }
}

/** Public sanitized summary of a registered Profile for `/v1/capabilities`. */
export interface PublicProfileSummary {
  readonly id: string
  readonly version: string
  readonly description: string
  readonly allowedPrincipalTypes: readonly PrincipalType[]
  readonly mcpMode: 'none' | 'optional' | 'required'
  readonly maxMcpServers: number
  readonly outputMode: 'free_text' | 'structured_tool'
  readonly sandboxEnabled: boolean
  readonly memoryEnabled: boolean
}

const evalResultSchema = z.object({
  verdict: z.enum(['pass', 'fail', 'needs_human']),
  confidence: z.number().min(0).max(1),
  summary: z.string().min(1),
  evidence: z.array(z.string()).default([]),
  metrics: z.record(z.string(), z.unknown()).optional(),
}).strict()

/** JSON Schema for the `eval_runner` structured output tool. */
export const EVAL_RESULT_PARAMETERS: Readonly<Record<string, unknown>> = Object.freeze({
  type: 'object',
  required: ['verdict', 'confidence', 'summary', 'evidence'],
  properties: {
    verdict: { type: 'string', enum: ['pass', 'fail', 'needs_human'] },
    confidence: { type: 'number', minimum: 0, maximum: 1 },
    summary: { type: 'string' },
    evidence: { type: 'array', items: { type: 'string' } },
    metrics: { type: 'object', additionalProperties: true },
  },
  additionalProperties: false,
})

/** Default enterprise Profiles covering interactive RCA, offline Evaluation, and automated Patrol. */
export const BUILTIN_PROFILES: readonly ProfileSpec[] = Object.freeze([
  Object.freeze({
    id: 'ops_rca',
    version: '1.0.0',
    description: 'Interactive root-cause analysis assistant with multi-MCP observability tools and isolated Python sandbox.',
    systemPrompt: [
      'You are an enterprise operations root-cause analysis (RCA) assistant.',
      'Use the bound observability tools to gather concrete evidence before concluding.',
      'When large payloads spill to artifacts, use read_artifact or run_sandbox_python for deterministic aggregation.',
      'Cite tool findings accurately and never fabricate metrics, log lines, or actions.',
    ].join(' '),
    allowedPrincipalTypes: Object.freeze(['human', 'service'] as const),
    mcp: Object.freeze({ mode: 'optional' as const, maxServers: 8 }),
    output: Object.freeze({ mode: 'free_text' as const }),
    limits: Object.freeze({ maxStepsPerTurn: 40 }),
    memory: Object.freeze({ readEnabled: true, writeEnabled: false }),
    sandbox: Object.freeze({ enabled: true }),
    skills: Object.freeze({ enabled: true }),
  }),
  Object.freeze({
    id: 'eval_runner',
    version: '1.0.0',
    description: 'Deterministic offline evaluation runner with isolated context and structured verdict output.',
    systemPrompt: [
      'You are an automated evaluation runner.',
      'Evaluate the provided case objectively using only the bound tools and input context.',
      'You MUST call submit_eval_result with the authoritative verdict, confidence, summary, and evidence before ending your turn.',
    ].join(' '),
    allowedPrincipalTypes: Object.freeze(['service', 'human'] as const),
    mcp: Object.freeze({ mode: 'optional' as const, maxServers: 4 }),
    output: Object.freeze({
      mode: 'structured_tool' as const,
      toolName: 'submit_eval_result',
      description: 'Submit the authoritative structured evaluation verdict. Required for the turn to succeed.',
      parameters: EVAL_RESULT_PARAMETERS,
      validate: (args: unknown): Record<string, unknown> => evalResultSchema.parse(args),
    }),
    limits: Object.freeze({ maxStepsPerTurn: 12 }),
    memory: Object.freeze({ readEnabled: false, writeEnabled: false }),
    sandbox: Object.freeze({ enabled: false }),
    skills: Object.freeze({ enabled: false }),
  }),
  Object.freeze({
    id: 'ops_patrol',
    version: '1.0.0',
    description: 'Automated probe-triggered store patrol and reconciliation agent with network-isolated Docker sandbox and Ops Memory.',
    systemPrompt: [
      'You are an automated retail operations patrol and reconciliation agent.',
      'Deterministic probes have already detected an anomaly or triggered break-glass escalation.',
      'Fetch governed data via MCP tools, offload large batches to artifacts, and run deterministic Python scripts in the network-isolated sandbox to compute exact discrepancies.',
      'Produce a concise, evidence-backed incident summary ready for human SRE takeover.',
    ].join(' '),
    allowedPrincipalTypes: Object.freeze(['service'] as const),
    mcp: Object.freeze({ mode: 'optional' as const, maxServers: 8 }),
    output: Object.freeze({ mode: 'free_text' as const }),
    limits: Object.freeze({ maxStepsPerTurn: 40 }),
    memory: Object.freeze({ readEnabled: true, writeEnabled: true }),
    sandbox: Object.freeze({ enabled: true }),
    skills: Object.freeze({ enabled: true }),
  }),
])

declare module '@deepseek-ai/cordis' {
  interface Context {
    enterpriseProfiles: ProfileRegistry
  }
}

/** Extensible registry of declarative enterprise scenario Profiles (`ctx.enterpriseProfiles`). */
export class ProfileRegistry extends Service {
  private readonly profiles = new Map<string, ProfileSpec>()

  constructor(ctx: Context, initialProfiles: readonly ProfileSpec[] = BUILTIN_PROFILES) {
    super(ctx, 'enterpriseProfiles')
    for (const profile of initialProfiles) {
      this.profiles.set(profile.id, profile)
    }
  }

  /**
   * Register one declarative Profile with effect-scoped disposal.
   * @param profile - complete declarative profile specification.
   * @returns disposer removing this registration.
   */
  register(profile: ProfileSpec): () => void {
    if (this.profiles.has(profile.id)) {
      throw new Error(`Profile "${profile.id}" is already registered`)
    }
    this.profiles.set(profile.id, profile)
    const dispose = this.ctx.effect(() => () => {
      if (this.profiles.get(profile.id) === profile) this.profiles.delete(profile.id)
    }, `enterprise-profile:${profile.id}`)
    return () => { void dispose() }
  }

  /**
   * Look up one registered Profile by id.
   * @param profileId - profile identifier.
   * @returns matching specification.
   * @throws {EnterpriseError} with `PROFILE_NOT_FOUND` when absent.
   */
  require(profileId: string): ProfileSpec {
    const profile = this.profiles.get(profileId)
    if (profile === undefined) {
      throw new EnterpriseError('PROFILE_NOT_FOUND', `Profile "${profileId}" is not registered`, false)
    }
    return profile
  }

  /** Return sanitized summaries of all registered Profiles in registration order. */
  listPublic(): readonly PublicProfileSummary[] {
    return [...this.profiles.values()].map(profile => Object.freeze({
      id: profile.id,
      version: profile.version,
      description: profile.description,
      allowedPrincipalTypes: profile.allowedPrincipalTypes,
      mcpMode: profile.mcp.mode,
      maxMcpServers: profile.mcp.maxServers,
      outputMode: profile.output.mode,
      sandboxEnabled: profile.sandbox.enabled,
      memoryEnabled: profile.memory.readEnabled || profile.memory.writeEnabled,
    }))
  }
}
