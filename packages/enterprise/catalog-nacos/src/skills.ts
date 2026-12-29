/** Enterprise curated Skill catalog over DSH `ctx.skills` with sandboxed `references/` loading. */

import { readdir, readFile, realpath, stat } from 'node:fs/promises'
import { basename, join, posix, resolve, sep } from 'node:path'
import { Context, Service } from '@deepseek-ai/cordis'
import {
  BUNDLED_SKILL_RANK,
  escapeText,
  isSkillName,
  renderSkillContent,
  type SkillCandidate,
  type SkillDefinition,
  type SkillProviderControl,
} from '@deepseek-ai/dsh-skill'
import type { ToolDefinition } from '@deepseek-ai/dsh-tools'
import { EnterpriseError, type PublicSkillSummary } from '@dsh-enterprise/core'
import yaml from 'js-yaml'
import type { EnterpriseSkillsConfig } from './schema.ts'

interface DiscoveredSkillEntry {
  readonly name: string
  readonly description: string
  readonly whenToUse: string | undefined
  readonly dir: string
  readonly body: string
  readonly references: readonly string[]
}

/** Loaded skill body and safe relative reference paths returned to an Agent. */
export interface LoadedSkillPayload {
  readonly name: string
  readonly description: string
  readonly availableReferences: readonly string[]
  readonly content: string
}

/** Sandboxed reference document read from one authorized skill's `references/` directory. */
export interface LoadedSkillReference {
  readonly skill: string
  readonly path: string
  readonly bytes: number
  readonly truncated: boolean
  readonly content: string
}

const PROVIDER_NAME = 'enterprise-skills'
const FRONTMATTER_PATTERN = /^---\r?\n([\s\S]*?)\r?\n---\r?\n?([\s\S]*)$/u
const MAX_REF_DEPTH = 4
const MAX_REF_FILES = 64

declare module '@deepseek-ai/cordis' {
  interface Context {
    enterpriseSkills: EnterpriseSkillCatalog
  }
}

/**
 * Enterprise curated Skill catalog (`ctx.enterpriseSkills`) registered on DSH native `ctx.skills`.
 * - Never scans ambient host directories (`~/.dsh`, `~/.agents`); loads only Nacos-declared roots + allowlists.
 * - Never leaks host filesystem paths in `/v1/capabilities`, `SkillDefinition`, or model-visible tool outputs.
 * - Exposes sandboxed `load_skill` and `read_skill_reference` tools (strictly confined inside `references/`).
 */
export class EnterpriseSkillCatalog extends Service {
  static inject = ['skills']

  private readonly entries = new Map<string, DiscoveredSkillEntry>()
  private readonly state: {
    config: EnterpriseSkillsConfig
    control: SkillProviderControl | undefined
  }

  constructor(ctx: Context, initialConfig: EnterpriseSkillsConfig) {
    super(ctx, 'enterpriseSkills')
    this.state = {
      config: initialConfig,
      control: undefined,
    }
    const dispose = ctx.skills.registerProvider((control) => {
      this.state.control = control
      return {
        name: PROVIDER_NAME,
        list: () => Promise.resolve(this.toCandidates()),
        get: candidate => Promise.resolve(this.toDefinition(candidate)),
      }
    })
    ctx.effect(() => dispose, 'enterprise-skills: unregister skill provider')
  }

  /** Scan configured skill roots and invalidate DSH `ctx.skills` caches. */
  async refresh(): Promise<void> {
    const next = new Map<string, DiscoveredSkillEntry>()
    if (this.state.config.enabled) {
      for (const rootSpec of this.state.config.directories) {
        const allowSet = rootSpec.allowlist === undefined ? undefined : new Set(rootSpec.allowlist)
        const discovered = await scanSkillRoot(rootSpec.path, allowSet)
        for (const item of discovered) {
          if (!next.has(item.name)) {
            next.set(item.name, item)
          }
        }
      }
    }
    this.entries.clear()
    for (const [k, v] of next) this.entries.set(k, v)
    this.state.control?.invalidate()
  }

  /** Apply a hot-reloaded `runtime.skills` configuration from Nacos and refresh catalog entries. */
  async updateConfig(nextConfig: EnterpriseSkillsConfig): Promise<void> {
    this.state.config = nextConfig
    await this.refresh()
  }

  /** Sanitized skill summaries for `/v1/capabilities` (never includes host paths). */
  listPublic(): readonly PublicSkillSummary[] {
    return [...this.entries.values()]
      .sort((a, b) => a.name.localeCompare(b.name))
      .map(entry => Object.freeze({
        name: entry.name,
        description: entry.description,
        referenceCount: entry.references.length,
      }))
  }

  /**
   * Resolve and freeze the skill names authorized for a new session.
   * Rejects unknown explicitly requested skills with `SKILL_NOT_FOUND` (404).
   */
  resolveSessionSkills(requested?: readonly string[]): readonly string[] {
    if (!this.state.config.enabled) {
      if (requested !== undefined && requested.length > 0) {
        throw new EnterpriseError('SKILL_NOT_FOUND', `Skill "${requested[0]}" is not available (skills disabled)`, false)
      }
      return Object.freeze([])
    }
    if (requested === undefined) {
      return Object.freeze([...this.entries.keys()].sort((a, b) => a.localeCompare(b)))
    }
    const deduped = [...new Set(requested)]
    for (const name of deduped) {
      if (!this.entries.has(name)) {
        throw new EnterpriseError('SKILL_NOT_FOUND', `Skill "${name}" is not available`, false)
      }
    }
    return Object.freeze(deduped.sort((a, b) => a.localeCompare(b)))
  }

  /** Build a lightweight `<available_skills>` prompt catalog for progressive disclosure. */
  buildCatalogPrompt(allowedSkills: readonly string[]): string | undefined {
    const visible = allowedSkills
      .map(name => this.entries.get(name))
      .filter((entry): entry is DiscoveredSkillEntry => entry !== undefined)
    if (visible.length === 0) return undefined

    const lines = [
      'Domain skills are available to guide accurate tool selection, query syntax, and failure handling.',
      'Before guessing query parameters or schemas for a matching domain, call `load_skill` with the exact skill name.',
      '<available_skills>',
      ...visible.map(entry =>
        `  <skill name="${escapeText(entry.name)}" references="${String(entry.references.length)}">${escapeText(entry.description)}</skill>`),
      '</available_skills>',
    ]
    return lines.join('\n')
  }

  /** Load full skill instructions via DSH native `ctx.skills.get()` with opaque resource hints. */
  async loadSkill(skillName: string, allowedSkills?: readonly string[]): Promise<LoadedSkillPayload> {
    if (allowedSkills !== undefined && !allowedSkills.includes(skillName)) {
      throw new EnterpriseError('SKILL_NOT_FOUND', `Skill "${skillName}" is not bound to this session`, false)
    }
    const entry = this.entries.get(skillName)
    if (entry === undefined) {
      throw new EnterpriseError('SKILL_NOT_FOUND', `Skill "${skillName}" was not found`, false)
    }
    const def = await this.ctx.skills.get(skillName)
    if (def === undefined) {
      throw new EnterpriseError('SKILL_NOT_FOUND', `Skill "${skillName}" could not be resolved`, false)
    }
    return {
      name: def.name,
      description: def.description,
      availableReferences: [...entry.references],
      content: renderSkillContent(def),
    }
  }

  /**
   * Read one reference file strictly inside `<skillDir>/references/`.
   * Blocks path traversal (`..`), absolute paths, non-`references/` files, and escaping symlinks.
   */
  async readReference(
    skillName: string,
    relativePath: string,
    allowedSkills?: readonly string[],
  ): Promise<LoadedSkillReference> {
    if (allowedSkills !== undefined && !allowedSkills.includes(skillName)) {
      throw new EnterpriseError('SKILL_NOT_FOUND', `Skill "${skillName}" is not bound to this session`, false)
    }
    const entry = this.entries.get(skillName)
    if (entry === undefined) {
      throw new EnterpriseError('SKILL_NOT_FOUND', `Skill "${skillName}" was not found`, false)
    }

    const normalized = validateReferenceRelativePath(relativePath)
    const refsDir = join(entry.dir, 'references')
    let realRefsDir: string
    try {
      realRefsDir = await realpath(refsDir)
    } catch {
      throw new EnterpriseError('FORBIDDEN_SKILL_REFERENCE', `Skill "${skillName}" has no readable references directory`, false)
    }

    const candidatePath = resolve(entry.dir, normalized)
    let realTarget: string
    try {
      realTarget = await realpath(candidatePath)
    } catch {
      throw new EnterpriseError('SKILL_NOT_FOUND', `Reference "${normalized}" was not found in skill "${skillName}"`, false)
    }

    if (!realTarget.startsWith(`${realRefsDir}${sep}`)) {
      throw new EnterpriseError(
        'FORBIDDEN_SKILL_REFERENCE',
        `Reference "${normalized}" resolves outside skill "${skillName}" references directory`,
        false,
      )
    }

    const targetStat = await stat(realTarget)
    if (!targetStat.isFile()) {
      throw new EnterpriseError('FORBIDDEN_SKILL_REFERENCE', `Reference "${normalized}" is not a regular file`, false)
    }

    const rawBuffer = await readFile(realTarget)
    const maxBytes = this.state.config.maxReferenceBytes
    const truncated = rawBuffer.byteLength > maxBytes
    const content = (truncated ? rawBuffer.subarray(0, maxBytes) : rawBuffer).toString('utf8')
    return {
      skill: skillName,
      path: normalized,
      bytes: rawBuffer.byteLength,
      truncated,
      content,
    }
  }

  /** Create the session-scoped `load_skill` tool definition. */
  createLoadSkillTool(allowedSkills: readonly string[]): ToolDefinition {
    return {
      name: 'load_skill',
      description: 'Load the full instructions and available reference file paths for one domain skill listed in <available_skills>.',
      parameters: {
        type: 'object',
        additionalProperties: false,
        required: ['name'],
        properties: {
          name: {
            type: 'string',
            minLength: 1,
            description: 'Exact kebab-case skill name from <available_skills>.',
          },
        },
      },
      output: {
        schema: {},
        render: (_args, value) => {
          const loaded = value as unknown as LoadedSkillPayload
          const refBlock = loaded.availableReferences.length === 0
            ? ''
            : `\n<available_references skill="${escapeText(loaded.name)}">\n${loaded.availableReferences.map(r => `  - ${r}`).join('\n')}\n</available_references>\nCall read_skill_reference(name="${loaded.name}", path="<path>") only for references you need.`
          return [{ type: 'text', text: `${loaded.content}${refBlock}` }]
        },
      },
      execute: async (rawArgs) => {
        const name = typeof (rawArgs as { name?: unknown }).name === 'string'
          ? (rawArgs as { name: string }).name.trim()
          : ''
        if (name.length === 0) {
          throw new EnterpriseError('INVALID_REQUEST', 'name must be a non-empty skill name', false)
        }
        const loaded = await this.loadSkill(name, allowedSkills)
        return {
          name: loaded.name,
          description: loaded.description,
          availableReferences: [...loaded.availableReferences],
          content: loaded.content,
        }
      },
      presentCall: (args) => {
        const rawName = (args as { name?: unknown }).name
        return {
          card: 'generic',
          title: `load_skill(${typeof rawName === 'string' ? rawName : ''})`,
          kind: 'read',
        }
      },
    }
  }

  /** Create the session-scoped sandboxed `read_skill_reference` tool definition. */
  createReadSkillReferenceTool(allowedSkills: readonly string[]): ToolDefinition {
    return {
      name: 'read_skill_reference',
      description: 'Read a specific reference document under a loaded skill\'s references/ directory (e.g. "references/data-index.md").',
      parameters: {
        type: 'object',
        additionalProperties: false,
        required: ['name', 'path'],
        properties: {
          name: {
            type: 'string',
            minLength: 1,
            description: 'Exact kebab-case skill name.',
          },
          path: {
            type: 'string',
            minLength: 1,
            description: 'Relative path inside the skill\'s references/ directory, e.g. "references/query-cookbook.md".',
          },
        },
      },
      output: {
        schema: {},
        render: (_args, value) => {
          const ref = value as unknown as LoadedSkillReference
          const header = `# ${ref.skill} :: ${ref.path} (${String(ref.bytes)} bytes${ref.truncated ? ', truncated' : ''})\n\n`
          return [{ type: 'text', text: `${header}${ref.content}` }]
        },
      },
      execute: async (rawArgs) => {
        const input = rawArgs as { name?: unknown; path?: unknown }
        const name = typeof input.name === 'string' ? input.name.trim() : ''
        const refPath = typeof input.path === 'string' ? input.path.trim() : ''
        if (name.length === 0 || refPath.length === 0) {
          throw new EnterpriseError('INVALID_REQUEST', 'Both name and path must be non-empty strings', false)
        }
        const ref = await this.readReference(name, refPath, allowedSkills)
        return {
          skill: ref.skill,
          path: ref.path,
          bytes: ref.bytes,
          truncated: ref.truncated,
          content: ref.content,
        }
      },
      presentCall: (args) => {
        const rec = args as { name?: unknown; path?: unknown }
        const n = typeof rec.name === 'string' ? rec.name : ''
        const p = typeof rec.path === 'string' ? rec.path : ''
        return {
          card: 'generic',
          title: `read_skill_reference(${n}, ${p})`,
          kind: 'read',
        }
      },
    }
  }

  private toCandidates(): readonly SkillCandidate[] {
    return [...this.entries.values()].map(entry => ({
      name: entry.name,
      description: entry.description,
      ...(entry.whenToUse === undefined ? {} : { whenToUse: entry.whenToUse }),
      invocation: { modelInvocable: true, userInvocable: true },
      source: 'custom',
      provider: PROVIDER_NAME,
      resourceBase: {
        kind: 'opaque',
        description: 'Use read_skill_reference(name, path) to read allowed files under references/.',
      },
      rank: BUNDLED_SKILL_RANK,
      locator: entry.name,
    }))
  }

  private toDefinition(candidate: SkillCandidate): SkillDefinition | undefined {
    const entry = this.entries.get(candidate.name)
    if (entry === undefined) return undefined
    return {
      name: entry.name,
      description: entry.description,
      ...(entry.whenToUse === undefined ? {} : { whenToUse: entry.whenToUse }),
      invocation: { modelInvocable: true, userInvocable: true },
      source: 'custom',
      provider: PROVIDER_NAME,
      resourceBase: {
        kind: 'opaque',
        description: 'Use read_skill_reference(name, path) to read allowed files under references/.',
      },
      content: entry.body,
    }
  }
}

function validateReferenceRelativePath(input: string): string {
  const trimmed = input.trim()
  if (trimmed.length === 0 || trimmed.includes('\0') || trimmed.includes('\\') || trimmed.startsWith('/')) {
    throw new EnterpriseError('FORBIDDEN_SKILL_REFERENCE', 'Skill reference path must be a relative POSIX path inside references/', false)
  }
  const segments = trimmed.split('/')
  if (segments.some(seg => seg.length === 0 || seg === '.' || seg === '..')) {
    throw new EnterpriseError('FORBIDDEN_SKILL_REFERENCE', 'Skill reference path must not contain traversal segments', false)
  }
  if (segments[0] !== 'references' || segments.length < 2) {
    throw new EnterpriseError('FORBIDDEN_SKILL_REFERENCE', 'Skill reference path must be located inside references/', false)
  }
  return posix.join(...segments)
}

async function statOrUndefined(targetPath: string): Promise<Awaited<ReturnType<typeof stat>> | undefined> {
  try {
    return await stat(targetPath)
  } catch {
    return undefined
  }
}

async function realpathOrUndefined(targetPath: string): Promise<string | undefined> {
  try {
    return await realpath(targetPath)
  } catch {
    return undefined
  }
}

async function scanSkillRoot(rootPath: string, allowSet: ReadonlySet<string> | undefined): Promise<DiscoveredSkillEntry[]> {
  const rootReal = await realpathOrUndefined(rootPath)
  if (rootReal === undefined) return []
  const rootStat = await statOrUndefined(rootReal)
  if (rootStat === undefined || !rootStat.isDirectory()) return []

  const candidateDirs: string[] = []
  const directSkillStat = await statOrUndefined(join(rootReal, 'SKILL.md'))
  if (directSkillStat?.isFile() === true) {
    candidateDirs.push(rootReal)
  }

  if (candidateDirs.length === 0) {
    const children = await readdir(rootReal, { withFileTypes: true }).catch(() => [])
    for (const child of children) {
      if (child.name.startsWith('.')) continue
      if (!child.isDirectory() && !child.isSymbolicLink()) continue
      const childPath = join(rootReal, child.name)
      const childSkillStat = await statOrUndefined(join(childPath, 'SKILL.md'))
      if (childSkillStat?.isFile() !== true) continue
      const resolvedChild = await realpathOrUndefined(childPath)
      if (resolvedChild !== undefined) candidateDirs.push(resolvedChild)
    }
  }

  const results: DiscoveredSkillEntry[] = []
  for (const dir of candidateDirs) {
    const parsed = await loadSkillDirectory(dir)
    if (parsed === undefined) continue
    if (allowSet !== undefined && !allowSet.has(parsed.name)) continue
    results.push(parsed)
  }
  return results.sort((a, b) => a.name.localeCompare(b.name))
}

async function loadSkillDirectory(dir: string): Promise<DiscoveredSkillEntry | undefined> {
  let raw: string
  try {
    raw = await readFile(join(dir, 'SKILL.md'), 'utf8')
  } catch {
    return undefined
  }
  const parsed = parseSkillMarkdown(raw, basename(dir))
  if (parsed === undefined) return undefined
  const references = await collectSafeReferences(dir)
  return {
    name: parsed.name,
    description: parsed.description,
    whenToUse: parsed.whenToUse,
    dir,
    body: parsed.body,
    references,
  }
}

function parseSkillMarkdown(
  raw: string,
  fallbackName: string,
): { name: string; description: string; whenToUse: string | undefined; body: string } | undefined {
  let name = fallbackName
  let description = ''
  let whenToUse: string | undefined
  let body = raw.trim()

  const match = FRONTMATTER_PATTERN.exec(raw)
  if (match?.[1] !== undefined) {
    try {
      const fm = yaml.load(match[1])
      if (typeof fm === 'object' && fm !== null && !Array.isArray(fm)) {
        const rec = fm as Record<string, unknown>
        if (typeof rec['name'] === 'string' && rec['name'].trim().length > 0) {
          name = rec['name'].trim()
        }
        if (typeof rec['description'] === 'string') {
          description = rec['description'].trim()
        }
        if (typeof rec['whenToUse'] === 'string' && rec['whenToUse'].trim().length > 0) {
          whenToUse = rec['whenToUse'].trim()
        } else if (typeof rec['when_to_use'] === 'string' && rec['when_to_use'].trim().length > 0) {
          whenToUse = rec['when_to_use'].trim()
        }
      }
    } catch {
      return undefined
    }
    body = (match[2] ?? '').trim()
  }

  if (!isSkillName(name)) return undefined
  if (description.length === 0) description = `Domain skill "${name}"`
  return { name, description, whenToUse, body }
}

async function collectSafeReferences(skillDir: string): Promise<readonly string[]> {
  const realRefsDir = await realpathOrUndefined(join(skillDir, 'references'))
  if (realRefsDir === undefined) return []
  const refsStat = await statOrUndefined(realRefsDir)
  if (refsStat === undefined || !refsStat.isDirectory()) return []

  const found: string[] = []
  const walk = async (currentDir: string, relPrefix: string, depth: number): Promise<void> => {
    if (depth > MAX_REF_DEPTH || found.length >= MAX_REF_FILES) return
    const items = await readdir(currentDir, { withFileTypes: true }).catch(() => [])
    for (const item of items) {
      if (found.length >= MAX_REF_FILES) break
      if (item.name.startsWith('.')) continue
      const realPath = await realpathOrUndefined(join(currentDir, item.name))
      if (realPath === undefined || !realPath.startsWith(`${realRefsDir}${sep}`)) continue
      const nextRel = relPrefix.length === 0 ? item.name : `${relPrefix}/${item.name}`
      const itemStat = await statOrUndefined(realPath)
      if (itemStat === undefined) continue
      if (itemStat.isDirectory()) {
        await walk(realPath, nextRel, depth + 1)
      } else if (itemStat.isFile()) {
        found.push(`references/${nextRel}`)
      }
    }
  }

  await walk(realRefsDir, '', 0)
  return found.sort((a, b) => a.localeCompare(b))
}
