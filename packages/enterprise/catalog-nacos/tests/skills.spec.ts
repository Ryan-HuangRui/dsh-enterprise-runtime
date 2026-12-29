import { mkdtemp, mkdir, rm, symlink, writeFile } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { Context } from '@deepseek-ai/cordis'
import SkillRegistry from '@deepseek-ai/dsh-skill'
import { EnterpriseError } from '@dsh-enterprise/core'
import { afterEach, describe, expect, it } from 'vitest'
import { EnterpriseSkillCatalog } from '../src/skills.ts'

describe('@dsh-enterprise/catalog-nacos EnterpriseSkillCatalog', () => {
  const tempDirs: string[] = []

  afterEach(async () => {
    while (tempDirs.length > 0) {
      const dir = tempDirs.pop()
      if (dir !== undefined) await rm(dir, { recursive: true, force: true })
    }
  })

  async function makeSkillFixture(): Promise<{ rootDir: string; outsideFile: string }> {
    const base = await mkdtemp(join(tmpdir(), 'dsh-ent-skills-'))
    tempDirs.push(base)
    const rootDir = join(base, 'skills')
    const outsideFile = join(base, 'outside-secret.txt')
    await writeFile(outsideFile, 'TOP_SECRET_HOST_FILE', 'utf8')

    // Skill 1: allowed skill with nested reference and an escaping symlink + non-reference script
    const s1 = join(rootDir, 'retail-ops-rca')
    await mkdir(join(s1, 'references', 'playbooks'), { recursive: true })
    await mkdir(join(s1, 'scripts'), { recursive: true })
    await writeFile(join(s1, 'SKILL.md'), [
      '---',
      'name: retail-ops-rca',
      'description: Retail POS and settlement root-cause analysis playbook.',
      '---',
      '# Retail Ops RCA',
      'Always check store logs first, then read references/error-codes.md.',
    ].join('\n'), 'utf8')
    await writeFile(join(s1, 'references', 'error-codes.md'), 'POS_SYNC_TIMEOUT: terminal batch sync exceeded 5000ms.', 'utf8')
    await writeFile(join(s1, 'references', 'playbooks', 'reconcile.md'), 'Run deterministic diff inside Docker sandbox.', 'utf8')
    await writeFile(join(s1, 'scripts', 'internal.py'), 'print("do not expose")', 'utf8')
    await symlink(outsideFile, join(s1, 'references', 'escape-link.md'))

    // Skill 2: filtered out when allowlist excludes it
    const s2 = join(rootDir, 'unlisted-skill')
    await mkdir(s2, { recursive: true })
    await writeFile(join(s2, 'SKILL.md'), [
      '---',
      'name: unlisted-skill',
      'description: Should be hidden when allowlist is set.',
      '---',
      'Hidden body.',
    ].join('\n'), 'utf8')

    return { rootDir, outsideFile }
  }

  it('discovers allowlisted skills via DSH ctx.skills without leaking host paths, and blocks all reference escapes', async () => {
    const { rootDir } = await makeSkillFixture()
    const ctx = new Context()
    await ctx.plugin(SkillRegistry, {}).await()
    const catalog = new EnterpriseSkillCatalog(ctx, {
      enabled: true,
      directories: [{ path: rootDir, allowlist: ['retail-ops-rca'] }],
      maxReferenceBytes: 1024,
    })
    await catalog.refresh()

    try {
      // 1. Public listing & DSH ctx.skills both see only allowlisted skill with zero host paths
      const pub = catalog.listPublic()
      expect(pub).toEqual([{
        name: 'retail-ops-rca',
        description: 'Retail POS and settlement root-cause analysis playbook.',
        referenceCount: 2,
      }])
      expect(JSON.stringify(pub)).not.toContain(rootDir)

      const dshList = await ctx.skills.list()
      expect(dshList.map(s => s.name)).toEqual(['retail-ops-rca'])
      expect(dshList[0]?.resourceBase).toEqual({
        kind: 'opaque',
        description: 'Use read_skill_reference(name, path) to read allowed files under references/.',
      })

      // 2. Loading skill renders canonical <skill_content> and omits escaping symlink from references
      const loaded = await catalog.loadSkill('retail-ops-rca', ['retail-ops-rca'])
      expect(loaded.availableReferences).toEqual([
        'references/error-codes.md',
        'references/playbooks/reconcile.md',
      ])
      expect(loaded.content).toContain('<skill_content name="retail-ops-rca">')
      expect(loaded.content).toContain('Always check store logs first')
      expect(loaded.content).not.toContain(rootDir)

      // 3. Valid reference reads work (flat and nested)
      const ref1 = await catalog.readReference('retail-ops-rca', 'references/error-codes.md', ['retail-ops-rca'])
      expect(ref1.content).toContain('POS_SYNC_TIMEOUT')
      expect(ref1.truncated).toBe(false)

      const ref2 = await catalog.readReference('retail-ops-rca', 'references/playbooks/reconcile.md', ['retail-ops-rca'])
      expect(ref2.content).toContain('Docker sandbox')

      // 4. Security boundary: traversal, absolute paths, non-references/, and symlink escape all rejected (403)
      const forbiddenPaths = [
        '../outside-secret.txt',
        'references/../../outside-secret.txt',
        '/etc/passwd',
        'scripts/internal.py',
        'SKILL.md',
        'references\\error-codes.md',
        'references/escape-link.md',
      ]
      for (const badPath of forbiddenPaths) {
        await expect(
          catalog.readReference('retail-ops-rca', badPath, ['retail-ops-rca']),
        ).rejects.toMatchObject({
          code: 'FORBIDDEN_SKILL_REFERENCE',
          httpStatus: 403,
        })
      }

      // 5. Unknown or unbound skill rejected with SKILL_NOT_FOUND (404)
      await expect(catalog.loadSkill('unlisted-skill')).rejects.toBeInstanceOf(EnterpriseError)
      await expect(catalog.loadSkill('unlisted-skill')).rejects.toMatchObject({ code: 'SKILL_NOT_FOUND', httpStatus: 404 })
      expect(() => catalog.resolveSessionSkills(['missing-skill'])).toThrow(EnterpriseError)

      // 6. Hot-reload via updateConfig() dynamically exposes previously unlisted skill
      await catalog.updateConfig({
        enabled: true,
        directories: [{ path: rootDir }],
        maxReferenceBytes: 1024,
      })
      expect(catalog.listPublic().map(s => s.name)).toEqual(['retail-ops-rca', 'unlisted-skill'])
      const reloaded = await ctx.skills.list()
      expect(reloaded.map(s => s.name)).toEqual(['retail-ops-rca', 'unlisted-skill'])
    } finally {
      await ctx.fiber.dispose()
    }
  })

  it('truncates oversized references cleanly at maxReferenceBytes', async () => {
    const { rootDir } = await makeSkillFixture()
    await writeFile(join(rootDir, 'retail-ops-rca', 'references', 'large.md'), 'A'.repeat(200), 'utf8')

    const ctx = new Context()
    await ctx.plugin(SkillRegistry, {}).await()
    const catalog = new EnterpriseSkillCatalog(ctx, {
      enabled: true,
      directories: [{ path: rootDir }],
      maxReferenceBytes: 50,
    })
    await catalog.refresh()

    try {
      const ref = await catalog.readReference('retail-ops-rca', 'references/large.md')
      expect(ref.bytes).toBe(200)
      expect(ref.truncated).toBe(true)
      expect(ref.content).toBe('A'.repeat(50))
    } finally {
      await ctx.fiber.dispose()
    }
  })
})
