import { randomUUID } from 'node:crypto'
import { Context } from '@deepseek-ai/cordis'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { enterpriseGovernanceConfigSchema } from '@dsh-enterprise/catalog-nacos'
import { BUILTIN_PROFILES, type EnterpriseApprovalRecord, type TenantContext } from '@dsh-enterprise/core'
import {
  canonicalArgsHash,
  classifyToolRisk,
  EnterpriseGovernanceService,
  evaluateToolGuardrails,
  redactContentBlocks,
  redactJsonPayload,
  RedisTenantQuota,
} from '../src/index.ts'

const REDIS_URL = process.env.ENT_TEST_REDIS_URL ?? 'redis://127.0.0.1:6379/0'

const opsProfile = BUILTIN_PROFILES.find(p => p.id === 'ops_rca')!
const evalProfile = BUILTIN_PROFILES.find(p => p.id === 'eval_runner')!

const alice: TenantContext = {
  subject: 'alice',
  tenantId: 'tenant-alpha',
  workspaceId: 'ws-prod',
  principalType: 'human',
  roles: ['ops:read'],
  scopes: ['store:1001'],
}

const carolApprover: TenantContext = {
  subject: 'carol',
  tenantId: 'tenant-alpha',
  workspaceId: 'ws-prod',
  principalType: 'human',
  roles: ['ops:read', 'ops:approve'],
  scopes: ['store:*'],
}

const bobOtherTenant: TenantContext = {
  subject: 'bob',
  tenantId: 'tenant-beta',
  workspaceId: 'ws-prod',
  principalType: 'human',
  roles: ['ops:approve'],
  scopes: ['store:*'],
}

const testGovConfig = enterpriseGovernanceConfigSchema.parse({
  defaultRisk: 'READ',
  rules: [
    { match: 'mcp__pos_ops__*', risk: 'WRITE', requireApproval: true, reason: 'POS mutation requires approval' },
    { match: 'mcp__pos_ops__send_ops_alert', risk: 'NOTIFY', requireApproval: true, reason: 'Alert requires approval' },
    { match: 'mcp__danger__drop_db', risk: 'DENY', reason: 'Destructive DB tool blocked' },
  ],
  guardrails: {
    enforceStoreScope: true,
    storeIdArgKeys: ['storeId', 'store_id'],
    maxWindowMinutes: 120,
    maxResultLimit: 100,
    allowedIndexPrefixes: ['retail-pos-'],
  },
  redaction: { enabled: true },
  hitl: {
    enabled: true,
    approverRoles: ['ops:approve', 'ops:admin'],
    preventSelfApproval: true,
    defaultTtlSeconds: 600,
  },
  quota: {
    enabled: true,
    requestsPerMinutePerTenant: 3,
    maxConcurrentTurnsPerTenant: 2,
    concurrencyLeaseSeconds: 30,
  },
})

describe('@dsh-enterprise/governance', () => {
  const ctx = new Context()
  const prefix = `ent-test-${randomUUID().slice(0, 8)}:`

  beforeAll(async () => {
    const quota = new RedisTenantQuota(ctx, { url: REDIS_URL, keyPrefix: prefix, connectTimeoutMs: 5_000 })
    await quota.connectAndVerify()
    new EnterpriseGovernanceService(ctx, testGovConfig)
  })

  afterAll(async () => {
    await ctx.fiber.dispose()
  })

  it('classifies tool risk by exact match before prefix wildcard and enforces parameter guardrails', () => {
    expect(classifyToolRisk('mcp__pos_ops__send_ops_alert', testGovConfig)).toMatchObject({
      risk: 'NOTIFY',
      requireApproval: true,
    })
    expect(classifyToolRisk('mcp__pos_ops__restart_pos_terminal', testGovConfig)).toMatchObject({
      risk: 'WRITE',
      requireApproval: true,
    })
    expect(classifyToolRisk('mcp__logs__search_store_logs', testGovConfig)).toMatchObject({
      risk: 'READ',
      requireApproval: false,
    })

    // Authorized store 1001 within limits -> allowed
    expect(evaluateToolGuardrails({
      toolName: 'mcp__metrics__query_store_metrics',
      args: { storeId: '1001', windowMinutes: 60 },
      tenant: alice,
      profile: opsProfile,
      config: testGovConfig,
    }).allowed).toBe(true)

    // Cross-store prompt injection -> blocked deterministically
    const crossStore = evaluateToolGuardrails({
      toolName: 'mcp__logs__search_store_logs',
      args: { storeId: '9999' },
      tenant: alice,
      profile: opsProfile,
      config: testGovConfig,
    })
    expect(crossStore).toMatchObject({ allowed: false, rule: 'store_scope_violation' })

    // Excessive query window -> blocked
    expect(evaluateToolGuardrails({
      toolName: 'mcp__metrics__query_store_metrics',
      args: { storeId: '1001', windowMinutes: 10_080 },
      tenant: alice,
      profile: opsProfile,
      config: testGovConfig,
    })).toMatchObject({ allowed: false, rule: 'window_limit_exceeded' })

    // Wildcard index -> blocked
    expect(evaluateToolGuardrails({
      toolName: 'mcp__logs__search_store_logs',
      args: { storeId: '1001', index: '*' },
      tenant: alice,
      profile: opsProfile,
      config: testGovConfig,
    })).toMatchObject({ allowed: false, rule: 'index_wildcard_denied' })

    // eval_runner read-only boundary blocks WRITE tools even for authorized store
    expect(evaluateToolGuardrails({
      toolName: 'mcp__pos_ops__restart_pos_terminal',
      args: { storeId: '1001', terminalId: 'term-02' },
      tenant: carolApprover,
      profile: evalProfile,
      config: testGovConfig,
    })).toMatchObject({ allowed: false, rule: 'profile_readonly' })

    // Canonical args hash is key-order invariant
    expect(canonicalArgsHash({ b: 2, a: 1 })).toBe(canonicalArgsHash({ a: 1, b: 2 }))
  })

  it('deep-redacts PII and credentials across JSON values and error content blocks', () => {
    const raw = {
      storeId: '1001',
      logs: [
        'Customer 13812345678 (vip.user@example.com) hit Authorization: Bearer super-secret-upstream-token-999',
        'DSN mysql://admin:SuperPass123@10.0.0.5:3306/pos password=my_secret_pw sk-live-1234567890ab',
      ],
    }
    const result = redactJsonPayload(raw)
    expect(result.count).toBeGreaterThanOrEqual(5)
    const serialized = JSON.stringify(result.redacted)
    for (const leaked of ['13812345678', 'vip.user@example.com', 'super-secret-upstream-token-999', 'SuperPass123', 'my_secret_pw', 'sk-live-1234567890ab']) {
      expect(serialized).not.toContain(leaked)
    }
    expect(serialized).toContain('138****5678')
    expect(serialized).toContain('v***@example.com')

    const errReport = redactContentBlocks([{ type: 'text', text: 'Upstream failed with Bearer leaked-err-token-123' }])
    expect(errReport.count).toBe(1)
    expect(JSON.stringify(errReport.redacted)).not.toContain('leaked-err-token-123')
  })

  it('enforces approver RBAC, four-eyes separation, and tenant boundary through ctx.enterpriseGovernance', () => {
    const ticket: EnterpriseApprovalRecord = {
      approvalId: 'apr_1',
      tenantId: 'tenant-alpha',
      workspaceId: 'ws-prod',
      sessionId: 'ses_1',
      turnId: 'trn_1',
      toolCallId: 'call_1',
      toolName: 'mcp__pos_ops__restart_pos_terminal',
      riskLevel: 'WRITE',
      arguments: { storeId: '1001', terminalId: 'term-02' },
      argsHash: canonicalArgsHash({ storeId: '1001', terminalId: 'term-02' }),
      status: 'PENDING',
      requestedBy: 'alice',
      reason: 'WRITE requires approval',
      decidedBy: null,
      decisionReason: null,
      executionResult: null,
      expiresAt: new Date(Date.now() + 60_000).toISOString(),
      decidedAt: null,
      executedAt: null,
      createdAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
    }

    // Cross-tenant approver blocked (403 FORBIDDEN_TENANT)
    expect(() => { ctx.enterpriseGovernance.assertApproverAuthorized(bobOtherTenant, ticket) })
      .toThrow('Access denied across tenant or workspace boundary')

    // Missing ops:approve role blocked (403 FORBIDDEN_APPROVAL)
    expect(() => { ctx.enterpriseGovernance.assertApproverAuthorized(alice, ticket) })
      .toThrow('Approver lacks required role')

    // Four-eyes self-approval blocked even if requester has ops:approve
    const aliceWithApprove: TenantContext = { ...alice, roles: ['ops:approve'] }
    expect(() => { ctx.enterpriseGovernance.assertApproverAuthorized(aliceWithApprove, ticket) })
      .toThrow('Self-approval is prohibited')

    // Independent approver Carol passes
    expect(() => { ctx.enterpriseGovernance.assertApproverAuthorized(carolApprover, ticket) }).not.toThrow()
    expect(ctx.enterpriseGovernance.publicSummary(true)).toMatchObject({
      policyRuleCount: 3,
      hitlEnabled: true,
      preventSelfApproval: true,
      quotaEnabled: true,
    })
  })

  it('enforces atomic Redis RPM and per-tenant concurrency quotas isolated across tenants', async () => {
    const quota = ctx.enterpriseQuota
    await expect(quota.readiness()).resolves.toEqual({ ready: true })

    const release1 = await quota.enforceAndAcquireTurn('tenant-q1', 'trn-1', testGovConfig.quota)
    const release2 = await quota.enforceAndAcquireTurn('tenant-q1', 'trn-2', testGovConfig.quota)

    // 3rd concurrent turn on tenant-q1 fails concurrency cap (max 2)
    await expect(quota.enforceAndAcquireTurn('tenant-q1', 'trn-3', testGovConfig.quota))
      .rejects.toMatchObject({ code: 'TENANT_QUOTA_EXCEEDED', httpStatus: 429 })

    // tenant-q2 is completely unaffected
    const releaseOther = await quota.enforceAndAcquireTurn('tenant-q2', 'trn-other', testGovConfig.quota)
    await releaseOther()

    // Releasing slots frees concurrency, then exceeding RPM (limit 3/min) triggers 429
    await release1()
    await release2()
    await expect(quota.enforceAndAcquireTurn('tenant-q1', 'trn-4', testGovConfig.quota))
      .rejects.toMatchObject({ code: 'TENANT_QUOTA_EXCEEDED', httpStatus: 429 })
  })
})
