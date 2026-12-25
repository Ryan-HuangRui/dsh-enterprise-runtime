import { generateKeyPair, exportSPKI, SignJWT } from 'jose'
import { Context } from '@deepseek-ai/cordis'
import { describe, expect, it } from 'vitest'
import {
  assertTenantAccess,
  EnterpriseError,
  JwtAuthProvider,
  mapErrorToHttp,
  ProfileRegistry,
  signLocalJwt,
  type ProfileSpec,
} from '../src/index.ts'

describe('@dsh-enterprise/core', () => {
  it('verifies HS256 JWTs and enforces strict tenant + workspace isolation', async () => {
    const ctx = new Context()
    const secret = 'local-test-hs256-secret-key-2026'
    const auth = new JwtAuthProvider(ctx, {
      algorithm: 'HS256',
      issuer: 'dsh-enterprise-test',
      audience: 'dsh-enterprise-runtime',
      hs256Secret: secret,
    })
    const token = await signLocalJwt({
      subject: 'alice',
      tenantId: 'tenant-alpha',
      workspaceId: 'ws-prod',
      principalType: 'human',
      roles: ['ops:read', 'ops:takeover'],
      scopes: ['store:1001'],
      issuer: 'dsh-enterprise-test',
      audience: 'dsh-enterprise-runtime',
      hs256Secret: secret,
    })

    const tenant = await ctx.enterpriseAuth.verify(new Request('http://local/v1/sessions', {
      headers: { authorization: `Bearer ${token}` },
    }))
    expect(tenant).toEqual({
      subject: 'alice',
      tenantId: 'tenant-alpha',
      workspaceId: 'ws-prod',
      principalType: 'human',
      roles: ['ops:read', 'ops:takeover'],
      scopes: ['store:1001'],
    })

    expect(() => { assertTenantAccess(tenant, { tenantId: 'tenant-alpha', workspaceId: 'ws-prod' }) }).not.toThrow()
    expect(() => { assertTenantAccess(tenant, { tenantId: 'tenant-beta', workspaceId: 'ws-prod' }) })
      .toThrow(EnterpriseError)
    expect(() => { assertTenantAccess(tenant, { tenantId: 'tenant-alpha', workspaceId: 'ws-staging' }) })
      .toThrow('Access denied across tenant or workspace boundary')

    await expect(auth.verify(new Request('http://local/v1/sessions'))).rejects.toMatchObject({
      code: 'UNAUTHORIZED',
      httpStatus: 401,
    })
    await expect(auth.verify(new Request('http://local/v1/sessions', {
      headers: { authorization: 'Bearer invalid.jwt.value' },
    }))).rejects.toMatchObject({ code: 'UNAUTHORIZED' })
    await ctx.fiber.dispose()
  })

  it('verifies RS256 asymmetric JWTs for enterprise IdP parity', async () => {
    const { publicKey, privateKey } = await generateKeyPair('RS256')
    const publicKeyPem = await exportSPKI(publicKey)
    const ctx = new Context()
    const auth = new JwtAuthProvider(ctx, {
      algorithm: 'RS256',
      issuer: 'https://idp.enterprise.invalid',
      audience: 'dsh-enterprise-runtime',
      publicKeyPem,
    })
    const token = await new SignJWT({
      tenant_id: 'tenant-rsa',
      workspace_id: 'ws-main',
      principal_type: 'service',
      roles: ['eval:run'],
    })
      .setProtectedHeader({ alg: 'RS256' })
      .setSubject('ci-runner')
      .setIssuer('https://idp.enterprise.invalid')
      .setAudience('dsh-enterprise-runtime')
      .setExpirationTime('10m')
      .sign(privateKey)

    const verified = await auth.verify(new Request('http://local/v1/capabilities', {
      headers: { authorization: `Bearer ${token}` },
    }))
    expect(verified.principalType).toBe('service')
    expect(verified.tenantId).toBe('tenant-rsa')
    await ctx.fiber.dispose()
  })

  it('registers built-in ops_rca, eval_runner, and ops_patrol Profiles and supports effect-scoped custom Profiles', async () => {
    const ctx = new Context()
    const profiles = new ProfileRegistry(ctx)
    expect(ctx.enterpriseProfiles.listPublic().map(p => p.id)).toEqual(['ops_rca', 'eval_runner', 'ops_patrol'])

    const evalProfile = profiles.require('eval_runner')
    expect(evalProfile.memory).toEqual({ readEnabled: false, writeEnabled: false })
    expect(evalProfile.output.mode).toBe('structured_tool')
    if (evalProfile.output.mode === 'structured_tool') {
      const validate = evalProfile.output.validate
      expect(validate({
        verdict: 'pass',
        confidence: 0.95,
        summary: 'All checks passed',
        evidence: ['log#1'],
      })).toMatchObject({ verdict: 'pass' })
      expect(() => { validate({ verdict: 'invalid' }) }).toThrow()
    }

    const custom: ProfileSpec = {
      id: 'ops_custom_demo',
      version: '1.0.0',
      description: 'Custom scenario',
      systemPrompt: 'Custom prompt',
      allowedPrincipalTypes: ['service'],
      mcp: { mode: 'optional', maxServers: 4 },
      output: { mode: 'free_text' },
      limits: { maxStepsPerTurn: 8 },
      memory: { readEnabled: true, writeEnabled: true },
      sandbox: { enabled: true },
    }
    const dispose = profiles.register(custom)
    expect(profiles.require('ops_custom_demo').id).toBe('ops_custom_demo')
    dispose()
    expect(() => profiles.require('ops_custom_demo')).toThrow(EnterpriseError)
    await ctx.fiber.dispose()
  })

  it('sanitizes unexpected errors without leaking secrets', () => {
    const mapped = mapErrorToHttp('req-1', new Error('mysql://user:top-secret@db/ent'))
    expect(mapped.status).toBe(500)
    expect(mapped.body.error.code).toBe('RUNTIME_INTERNAL_ERROR')
    expect(JSON.stringify(mapped)).not.toContain('top-secret')
  })
})
