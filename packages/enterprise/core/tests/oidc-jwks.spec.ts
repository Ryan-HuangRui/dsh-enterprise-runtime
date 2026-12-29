import { createServer, type Server } from 'node:http'
import { Context } from '@deepseek-ai/cordis'
import { exportJWK, generateKeyPair, SignJWT } from 'jose'
import { afterAll, beforeAll, describe, expect, it } from 'vitest'
import { EnterpriseError, OidcJwksAuthProvider } from '../src/index.ts'

describe('@dsh-enterprise/core OidcJwksAuthProvider', () => {
  let server: Server
  let jwksUri: string
  let privateKey: CryptoKey
  let roguePrivateKey: CryptoKey

  beforeAll(async () => {
    const primary = await generateKeyPair('RS256')
    privateKey = primary.privateKey
    const publicJwk = await exportJWK(primary.publicKey)
    publicJwk.kid = 'enterprise-idp-key-1'
    publicJwk.alg = 'RS256'
    publicJwk.use = 'sig'

    const rogue = await generateKeyPair('RS256')
    roguePrivateKey = rogue.privateKey

    server = createServer((req, res) => {
      if (req.url === '/.well-known/jwks.json') {
        res.writeHead(200, { 'content-type': 'application/json' })
        res.end(JSON.stringify({ keys: [publicJwk] }))
        return
      }
      res.writeHead(404).end('not found')
    })
    await new Promise<void>((resolve) => { server.listen(0, '127.0.0.1', resolve) })
    const addr = server.address()
    if (addr === null || typeof addr === 'string') throw new Error('Failed to bind JWKS test server')
    jwksUri = `http://127.0.0.1:${String(addr.port)}/.well-known/jwks.json`
  })

  afterAll(async () => {
    await new Promise<void>((resolve) => { server.close(() => { resolve() }) })
  })

  it('verifies RS256 OIDC JWTs via remote JWKS and maps enterprise IdP claims & space-delimited scope', async () => {
    const ctx = new Context()
    const auth = new OidcJwksAuthProvider(ctx, {
      jwksUri,
      issuer: 'https://idp.enterprise.example',
      audience: 'dsh-enterprise-runtime',
      algorithms: ['RS256'],
      claimMapping: {
        tenantId: 'org_id',
        roles: 'groups',
        defaultWorkspaceId: 'ws-default',
        defaultPrincipalType: 'human',
      },
    })

    const validJwt = await new SignJWT({
      org_id: 'tenant-okta',
      groups: ['ops:read', 'ops:approve'],
      scope: 'store:1001 store:1002',
    })
      .setProtectedHeader({ alg: 'RS256', kid: 'enterprise-idp-key-1', typ: 'JWT' })
      .setSubject('carol@enterprise.example')
      .setIssuer('https://idp.enterprise.example')
      .setAudience('dsh-enterprise-runtime')
      .setIssuedAt()
      .setExpirationTime('10m')
      .sign(privateKey)

    const tenant = await auth.verify(new Request('http://127.0.0.1/v1/capabilities', {
      headers: { authorization: `Bearer ${validJwt}` },
    }))
    expect(tenant).toEqual({
      subject: 'carol@enterprise.example',
      tenantId: 'tenant-okta',
      workspaceId: 'ws-default',
      principalType: 'human',
      roles: ['ops:read', 'ops:approve'],
      scopes: ['store:1001', 'store:1002'],
    })

    // Unknown signing key rejected with 401 UNAUTHORIZED
    const rogueJwt = await new SignJWT({ org_id: 'tenant-okta' })
      .setProtectedHeader({ alg: 'RS256', kid: 'unknown-kid', typ: 'JWT' })
      .setSubject('eve@enterprise.example')
      .setIssuer('https://idp.enterprise.example')
      .setAudience('dsh-enterprise-runtime')
      .setIssuedAt()
      .setExpirationTime('10m')
      .sign(roguePrivateKey)

    await expect(auth.verify(new Request('http://127.0.0.1/v1/capabilities', {
      headers: { authorization: `Bearer ${rogueJwt}` },
    }))).rejects.toMatchObject({ code: 'UNAUTHORIZED', httpStatus: 401 })

    // Wrong audience rejected with 401 UNAUTHORIZED
    const wrongAudJwt = await new SignJWT({ org_id: 'tenant-okta' })
      .setProtectedHeader({ alg: 'RS256', kid: 'enterprise-idp-key-1', typ: 'JWT' })
      .setSubject('alice@enterprise.example')
      .setIssuer('https://idp.enterprise.example')
      .setAudience('other-service')
      .setIssuedAt()
      .setExpirationTime('10m')
      .sign(privateKey)

    await expect(auth.verify(new Request('http://127.0.0.1/v1/capabilities', {
      headers: { authorization: `Bearer ${wrongAudJwt}` },
    }))).rejects.toBeInstanceOf(EnterpriseError)

    // Missing mapped tenant claim rejected with 401 UNAUTHORIZED
    const missingTenantJwt = await new SignJWT({ groups: ['ops:read'] })
      .setProtectedHeader({ alg: 'RS256', kid: 'enterprise-idp-key-1', typ: 'JWT' })
      .setSubject('alice@enterprise.example')
      .setIssuer('https://idp.enterprise.example')
      .setAudience('dsh-enterprise-runtime')
      .setIssuedAt()
      .setExpirationTime('10m')
      .sign(privateKey)

    await expect(auth.verify(new Request('http://127.0.0.1/v1/capabilities', {
      headers: { authorization: `Bearer ${missingTenantJwt}` },
    }))).rejects.toMatchObject({ code: 'UNAUTHORIZED', httpStatus: 401 })

    await ctx.fiber.dispose()
  })
})
