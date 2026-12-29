/** Multi-tenant identity context and pluggable AuthProvider seam (JWT built-in, OIDC/JWKS reserved). */

import { Context, Service } from '@deepseek-ai/cordis'
import { createRemoteJWKSet, importSPKI, jwtVerify, SignJWT, type JWTPayload } from 'jose'
import { z } from 'zod'
import { EnterpriseError } from './errors.ts'

/** Caller principal classification for enterprise isolation and takeover rules. */
export type PrincipalType = 'human' | 'service'

/** Verified caller identity propagated across HTTP, storage, tools, and auditing. */
export interface TenantContext {
  /** Subject identifier (JWT `sub`). */
  readonly subject: string
  /** Owning tenant boundary (JWT `tenant_id`). */
  readonly tenantId: string
  /** Owning workspace boundary inside tenant (JWT `workspace_id`). */
  readonly workspaceId: string
  /** Caller kind: interactive human engineer or automated service identity. */
  readonly principalType: PrincipalType
  /** Granted enterprise roles (e.g. `ops:read`, `ops:takeover`, `eval:run`). */
  readonly roles: readonly string[]
  /** Optional fine-grained resource scopes (e.g. `store:1001`, `index:ops-logs-*`). */
  readonly scopes: readonly string[]
}

/** Minimal ownership tuple carried by persisted tenant-scoped resources. */
export interface TenantResourceOwner {
  readonly tenantId: string
  readonly workspaceId: string
}

/**
 * Enforce strict tenant and workspace isolation between caller and resource.
 * @param actor - verified caller context.
 * @param resource - owning tenant and workspace of the target resource.
 * @throws {EnterpriseError} with `FORBIDDEN_TENANT` on mismatch.
 */
export function assertTenantAccess(actor: TenantContext, resource: TenantResourceOwner): void {
  if (actor.tenantId !== resource.tenantId || actor.workspaceId !== resource.workspaceId) {
    throw new EnterpriseError('FORBIDDEN_TENANT', 'Access denied across tenant or workspace boundary', false)
  }
}

declare module '@deepseek-ai/cordis' {
  interface Context {
    enterpriseAuth: AuthProvider
  }
}

/**
 * Pluggable authentication capability seam (`ctx.enterpriseAuth`).
 * Default local/enterprise implementation verifies HS256/RS256 JWTs; enterprise
 * deployments can swap in an OIDC/JWKS provider without modifying runtime routes.
 */
export abstract class AuthProvider extends Service {
  constructor(ctx: Context) {
    super(ctx, 'enterpriseAuth')
  }

  /**
   * Authenticate one inbound HTTP request and return its verified {@link TenantContext}.
   * @param request - inbound Fetch request.
   * @returns verified immutable tenant context.
   * @throws {EnterpriseError} with `UNAUTHORIZED` on missing, expired, or invalid credentials.
   */
  abstract verify(request: Request): Promise<TenantContext>
}

/** Configuration for standard JWT verification (HS256 shared secret or RS256 public key PEM). */
export type JwtAuthConfig =
  | {
    readonly algorithm: 'HS256'
    readonly issuer: string
    readonly audience: string
    readonly hs256Secret: string
  }
  | {
    readonly algorithm: 'RS256'
    readonly issuer: string
    readonly audience: string
    readonly publicKeyPem: string
  }

const nonEmpty = z.string().trim().min(1).max(128)
const claimsSchema = z.object({
  sub: nonEmpty,
  tenant_id: nonEmpty,
  workspace_id: nonEmpty,
  principal_type: z.enum(['human', 'service']),
  roles: z.array(nonEmpty).default([]),
  scopes: z.array(nonEmpty).default([]),
})

/** Standard JWT AuthProvider supporting HS256 and RS256 verification via `jose`. */
export class JwtAuthProvider extends AuthProvider {
  private readonly keyPromise: Promise<Uint8Array | CryptoKey>

  constructor(
    ctx: Context,
    private readonly config: JwtAuthConfig,
  ) {
    super(ctx)
    if (config.algorithm === 'HS256') {
      if (config.hs256Secret.length < 16) {
        throw new Error('JwtAuthProvider HS256 secret must be at least 16 characters')
      }
      this.keyPromise = Promise.resolve(new TextEncoder().encode(config.hs256Secret))
    } else {
      this.keyPromise = importSPKI(config.publicKeyPem, 'RS256')
    }
  }

  override async verify(request: Request): Promise<TenantContext> {
    const token = extractBearerToken(request)
    let payload: JWTPayload
    try {
      const key = await this.keyPromise
      const verified = await jwtVerify(token, key, {
        algorithms: [this.config.algorithm],
        issuer: this.config.issuer,
        audience: this.config.audience,
      })
      payload = verified.payload
    } catch {
      throw new EnterpriseError('UNAUTHORIZED', 'Bearer token is invalid or expired', false)
    }
    const parsed = claimsSchema.safeParse(payload)
    if (!parsed.success) {
      throw new EnterpriseError('UNAUTHORIZED', 'Bearer token is missing required enterprise claims', false)
    }
    return Object.freeze({
      subject: parsed.data.sub,
      tenantId: parsed.data.tenant_id,
      workspaceId: parsed.data.workspace_id,
      principalType: parsed.data.principal_type,
      roles: Object.freeze([...parsed.data.roles]),
      scopes: Object.freeze([...parsed.data.scopes]),
    })
  }
}

/** Optional claim name mapping for enterprise OIDC/JWKS identity providers (Okta, Entra ID, Keycloak). */
export interface OidcClaimMapping {
  readonly tenantId?: string | undefined
  readonly workspaceId?: string | undefined
  readonly principalType?: string | undefined
  readonly roles?: string | undefined
  readonly scopes?: string | undefined
  readonly defaultWorkspaceId?: string | undefined
  readonly defaultPrincipalType?: PrincipalType | undefined
}

/** Configuration for remote OIDC/JWKS JWT verification via `jose` `createRemoteJWKSet`. */
export interface OidcJwksAuthConfig {
  readonly jwksUri: string
  readonly issuer: string
  readonly audience: string
  readonly algorithms?: readonly ('RS256' | 'ES256' | 'PS256')[] | undefined
  readonly cooldownDurationMs?: number | undefined
  readonly cacheMaxAgeMs?: number | undefined
  readonly claimMapping?: OidcClaimMapping | undefined
}

/**
 * Enterprise OIDC/JWKS AuthProvider (`ctx.enterpriseAuth`).
 * Verifies asymmetric RS256/ES256/PS256 tokens against a remote JWKS endpoint with bounded caching,
 * key rotation support, and configurable IdP claim mapping (array or space-delimited OIDC `scope`).
 */
export class OidcJwksAuthProvider extends AuthProvider {
  private readonly jwks: ReturnType<typeof createRemoteJWKSet>
  private readonly algorithms: ('RS256' | 'ES256' | 'PS256')[]

  constructor(
    ctx: Context,
    private readonly config: OidcJwksAuthConfig,
  ) {
    super(ctx)
    const parsedUrl = new URL(config.jwksUri)
    if (parsedUrl.protocol !== 'https:' && parsedUrl.protocol !== 'http:') {
      throw new Error('OidcJwksAuthProvider jwksUri must use http or https')
    }
    this.algorithms = [...(config.algorithms ?? ['RS256'])]
    this.jwks = createRemoteJWKSet(parsedUrl, {
      cooldownDuration: config.cooldownDurationMs ?? 30_000,
      cacheMaxAge: config.cacheMaxAgeMs ?? 600_000,
    })
  }

  override async verify(request: Request): Promise<TenantContext> {
    const token = extractBearerToken(request)
    let payload: JWTPayload
    try {
      const verified = await jwtVerify(token, this.jwks, {
        algorithms: this.algorithms,
        issuer: this.config.issuer,
        audience: this.config.audience,
      })
      payload = verified.payload
    } catch {
      throw new EnterpriseError('UNAUTHORIZED', 'Bearer token is invalid or expired', false)
    }

    const mapping = this.config.claimMapping
    const raw = payload as Record<string, unknown>
    const subject = readNonEmptyString(raw['sub'])
    const tenantId = readNonEmptyString(raw[mapping?.tenantId ?? 'tenant_id'])
    const workspaceId = readNonEmptyString(raw[mapping?.workspaceId ?? 'workspace_id'])
      ?? mapping?.defaultWorkspaceId
    const rawPrincipal = readNonEmptyString(raw[mapping?.principalType ?? 'principal_type'])
      ?? mapping?.defaultPrincipalType
    const principalType: PrincipalType | undefined = rawPrincipal === 'human' || rawPrincipal === 'service'
      ? rawPrincipal
      : undefined

    if (subject === undefined || tenantId === undefined || workspaceId === undefined || principalType === undefined) {
      throw new EnterpriseError('UNAUTHORIZED', 'OIDC token is missing required enterprise claims', false)
    }

    const roles = readStringListClaim(raw[mapping?.roles ?? 'roles'])
    const scopes = readStringListClaim(raw[mapping?.scopes ?? 'scopes'] ?? raw['scope'])

    return Object.freeze({
      subject,
      tenantId,
      workspaceId,
      principalType,
      roles: Object.freeze(roles),
      scopes: Object.freeze(scopes),
    })
  }
}

function readNonEmptyString(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined
  const trimmed = value.trim()
  return trimmed.length > 0 && trimmed.length <= 128 ? trimmed : undefined
}

function readStringListClaim(value: unknown): string[] {
  if (Array.isArray(value)) {
    return value
      .filter((item): item is string => typeof item === 'string')
      .map(item => item.trim())
      .filter(item => item.length > 0 && item.length <= 128)
  }
  if (typeof value === 'string') {
    return value
      .split(/\s+/u)
      .map(item => item.trim())
      .filter(item => item.length > 0 && item.length <= 128)
  }
  return []
}

/** Input claims for signing a local HS256 JWT in tests and local CLI tooling. */
export interface SignLocalJwtInput {
  readonly subject: string
  readonly tenantId: string
  readonly workspaceId: string
  readonly principalType: PrincipalType
  readonly roles?: readonly string[]
  readonly scopes?: readonly string[]
  readonly issuer: string
  readonly audience: string
  readonly hs256Secret: string
  readonly expiresIn?: string
}

/**
 * Sign a standard HS256 JWT carrying enterprise tenant claims for local dev and tests.
 * @param input - caller claims and signing parameters.
 * @returns compact JWS string.
 */
export async function signLocalJwt(input: SignLocalJwtInput): Promise<string> {
  const secret = new TextEncoder().encode(input.hs256Secret)
  return await new SignJWT({
    tenant_id: input.tenantId,
    workspace_id: input.workspaceId,
    principal_type: input.principalType,
    roles: [...(input.roles ?? [])],
    scopes: [...(input.scopes ?? [])],
  })
    .setProtectedHeader({ alg: 'HS256', typ: 'JWT' })
    .setSubject(input.subject)
    .setIssuer(input.issuer)
    .setAudience(input.audience)
    .setIssuedAt()
    .setExpirationTime(input.expiresIn ?? '2h')
    .sign(secret)
}

function extractBearerToken(request: Request): string {
  const header = request.headers.get('authorization')?.trim()
  if (header === undefined || header.length === 0) {
    throw new EnterpriseError('UNAUTHORIZED', 'Authorization header is required', false)
  }
  const match = /^Bearer\s+(\S+)$/iu.exec(header)
  if (match?.[1] === undefined) {
    throw new EnterpriseError('UNAUTHORIZED', 'Authorization header must use Bearer scheme', false)
  }
  return match[1]
}
