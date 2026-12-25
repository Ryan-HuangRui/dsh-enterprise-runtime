#!/usr/bin/env node
/** Local HS256 JWT issuer for dsh-enterprise-runtime development and verification. */

import { parseArgs } from 'node:util'
import { signLocalJwt, type PrincipalType } from '@dsh-enterprise/core'

const { values } = parseArgs({
  options: {
    sub: { type: 'string', default: 'alice' },
    tenant: { type: 'string', default: 'tenant-alpha' },
    workspace: { type: 'string', default: 'ws-prod' },
    principal: { type: 'string', default: 'human' },
    roles: { type: 'string', default: 'ops:read,ops:takeover' },
    scopes: { type: 'string', default: 'store:1001,store:1002' },
    expires: { type: 'string', default: '2h' },
  },
  strict: true,
})

const principalType: PrincipalType = values.principal === 'service' ? 'service' : 'human'
const token = await signLocalJwt({
  subject: values.sub,
  tenantId: values.tenant,
  workspaceId: values.workspace,
  principalType,
  roles: values.roles.split(',').map(s => s.trim()).filter(Boolean),
  scopes: values.scopes.split(',').map(s => s.trim()).filter(Boolean),
  issuer: process.env.ENT_LOCAL_JWT_ISSUER ?? 'dsh-enterprise-local',
  audience: process.env.ENT_LOCAL_JWT_AUDIENCE ?? 'dsh-enterprise-runtime',
  hs256Secret: process.env.ENT_LOCAL_JWT_SECRET ?? 'ent-local-hs256-jwt-secret-key-2026',
  expiresIn: values.expires,
})

process.stdout.write(`${token}\n`)
