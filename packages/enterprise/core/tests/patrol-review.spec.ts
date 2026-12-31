import { describe, expect, it } from 'vitest'
import {
  assertPatrolReviewRequestValid,
  isPatrolScopeAuthorized,
  parsePatrolReviewSubmission,
  validatePatrolReviewSubmission,
  type PatrolReviewRequest,
  type TenantContext,
} from '../src/index.ts'

const patrolServiceActor: TenantContext = {
  subject: 'patrol-worker',
  tenantId: 'tenant-review',
  workspaceId: 'ws-prod',
  principalType: 'service',
  roles: ['patrol:run'],
  scopes: ['store:1001', 'store:1002'],
}

const sampleRequest: PatrolReviewRequest = {
  batchId: 'recon-batch-2026-01',
  subjectKind: 'reconciliation_ticket',
  items: [
    {
      itemId: 'TKT-1001',
      scopeRef: 'store:1001',
      summary: 'Synthetic settlement delay ticket',
      metadata: { source: 'synthetic-adapter', amountCents: 1200 },
    },
    {
      itemId: 'TKT-1002',
      scopeRef: 'store:1002',
      summary: 'Synthetic duplicate ledger posting ticket',
      metadata: { source: 'synthetic-adapter', amountCents: 4500 },
    },
  ],
}

function validSubmission(): Record<string, unknown> {
  return {
    batchId: 'recon-batch-2026-01',
    overallVerdict: 'action_required',
    summary: 'Reviewed 2 synthetic reconciliation tickets: 1 benign, 1 needs recovery.',
    items: [
      {
        itemId: 'TKT-1001',
        verdict: 'benign',
        authorizedScope: 'store:1001',
        evidence: [
          {
            source: 'mcp__metrics__fetch_reconciliation_batch',
            reference: 'artifact:batch-01#L12',
            summary: 'Settlement cleared on subsequent retry window',
          },
        ],
        impact: {
          severity: 'none',
          summary: 'No net ledger variance remains.',
          affectedCount: 0,
        },
      },
      {
        itemId: 'TKT-1002',
        verdict: 'needs_recovery',
        authorizedScope: 'store:1002',
        evidence: [
          {
            source: 'run_sandbox_python',
            reference: 'sandbox:diff-summary',
            summary: 'Duplicate posting of 4500 cents confirmed across ledger and settlement',
          },
        ],
        impact: {
          severity: 'medium',
          summary: 'Single ticket over-posted by 4500 cents.',
          affectedCount: 1,
          metrics: { deltaCents: 4500 },
        },
        recoveryBasis: {
          action: 'Post compensating reversal entry for synthetic ticket TKT-1002',
          rationale: 'Sandbox diff proves duplicate settlement entry with identical idempotency token',
          reversible: true,
          requiresApproval: true,
          reference: 'runbook:synthetic-recon-v1',
        },
        details: { adapterTag: 'synthetic-recon' },
      },
    ],
  }
}

describe('@dsh-enterprise/core structured patrol review contract', () => {
  it('accepts a valid exact-once submission and preserves opaque adapter details', () => {
    expect(() => { assertPatrolReviewRequestValid(sampleRequest, patrolServiceActor, 'store:1001') }).not.toThrow()
    const validated = validatePatrolReviewSubmission(validSubmission(), sampleRequest, patrolServiceActor)
    expect(validated.batchId).toBe('recon-batch-2026-01')
    expect(validated.overallVerdict).toBe('action_required')
    expect(validated.items).toHaveLength(2)
    expect(validated.items[1]?.details).toEqual({ adapterTag: 'synthetic-recon' })
    expect(parsePatrolReviewSubmission(validated)).toEqual(validated)
  })

  it('rejects duplicate request itemIds and unauthorized request scopes before model execution', () => {
    expect(() => {
      assertPatrolReviewRequestValid({
        batchId: 'b-dup',
        items: [{ itemId: 'TKT-1' }, { itemId: 'TKT-1' }],
      }, patrolServiceActor, 'store:1001')
    }).toThrow(/duplicate/u)

    expect(() => {
      assertPatrolReviewRequestValid({
        batchId: 'b-unauth',
        items: [{ itemId: 'TKT-9999', scopeRef: 'store:9999' }],
      }, patrolServiceActor, 'store:1001')
    }).toThrow(/not authorized/u)

    expect(isPatrolScopeAuthorized({ ...patrolServiceActor, scopes: ['store:*'] }, 'store:9999')).toBe(true)
    expect(isPatrolScopeAuthorized({ ...patrolServiceActor, roles: ['ops:admin'], scopes: [] }, 'store:9999')).toBe(true)
  })

  it('rejects missing, duplicate, and unknown tickets', () => {
    const missing = validSubmission()
    missing['items'] = [(missing['items'] as unknown[])[0]]
    expect(() => validatePatrolReviewSubmission(missing, sampleRequest, patrolServiceActor))
      .toThrow(/missing=\[TKT-1002\]/u)

    const duplicate = validSubmission()
    const first = (duplicate['items'] as unknown[])[0]
    duplicate['items'] = [first, first]
    expect(() => validatePatrolReviewSubmission(duplicate, sampleRequest, patrolServiceActor))
      .toThrow(/duplicate=\[TKT-1001\]/u)

    const unknown = validSubmission()
    ;(unknown['items'] as unknown[]).push({
      itemId: 'TKT-9999',
      verdict: 'benign',
      authorizedScope: 'store:1001',
      evidence: [{ source: 'logs', reference: 'line:1', summary: 'extra' }],
      impact: { severity: 'none', summary: 'none' },
    })
    expect(() => validatePatrolReviewSubmission(unknown, sampleRequest, patrolServiceActor))
      .toThrow(/unknown=\[TKT-9999\]/u)
  })

  it('rejects unauthorized scopes, missing evidence, missing recoveryBasis, batchId mismatch, and inconsistent ok verdict', () => {
    const wrongScope = validSubmission()
    ;(wrongScope['items'] as Array<Record<string, unknown>>)[0]!['authorizedScope'] = 'store:9999'
    expect(() => validatePatrolReviewSubmission(wrongScope, sampleRequest, patrolServiceActor))
      .toThrow(/unauthorized scope/u)

    const mismatchedExpectedScope = validSubmission()
    ;(mismatchedExpectedScope['items'] as Array<Record<string, unknown>>)[0]!['authorizedScope'] = 'store:1002'
    expect(() => validatePatrolReviewSubmission(mismatchedExpectedScope, sampleRequest, patrolServiceActor))
      .toThrow(/does not match expected scope/u)

    const missingEvidence = validSubmission()
    ;(missingEvidence['items'] as Array<Record<string, unknown>>)[0]!['evidence'] = []
    expect(() => validatePatrolReviewSubmission(missingEvidence, sampleRequest, patrolServiceActor))
      .toThrow(/schema validation/u)

    const missingRecovery = validSubmission()
    delete (missingRecovery['items'] as Array<Record<string, unknown>>)[1]!['recoveryBasis']
    expect(() => validatePatrolReviewSubmission(missingRecovery, sampleRequest, patrolServiceActor))
      .toThrow(/requires a non-empty recoveryBasis/u)

    const wrongBatch = validSubmission()
    wrongBatch['batchId'] = 'other-batch'
    expect(() => validatePatrolReviewSubmission(wrongBatch, sampleRequest, patrolServiceActor))
      .toThrow(/does not match requested batchId/u)

    const inconsistentOk = validSubmission()
    inconsistentOk['overallVerdict'] = 'ok'
    expect(() => validatePatrolReviewSubmission(inconsistentOk, sampleRequest, patrolServiceActor))
      .toThrow(/cannot be "ok"/u)

    // Omitted item.scopeRef must strictly match defaultScopeRef even when caller has store:*
    const wildcardActor: TenantContext = { ...patrolServiceActor, scopes: ['store:*'] }
    const defaultScopeReq: PatrolReviewRequest = {
      batchId: 'batch-default-scope',
      items: [{ itemId: 'TKT-DEF-1' }],
    }
    expect(() => validatePatrolReviewSubmission({
      batchId: 'batch-default-scope',
      overallVerdict: 'ok',
      summary: 'Mismatched default store scope',
      items: [{
        itemId: 'TKT-DEF-1',
        verdict: 'benign',
        authorizedScope: 'store:9999',
        evidence: [{ source: 'logs', reference: 'ref', summary: 'ok' }],
        impact: { severity: 'none', summary: 'none' },
      }],
    }, defaultScopeReq, wildcardActor, 'store:1001')).toThrow(/does not match expected scope "store:1001"/u)
  })
})
