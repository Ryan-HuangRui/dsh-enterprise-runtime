/** Stable enterprise domain error vocabulary and HTTP status mapping. */

/** Stable machine-readable error codes returned by the Enterprise Runtime API. */
export type EnterpriseErrorCode =
  | 'INVALID_REQUEST'
  | 'UNAUTHORIZED'
  | 'FORBIDDEN_TENANT'
  | 'FORBIDDEN_PRINCIPAL'
  | 'PROFILE_NOT_FOUND'
  | 'PROFILE_INPUT_INVALID'
  | 'MODEL_ROUTE_NOT_FOUND'
  | 'MODEL_SELECTION_INVALID'
  | 'MCP_SERVER_NOT_FOUND'
  | 'MCP_DISCOVERY_FAILED'
  | 'CATALOG_VERSION_MISMATCH'
  | 'SESSION_NOT_FOUND'
  | 'SESSION_BUSY'
  | 'TURN_NOT_FOUND'
  | 'IDEMPOTENCY_CONFLICT'
  | 'RUNTIME_NOT_READY'
  | 'RUNTIME_CAPACITY_EXCEEDED'
  | 'POLICY_DENIED'
  | 'FORBIDDEN_APPROVAL'
  | 'APPROVAL_NOT_FOUND'
  | 'APPROVAL_ALREADY_RESOLVED'
  | 'APPROVAL_EXPIRED'
  | 'TENANT_QUOTA_EXCEEDED'
  | 'MEMORY_WRITE_DENIED'
  | 'FORBIDDEN_TAKEOVER'
  | 'SANDBOX_EXECUTION_FAILED'
  | 'ARTIFACT_NOT_FOUND'
  | 'FORBIDDEN_ARTIFACT'
  | 'SKILL_NOT_FOUND'
  | 'FORBIDDEN_SKILL_REFERENCE'
  | 'IDEMPOTENCY_IN_FLIGHT'
  | 'PATROL_RUN_NOT_FOUND'
  | 'PATROL_REVIEW_INVALID'
  | 'MODEL_UPSTREAM_ERROR'
  | 'RUNTIME_INTERNAL_ERROR'

const STATUS_BY_CODE: Readonly<Record<EnterpriseErrorCode, number>> = {
  INVALID_REQUEST: 400,
  UNAUTHORIZED: 401,
  FORBIDDEN_TENANT: 403,
  FORBIDDEN_PRINCIPAL: 403,
  PROFILE_NOT_FOUND: 404,
  PROFILE_INPUT_INVALID: 400,
  MODEL_ROUTE_NOT_FOUND: 404,
  MODEL_SELECTION_INVALID: 400,
  MCP_SERVER_NOT_FOUND: 404,
  MCP_DISCOVERY_FAILED: 502,
  CATALOG_VERSION_MISMATCH: 409,
  SESSION_NOT_FOUND: 404,
  SESSION_BUSY: 409,
  TURN_NOT_FOUND: 404,
  IDEMPOTENCY_CONFLICT: 409,
  RUNTIME_NOT_READY: 503,
  RUNTIME_CAPACITY_EXCEEDED: 429,
  POLICY_DENIED: 403,
  FORBIDDEN_APPROVAL: 403,
  APPROVAL_NOT_FOUND: 404,
  APPROVAL_ALREADY_RESOLVED: 409,
  APPROVAL_EXPIRED: 410,
  TENANT_QUOTA_EXCEEDED: 429,
  MEMORY_WRITE_DENIED: 400,
  FORBIDDEN_TAKEOVER: 403,
  SANDBOX_EXECUTION_FAILED: 500,
  ARTIFACT_NOT_FOUND: 404,
  FORBIDDEN_ARTIFACT: 403,
  SKILL_NOT_FOUND: 404,
  FORBIDDEN_SKILL_REFERENCE: 403,
  IDEMPOTENCY_IN_FLIGHT: 409,
  PATROL_RUN_NOT_FOUND: 404,
  PATROL_REVIEW_INVALID: 422,
  MODEL_UPSTREAM_ERROR: 502,
  RUNTIME_INTERNAL_ERROR: 500,
}

/** Sanitized structured error detail safe for API responses and persistence. */
export interface EnterpriseErrorDetail {
  readonly code: EnterpriseErrorCode
  readonly message: string
  readonly retryable: boolean
  readonly details?: Readonly<Record<string, unknown>>
}

/** Domain error carrying stable error code, HTTP status, and retryability. */
export class EnterpriseError extends Error {
  readonly code: EnterpriseErrorCode
  readonly httpStatus: number
  readonly retryable: boolean
  readonly details: Readonly<Record<string, unknown>> | undefined

  constructor(
    code: EnterpriseErrorCode,
    message: string,
    retryable: boolean = false,
    details?: Readonly<Record<string, unknown>>,
  ) {
    super(message)
    this.name = 'EnterpriseError'
    this.code = code
    this.httpStatus = STATUS_BY_CODE[code]
    this.retryable = retryable
    this.details = details
  }

  /** Project into a sanitized API-safe detail payload. */
  toDetail(): EnterpriseErrorDetail {
    return {
      code: this.code,
      message: this.message,
      retryable: this.retryable,
      ...(this.details === undefined ? {} : { details: this.details }),
    }
  }
}

/**
 * Convert any thrown value into a sanitized HTTP status and error envelope.
 * Never exposes internal error messages, URLs, or credentials for unknown errors.
 * @param requestId - request correlation identifier if present.
 * @param error - caught value from route or domain execution.
 * @returns HTTP status and serialized JSON envelope.
 */
export function mapErrorToHttp(
  requestId: string | null,
  error: unknown,
): { status: number; body: { requestId: string | null; error: EnterpriseErrorDetail } } {
  if (error instanceof EnterpriseError) {
    return {
      status: error.httpStatus,
      body: { requestId, error: error.toDetail() },
    }
  }
  return {
    status: 500,
    body: {
      requestId,
      error: {
        code: 'RUNTIME_INTERNAL_ERROR',
        message: 'Runtime operation failed',
        retryable: true,
      },
    },
  }
}
