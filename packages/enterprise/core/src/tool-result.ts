/** Authoritative DSH `tool/result` success/failure projection shared across live SSE, turn evidence, and persisted events. */

/** External execution status projected for one tool call result. */
export type ToolResultStatus = 'completed' | 'failed'

/** Structural view of a DSH `tool/result` event payload (live or deserialized from durable storage). */
export interface ToolResultEventDataLike {
  readonly message?: {
    readonly isError?: unknown
    readonly toolCallId?: unknown
  } | null
  readonly error?: unknown
}

/**
 * Determine whether a DSH `tool/result` event payload represents a failed tool call.
 * Follows DSH Agent Loop semantics (`message.isError === true`) while preserving compatibility with `data.error`.
 * @param data - live or persisted `tool/result` event payload.
 * @returns `true` when the tool execution failed, otherwise `false`.
 */
export function isToolResultError(data: ToolResultEventDataLike | Readonly<Record<string, unknown>>): boolean {
  if (data.error !== undefined && data.error !== null) return true
  const msg = data.message
  return typeof msg === 'object' && msg !== null && (msg as { readonly isError?: unknown }).isError === true
}

/**
 * Resolve the external `'completed' | 'failed'` status for a DSH `tool/result` event payload.
 * @param data - live or persisted `tool/result` event payload.
 * @returns `'failed'` when `message.isError === true` or `data.error` is present; `'completed'` otherwise.
 */
export function resolveToolResultStatus(
  data: ToolResultEventDataLike | Readonly<Record<string, unknown>>,
): ToolResultStatus {
  return isToolResultError(data) ? 'failed' : 'completed'
}

/**
 * Project persisted `ent_session_event` payload data for external event queries (`GET /v1/sessions/:id/events`
 * and SSE replay), enriching `tool/result` events with consistent `status` and `isError` fields while
 * preserving all raw persisted DSH fields.
 * @param eventType - persisted DSH session event type (e.g. `'tool/result'`).
 * @param rawData - deserialized `data` object from `ent_session_event.event_json`.
 * @returns projected payload data with consistent `status` and `isError` on `tool/result` events.
 */
export function projectPersistedEventData(
  eventType: string,
  rawData: Readonly<Record<string, unknown>>,
): Readonly<Record<string, unknown>> {
  if (eventType !== 'tool/result') return rawData
  const isError = isToolResultError(rawData)
  return {
    ...rawData,
    status: isError ? 'failed' : 'completed',
    isError,
  }
}
