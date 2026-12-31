import { createToolResultMessage, ToolCallId } from '@deepseek-ai/dsh-llm'
import { SessionSeq, type SessionEvent } from '@deepseek-ai/dsh-session'
import {
  isToolResultError,
  projectPersistedEventData,
  resolveToolResultStatus,
} from '@dsh-enterprise/core'
import { projectPersistedEventRow } from '@dsh-enterprise/store-mysql'
import { describe, expect, it } from 'vitest'
import { projectToolResultEvent } from '../src/coordinator.ts'

function makeToolResultEvent(opts: {
  readonly seq: number
  readonly callId: string
  readonly text: string
  readonly isError?: boolean
  readonly error?: { name: string; code: string; reason?: string }
}): SessionEvent<'tool/result'> {
  const message = createToolResultMessage({
    callId: ToolCallId(opts.callId),
    content: [{ type: 'text', text: opts.text }],
    isError: opts.isError ?? false,
  })
  return {
    seq: SessionSeq(opts.seq),
    type: 'tool/result',
    time: Date.parse('2026-12-31T07:00:00.000Z'),
    surfaceOp: 'append',
    data: {
      turn: 0,
      step: 0,
      message,
      ...(opts.error === undefined ? {} : { error: opts.error }),
    },
  }
}

describe('tool/result status projection consistency (DSH message.isError + data.error)', () => {
  it('treats DSH message.isError=true with omitted data.error as failed across SSE, turn evidence, and persisted events', () => {
    const event = makeToolResultEvent({
      seq: 4,
      callId: 'tc_fail_is_error',
      text: 'tool execution failed',
      isError: true,
    })

    expect(event.data.error).toBeUndefined()
    expect(isToolResultError(event.data)).toBe(true)
    expect(resolveToolResultStatus(event.data)).toBe('failed')

    const { summary, sseEvent } = projectToolResultEvent({
      sessionId: 'ses_1',
      turnId: 'trn_1',
      event,
      meta: { name: 'mcp__ops__query', args: { storeId: '1001' } },
    })

    expect(summary).toMatchObject({
      callId: 'tc_fail_is_error',
      name: 'mcp__ops__query',
      arguments: { storeId: '1001' },
      status: 'failed',
    })
    expect(sseEvent).toEqual({
      sessionId: 'ses_1',
      turnId: 'trn_1',
      sequence: 4,
      type: 'tool_result',
      time: '2026-12-31T07:00:00.000Z',
      data: {
        callId: 'tc_fail_is_error',
        name: 'mcp__ops__query',
        status: 'failed',
      },
    })

    const persisted = projectPersistedEventData('tool/result', JSON.parse(JSON.stringify(event.data)) as Record<string, unknown>)
    expect(persisted['status']).toBe('failed')
    expect(persisted['isError']).toBe(true)
  })

  it('preserves data.error failure semantics and marks non-error tool/result as completed across all projections', () => {
    const isErrorEvent = makeToolResultEvent({
      seq: 3,
      callId: 'tc_persisted_is_error',
      text: 'boom',
      isError: true,
    })
    const legacyErrorEvent = makeToolResultEvent({
      seq: 5,
      callId: 'tc_legacy_data_error',
      text: 'legacy error payload',
      isError: false,
      error: { name: 'ToolError', code: 'E_FAIL', reason: 'failed' },
    })
    const successEvent = makeToolResultEvent({
      seq: 6,
      callId: 'tc_ok',
      text: 'ok',
      isError: false,
    })

    const legacyProj = projectToolResultEvent({
      sessionId: 'ses_1',
      turnId: 'trn_1',
      event: legacyErrorEvent,
      meta: { name: 'mcp__ops__legacy', args: {} },
    })
    expect(legacyProj.summary.status).toBe('failed')
    expect(legacyProj.sseEvent.data['status']).toBe('failed')

    const okProj = projectToolResultEvent({
      sessionId: 'ses_1',
      turnId: 'trn_1',
      event: successEvent,
      meta: { name: 'mcp__ops__ok', args: {} },
    })
    expect(okProj.summary.status).toBe('completed')
    expect(okProj.sseEvent.data['status']).toBe('completed')

    // Non-tool/result payloads pass through unchanged
    const passthrough = { turn: 0 }
    expect(projectPersistedEventData('turn/start', passthrough)).toBe(passthrough)

    // Verify MysqlEnterpriseStore.readEvents row projection produces consistent status and isError fields
    const rows = [isErrorEvent, legacyErrorEvent, successEvent].map(ev => projectPersistedEventRow({
      session_id: 'ses_1',
      sequence: ev.seq,
      turn_id: 'trn_1',
      event_type: ev.type,
      event_time: new Date(ev.time),
      event_json: JSON.stringify(ev),
    }))
    expect(rows[0]?.data['status']).toBe('failed')
    expect(rows[0]?.data['isError']).toBe(true)
    expect(rows[1]?.data['status']).toBe('failed')
    expect(rows[1]?.data['isError']).toBe(true)
    expect(rows[2]?.data['status']).toBe('completed')
    expect(rows[2]?.data['isError']).toBe(false)
  })
})
