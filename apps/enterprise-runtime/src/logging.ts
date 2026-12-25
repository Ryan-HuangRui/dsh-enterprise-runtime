/** Process-local structured JSON logger writing identically to stdout and an absolute log file with secret redaction. */

import { createWriteStream, type WriteStream } from 'node:fs'
import { mkdir } from 'node:fs/promises'
import { dirname } from 'node:path'
import type { Context, Exporter, Message } from '@deepseek-ai/cordis'

const URL_PATTERN = /\b(?:https?|mysql|redis):\/\/[^\s"']+/giu
const CREDENTIAL_PAIR = /\b(?:authorization|api[-_]?key|token|password|secret)\b\s*[:=]?\s*(?:bearer\s+)?[^\s,;}"]+/giu
const BEARER_PATTERN = /\bbearer\s+[a-z0-9._~+/-]+=*/giu
const JWT_PATTERN = /\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b/gu

/**
 * Install a structured JSON log exporter that fans out to stdout and `logPath`.
 * @param ctx - root Cordis context.
 * @param logPath - absolute file path for operational logs.
 */
export async function installStructuredLogging(ctx: Context, logPath: string): Promise<void> {
  await mkdir(dirname(logPath), { recursive: true })
  const stream = createWriteStream(logPath, { flags: 'a', encoding: 'utf8' })
  await waitForStreamOpen(stream)
  ctx.effect(() => async () => { await closeWriteStream(stream) }, 'enterprise-runtime: close log stream')
  ctx.logger.exporter(createJsonExporter(stream))
}

/** Sanitize and flatten one Cordis log message so URLs, JWTs, and credentials never reach logs. */
export function sanitizeLogMessage(message: Message): string {
  return message.args.map((arg) => {
    if (arg instanceof Error) return sanitizeError(arg)
    if (typeof arg === 'string') return redactText(arg)
    if (typeof arg === 'number' || typeof arg === 'boolean' || arg === null) return String(arg)
    return '[object]'
  }).join(' ')
}

/** Redact URLs, Bearer tokens, JWTs, and key-value credentials from arbitrary text. */
export function redactText(value: string): string {
  return value
    .replace(URL_PATTERN, '[endpoint]')
    .replace(JWT_PATTERN, '[jwt]')
    .replace(CREDENTIAL_PAIR, '[credential]')
    .replace(BEARER_PATTERN, '[credential]')
}

function sanitizeError(error: Error): string {
  const code = 'code' in error && typeof error.code === 'string' && /^[A-Z0-9_-]+$/u.test(error.code)
    ? ` code=${error.code}`
    : ''
  const frames = (error.stack ?? '').split('\n').slice(1, 4).map(line => redactText(line.trim())).join(' | ')
  return [`[${error.name}${code}]`, redactText(error.message), frames].filter(p => p.length > 0).join(' ').slice(0, 2_000)
}

function createJsonExporter(stream: WriteStream): Exporter {
  return {
    colors: false,
    export(message) {
      const record = `${JSON.stringify({
        timestamp: new Date(message.ts).toISOString(),
        level: message.type,
        logger: message.name,
        message: sanitizeLogMessage(message),
      })}\n`
      process.stdout.write(record)
      stream.write(record)
    },
  }
}

async function waitForStreamOpen(stream: WriteStream): Promise<void> {
  if (!stream.pending) return
  await new Promise<void>((resolve, reject) => {
    const onOpen = (): void => { cleanup(); resolve() }
    const onError = (err: Error): void => { cleanup(); reject(err) }
    const cleanup = (): void => {
      stream.off('open', onOpen)
      stream.off('error', onError)
    }
    stream.once('open', onOpen)
    stream.once('error', onError)
  })
}

async function closeWriteStream(stream: WriteStream): Promise<void> {
  if (stream.closed) return
  await new Promise<void>((resolve, reject) => {
    stream.once('error', reject)
    stream.end(() => {
      stream.off('error', reject)
      resolve()
    })
  })
}
