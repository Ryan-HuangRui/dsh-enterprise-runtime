/** Deep post-execute PII and credential redaction for tool results and error payloads. */

import type { ContentBlock } from '@deepseek-ai/dsh-llm'

/** Lossless JSON value structurally compatible with DSH `JsonValue`. */
export type RedactedJsonValue =
  | string
  | number
  | boolean
  | null
  | RedactedJsonValue[]
  | { [key: string]: RedactedJsonValue }

/** Outcome of scrubbing a string or structured JSON value. */
export interface RedactionReport<T> {
  readonly redacted: T
  readonly count: number
  readonly rulesMatched: readonly string[]
}

interface RedactionRule {
  readonly name: string
  readonly pattern: RegExp
  readonly replace: string | ((...args: string[]) => string)
}

const REDACTION_RULES: readonly RedactionRule[] = [
  {
    name: 'jwt',
    pattern: /\beyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b/gu,
    replace: '[REDACTED_JWT]',
  },
  {
    name: 'bearer_token',
    pattern: /\b(Bearer\s+)[a-z0-9._~+/=-]{6,}/giu,
    replace: '$1[REDACTED_TOKEN]',
  },
  {
    name: 'url_credentials',
    pattern: /([a-z][a-z0-9+.-]*:\/\/)([^/\s:@]+):([^/\s@]+)@/giu,
    replace: '$1[REDACTED_CREDENTIALS]@',
  },
  {
    name: 'api_key',
    pattern: /\b(?:sk|ak|pk|ent-local-mock)[-_][A-Za-z0-9_-]{8,}\b/gu,
    replace: '[REDACTED_API_KEY]',
  },
  {
    name: 'kv_secret',
    pattern: /\b(password|passwd|secret|api[_-]?key|access[_-]?token|refresh[_-]?token)(\s*[:=]\s*)([^\s,;'"}\]]+)/giu,
    replace: '$1$2[REDACTED_SECRET]',
  },
  {
    name: 'phone_cn',
    pattern: /(?<!\d)(1[3-9]\d)\d{4}(\d{4})(?!\d)/gu,
    replace: '$1****$2',
  },
  {
    name: 'email',
    pattern: /\b([A-Za-z0-9._%+-])[A-Za-z0-9._%+-]*@([A-Za-z0-9.-]+\.[A-Za-z]{2,})\b/gu,
    replace: '$1***@$2',
  },
]

/**
 * Scrub credentials and PII from a plain string while reporting matched rule names (never raw values).
 * @param input - raw text returned by an upstream tool or error.
 * @returns redacted text and matched rule telemetry.
 */
export function redactTextPayload(input: string): RedactionReport<string> {
  let current = input
  let count = 0
  const matched = new Set<string>()

  for (const rule of REDACTION_RULES) {
    let ruleHits = 0
    const next = current.replace(rule.pattern, (...args: string[]) => {
      ruleHits += 1
      if (typeof rule.replace === 'function') return rule.replace(...args)
      return applyReplacementGroups(rule.replace, args)
    })
    if (ruleHits > 0) {
      current = next
      count += ruleHits
      matched.add(rule.name)
    }
  }

  return {
    redacted: current,
    count,
    rulesMatched: [...matched],
  }
}

/**
 * Recursively scrub all string leaves inside a lossless JSON tool value.
 * @param value - canonical tool output value.
 * @returns deep-redacted lossless JSON value and aggregated rule telemetry.
 */
export function redactJsonPayload(value: unknown): RedactionReport<RedactedJsonValue> {
  const matched = new Set<string>()
  let total = 0

  const walk = (node: unknown): RedactedJsonValue => {
    if (typeof node === 'string') {
      const res = redactTextPayload(node)
      total += res.count
      for (const r of res.rulesMatched) matched.add(r)
      return res.redacted
    }
    if (typeof node === 'number' || typeof node === 'boolean' || node === null) {
      return node
    }
    if (Array.isArray(node)) {
      return node.map(item => walk(item))
    }
    if (typeof node === 'object') {
      const out: { [key: string]: RedactedJsonValue } = {}
      for (const [k, v] of Object.entries(node as Record<string, unknown>)) {
        if (v !== undefined) out[k] = walk(v)
      }
      return out
    }
    return null
  }

  return {
    redacted: walk(value),
    count: total,
    rulesMatched: [...matched],
  }
}

/**
 * Scrub text content blocks in a tool error result (`tools/post-execute` failure path).
 * @param blocks - model-facing content blocks returned by a failed tool call.
 * @returns redacted content blocks and aggregated rule telemetry.
 */
export function redactContentBlocks(blocks: readonly ContentBlock[]): RedactionReport<ContentBlock[]> {
  const matched = new Set<string>()
  let total = 0
  const redacted: ContentBlock[] = blocks.map((block) => {
    if (block.type !== 'text') return block
    const res = redactTextPayload(block.text)
    total += res.count
    for (const r of res.rulesMatched) matched.add(r)
    return res.count > 0 ? { ...block, text: res.redacted } : block
  })
  return {
    redacted,
    count: total,
    rulesMatched: [...matched],
  }
}

function applyReplacementGroups(template: string, matchArgs: readonly string[]): string {
  return template.replace(/\$(\d+)/gu, (_m, idxText: string) => {
    const idx = Number(idxText)
    return matchArgs[idx] ?? ''
  })
}
