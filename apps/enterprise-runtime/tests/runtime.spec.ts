import { readFile } from 'node:fs/promises'
import { describe, expect, it } from 'vitest'
import { resolveEnterpriseBootstrapEnv } from '../src/bootstrap.ts'
import { redactText } from '../src/logging.ts'

describe('@dsh-enterprise/runtime-app', () => {
  it('validates Nacos bootstrap environment and rejects placeholders or relative log paths', () => {
    const resolved = resolveEnterpriseBootstrapEnv({
      ENT_NACOS_SERVER_ADDR: 'http://127.0.0.1:8848',
      ENT_NACOS_NAMESPACE: 'ent-local',
      ENT_NACOS_GROUP: 'DEFAULT_GROUP',
      ENT_NACOS_DATA_ID: 'enterprise-runtime.yml',
      ENT_RUNTIME_LOG_PATH: '/tmp/enterprise-runtime.log',
    })
    expect(resolved.nacos).toMatchObject({
      serverAddr: 'http://127.0.0.1:8848',
      namespace: 'ent-local',
      group: 'DEFAULT_GROUP',
      dataId: 'enterprise-runtime.yml',
    })
    expect(resolved.logPath).toBe('/tmp/enterprise-runtime.log')

    expect(() => resolveEnterpriseBootstrapEnv({
      ENT_NACOS_SERVER_ADDR: '<nacos-url>',
      ENT_NACOS_NAMESPACE: 'ent-local',
      ENT_NACOS_GROUP: 'DEFAULT_GROUP',
      ENT_NACOS_DATA_ID: 'enterprise-runtime.yml',
    })).toThrow('placeholder')

    expect(() => resolveEnterpriseBootstrapEnv({
      ENT_NACOS_SERVER_ADDR: 'http://127.0.0.1:8848',
      ENT_NACOS_NAMESPACE: 'ent-local',
      ENT_NACOS_GROUP: 'DEFAULT_GROUP',
      ENT_NACOS_DATA_ID: 'enterprise-runtime.yml',
      ENT_RUNTIME_LOG_PATH: 'relative.log',
    })).toThrow('absolute')
  })

  it('redacts URLs, JWTs, Bearer tokens, and key-value secrets in logs', () => {
    const raw = 'Failed mysql://ent:topsecret@127.0.0.1:3306/db with Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJhIn0.sig123 password=pw123'
    const clean = redactText(raw)
    expect(clean).not.toMatch(/topsecret|eyJhbGci|sig123|pw123|127\.0\.0\.1/u)
  })

  it('keeps the headless runtime composition closed against Web, Desktop, HMR, and local authoring plugins', async () => {
    const source = await readFile(new URL('../src/runtime.ts', import.meta.url), 'utf8')
    const forbidden = [
      '@deepseek-ai/dsh-web-app',
      '@deepseek-ai/dsh-desktop',
      '@deepseek-ai/dsh-settings-local',
      '@deepseek-ai/dsh-credentials-local',
      '@deepseek-ai/dsh-credentials-env',
      '@deepseek-ai/cordis-plugin-hmr',
      '@deepseek-ai/cordis-plugin-loader',
    ]
    for (const pkg of forbidden) expect(source).not.toContain(pkg)
    expect(source).not.toContain('process.exit')

    const requiredNativeGuardsAndCompaction = [
      '@deepseek-ai/dsh-token-meter',
      '@deepseek-ai/dsh-compaction-tool-result-pruner',
      '@deepseek-ai/dsh-compaction-basic',
      '@deepseek-ai/dsh-repeat-tool-reminder',
      '@deepseek-ai/dsh-llm-retry',
      '@deepseek-ai/dsh-otel',
    ]
    for (const pkg of requiredNativeGuardsAndCompaction) expect(source).toContain(pkg)
  })
})
