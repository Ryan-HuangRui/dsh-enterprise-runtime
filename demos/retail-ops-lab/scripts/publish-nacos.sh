#!/usr/bin/env bash
set -euo pipefail

# Render enterprise-runtime-v1 YAML into gitignored .local/enterprise/
# and publish it to local Nacos 3 (namespace=ent-local).

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
LOCAL_DIR="${REPO_ROOT}/.local/enterprise"
ENV_FILE="${LOCAL_DIR}/.env.local"

if [[ -f "${ENV_FILE}" ]]; then
  set -a
  # shellcheck disable=SC1090
  source "${ENV_FILE}"
  set +a
fi

mkdir -p "${LOCAL_DIR}"

NACOS_SERVER_ADDR="${ENT_NACOS_SERVER_ADDR:-http://127.0.0.1:8848}"
NACOS_CONSOLE_ADDR="${ENT_NACOS_CONSOLE_ADDR:-http://127.0.0.1:18080}"
NACOS_NAMESPACE="${ENT_NACOS_NAMESPACE:-ent-local}"
NACOS_GROUP="${ENT_NACOS_GROUP:-DEFAULT_GROUP}"
NACOS_DATA_ID="${ENT_NACOS_DATA_ID:-enterprise-runtime-local.yml}"

HTTP_HOST="${ENT_LOCAL_HTTP_HOST:-127.0.0.1}"
HTTP_PORT="${ENT_LOCAL_HTTP_PORT:-8080}"

JWT_ISSUER="${ENT_LOCAL_JWT_ISSUER:-dsh-enterprise-local}"
JWT_AUDIENCE="${ENT_LOCAL_JWT_AUDIENCE:-dsh-enterprise-runtime}"
JWT_SECRET="${ENT_LOCAL_JWT_SECRET:-ent-local-hs256-jwt-secret-key-2026}"

MYSQL_USER="${ENT_LOCAL_MYSQL_USER:-ent_runtime}"
MYSQL_PASSWORD="${ENT_LOCAL_MYSQL_PASSWORD:-ent_local_runtime_pw}"
MYSQL_HOST="${ENT_LOCAL_MYSQL_HOST:-127.0.0.1}"
MYSQL_PORT="${ENT_LOCAL_MYSQL_PORT:-3306}"
MYSQL_DB="${ENT_LOCAL_MYSQL_DB:-ent_runtime}"
MYSQL_URI="mysql://${MYSQL_USER}:${MYSQL_PASSWORD}@${MYSQL_HOST}:${MYSQL_PORT}/${MYSQL_DB}?allowPublicKeyRetrieval=true"

MODEL_ROUTE_REF="${ENT_LOCAL_MODEL_ROUTE_REF:-deepseek-main}"
MODEL_CONFIG_VERSION="${ENT_LOCAL_MODEL_CONFIG_VERSION:-v1}"
MODEL_PROVIDER="${ENT_LOCAL_MODEL_PROVIDER:-deepseek}"
MODEL_BASE_URL="${ENT_LOCAL_MODEL_BASE_URL:-http://127.0.0.1:18088/v1}"
MODEL_NAME="${ENT_LOCAL_MODEL_NAME:-deepseek-flash}"
MODEL_API_KEY="${ENT_LOCAL_MODEL_API_KEY:-ent-local-mock-model-key}"

LOGS_MCP_PORT="${ENT_LAB_LOGS_MCP_PORT:-19001}"
METRICS_MCP_PORT="${ENT_LAB_METRICS_MCP_PORT:-19002}"
POS_OPS_MCP_PORT="${ENT_LAB_POS_OPS_MCP_PORT:-19003}"
LOGS_MCP_TOKEN="${ENT_LAB_LOGS_MCP_TOKEN:-ent-local-mcp-logs-token}"

REDIS_URL="${ENT_LOCAL_REDIS_URL:-redis://127.0.0.1:6379/0}"
REDIS_PREFIX="${ENT_LOCAL_REDIS_PREFIX:-ent:}"
QUOTA_RPM="${ENT_LOCAL_QUOTA_RPM:-60}"
QUOTA_CONC="${ENT_LOCAL_QUOTA_CONC:-8}"

DEPLOYMENT_FILE="${LOCAL_DIR}/${NACOS_DATA_ID}"

cat > "${DEPLOYMENT_FILE}" <<EOF
enterpriseDeploymentVersion: enterprise-runtime-v1
runtime:
  http:
    host: ${HTTP_HOST}
    port: ${HTTP_PORT}
    heartbeatIntervalMs: 15000
    eventPageSize: 200
    maxRequestBodyBytes: 1048576
  auth:
    mode: jwt
    algorithm: HS256
    issuer: ${JWT_ISSUER}
    audience: ${JWT_AUDIENCE}
    hs256Secret: ${JWT_SECRET}
  mysql:
    uri: ${MYSQL_URI}
    connectionLimit: 10
    migrateOnStart: false
  redis:
    url: "${REDIS_URL}"
    keyPrefix: "${REDIS_PREFIX}"
    connectTimeoutMs: 5000
  sandbox:
    enabled: ${ENT_LOCAL_SANDBOX_ENABLED:-true}
    image: "${ENT_LOCAL_SANDBOX_IMAGE:-public.ecr.aws/docker/library/python:3.12-alpine3.20}"
    memoryMb: 128
    cpus: 0.5
    pidsLimit: 64
    timeoutMs: 15000
    maxOutputBytes: 65536
  context:
    maxInlineTokens: ${ENT_LOCAL_MAX_INLINE_TOKENS:-600}
    spillTtlSeconds: 7200
    maxArtifactReadBytes: 32768
  ha:
    enabled: ${ENT_LOCAL_HA_ENABLED:-true}
    leaseTtlMs: ${ENT_LOCAL_HA_LEASE_TTL_MS:-3000}
    heartbeatIntervalMs: ${ENT_LOCAL_HA_HEARTBEAT_MS:-1000}
    recoveryScanIntervalMs: ${ENT_LOCAL_HA_SCAN_MS:-1000}
    maxRecoveryAttempts: ${ENT_LOCAL_HA_MAX_ATTEMPTS:-3}
  skills:
    enabled: ${ENT_LOCAL_SKILLS_ENABLED:-true}
    maxReferenceBytes: 262144
    directories:
      - path: "${REPO_ROOT}/demos/retail-ops-lab/skills"
  governance:
    defaultRisk: READ
    rules:
      - match: "mcp__pos_ops__*"
        risk: WRITE
        requireApproval: true
        reason: "Store POS mutation requires human approval"
      - match: "mcp__pos_ops__send_ops_alert"
        risk: NOTIFY
        requireApproval: true
        reason: "Operations alert broadcast requires human approval"
      - match: "mcp__pos_ops__dispatch_ha_webhook"
        risk: NOTIFY
        requireApproval: false
        reason: "Automated HA failover webhook guarded by ent_tool_idempotency ledger"
    guardrails:
      enforceStoreScope: true
      storeIdArgKeys:
        - storeId
        - store_id
      maxWindowMinutes: 120
      maxResultLimit: 200
      allowedIndexPrefixes:
        - retail-pos-
    redaction:
      enabled: true
    hitl:
      enabled: true
      approverRoles:
        - ops:approve
        - ops:admin
      preventSelfApproval: true
      defaultTtlSeconds: 3600
    quota:
      enabled: true
      requestsPerMinutePerTenant: ${QUOTA_RPM}
      maxConcurrentTurnsPerTenant: ${QUOTA_CONC}
      concurrencyLeaseSeconds: 300
  execution:
    maxActiveTurns: 16
    eventWatchPageSize: 100
  mcp:
    discoveryTimeoutMs: 10000
    maxToolsPerServer: 100
    maxTotalToolsPerSession: 200
    maxSchemaBytes: 262144
  catalog:
    catalogVersion: enterprise-catalog-v1
    modelRoutes:
      ${MODEL_ROUTE_REF}:
        configVersion: ${MODEL_CONFIG_VERSION}
        provider: ${MODEL_PROVIDER}
        baseURL: ${MODEL_BASE_URL}
        allowedModels:
          - ${MODEL_NAME}
        reasoningEfforts: []
        auth:
          headers:
            Authorization: Bearer ${MODEL_API_KEY}
    mcpServers:
      logs:
        configVersion: v1
        transport: streamable-http
        url: http://127.0.0.1:${LOGS_MCP_PORT}/mcp
        connectTimeoutMs: 5000
        toolCallTimeoutMs: 15000
        auth:
          headers:
            Authorization: Bearer ${LOGS_MCP_TOKEN}
      metrics:
        configVersion: v1
        transport: streamable-http
        url: http://127.0.0.1:${METRICS_MCP_PORT}/mcp
        connectTimeoutMs: 5000
        toolCallTimeoutMs: 15000
        auth:
          headers: {}
      pos_ops:
        configVersion: v1
        transport: streamable-http
        url: http://127.0.0.1:${POS_OPS_MCP_PORT}/mcp
        connectTimeoutMs: 5000
        toolCallTimeoutMs: 15000
        auth:
          headers: {}
EOF

chmod 600 "${DEPLOYMENT_FILE}"

curl -sS -X POST "${NACOS_CONSOLE_ADDR}/v3/console/core/namespace" \
  --data-urlencode "customNamespaceId=${NACOS_NAMESPACE}" \
  --data-urlencode "namespaceName=${NACOS_NAMESPACE}" \
  --data-urlencode "namespaceDesc=DSH Enterprise Runtime local namespace" >/dev/null 2>&1 || true

PUBLISH_BODY="$(curl -sS -w "\n%{http_code}" -X POST "${NACOS_SERVER_ADDR}/nacos/v3/admin/cs/config" \
  --data-urlencode "namespaceId=${NACOS_NAMESPACE}" \
  --data-urlencode "groupName=${NACOS_GROUP}" \
  --data-urlencode "dataId=${NACOS_DATA_ID}" \
  --data-urlencode "type=yaml" \
  --data-urlencode "content@${DEPLOYMENT_FILE}")"
HTTP_CODE="$(echo "${PUBLISH_BODY}" | tail -n 1)"
RESPONSE_JSON="$(echo "${PUBLISH_BODY}" | sed '$d')"

if [[ "${HTTP_CODE}" != "200" ]] || ! echo "${RESPONSE_JSON}" | grep -q '"code":0'; then
  echo "Failed to publish Nacos config (HTTP ${HTTP_CODE}): ${RESPONSE_JSON}" >&2
  exit 1
fi

VERIFY_JSON=""
for _ in 1 2 3 4 5; do
  VERIFY_JSON="$(curl -fsS --get "${NACOS_SERVER_ADDR}/nacos/v3/client/cs/config" \
    --data-urlencode "namespaceId=${NACOS_NAMESPACE}" \
    --data-urlencode "groupName=${NACOS_GROUP}" \
    --data-urlencode "dataId=${NACOS_DATA_ID}" 2>/dev/null || true)"
  if echo "${VERIFY_JSON}" | grep -q '"code":0'; then
    break
  fi
  sleep 0.5
done

if ! echo "${VERIFY_JSON}" | grep -q '"code":0'; then
  echo "Nacos v3 client API verification failed: ${VERIFY_JSON}" >&2
  exit 1
fi

echo "Published ${NACOS_DATA_ID} (namespace=${NACOS_NAMESPACE}, model=${MODEL_ROUTE_REF}@${MODEL_CONFIG_VERSION}, mcps=logs+metrics+pos_ops) to ${NACOS_SERVER_ADDR}"
