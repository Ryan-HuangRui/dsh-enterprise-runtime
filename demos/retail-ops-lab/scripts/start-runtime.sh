#!/usr/bin/env bash
set -euo pipefail

# Start apps/enterprise-runtime against local Nacos 3 (namespace=ent-local).

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
LOCAL_DIR="${REPO_ROOT}/.local/enterprise"
ENV_FILE="${LOCAL_DIR}/.env.local"

if [[ -f "${ENV_FILE}" ]]; then
  set -a
  # shellcheck disable=SC1090
  source "${ENV_FILE}"
  set +a
fi

mkdir -p "${LOCAL_DIR}/logs"

export ENT_NACOS_SERVER_ADDR="${ENT_NACOS_SERVER_ADDR:-http://127.0.0.1:8848}"
export ENT_NACOS_NAMESPACE="${ENT_NACOS_NAMESPACE:-ent-local}"
export ENT_NACOS_GROUP="${ENT_NACOS_GROUP:-DEFAULT_GROUP}"
export ENT_NACOS_DATA_ID="${ENT_NACOS_DATA_ID:-enterprise-runtime-local.yml}"
export ENT_RUNTIME_LOG_PATH="${ENT_RUNTIME_LOG_PATH:-${LOCAL_DIR}/logs/enterprise-runtime.log}"

exec node --import tsx/esm "${REPO_ROOT}/apps/enterprise-runtime/src/bin.ts"
