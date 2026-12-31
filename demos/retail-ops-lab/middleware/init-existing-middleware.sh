#!/usr/bin/env bash
set -euo pipefail

# Provision the isolated ent_runtime database, DML-only user, and Nacos namespace
# inside an already-running local middleware container (e.g. dsh-local-middleware).

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
CONTAINER="${ENT_LOCAL_MYSQL_CONTAINER:-dsh-local-middleware}"
MYSQL_ROOT_PASSWORD="${ENT_LOCAL_MYSQL_ROOT_PASSWORD:-dsh_local_root_pw}"
MYSQL_DB="${ENT_LOCAL_MYSQL_DB:-ent_runtime}"
MYSQL_USER="${ENT_LOCAL_MYSQL_USER:-ent_runtime}"
MYSQL_PASSWORD="${ENT_LOCAL_MYSQL_PASSWORD:-ent_local_runtime_pw}"
NACOS_CONSOLE_ADDR="${ENT_NACOS_CONSOLE_ADDR:-http://127.0.0.1:18080}"
NACOS_NAMESPACE="${ENT_NACOS_NAMESPACE:-ent-local}"

echo "[1/3] Provisioning MySQL database '${MYSQL_DB}' and DML-only user '${MYSQL_USER}' in container '${CONTAINER}'..."
docker exec -i "${CONTAINER}" mysql -u root -p"${MYSQL_ROOT_PASSWORD}" <<SQL
CREATE DATABASE IF NOT EXISTS \`${MYSQL_DB}\` CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
CREATE USER IF NOT EXISTS '${MYSQL_USER}'@'%' IDENTIFIED BY '${MYSQL_PASSWORD}';
FLUSH PRIVILEGES;
SQL

docker exec -i "${CONTAINER}" mysql -u root -p"${MYSQL_ROOT_PASSWORD}" "${MYSQL_DB}" \
  < "${REPO_ROOT}/packages/enterprise/store-mysql/resources/migrations/001_slice1_core.sql"

docker exec -i "${CONTAINER}" mysql -u root -p"${MYSQL_ROOT_PASSWORD}" "${MYSQL_DB}" \
  < "${REPO_ROOT}/packages/enterprise/store-mysql/resources/migrations/002_slice2_governance.sql"

docker exec -i "${CONTAINER}" mysql -u root -p"${MYSQL_ROOT_PASSWORD}" "${MYSQL_DB}" \
  < "${REPO_ROOT}/packages/enterprise/store-mysql/resources/migrations/003_slice3_ops_memory.sql"

docker exec -i "${CONTAINER}" mysql -u root -p"${MYSQL_ROOT_PASSWORD}" "${MYSQL_DB}" \
  < "${REPO_ROOT}/packages/enterprise/store-mysql/resources/migrations/004_slice4_ha_idempotency.sql"

docker exec -i "${CONTAINER}" mysql -u root -p"${MYSQL_ROOT_PASSWORD}" "${MYSQL_DB}" \
  < "${REPO_ROOT}/packages/enterprise/store-mysql/resources/migrations/005_phase1_patrol_idempotency.sql"

docker exec -i "${CONTAINER}" mysql -u root -p"${MYSQL_ROOT_PASSWORD}" "${MYSQL_DB}" \
  < "${REPO_ROOT}/packages/enterprise/store-mysql/resources/migrations/006_phase1_patrol_fencing_and_cs_scope.sql"

docker exec -i "${CONTAINER}" mysql -u root -p"${MYSQL_ROOT_PASSWORD}" "${MYSQL_DB}" \
  < "${REPO_ROOT}/demos/retail-ops-lab/middleware/mysql-init/02-dml-grants.sql"

echo "[2/3] Verifying DML-only grants and tables..."
docker exec "${CONTAINER}" mysql -h 127.0.0.1 -u "${MYSQL_USER}" -p"${MYSQL_PASSWORD}" "${MYSQL_DB}" \
  -e "SHOW TABLES; SHOW GRANTS;"

echo "[3/3] Ensuring Nacos namespace '${NACOS_NAMESPACE}' exists..."
curl -sS -X POST "${NACOS_CONSOLE_ADDR}/v3/console/core/namespace" \
  --data-urlencode "customNamespaceId=${NACOS_NAMESPACE}" \
  --data-urlencode "namespaceName=${NACOS_NAMESPACE}" \
  --data-urlencode "namespaceDesc=DSH Enterprise Runtime local namespace" >/dev/null 2>&1 || true

curl -fsS "${NACOS_CONSOLE_ADDR}/v3/console/core/namespace/list" | grep -q "\"namespace\":\"${NACOS_NAMESPACE}\""
echo "[OK] Middleware ready: MySQL db=${MYSQL_DB} (DML-only user=${MYSQL_USER}), Nacos namespace=${NACOS_NAMESPACE}"
