# Retail Operations Reference Lab (`demos/retail-ops-lab`)

Self-contained local lab demonstrating **DSH Enterprise Runtime** over real MySQL 8 (DML-only runtime account), Redis 7, Nacos 3 dynamic control plane, standard JWT multi-tenant isolation, and multi-MCP federation (`logs` + `metrics`).

## 1. Provision Local Middleware (MySQL 8 + Redis 7 + Nacos 3)

Choose one of two paths:

- **Option A — Fresh standalone compose stack**:
  ```sh
  docker compose -f demos/retail-ops-lab/middleware/docker-compose.local.yml up -d
  ```
- **Option B — Reuse an existing local MySQL + Nacos container** (creates database `ent_runtime`, DML-only user `ent_runtime`, tables from `001_slice1_core.sql` through `006_phase1_patrol_fencing_and_cs_scope.sql`, and Nacos namespace `ent-local`):
  ```sh
  ./demos/retail-ops-lab/middleware/init-existing-middleware.sh
  ```

## 2. Publish Local Nacos 3 Deployment Config

By default `publish-nacos.sh` renders `.local/enterprise/enterprise-runtime-local.yml` (gitignored) pointing at the offline mock LLM (`127.0.0.1:18088/v1`) and dual synthetic MCP servers (`logs` on `:19001`, `metrics` on `:19002`), then publishes it to Nacos 3 (`namespace=ent-local`):

```sh
./demos/retail-ops-lab/scripts/publish-nacos.sh
```

To point at a **real model endpoint** (e.g. DeepSeek API or an OpenAI-compatible corporate gateway), create `.local/enterprise/.env.local` (gitignored) before running `publish-nacos.sh`:

```sh
cat > .local/enterprise/.env.local <<'EOF'
ENT_LOCAL_HTTP_PORT=8080
ENT_LOCAL_MODEL_ROUTE_REF=deepseek-main
ENT_LOCAL_MODEL_CONFIG_VERSION=v1
ENT_LOCAL_MODEL_PROVIDER=deepseek
ENT_LOCAL_MODEL_BASE_URL=https://api.deepseek.com/v1
ENT_LOCAL_MODEL_NAME=deepseek-chat
ENT_LOCAL_MODEL_API_KEY=<your-api-key>
EOF
chmod 600 .local/enterprise/.env.local
./demos/retail-ops-lab/scripts/publish-nacos.sh
```

## 3. Start Services & Run Full Slice 1 & Slice 2 Verification

In separate terminals (or backgrounded):

```sh
# 1) Start triple Streamable HTTP MCP servers (logs :19001 Bearer auth, metrics :19002, pos_ops :19003)
node --import tsx/esm demos/retail-ops-lab/mock-mcps/start-dual-mcp.ts

# 2) Optional: start deterministic offline mock LLM (:18088) when not using a real API key
node --import tsx/esm demos/retail-ops-lab/scripts/start-mock-llm.ts

# 3) Slice 1 E2E (start runtime in one terminal, verify in another):
./demos/retail-ops-lab/scripts/start-runtime.sh
node --import tsx/esm demos/retail-ops-lab/scripts/verify-slice1.ts --verify-poll

# 4) Slice 2 E2E (self-manages Runtime #1 -> SIGTERM restart -> Runtime #2 HITL approval recovery):
ENT_LOCAL_QUOTA_RPM=10 ./demos/retail-ops-lab/scripts/publish-nacos.sh
node --import tsx/esm demos/retail-ops-lab/scripts/verify-slice2.ts

# 5) Slice 3 E2E (real Docker --network=none sandbox + Redis spill + Ops Memory break-glass + attach takeover):
ENT_LOCAL_QUOTA_RPM=60 ./demos/retail-ops-lab/scripts/publish-nacos.sh
./demos/retail-ops-lab/scripts/start-runtime.sh
node --import tsx/esm demos/retail-ops-lab/scripts/verify-slice3.ts

# 6) Slice 4 E2E (self-manages 2 replicas :8091/:8092 -> real SIGKILL failover + 0 duplicate side effects + parallel subagent fan-out):
ENT_LOCAL_QUOTA_RPM=60 ./demos/retail-ops-lab/scripts/publish-nacos.sh
node --import tsx/esm demos/retail-ops-lab/scripts/verify-slice4.ts

# 7) Self-evaluating 16-case benchmark across Slices 1-4 (regenerates docs/enterprise/benchmark-report.md):
node --import tsx/esm demos/retail-ops-lab/scripts/run-benchmark.ts
```

If port `8080` is already occupied on your machine, pass `ENT_LOCAL_HTTP_PORT=8090` and `ENT_LOCAL_RUNTIME_URL=http://127.0.0.1:8090` to `publish-nacos.sh` and the verification scripts.

## 4. Issue Local JWTs for Manual Testing

```sh
TOKEN=$(node --import tsx/esm demos/retail-ops-lab/scripts/issue-jwt.ts \
  --sub alice --tenant tenant-alpha --workspace ws-prod --principal human)

curl -fsS http://127.0.0.1:8080/v1/capabilities \
  -H "Authorization: Bearer ${TOKEN}" \
  -H "X-Request-Id: req-manual-1"
```
