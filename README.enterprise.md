# DSH Enterprise Runtime

[English](README.enterprise.md) | [简体中文](README.enterprise.zh-CN.md)

**Production-grade, multi-tenant, headless Enterprise Agent Runtime** built strictly as modular plugins (`@dsh-enterprise/*`) over upstream [DeepSeek Harness](https://github.com/deepseek-ai/deepseek-harness) (`dsh-v0.3.0-rc.5`, MIT).

> **Zero-Core-Fork Discipline**: Zero lines modified in upstream `packages/core/*`, `vendor/*`, or upstream `README.md`. Every enterprise capability attaches cleanly to official Cordis Services and DSH extension seams, preserving a clean upstream upgrade path.

---

## Why This Project Exists

Open-source coding harnesses excel at local single-user sessions, but deploying an always-on **internal enterprise Agent runtime** across interactive incident triage, scheduled patrol/reconciliation, and automated offline evaluation requires six production invariants that single-user runtimes intentionally omit:

1. **Strict Multi-Tenant & Principal Isolation**: Every session, turn, approval ticket, spilled artifact, memory entry, and rate quota is scoped to `(tenantId, workspaceId, principalType[human | service])` verified via pluggable `AuthProvider` (`JwtAuthProvider` HS256/RS256 built-in, OIDC/JWKS seam reserved). Automated `service` patrol sessions can be taken over interactively by authorized `human` SREs (`POST /v1/sessions/:id/attach`).
2. **Dynamic Control Plane & Zero Secrets in Context**: Multi-model routes, multi-MCP server federations, and governance policies hot-reload from **Nacos 3** (5 s polling). Model & MCP credentials are injected solely on outbound server headers—never serialized into prompts, session snapshots, MySQL logs, HTTP responses, or `/v1/capabilities`. Each session freezes an immutable versioned snapshot at creation so hot reloads never tear in-flight turns.
3. **Monotonic Guardrails & Zero-RAM Durable HITL**: Static tool allowlists cannot stop prompt-injection parameter abuse (cross-store reads, unbounded lookback windows). Deterministic guardrails run inside DSH's monotonic `ctx.tools.guard()` + `tools/pre-execute`, deep PII/secret redaction runs in `tools/post-execute` **before** spill or projection, and high-risk `WRITE`/`NOTIFY` calls suspend to `202 WAITING_APPROVAL`, **evict the live `AgentHandle` (0 RAM wait)**, enforce four-eyes separation (`preventSelfApproval`), and resume cleanly via MySQL even across `SIGTERM` restarts.
4. **Redact-Before-Spill & Hardened Network-Isolated Compute**: Oversized MCP payloads (e.g. 200-order settlement batches) are PII-scrubbed first, then spilled transparently through DSH's native `ctx.spillStore` (`RedisSpillStore`) and sliced via `read_artifact`. Deterministic reconciliation scripts run inside ephemeral Docker containers (`python:3.12-alpine3.20`) with `--network=none`, `--read-only`, `--cap-drop=ALL`, `--user 65534:65534`, strict CPU/memory/PID/timeout caps, and automatic container reaping.
5. **Probe-First Patrols & Anti-Poisoning Ops Memory**: Scheduled patrols (`POST /v1/patrols/run`) evaluate deterministic health probes and verified `KNOWN_NOISE` memory **before** invoking any LLM (**0 LLM tokens** when healthy or suppressed). `OpsMemoryService` enforces a Write Gate requiring privileged roles + real tenant-owned evidence anchors (`sessionId`, `eventSeq`) and 3-way automatic break-glass (`ttl_expired`, `app_version_changed`, `burst_threshold_exceeded`).
6. **Multi-Replica `kill -9` Failover & Strictly-Once Side Effects**: Replicas coordinate turn ownership via Redis fencing leases with CAS heartbeat renewal (`RedisTurnLeaseManager`). If a replica dies via `SIGKILL` (`kill -9`), a peer replica claims the expired lease, reclaims the stale MySQL writer lock, repairs the interrupted event log through DSH `interruptedTurnClosers`, and finishes the turn. A MySQL unique-key idempotency ledger (`ent_tool_idempotency` keyed on `(tenant_id, session_id, turn_id, tool_name, args_hash)`, deliberately excluding LLM-generated `tool_call_id`) guarantees **0 duplicate side-effect executions** even if the recovered LLM retries the exact tool call.

---

## Architecture Overview

```mermaid
flowchart TB
  subgraph Clients["Clients & Triggers"]
    HTTP["HTTP / SSE Clients<br/>Bearer JWT + X-Request-Id + Idempotency-Key"]
    PATROL["Cron / Patrol Triggers<br/>Probe-First 0-Token Fast Path"]
    EVAL["Self-Evaluating Benchmark<br/>eval_runner Profile"]
  end

  subgraph Runtime["apps/enterprise-runtime (Stateless Multi-Replica Pod)"]
    GW["EnterpriseHttpGateway<br/>/v1/sessions · /chat · /approvals · /patrols · /ops-memory"]
    COORD["EnterpriseExecutionCoordinator<br/>Subagent Fan-Out · HITL Suspend/Resume · HA Failover"]
    GOV["@dsh-enterprise/governance<br/>Monotonic ToolGuard · Redactor · HITL · Redis Quota"]
    HA["@dsh-enterprise/ha-runner<br/>Redis Turn Lease · Crash Scanner · Idempotency Ledger"]
    MEM["@dsh-enterprise/ops-memory<br/>Write Gate · 3-Way Break-Glass · Cooldown"]
    CAT["@dsh-enterprise/catalog-nacos<br/>Nacos v3 Polling · Multi-Model & Multi-MCP Federation"]
    DSH["Unmodified DSH 0.3.0-rc.5 Core Spine<br/>agent-loop · session-store · dsh-tools · dsh-spill-policy"]
  end

  subgraph Infra["Enterprise Infrastructure (DML-Only & Isolated)"]
    MYSQL[("MySQL 8 (DML-only)<br/>@dsh-enterprise/store-mysql<br/>6 ent_* tables")]
    REDIS[("Redis 7<br/>@dsh-enterprise/context-redis<br/>Spill · Quotas · Leases · Cooldown")]
    NACOS[("Nacos 3.0.1<br/>Dynamic Control Plane")]
    DOCKER["Hardened Docker Sandbox<br/>@dsh-enterprise/sandbox-docker<br/>--network=none --read-only"]
    MCPS["Federated MCP Servers<br/>logs · metrics · pos_ops"]
  end

  Clients --> GW --> COORD
  COORD --> GOV
  COORD --> HA
  COORD --> MEM
  COORD --> CAT
  COORD --> DSH
  DSH --> MYSQL
  DSH --> REDIS
  DSH --> DOCKER
  CAT --> NACOS
  CAT --> MCPS
  GOV --> REDIS
  HA --> MYSQL
  HA --> REDIS
  MEM --> MYSQL
  MEM --> REDIS
```

Full architectural design & seam mapping: [`docs/enterprise/architecture.md`](docs/enterprise/architecture.md).

---

## Measured Self-Evaluated Benchmark Scorecard

Every release capability is validated end-to-end against real local **MySQL 8 (DML-only account)**, **Redis 7**, **Nacos 3**, **OrbStack Docker (`python:3.12-alpine3.20`)**, and **2 live runtime replicas**, and graded automatically by our own `eval_runner` Profile (`submit_eval_result`).

| Metric | Measured Result | Target | Status |
| :--- | :--- | :--- | :---: |
| **16-Case Self-Evaluated Suite** | **16 / 16 (100.0%)** | 100% | PASS |
| **Oversized Payload Compression** | **80,230 B → 2,603 B (97%)** | ≥ 80% | PASS |
| **Hardened Docker Sandbox Diff** | **453 ms** (`--network=none`, `--read-only`, `uid=65534`) | < 5,000 ms | PASS |
| **2-Replica Real `kill -9` Failover** | **3,661 ms** (3 s lease TTL, 1 s scan) | Automatic recovery | PASS |
| **Duplicate Side Effects After Crash** | **0** (`ent_tool_idempotency` cache hit) | 0 | PASS |
| **Raw PII / Secret Leaks (HTTP + MySQL + Spill)** | **0** | 0 | PASS |
| **Healthy & Known-Noise Patrol LLM Cost** | **0 / 0 tokens** | 0 tokens | PASS |
| **Leaked Sandbox Containers** | **0** | 0 | PASS |

Full case-by-case report (`TC-01` through `TC-16`): [`docs/enterprise/benchmark-report.md`](docs/enterprise/benchmark-report.md).

---

## Package Map

| Package / App | Role & DSH Seam |
| :--- | :--- |
| [`@dsh-enterprise/core`](packages/enterprise/core) | `TenantContext`, pluggable `AuthProvider` (`JwtAuthProvider` HS256/RS256), `ProfileRegistry` (`ops_rca`, `ops_patrol`, `eval_runner`), domain errors & DTOs |
| [`@dsh-enterprise/store-mysql`](packages/enterprise/store-mysql) | DML-only MySQL 8 `SessionPersistence` (`SESSION_FORMAT_VERSION = 4`), `MysqlEnterpriseStore` across 6 `ent_*` tables, explicit SQL migrations (`migrateOnStart: false`) |
| [`@dsh-enterprise/catalog-nacos`](packages/enterprise/catalog-nacos) | Nacos v3 polling client, hot-reloadable multi-model route resolver (`ctx.llm`), multi-MCP federation (`serverRef__toolName`), immutable per-session snapshot freezing |
| [`@dsh-enterprise/governance`](packages/enterprise/governance) | Risk classification (`READ`/`NOTIFY`/`WRITE`/`DENY`), monotonic `ctx.tools.guard()`, deep PII/credential `tools/post-execute` redactor, zero-RAM HITL + four-eyes permits, Redis Lua RPM/concurrency quotas, durable `PluginRecordMap` audit records |
| [`@dsh-enterprise/context-redis`](packages/enterprise/context-redis) | DSH native `ctx.spillStore` implementation (`RedisSpillStore`) + tenant/session-isolated `read_artifact` slicing tool |
| [`@dsh-enterprise/sandbox-docker`](packages/enterprise/sandbox-docker) | `SandboxExecutor` seam + hardened Docker `python:3.12-alpine3.20` runner (`--network=none`, `--read-only`, `--cap-drop=ALL`, `uid=65534`) + `run_sandbox_python` tool |
| [`@dsh-enterprise/ops-memory`](packages/enterprise/ops-memory) | Evidence-grounded `ent_ops_memory` Write Gate, 3-way automatic break-glass (`ttl_expired` / `app_version_changed` / `burst_threshold_exceeded`), Redis alert cooldown |
| [`@dsh-enterprise/ha-runner`](packages/enterprise/ha-runner) | Redis Turn fencing leases with CAS heartbeat renewal, `tools/execute` MySQL side-effect idempotency ledger (`ent_tool_idempotency`), background `HaRecoveryRunner` |
| [`apps/enterprise-runtime`](apps/enterprise-runtime) | Closed headless Cordis runtime assembly, multi-replica env overrides (`ENT_REPLICA_ID`, `ENT_RUNTIME_HTTP_PORT`), parallel store subagent fan-out (`investigate_stores_parallel`), HTTP/SSE gateway, graceful `SIGTERM` drain |
| [`demos/retail-ops-lab`](demos/retail-ops-lab) | De-identified synthetic retail operations lab (MySQL/Redis/Nacos middleware scripts, triple MCP servers, offline deterministic mock LLM, Slice 1–4 E2E verifiers, 16-case benchmark runner) |

---

## Quick Start & Verification

### 1. Prerequisites
- Node.js `^22.19 || >=24` with `corepack pnpm`
- Docker / OrbStack (for local MySQL 8 + Redis 7 + Nacos 3 + sandbox image `public.ecr.aws/docker/library/python:3.12-alpine3.20`)

### 2. Provision Local Middleware & Publish Nacos Config

```sh
corepack pnpm install

# Option A: fresh compose stack (MySQL 8 + Redis 7 + Nacos 3)
docker compose -f demos/retail-ops-lab/middleware/docker-compose.local.yml up -d

# Option B: initialize database, DML-only user, migrations (001..004), and Nacos namespace on existing local container
./demos/retail-ops-lab/middleware/init-existing-middleware.sh

# Publish local Nacos 3 deployment document (renders gitignored .local/enterprise/enterprise-runtime-local.yml)
ENT_LOCAL_HTTP_PORT=8090 ./demos/retail-ops-lab/scripts/publish-nacos.sh
```

### 3. Run Unit & Integration Tests

```sh
corepack pnpm exec tsc -b apps/enterprise-runtime/tsconfig.json
corepack pnpm exec oxlint packages/enterprise apps/enterprise-runtime demos/retail-ops-lab
corepack pnpm exec vitest run packages/enterprise/ apps/enterprise-runtime/tests/
```

### 4. Run Full Slice 1–4 E2E & 16-Case Self-Evaluating Benchmark

Start the synthetic triple MCP servers and deterministic offline mock LLM (or configure a real OpenAI-compatible/DeepSeek API key in `.local/enterprise/.env.local`):

```sh
node --import tsx/esm demos/retail-ops-lab/mock-mcps/start-dual-mcp.ts &
node --import tsx/esm demos/retail-ops-lab/scripts/start-mock-llm.ts &

# Slice 4: 2-replica real SIGKILL failover + parallel multi-store subagent isolation
node --import tsx/esm demos/retail-ops-lab/scripts/verify-slice4.ts

# All 16 cases across Slices 1–4, self-graded by eval_runner -> regenerates docs/enterprise/benchmark-report.md
node --import tsx/esm demos/retail-ops-lab/scripts/run-benchmark.ts
```

Detailed per-slice commands (`verify-slice1.ts` through `verify-slice4.ts`) and manual JWT signing instructions live in [`demos/retail-ops-lab/README.md`](demos/retail-ops-lab/README.md).

---

## License & Upstream Attribution

- Built on top of [`deepseek-ai/deepseek-harness`](https://github.com/deepseek-ai/deepseek-harness) (`dsh-v0.3.0-rc.5`), licensed under the MIT License.
- All `@dsh-enterprise/*` packages, `apps/enterprise-runtime`, `demos/retail-ops-lab`, and `docs/enterprise/*` are released under the MIT License.
