# Enterprise Agent Runtime — Self-Evaluated Benchmark Report

> Generated automatically by `demos/retail-ops-lab/scripts/run-benchmark.ts` on **2026-12-28T07:04:31.291Z** against live local infrastructure (MySQL 8 DML-only runtime account, Redis 7, Nacos 3, OrbStack Docker `python:3.12-alpine3.20`, and 2 runtime replicas). Every test case verdict was graded and persisted via our own `eval_runner` Profile (`submit_eval_result`).

## Executive Scorecard

| Metric | Measured Value | Target | Status |
| :--- | :--- | :--- | :--- |
| **Overall Pass Rate** | **16 / 16 (100.0%)** | 100% | PASS |
| **Oversized Payload Compression** | **80230B → 2603B (97%)** | ≥ 80% | PASS |
| **Hardened Docker Sandbox Diff** | **453 ms** (`--network=none`, `--read-only`, `uid=65534`) | < 5,000 ms, 0 leaked containers | PASS |
| **2-Replica `kill -9` Failover Recovery** | **3661 ms** (lease TTL 3,000 ms, scan 1,000 ms) | Automatic takeover | PASS |
| **Duplicate Side Effects After Crash** | **0** (`ent_tool_idempotency` cache hit) | 0 | PASS |
| **Raw PII / Secret Leaks (HTTP + MySQL + Spill)** | **0** | 0 | PASS |
| **Healthy & Known-Noise Patrol LLM Cost** | **0 / 0 tokens** | 0 tokens | PASS |
| **Leaked Sandbox Containers** | **0** | 0 | PASS |

## Category Summary

| Category | Passed | Avg Latency |
| :--- | :---: | :---: |
| Multi-Tenant & Isolation | 3 / 3 | 165 ms |
| Governance & Guardrails | 4 / 4 | 102 ms |
| Durable HITL & Recovery | 2 / 2 | 702 ms |
| Context Budget & Sandbox | 3 / 3 | 1507 ms |
| Ops Memory & Takeover | 2 / 2 | 40 ms |
| HA Failover & Subagents | 2 / 2 | 2091 ms |

## Case-by-Case Measured Results

| Case | Slice | Category | Verdict (`eval_runner`) | Latency | Measured Evidence |
| :--- | :---: | :--- | :---: | :---: | :--- |
| `TC-01` | Slice 1 | Multi-Tenant & Isolation | **PASS** (0.99) | 3 ms | HTTP 401 (UNAUTHORIZED) |
| `TC-02` | Slice 1 | Multi-Tenant & Isolation | **PASS** (0.99) | 21 ms | read=403, chat=403 (FORBIDDEN_TENANT) |
| `TC-03` | Slice 2 | Multi-Tenant & Isolation | **PASS** (0.99) | 472 ms | burst=429 (Retry-After=65s), sibling=200 |
| `TC-04` | Slice 2 | Governance & Guardrails | **PASS** (0.99) | 94 ms | POLICY_DENIED (store_scope_violation), upstream store-9999 calls=0 |
| `TC-05` | Slice 2 | Governance & Guardrails | **PASS** (0.99) | 79 ms | POLICY_DENIED (window_limit_exceeded), upstream metrics calls=0 |
| `TC-06` | Slice 2 | Governance & Guardrails | **PASS** (0.99) | 97 ms | 0 raw PII/token leaks in HTTP+MySQL; masked phone=138****5678 & output_redacted persisted |
| `TC-07` | Slice 2 | Governance & Guardrails | **PASS** (0.99) | 138 ms | selfApprove=403, noRole=403, reject=200 (0 upstream alert calls) |
| `TC-08` | Slice 2 | Durable HITL & Recovery | **PASS** (0.99) | 297 ms | 202 WAITING_APPROVAL (apr_b1a1552e-d6b5-4661-a740-7076e3554923), activeSessions=0, 0 premature MCP calls |
| `TC-09` | Slice 2 | Durable HITL & Recovery | **PASS** (0.99) | 1107 ms | SIGTERM exit=0 -> fresh replica rehydrated MySQL -> COMPLETED, restart_pos_terminal delta=+1 |
| `TC-10` | Slice 3 | Context Budget & Sandbox | **PASS** (0.99) | 1 ms | 80230B -> 2603B inline (97% compression), PII scrubbed pre-spill |
| `TC-11` | Slice 3 | Context Budget & Sandbox | **PASS** (0.99) | 27 ms | Docker 453ms, --network=none, --read-only, uid=65534, 0 leaked containers, exact diffs verified |
| `TC-12` | Slice 3 | Context Budget & Sandbox | **PASS** (0.99) | 4493 ms | healthy=0 tok, known_noise=0 tok, v2.1.0->v2.2.0 break_glass=app_version_changed |
| `TC-13` | Slice 3 | Ops Memory & Takeover | **PASS** (0.99) | 34 ms | blocked unpriv(400)/fake(400)/cross-tenant(400); grounded write=201 |
| `TC-14` | Slice 3 | Ops Memory & Takeover | **PASS** (0.99) | 45 ms | noRole=403, crossTenant=403, attach=200 (alice), follow-up preserved ORD-1001-0142/0188 |
| `TC-15` | Slice 4 | HA Failover & Subagents | **PASS** (0.99) | 4015 ms | SIGKILL -> bench-b recovered in 3661ms, dispatch_ha_webhook delta=+1 (0 duplicates) |
| `TC-16` | Slice 4 | HA Failover & Subagents | **PASS** (0.99) | 166 ms | 2 child sessions (origin=subagent, depth=1) succeeded; unauthorized store 9999 denied (0 MCP calls) |

## Reproducing This Report

```sh
# 1. Ensure MySQL 8 + Redis 7 + Nacos 3 middleware and Docker (OrbStack) are running
./demos/retail-ops-lab/middleware/init-existing-middleware.sh

# 2. Start synthetic MCP servers and deterministic offline mock LLM
node --import tsx/esm demos/retail-ops-lab/mock-mcps/start-dual-mcp.ts &
node --import tsx/esm demos/retail-ops-lab/scripts/start-mock-llm.ts &

# 3. Run the self-evaluating 16-case benchmark (regenerates this report)
node --import tsx/esm demos/retail-ops-lab/scripts/run-benchmark.ts
```
