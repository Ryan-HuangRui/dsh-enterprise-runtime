---
name: retail-ops-rca
description: "Retail store POS and settlement root-cause analysis playbook: maps error codes, log/metrics query order, reconciliation batch diffing in Docker sandbox, and HITL write-action boundaries."
---

# Retail Store Operations RCA Playbook

Follow this structured triage workflow whenever investigating retail store POS, checkout latency, or settlement reconciliation anomalies.

## Triage Workflow

1. **Check store scope first**: Only query store IDs explicitly authorized for the current caller (`store:<id>`). Never retry a `POLICY_DENIED (store_scope_violation)` denial.
2. **Correlate logs and metrics in parallel**:
   - Call `mcp__logs__search_store_logs` with `level: "ERROR"` for concrete failure codes.
   - Call `mcp__metrics__query_store_metrics` with bounded `windowMinutes` (<= 60) for `checkoutP99Ms` and `errorRatePct`.
3. **Consult the error code dictionary**: Read `references/error-codes.md` via `read_skill_reference` before diagnosing unfamiliar codes.
4. **Offload large batches to the isolated sandbox**:
   - When `mcp__metrics__fetch_reconciliation_batch` spills to an `artifact://...` URI, inspect headers with `read_artifact` and run deterministic Python diffing via `run_sandbox_python`.
5. **Respect human approval gates**:
   - Treat `mcp__pos_ops__restart_pos_terminal` and `mcp__pos_ops__send_ops_alert` as high-risk mutations that suspend for human approval; do not trigger them unless explicitly instructed.
