# DSH Enterprise Runtime

[English](README.md) | 中文

基于 MIT 开源底座 [DeepSeek Harness](https://github.com/deepseek-ai/deepseek-harness)（`dsh-v0.3.0-rc.5`）构建的**企业级、多租户、无头（Headless）Agent 运行时底座**，全部企业能力均以独立 Cordis 插件（`@dsh-enterprise/*`）模块化挂载。

> **零修改上游内核原则（Zero-Core-Fork）**：上游 `packages/core/*` 与 `vendor/*` 保持 **0 行改动**。所有企业级治理、持久化、沙箱、记忆与高可用能力均通过 DSH 官方公开的 Cordis Service 与拦截 Seam 挂载，完整保留上游平滑升级通道。

## 解决的核心问题

开源单机 Agent Harness 在个人本地交互开发上已经非常成熟，但在企业内部作为长期在线的服务端底座，同时承载**交互式故障排查（`ops_rca`）**、**定时巡检与对账（`ops_patrol`）**以及**离线回放评测（`eval_runner`）**三大场景时，必须补齐单机框架刻意留白的生产级不变量：

1. **严格的多租户与主客体隔离**：每个 Session、Turn、巡检幂等记录、审批单、Spill Artifact、运维记忆和限流配额均按 `(tenantId, workspaceId, principalType[human | service])` 强隔离；身份校验通过可插拔 `AuthProvider` Seam 实现（内置 HS256/RS256 `JwtAuthProvider` 与 `OidcJwksAuthProvider`）。由受限 `service` 身份发起的定时巡检会话，支持同租户同工作区具备 `ops:takeover` 角色的 `human` SRE 通过 `POST /v1/sessions/:id/attach` 接管追问，跨租户或跨工作区访问一律返回 `403`。
2. **动态控制面与零密钥进入上下文**：多模型路由（含 503 重试与降级切换）、多 MCP Server 联邦与治理策略统一由 **Nacos 3** 动态下发并支持 5 秒级热更新；模型与 MCP 凭证仅在服务端出站请求头注入，绝不进入 Prompt、Session 快照、MySQL 日志、HTTP 响应或 `/v1/capabilities`；会话创建时冻结不可变版本快照，避免热更新撕裂在途执行。
3. **单调参数护栏与零内存占用持久化 HITL 审批**：确定性护栏运行在 DSH 原生单调 `ctx.tools.guard()` 与 `tools/pre-execute` 之上；深度 PII/密钥脱敏运行在 `tools/post-execute` 阶段且**严格先于 Spill 落盘与模型投影**；高危 `WRITE`/`NOTIFY` 调用触发 `202 WAITING_APPROVAL` 后，**先按实例驱逐内存中的 `AgentHandle`（0 RAM 等待）再释放租约与配额**，落实四眼原则（`preventSelfApproval`），审批决策先占租户并发配额再改库与取租约，即便经历 `SIGTERM` 重启或跨副本接管也能从 MySQL 无状态恢复且不提升原巡检授权范围。
4. **先脱敏再溢出切片 + 断网私有化容器沙箱**：超大 MCP 返回载荷（如 200 笔门店结算对账批次）先经 `tools/post-execute` 脱敏，再由 DSH 原生 `ctx.spillStore`（`RedisSpillStore`）溢出落盘，模型通过 `read_artifact` 按行切片读取；确定性对账与聚合脚本运行在一次性 Docker 容器（`python:3.12-alpine3.20`）中，强制 `--network=none`、`--read-only`、`--cap-drop=ALL`、`--user 65534:65534` 及 CPU/内存/PID/超时硬限，执行完毕自动清理。
5. **探针先行入口幂等巡检、结构化复核与有界资源释放**：`POST /v1/patrols/run` 严格区分追踪 `X-Request-Id` 与持久化 `Idempotency-Key`（`ent_patrol_run` 采用 `utf8mb4_bin` 精确大小写隔离与单调 `claim_epoch` 栅栏）；无 `review` 时的健康探针与已知 `KNOWN_NOISE` 保持 **0 LLM Token 与 0 会话**；可选通用结构化复核模式（`submit_patrol_review`）基于受信任服务端上下文按请求校验每项恰好一次的结论、授权范围、证据、影响与恢复依据；巡检回合结束后按会话隔离刷盘并确定性释放 `AgentHandle`、MCP 连接与 MySQL writer，保持 `activeSessionCount` 有界，授权人员仍可随时经 MySQL 重载接管追问。
6. **多副本 `kill -9` 故障自动接管与副作用严格单次执行**：多实例副本通过 Redis 分布式 Turn 租约与 CAS 心跳续约（`RedisTurnLeaseManager`）互斥持有执行权。副本在 `PROVISIONING`、`bindTurn` 后、`ACCEPTED` 或 `RUNNING` 窗口异常退出后，对等副本在租约自然过期后安全接管完成，避免重复模型调用或将未知结果误写为 `FAILED`。配套 MySQL 唯一键副作用幂等账本（`ent_tool_idempotency`，按 `(tenant_id, session_id, turn_id, tool_name, args_hash)` 约束）保障 **0 次重复副作用**。

## 整体架构

```mermaid
flowchart TB
  subgraph Clients["Clients & Triggers"]
    HTTP["HTTP / SSE Clients<br/>Bearer JWT + X-Request-Id + Idempotency-Key"]
    PATROL["Cron / Patrol Triggers<br/>Probe-First 0-Token Fast Path & Structured Review"]
    EVAL["Self-Evaluating Benchmark<br/>eval_runner Profile"]
  end

  subgraph Runtime["apps/enterprise-runtime (Stateless Multi-Replica Pod)"]
    GW["EnterpriseHttpGateway<br/>/v1/sessions · /chat · /approvals · /patrols · /ops-memory"]
    COORD["EnterpriseExecutionCoordinator<br/>Patrol Idempotency · Subagent Fan-Out · HITL · HA Failover"]
    GOV["@dsh-enterprise/governance<br/>Monotonic ToolGuard · Redactor · HITL · Redis Quota"]
    HA["@dsh-enterprise/ha-runner<br/>Redis Turn Lease · Crash Scanner · Idempotency Ledger"]
    MEM["@dsh-enterprise/ops-memory<br/>Write Gate · 3-Way Break-Glass · Cooldown"]
    CAT["@dsh-enterprise/catalog-nacos<br/>Nacos v3 Polling · Multi-Model & Multi-MCP Federation"]
    DSH["Unmodified DSH 0.3.0-rc.5 Core Spine<br/>agent-loop · session-store · dsh-tools · dsh-spill-policy"]
  end

  subgraph Infra["Enterprise Infrastructure (DML-Only & Isolated)"]
    MYSQL[("MySQL 8 (DML-only)<br/>@dsh-enterprise/store-mysql<br/>7 ent_* tables")]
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

完整架构设计、第一阶段巡检可靠性细节与 Seam 映射请见 [docs/enterprise/architecture.md](docs/enterprise/architecture.md)。

## 实测自评测基准成绩单

全部核心能力均在本地真实基础设施（**MySQL 8 DML-only 账号**、**Redis 7**、**Nacos 3**、**Docker `python:3.12-alpine3.20`** 以及**双实例 Runtime 副本**）上完成端到端实测，并由底座自身的 `eval_runner` Profile（`submit_eval_result`）自动打分归档。

| 核心指标 | 实测结果 | 目标约束 | 结论 |
| :--- | :--- | :--- | :---: |
| **16 用例自评测基准通过率** | **16 / 16（100.0%）** | 100% | PASS |
| **超大对账载荷上下文压缩率** | **80,230 B → 2,603 B（压缩 97%）** | ≥ 80% | PASS |
| **断网 Docker 沙箱确定性对账耗时** | **453 ms**（`--network=none`、`--read-only`、`uid=65534`） | < 5,000 ms | PASS |
| **双副本真实 `kill -9` 故障接管耗时** | **3,661 ms**（租约 TTL 3s，扫描间隔 1s） | 自动无损接管 | PASS |
| **崩溃恢复后下游重复副作用次数** | **0 次**（命中 `ent_tool_idempotency` 账本缓存） | 0 | PASS |
| **原始 PII / 密钥泄漏（HTTP + MySQL + Spill）** | **0 处** | 0 | PASS |
| **健康门店 / 已知噪音巡检 LLM 消耗** | **0 / 0 tokens** | 0 tokens | PASS |
| **残留沙箱容器数** | **0 个** | 0 | PASS |

完整 16 条用例（`TC-01` ~ `TC-16`）逐项实测报告与延迟明细请见 [docs/enterprise/benchmark-report.md](docs/enterprise/benchmark-report.md)。

## 模块地图

| 包 / 应用路径 | 职责与对接的 DSH Seam |
| :--- | :--- |
| [`@dsh-enterprise/core`](packages/enterprise/core) | `TenantContext`、可插拔 `AuthProvider`（内置 HS256/RS256 `JwtAuthProvider` 与 `OidcJwksAuthProvider`）、`ProfileRegistry`（`ops_rca` / `ops_patrol` / `eval_runner`）、结构化巡检复核契约、共享 `tool/result` 状态投影、领域错误码与公开 DTO |
| [`@dsh-enterprise/store-mysql`](packages/enterprise/store-mysql) | DML-only MySQL 8 `SessionPersistence`（`SESSION_FORMAT_VERSION = 4`，支持按会话 `flushSession`/`closeWriter`）、覆盖 7 张 `ent_*` 表的 `MysqlEnterpriseStore` 与 `MysqlPatrolRunStore`、顺序 SQL 迁移 `001`–`006`（严格禁用 `migrateOnStart`） |
| [`@dsh-enterprise/catalog-nacos`](packages/enterprise/catalog-nacos) | Nacos v3 客户端 5s 轮询热更、多模型路由解析器（`ctx.llm`，含 503 重试与降级）、多 MCP 命名空间联邦（`serverRef__toolName`）、会话级不可变快照冻结 |
| [`@dsh-enterprise/governance`](packages/enterprise/governance) | 工具风险分级（`READ`/`NOTIFY`/`WRITE`/`DENY`）、单调 `ctx.tools.guard()`、深度 PII/凭证 `tools/post-execute` 脱敏、零内存占用 HITL 审批与四眼原则一次性令牌、Redis Lua 租户 RPM/并发限流、持久化 `PluginRecordMap` 审计事件 |
| [`@dsh-enterprise/context-redis`](packages/enterprise/context-redis) | 对接 DSH 原生 `ctx.spillStore` 的 `RedisSpillStore` 及按租户/会话隔离的 `read_artifact` 切片回读工具 |
| [`@dsh-enterprise/sandbox-docker`](packages/enterprise/sandbox-docker) | `SandboxExecutor` Seam 与硬化 Docker `python:3.12-alpine3.20` 执行器（`--network=none`、`--read-only`、`--cap-drop=ALL`、`uid=65534`）及 `run_sandbox_python` 工具 |
| [`@dsh-enterprise/ops-memory`](packages/enterprise/ops-memory) | 带证据锚点强校验的 `ent_ops_memory` Write Gate、三路自动破窗机制（`ttl_expired` / `app_version_changed` / `burst_threshold_exceeded`）、Redis 告警冷静期 |
| [`@dsh-enterprise/ha-runner`](packages/enterprise/ha-runner) | Redis Turn 分布式租约与 CAS 心跳续约、挂载在 `tools/execute` 的 MySQL 副作用幂等账本（`ent_tool_idempotency`）、覆盖 `RUNNING` 与超期 `ACCEPTED` 回合的后台故障接管扫描器 `HaRecoveryRunner` |
| [`apps/enterprise-runtime`](apps/enterprise-runtime) | 封闭无头 Cordis 运行时装配、巡检入口持久化幂等与结构化复核执行器、有界会话驱逐释放、多副本环境变量覆盖（`ENT_REPLICA_ID`、`ENT_RUNTIME_HTTP_PORT`）、多门店并发子代理 `investigate_stores_parallel`、脱敏 OTel 导出、HTTP/SSE 网关与 `SIGTERM` 优雅排水 |
| [`demos/retail-ops-lab`](demos/retail-ops-lab) | 全脱敏零售门店交易运维实验场（MySQL/Redis/Nacos 中间件初始化脚本、三套合成 MCP Server、离线确定性 Mock LLM、Slice 1–4 端到端验收脚本与 16 用例自评测基准） |

<a id="run"></a>

## 快速启动与验证

### 1. 环境准备

- Node.js `^24.22.3 || >=26.13.1` 与 `pnpm`（`11.28.5`）
- Docker / OrbStack（用于本地 MySQL 8 + Redis 7 + Nacos 3 中间件以及沙箱镜像 `public.ecr.aws/docker/library/python:3.12-alpine3.20`）
- 运行本地 Agent 前请先阅读上游[安全须知](SAFETY.zh.md)。

<a id="run-from-source"></a>

### 2. 初始化本地中间件与 Nacos 3 配置

```sh
pnpm install

# Option A: fresh compose stack (MySQL 8 + Redis 7 + Nacos 3)
docker compose -f demos/retail-ops-lab/middleware/docker-compose.local.yml up -d

# Option B: initialize database, DML-only user, migrations (001..006), and Nacos namespace on existing local container
./demos/retail-ops-lab/middleware/init-existing-middleware.sh

# Publish local Nacos 3 deployment document (renders gitignored .local/enterprise/enterprise-runtime-local.yml)
ENT_LOCAL_HTTP_PORT=8090 ./demos/retail-ops-lab/scripts/publish-nacos.sh
```

### 3. 运行类型检查、全仓构建检查与企业测试套件

```sh
pnpm exec tsc -b apps/enterprise-runtime
pnpm run build:check
pnpm exec vitest run packages/enterprise apps/enterprise-runtime
```

### 4. 运行 Slice 1–4 端到端验证与 16 用例自评测基准

先拉起三套合成 MCP Server 与离线确定性 Mock LLM（也可以在 `.local/enterprise/.env.local` 中配置真实 DeepSeek / OpenAI 兼容模型 API Key）：

```sh
node --import tsx/esm demos/retail-ops-lab/mock-mcps/start-dual-mcp.ts &
node --import tsx/esm demos/retail-ops-lab/scripts/start-mock-llm.ts &

# Slice 4: 2-replica real SIGKILL failover + parallel multi-store subagent isolation
node --import tsx/esm demos/retail-ops-lab/scripts/verify-slice4.ts

# All 16 cases across Slices 1–4, self-graded by eval_runner -> regenerates docs/enterprise/benchmark-report.md
node --import tsx/esm demos/retail-ops-lab/scripts/run-benchmark.ts
```

各切片独立验收脚本（`verify-slice1.ts` ~ `verify-slice4.ts`）与本地 JWT 签发调试示例详见 [demos/retail-ops-lab/README.md](demos/retail-ops-lab/README.md)。

## 上游 DeepSeek Harness

本仓库基于上游 [DeepSeek Harness](https://github.com/deepseek-ai/deepseek-harness)（`dsh-v0.3.0-rc.5`）构建，由 [Cordis](https://github.com/cordiverse/cordis) 驱动。

- 上游架构与开发指南：[docs/architecture.zh.md](docs/architecture.zh.md) 与 [docs/development.zh.md](docs/development.zh.md)
- 贡献指南：[CONTRIBUTING.zh.md](CONTRIBUTING.zh.md)
- Agent 开发规范：[AGENTS.md](AGENTS.md)

```bibtex
@misc{deepseek-harness2026,
  title={DeepSeek Harness: Everything is a Plugin},
  author={DeepSeek-AI},
  year={2026},
  publisher={GitHub},
  howpublished={\url{https://github.com/deepseek-ai/deepseek-harness}},
}
```

## 许可证

[MIT](LICENSE)

第三方依赖及其许可证声明见 [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md)。
