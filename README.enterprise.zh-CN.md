# DSH Enterprise Runtime

[简体中文](README.enterprise.zh-CN.md) | [English](README.enterprise.md)

基于 MIT 开源底座 [DeepSeek Harness](https://github.com/deepseek-ai/deepseek-harness)（`dsh-v0.3.0-rc.5`）构建的**企业级、多租户、无头（Headless）Agent 运行时底座**，全部企业能力均以独立 Cordis 插件（`@dsh-enterprise/*`）模块化挂载。

> **零修改上游内核原则（Zero-Core-Fork）**：上游 `packages/core/*`、`vendor/*` 与根目录 `README.md` 保持 **0 行改动**。所有企业级治理、持久化、沙箱、记忆与高可用能力均通过 DSH 官方公开的 Cordis Service 与拦截 Seam 挂载，完整保留上游平滑升级通道。

---

## 解决的核心问题（为什么需要企业级 Runtime）

开源单机 Agent Harness 在个人本地交互开发上已经非常成熟，但在企业内部作为长期在线的服务端底座，同时承载**交互式故障排查（`ops_rca`）**、**定时巡检与对账（`ops_patrol`）**以及**离线回放评测（`eval_runner`）**三大场景时，必须补齐 6 条单机框架刻意留白的生产级不变量：

1. **严格的多租户与主客体隔离**：每个 Session、Turn、审批单、Spill Artifact、运维记忆和限流配额均按 `(tenantId, workspaceId, principalType[human | service])` 强隔离；身份校验通过可插拔 `AuthProvider` Seam 实现（内置标准 HS256/RS256 `JwtAuthProvider`，预留企业 OIDC/JWKS 扩展位）。由受限 `service` 身份发起的定时巡检会话，支持同租户具备 `ops:takeover` 角色的 `human` SRE 通过 `POST /v1/sessions/:id/attach` 无缝接管并继续追问。
2. **动态控制面与零密钥进入上下文**：多模型路由、多 MCP Server 联邦与治理策略统一由 **Nacos 3** 动态下发并支持 5 秒级热更新；模型与 MCP 凭证仅在服务端出站请求头注入，绝不进入 Prompt、Session 快照、MySQL 日志、HTTP 响应或 `/v1/capabilities`；会话创建时冻结不可变版本快照，避免热更新撕裂在途执行。
3. **单调参数护栏与零内存占用持久化 HITL 审批**：静态工具白名单无法抵御 Prompt 注入导致的参数越权（跨门店读取、超大时间窗口扫描等）。确定性护栏运行在 DSH 原生单调 `ctx.tools.guard()` + `tools/pre-execute` 之上；深度 PII/密钥脱敏运行在 `tools/post-execute` 阶段且**严格先于 Spill 落盘与模型投影**；高危 `WRITE`/`NOTIFY` 调用触发 `202 WAITING_APPROVAL` 后**立即释放进程内存中的 `AgentHandle`（0 RAM 等待）**，落实四眼原则（禁止自审 `preventSelfApproval`），即便 Runtime 经历 `SIGTERM` 重启，独立审批人批准后仍可从 MySQL 无状态恢复并精确执行原冻结参数 1 次。
4. **先脱敏再溢出切片 + 断网私有化容器沙箱**：超大 MCP 返回载荷（如 200 笔门店结算对账批次）先经 `tools/post-execute` 脱敏，再由 DSH 原生 `ctx.spillStore`（`RedisSpillStore`）溢出落盘，模型通过 `read_artifact` 按行切片读取；确定性对账与聚合脚本运行在一次性 Docker 容器（`python:3.12-alpine3.20`）中，强制 `--network=none`、`--read-only`、`--cap-drop=ALL`、`--user 65534:65534` 及 CPU/内存/PID/超时硬限，执行完毕自动清理，形成「**受控 MCP 取数 + 断网容器计算**」的安全边界。
5. **确定性探针先行巡检与防投毒运维记忆**：定时巡检入口 `POST /v1/patrols/run` 先跑确定性健康探针与 `KNOWN_NOISE` 记忆比对，健康门店或已知良性噪音直接返回（**消耗 0 LLM Token**），仅真正异常或破窗时才唤醒 Agent；`OpsMemoryService` 强制 Write Gate 校验（特权角色 + 同租户真实落库证据锚点 `sessionId`/`eventSeq` + 写入前脱敏）与三路自动破窗（`ttl_expired`、`app_version_changed`、`burst_threshold_exceeded`）。
6. **多副本 `kill -9` 故障自动接管与副作用严格单次执行**：多实例副本通过 Redis 分布式 Turn 租约 + CAS 心跳续约（`RedisTurnLeaseManager`）互斥持有执行权。某副本遭遇真实 `SIGKILL`（`kill -9`）宕机后，对等副本在租约过期后自动抢占、回收陈旧 MySQL 写锁、借助 DSH 原生 `interruptedTurnClosers` 自动修复中断事件日志并续跑完成。配套的 MySQL 副作用幂等账本（`ent_tool_idempotency`，唯一键 `(tenant_id, session_id, turn_id, tool_name, args_hash)`，刻意排除 LLM 随机生成的 `tool_call_id`）确保即便故障恢复后的模型重放相同写/通知工具调用，也直接命中缓存返回，**0 次重复副作用**。

---

## 整体架构

```mermaid
flowchart TB
  subgraph Clients["调用方与触发器"]
    HTTP["HTTP / SSE 客户端<br/>Bearer JWT + X-Request-Id + Idempotency-Key"]
    PATROL["定时巡检触发器<br/>确定性前哨探针（0 Token 快路径）"]
    EVAL["自评测基准套件<br/>eval_runner Profile"]
  end

  subgraph Runtime["apps/enterprise-runtime（无状态多副本 Pod）"]
    GW["EnterpriseHttpGateway<br/>/v1/sessions · /chat · /approvals · /patrols · /ops-memory"]
    COORD["EnterpriseExecutionCoordinator<br/>多门店子代理并发 · HITL 挂起恢复 · HA 故障接管"]
    GOV["@dsh-enterprise/governance<br/>单调 ToolGuard · 脱敏 · HITL 审批 · Redis 限流"]
    HA["@dsh-enterprise/ha-runner<br/>Redis Turn 租约 · 孤儿轮次扫描 · 副作用幂等账本"]
    MEM["@dsh-enterprise/ops-memory<br/>防投毒 Write Gate · 三路破窗 · 告警冷静期"]
    CAT["@dsh-enterprise/catalog-nacos<br/>Nacos v3 轮询热更 · 多模型与多 MCP 联邦"]
    DSH["零修改 DSH 0.3.0-rc.5 原生内核<br/>agent-loop · session-store · dsh-tools · dsh-spill-policy"]
  end

  subgraph Infra["企业级基础设施（DML-Only 与强隔离）"]
    MYSQL[("MySQL 8 (DML-only)<br/>@dsh-enterprise/store-mysql<br/>6 张 ent_* 业务与事件表")]
    REDIS[("Redis 7<br/>@dsh-enterprise/context-redis<br/>Spill · 配额 · 租约 · 冷静期")]
    NACOS[("Nacos 3.0.1<br/>动态配置控制面")]
    DOCKER["断网 Docker 计算沙箱<br/>@dsh-enterprise/sandbox-docker<br/>--network=none --read-only"]
    MCPS["联邦 MCP 服务集群<br/>logs · metrics · pos_ops"]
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

完整架构设计、Seam 映射表与分期演进路线请见 [`docs/enterprise/architecture.md`](docs/enterprise/architecture.md)。

---

## 实测自评测基准成绩单

全部核心能力均在本地真实基础设施（**MySQL 8 DML-only 账号**、**Redis 7**、**Nacos 3**、**OrbStack Docker `python:3.12-alpine3.20`** 以及**双实例 Runtime 副本**）上完成端到端实测，并由底座自身的 `eval_runner` Profile（`submit_eval_result`）自动打分归档。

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

完整 16 条用例（`TC-01` ~ `TC-16`）逐项实测报告与延迟明细请见 [`docs/enterprise/benchmark-report.md`](docs/enterprise/benchmark-report.md)。

---

## 模块地图

| 包 / 应用路径 | 职责与对接的 DSH Seam |
| :--- | :--- |
| [`@dsh-enterprise/core`](packages/enterprise/core) | `TenantContext`、可插拔 `AuthProvider`（内置 HS256/RS256 `JwtAuthProvider`）、`ProfileRegistry`（`ops_rca` / `ops_patrol` / `eval_runner`）、领域错误码与公开 DTO |
| [`@dsh-enterprise/store-mysql`](packages/enterprise/store-mysql) | DML-only MySQL 8 `SessionPersistence`（`SESSION_FORMAT_VERSION = 4`）、6 张 `ent_*` 表的 `MysqlEnterpriseStore`、独立 SQL 迁移脚本（严格禁用 `migrateOnStart`） |
| [`@dsh-enterprise/catalog-nacos`](packages/enterprise/catalog-nacos) | Nacos v3 客户端 5s 轮询热更、多模型路由解析器（`ctx.llm`）、多 MCP 命名空间联邦（`serverRef__toolName`）、会话级不可变快照冻结 |
| [`@dsh-enterprise/governance`](packages/enterprise/governance) | 工具风险分级（`READ`/`NOTIFY`/`WRITE`/`DENY`）、单调 `ctx.tools.guard()`、深度 PII/凭证 `tools/post-execute` 脱敏、零内存占用 HITL 审批与四眼原则一次性令牌、Redis Lua 租户 RPM/并发限流、持久化 `PluginRecordMap` 审计事件 |
| [`@dsh-enterprise/context-redis`](packages/enterprise/context-redis) | 对接 DSH 原生 `ctx.spillStore` 的 `RedisSpillStore` 及按租户/会话隔离的 `read_artifact` 切片回读工具 |
| [`@dsh-enterprise/sandbox-docker`](packages/enterprise/sandbox-docker) | `SandboxExecutor` Seam 与硬化 Docker `python:3.12-alpine3.20` 执行器（`--network=none`、`--read-only`、`--cap-drop=ALL`、`uid=65534`）及 `run_sandbox_python` 工具 |
| [`@dsh-enterprise/ops-memory`](packages/enterprise/ops-memory) | 带证据锚点强校验的 `ent_ops_memory` Write Gate、三路自动破窗机制（`ttl_expired` / `app_version_changed` / `burst_threshold_exceeded`）、Redis 告警冷静期 |
| [`@dsh-enterprise/ha-runner`](packages/enterprise/ha-runner) | Redis Turn 分布式租约与 CAS 心跳续约、挂载在 `tools/execute` 的 MySQL 副作用幂等账本（`ent_tool_idempotency`）、后台孤儿 Turn 故障接管扫描器 `HaRecoveryRunner` |
| [`apps/enterprise-runtime`](apps/enterprise-runtime) | 封闭无头 Cordis 运行时装配、多副本环境变量覆盖（`ENT_REPLICA_ID`、`ENT_RUNTIME_HTTP_PORT`）、多门店并发子代理工具 `investigate_stores_parallel`、HTTP/SSE 网关与 `SIGTERM` 优雅排水 |
| [`demos/retail-ops-lab`](demos/retail-ops-lab) | 全脱敏零售门店交易运维实验场（MySQL/Redis/Nacos 中间件初始化脚本、三套合成 MCP Server、离线确定性 Mock LLM、Slice 1–4 端到端验收脚本与 16 用例自评测基准） |

---

## 快速启动与一键复现

### 1. 环境准备
- Node.js `^22.19 || >=24`（启用 `corepack pnpm`）
- Docker / OrbStack（用于本地 MySQL 8 + Redis 7 + Nacos 3 中间件以及沙箱镜像 `public.ecr.aws/docker/library/python:3.12-alpine3.20`）

### 2. 初始化本地中间件与 Nacos 3 配置

```sh
corepack pnpm install

# 方式 A：使用独立 docker-compose 一键拉起 MySQL 8 + Redis 7 + Nacos 3
docker compose -f demos/retail-ops-lab/middleware/docker-compose.local.yml up -d

# 方式 B：复用本地已有容器，幂等初始化 ent_runtime 库、DML-only 账号、001..004 表结构与 Nacos 命名空间
./demos/retail-ops-lab/middleware/init-existing-middleware.sh

# 渲染本地配置（写入 .gitignore 忽略的 .local/enterprise/）并发布到 Nacos 3
ENT_LOCAL_HTTP_PORT=8090 ./demos/retail-ops-lab/scripts/publish-nacos.sh
```

### 3. 运行类型检查、静态检查与单测/集成测试

```sh
corepack pnpm exec tsc -b apps/enterprise-runtime/tsconfig.json
corepack pnpm exec oxlint packages/enterprise apps/enterprise-runtime demos/retail-ops-lab
corepack pnpm exec vitest run packages/enterprise/ apps/enterprise-runtime/tests/
```

### 4. 运行 Slice 1–4 端到端验证与 16 用例自评测基准

先拉起三套合成 MCP Server 与离线确定性 Mock LLM（也可以在 `.local/enterprise/.env.local` 中配置真实 DeepSeek / OpenAI 兼容模型 API Key）：

```sh
node --import tsx/esm demos/retail-ops-lab/mock-mcps/start-dual-mcp.ts &
node --import tsx/esm demos/retail-ops-lab/scripts/start-mock-llm.ts &

# Slice 4：双副本真实 SIGKILL (kill -9) 故障转移 + 0 重复副作用 + 多门店并发子代理隔离
node --import tsx/esm demos/retail-ops-lab/scripts/verify-slice4.ts

# 全量 16 用例自评测基准（覆盖 Slice 1–4，自动重新生成 docs/enterprise/benchmark-report.md）
node --import tsx/esm demos/retail-ops-lab/scripts/run-benchmark.ts
```

各切片独立验收脚本（`verify-slice1.ts` ~ `verify-slice4.ts`）与本地 JWT 签发调试示例详见 [`demos/retail-ops-lab/README.md`](demos/retail-ops-lab/README.md)。

---

## 开源协议与上游致谢

- 基于 MIT 协议开源项目 [`deepseek-ai/deepseek-harness`](https://github.com/deepseek-ai/deepseek-harness)（`dsh-v0.3.0-rc.5`）构建。
- 本项目新增的全部 `@dsh-enterprise/*` 包、`apps/enterprise-runtime`、`demos/retail-ops-lab` 与 `docs/enterprise/*` 均采用 MIT 协议开源。
