# Enterprise Agent Runtime Architecture (`dsh-enterprise-runtime`)

> 基于 MIT 开源底座 `deepseek-ai/deepseek-harness`（`dsh-v0.3.0-rc.5`）构建的企业级多场景无头 Agent Runtime。
> **核心原则**：零修改上游核心内核（`packages/core/*`），全部企业级能力以独立 `@dsh-enterprise/*` Cordis 插件挂载，保留完整的上游升级通道。

---

## 1. 背景与要解决的问题

开源单机 Agent Harness 已经将「个人本地交互式开发」做到极高水准（事件溯源会话、`agent-loop`、`tools` 拦截管线、`spill-policy`、`compaction`、`subagent`、`otel`）。但在企业内部作为长期在线的服务端底座运行时，必须补齐 6 个生产级缺口：

1. **多租户与主客体隔离**：必须按 `(tenantId, workspaceId, principalType[human|service])` 强隔离 Session、Memory、Spill Artifact、MCP 凭证与配额，并支持受限 `service` 身份后台执行、授权 `human` 身份事后 Attach 接管同一 Session。
2. **动态控制面与零密钥进上下文**：配置必须通过 Nacos 3 动态下发并支持 5s 级热更新；模型与 MCP 凭证只在服务端出站 Header 注入，绝不进入 Prompt、Session 快照、数据库、日志或公开 API；单个 Session 冻结创建时的不可变版本快照，避免热更新撕裂在途执行。
3. **工具分级风控与持久化 HITL 审批**：静态工具白名单无法防御 Prompt 注入造成的参数越权（全索引扫描、跨租户/未授权实体查询、误发群告警）；高危 `NOTIFY`/`WRITE` 工具需要参数级护栏与可持久化挂起的审批闭环（释放进程内存，审批回调后跨进程恢复）。
4. **受控私有化计算沙箱**：企业排障和对账既不能允许宿主机裸跑脚本，也不能一刀切禁掉脚本执行；需要一次性容器沙箱（`--network=none`、无宿主机挂载、无凭证注入、CPU/内存/PID/超时硬限），与受策略管控的 MCP 形成「**MCP 负责受控取数 + 断网容器负责确定性计算**」的清晰安全边界。
5. **长程上下文治理与巡检成本控制**：大日志查询极易撑爆上下文；定时巡检每次无脑唤醒 LLM 成本高昂。需要「确定性前哨探针先行（异常才唤醒 LLM）」+「工具结果先脱敏再按边界落 Redis Artifact 切片 + Compaction」。
6. **防投毒运维记忆与多副本故障恢复**：避免把噪音规则硬编码在 Prompt 中或造成重复告警轰炸；多实例部署遇到 Pod `kill -9` 或滚动发布时，必须通过 MySQL 事件溯源 + Redis 分布式租约 + 副作用工具幂等账本实现跨实例无状态续跑，且通知/写工具 0 重复执行。

---

## 2. 聚焦的三大落地场景（自评测闭环）

本底座通过统一的「**声明式 Profile + Trigger + Governance Policy**」模型，同时承载三类企业高频场景；公开仓库以完全脱敏合成的「分布式零售门店交易与切换运维（`demos/retail-ops-lab`）」作为端到端验证载体：

| 维度 | 场景 1：交互式问题排查（`ops_rca`） | 场景 2：定时巡检与对账（`ops_patrol`） | 场景 3：离线回放评测（`eval_runner`） |
| --- | --- | --- | --- |
| **触发方式** | 工程师通过 API / CLI 发起多轮会话 | Cron / 事件触发；**确定性前哨探针先行**，正常 0 LLM Token，异常才唤醒 Agent | CI / 评测调度器批量触发 |
| **调用身份** | `human`（JWT 携带租户、工作区与角色范围） | 受限 `service` 身份；发现异常后支持授权 `human` **Attach 接管同一 Session** | `service`（只读评测身份） |
| **工具与计算** | 多只读可观测 MCP（日志/指标/链路）+ 断网 Docker 沙箱聚合大日志 | 确定性探针 + 多 MCP + 断网 Docker 沙箱运行对账脚本 + 受控通知工具 | 冻结指定 MCP + 结构化断言输出工具；禁用写操作与外部副作用 |
| **风控与审批** | `READ` 自动放行 + 参数护栏；`WRITE`（建单/变更）走 **HITL 挂起审批** | `READ` 自动放行；`NOTIFY` 受参数护栏 + 告警冷静期去重 + Dry-Run/审批约束 | 全自动只读执行，禁止任何外部副作用 |
| **上下文与记忆** | Redis Spill 切片 + `compaction-tool-result-pruner`；只读查询历史经验 | **防投毒 Ops Memory**（Write Gate + TTL/版本失效 + 频率突增破窗） | 禁用跨会话 Memory 保证评测公平；完整事件日志供回放打分 |
| **闭环关系** | 被场景 3 离线回放评测 | 被场景 3 离线回放评测 | **使用同一 Runtime 评测场景 1 & 2**，形成 Self-Evaluating 闭环 |

---

## 3. 整体架构与 DSH `0.3.0-rc.5` Seam 映射

### 3.1 分层架构

```mermaid
flowchart TB
  subgraph Gateway["薄接入层（Headless API / CLI / Trigger）"]
    HTTP["HTTP / SSE Server<br/>JWT AuthProvider + TenantContext + Idempotency"]
    CRON["Patrol Scheduler<br/>确定性前哨探针 + Cron Trigger"]
    CLI["Thin Ops & Eval CLI"]
  end

  subgraph Enterprise["企业治理与编排层（packages/enterprise/* — @dsh-enterprise/*）"]
    CORE["@dsh-enterprise/core<br/>TenantContext / AuthProvider Seam / ProfileRegistry"]
    CAT["@dsh-enterprise/catalog-nacos<br/>Nacos 3 动态控制面 / 多模型 + 多 MCP 联邦 / 版本冻结"]
    GOV["@dsh-enterprise/governance<br/>Tool Policy / 参数护栏 / HITL 挂起恢复 / 脱敏 / 配额"]
    MEM["@dsh-enterprise/ops-memory<br/>Write Gate / TTL 与版本破窗 / 告警冷静期"]
    HA["@dsh-enterprise/ha-runner<br/>Redis Turn 租约 / Kill-9 续跑 / 副作用幂等账本"]
  end

  subgraph DSH["DSH 0.3.0-rc.5 原生内核（零修改）"]
    LOOP["agent-loop & session<br/>Event-Sourced Turn / Step"]
    PIPE["dsh-tools Pipeline<br/>pre-execute / Guard / execute / post-execute"]
    COMP["dsh-spill-policy & compaction-tool-result-pruner"]
    OBS["subagent / timeout-policy / otel"]
  end

  subgraph Providers["企业基础设施 Provider 层"]
    MYSQL[("MySQL 8 (DML-only)<br/>@dsh-enterprise/store-mysql")]
    REDIS[("Redis 7<br/>@dsh-enterprise/context-redis + 配额/租约/冷静期")]
    NACOS[("Nacos 3.0.1<br/>v3 Client API 轮询")]
    DOCKER["Docker Ephemeral Sandbox<br/>@dsh-enterprise/sandbox-docker (--network=none)"]
    MCPS["多 MCP Server 联邦<br/>Log / Metrics / Ticket / Notify"]
  end

  Gateway --> Enterprise
  Enterprise --> DSH
  DSH --> Providers
  CAT --> NACOS
  GOV --> REDIS
  MEM --> MYSQL
  MEM --> REDIS
  HA --> MYSQL
  HA --> REDIS
```

### 3.2 与 DSH `0.3.0-rc.5` 原生 Seam 的精确对接

每个企业能力严格挂接在 DSH 官方公开的 Cordis Service 或事件瀑布点上，绝不侵入修改 `packages/core/*`：

| 企业能力 | 对接的 DSH `0.3.0-rc.5` 原生 Seam | 企业 Provider 设计要点 |
| --- | --- | --- |
| **MySQL 事件溯源持久化** | `SessionPersistence`（`ctx.sessionPersistence`，`@deepseek-ai/dsh-session-persistence`） | 实现 `create` / `open(id, 'read'\|'write')` / `flush` / `stat` / `list`；`write` 原子抢占单写所有权，`read` 支持多副本无锁并发观测；启动仅只读表结构校验，严禁自动 DDL |
| **多模型与多 MCP 动态目录** | `ctx.llm`（`@deepseek-ai/dsh-llm-pi-ai`）+ `@deepseek-ai/dsh-mcp-client` | 基于 Nacos v3 Client API 5s 轮询热更；支持多 MCP Server 并以 `serverRef__toolName` 命名空间隔离；透传 `allowedModels` 支持自定义模型 ID；会话创建时冻结模型与工具目录哈希 |
| **策略拦截、审批、幂等与脱敏** | `tools/pre-execute` + monotonic Guard + `tools/execute` + `tools/post-execute`（`@deepseek-ai/dsh-tools`） | `pre-execute` 与 Guard 执行风险分级和参数级校验；`execute` 包装副作用幂等账本与 HITL 挂起；`post-execute` 在结果进入 Spill 与模型投影前完成凭证/PII 脱敏 |
| **Redis 大结果切片与上下文压缩** | `SpillStore`（`ctx.spillStore`，`@deepseek-ai/dsh-spill`）+ `@deepseek-ai/dsh-spill-policy` + `@deepseek-ai/dsh-compaction-tool-result-pruner` | 实现 `RedisSpillStore.saveText()`，按 `spill:{tenantId}:{sessionId}:{artifactId}` 写入 Redis 并设置 TTL，配套 `read_artifact` 工具供模型按行/关键词按需回读 |
| **私有化 Docker 断网沙箱** | `FileSystem`（`ctx.fs`，`@deepseek-ai/dsh-fs`）+ `SubprocessRuntime`（`ctx.subprocess`，`@deepseek-ai/dsh-subprocess`） | 遵循 DSH 架构约定（`ctx.sandbox` 用于宿主机同核约束，容器隔离直接替换 `ctx.fs` + `ctx.subprocess` 执行世界）；一次性容器强制 `--network=none`、`--read-only`、无宿主机目录挂载、无敏感环境变量、CPU/内存/PID/超时硬限 |
| **多门店并发与可观测** | `subagent-spawn-in-process` + `@deepseek-ai/dsh-otel` + `@deepseek-ai/dsh-tool-call-timeout-policy` | 按 Profile 开关启用子代理并发隔离调查；统一导出 OTel Trace 与脱敏 JSON 日志 |

---

## 4. 关键架构设计决策

### 4.1 认证与多租户上下文（`AuthProvider` Seam + 标准 JWT）
- **统一身份契约 `TenantContext`**：
  ```ts
  export interface TenantContext {
    readonly subject: string              // JWT sub
    readonly tenantId: string             // JWT tenant_id
    readonly workspaceId: string          // JWT workspace_id
    readonly principalType: 'human' | 'service' // JWT principal_type
    readonly roles: readonly string[]     // JWT roles
    readonly scopes?: readonly string[]   // 可选细粒度资源范围（如授权门店/索引前缀）
  }
  ```
- **Seam 分层**：`@dsh-enterprise/core` 定义 `AuthProvider` Service（`verify(request): Promise<TenantContext>`）：
  - 默认内置 `JwtAuthProvider`：支持标准 **HS256 / RS256** 校验（校验 `iss` / `aud` / `exp` / 签名），配套本地开发签发脚本，开箱即用；
  - 预留 `OidcJwksAuthProvider` 扩展位：生产接入企业 IdP 时只需切换 Provider 并配置 JWKS URI，业务代码零改动。
- **主客体会话接管**：`ops_patrol` 由 `service` 身份创建；同租户同工作区且具备 `ops:takeover` 角色的 `human` 主体可通过 `POST /v1/sessions/{id}/attach` 接管会话继续追问，跨租户访问统一返回 `403` 并记录审计事件。

### 4.2 声明式多场景 Profile 模型
摒弃硬编码 Profile，统一由 `ProfileRegistry` 管理声明式 `ProfileSpec`：
- `id` / `version` / `systemPrompt` / `builtInSkills`
- `allowedMcpServers`: 允许绑定的多个 `serverRef` 及工具白名单/风险等级覆写
- `sandbox`: `{ enabled: boolean; image?: string; cpuLimit?: string; memoryMb?: number; timeoutMs?: number }`（启用时固定 `--network=none`）
- `context`: `{ maxInlineTokens?: number; compactionEnabled: boolean; spillTtlSeconds?: number }`
- `memory`: `{ readEnabled: boolean; writeEnabled: boolean; namespace?: string }`（`eval_runner` 强制 `readEnabled: false, writeEnabled: false`）
- `governance`: `{ defaultPolicy: 'allow_read_only' | 'require_approval_for_write'; maxStepsPerTurn: number; dryRunNotify?: boolean }`
- `output`: `{ mode: 'free_text' | 'structured_tool'; schemaName?: string }`

### 4.3 「MCP 受控取数 + 断网沙箱确定性计算」安全边界
```mermaid
sequenceDiagram
  participant Model as Agent Loop
  participant Policy as Tool Policy & Redactor
  participant MCP as Governed MCP Servers
  participant Spill as RedisSpillStore
  participant Box as Docker Sandbox (--network=none)

  Model->>Policy: 1. 查询门店日志/对账源数据 (READ)
  Policy->>MCP: 校验租户/门店范围/时间窗后放行
  MCP-->>Policy: 返回原始结果 (如 500 条日志)
  Policy->>Policy: post-execute 脱敏 (去除 Token/手机号/密钥)
  Policy->>Spill: 超阈值自动切片写入 Redis (tenant/session 隔离)
  Spill-->>Model: 返回摘要 + artifactId
  Model->>Box: 2. 挂载 artifact 到容器只读输入目录并执行 Python 聚合/对账脚本
  Note over Box: --network=none, --read-only, 无宿主机挂载, 无凭证环境变量
  Box-->>Model: 返回确定性聚合统计 / 对账差异结论
```

### 4.4 HITL 持久化审批与 Kill-9 跨节点续跑
- **HITL 挂起与恢复**：
  1. 模型发起 `WRITE` / 需审批的 `NOTIFY` 工具调用；
  2. `HitlApprovalGate` 写入 `ent_approval` 记录，向 `SessionEvent` 追加 `enterprise/approval_requested` 事件，Turn 状态转为 `WAITING_APPROVAL` 并**完整释放进程内 Agent 上下文**；
  3. 审批人调用 `POST /v1/approvals/{approvalId}/decision`（`approve | reject` + `reason`），追加 `enterprise/approval_resolved` 事件；
  4. 任意副本节点领取恢复任务，从 MySQL `SessionEvent` 重建会话状态并执行（或向模型返回拒绝理由）继续完成 Turn。
- **Kill-9 跨副本恢复与幂等**：
  - 每次 Turn 执行前在 Redis 申请带心跳续期的分布式租约 `lease:turn:{turnId}`（TTL 如 15s，每 5s 续期）；
  - 副作用工具执行前以 `(tenantId, sessionId, turnId, toolCallId, argsHash)` 查写 MySQL `ent_tool_idempotency` 表（唯一键），已提交结果直接复用返回，确保节点崩溃切换后 **0 重复通知 / 0 重复写操作**。

### 4.5 防投毒 Ops Memory（Write Gate + TTL/版本破窗）
- **Write Gate**：禁止模型直接将未经校验的推理文本写入长期记忆；写入必须经过结构化 Schema 校验、去重与证据引用校验（必须关联具体 `sessionId` / `eventSeq`），且仅限授权 Profile（`ops_patrol`）写入。
- **防误静默破窗机制**：每条噪音/已知问题记忆均绑定 `ttlSeconds`、`appVersion` 与 `burstThreshold`；当目标服务版本号变更、TTL 过期或单位时间异常频次突破阈值时自动失效破窗，恢复告警。

### 4.6 MySQL 核心数据表（DML-Only，外部 SQL 初始化）
与 `dsh-local-middleware` 保持同构，运行账号仅授表级 `SELECT / INSERT / UPDATE / DELETE`：
- `ent_session`：会话元数据、`tenant_id`、`workspace_id`、`owner_subject`、`principal_type`、`profile_id`、`frozen_snapshot`（JSON）、`status`、`persistence_revision`
- `ent_session_event`：无损追加事件日志（`PRIMARY KEY (session_id, sequence)`）
- `ent_turn`：Turn 状态（`ACCEPTED | RUNNING | WAITING_APPROVAL | COMPLETED | FAILED | CANCELLED`）、`idempotency_key`、`request_hash`、`final_result`
- `ent_approval`：持久化 HITL 审批工单与决策审计
- `ent_tool_idempotency`：副作用工具幂等账本
- `ent_ops_memory`：带 `tenant_id`、`version_tag`、`expires_at`、`evidence_ref` 的结构化运维记忆
- `ent_patrol_run`：巡检入口请求级幂等账本（由顺序迁移 `005_phase1_patrol_idempotency.sql` 与 `006_phase1_patrol_fencing_and_cs_scope.sql` 外部建表与升级），6 列范围键全部使用 `utf8mb4_bin` 精确区分大小写隔离 `(tenant_id, workspace_id, actor_subject, actor_principal_type, logical_task_key, idempotency_key)`，并通过单调递增的 `claim_epoch` 栅栏保护预留 `session_id` / `turn_id`、续租与终态结算

### 4.6.1 巡检入口幂等、结构化复核与会话资源释放（Phase 1）
- **入口持久化幂等（`POST /v1/patrols/run` & `GET /v1/patrols/runs/:patrolRunId`）**：
  - 严格区分追踪标识 `X-Request-Id` 与幂等键 `Idempotency-Key`。`Idempotency-Key` 缺失时保持旧无键客户端兼容；携带时在 `ent_patrol_run` 中按精确大小写敏感的租户、工作区、主体、身份类型与逻辑任务（`logicalTaskKey`，默认 `patrol:run` 或 `patrol:review`）隔离，`request_hash` 覆盖全部有效业务输入并排除 `X-Request-Id`。
  - 所有预留与写状态均受 `claim_epoch` 单调栅栏约束：在创建会话前先预留 `session_id`，在提交回合前先预留 `turn_id` 并在 `admitTurn` 事务内原子复核 `claim_epoch` 与未过期租约。租约过期被其他副本接管后，旧持有者的 `renewLease` / `bindSession` / `bindTurn` / `admitTurn` / 终态写入均因 `claim_epoch` 失效而拒绝，避免重复会话、重复模型调用、重复副作用或结果被覆盖；接管空闲 `PROVISIONING`/`ACTIVE` 会话仅在 `active_turn_id IS NULL` 时回收失效 `persistence_incarnation` 并完成激活。
  - 对于可确定尚未执行的崩溃窗口（`PROVISIONING` 未激活、`bindTurn` 后未 `admitTurn`、`admitTurn` 为 `ACCEPTED` 未 `markTurnRunning`），旧持有者租约自然过期后允许通过同键接管或 HA 扫描安全恢复一次（同时保护仍持有效租约的活跃副本）；`abortUnstartedTurn` 仅在实际中止 `ACCEPTED` 行时才释放 `active_turn_id`，防止 `markTurnRunning` 回执丢失误清活跃占用；审批决策先校验并占配额再取租约与落库，配额不足返回 `429` 且保持审批 `PENDING` 可重试、不泄漏租约或配额。
  - 同键异参返回 `409 IDEMPOTENCY_CONFLICT`；无 `review` 时的健康（`SKIPPED_HEALTHY`）与已知噪音（`SUPPRESSED_KNOWN_NOISE`）保持零会话、零模型调用且结果可重查；待审批返回 `202 WAITING_APPROVAL`，审批已决正在执行时转回 `IN_PROGRESS` 避免返回陈旧 `202`，审批过期时原子将工单置 `EXPIRED`、失败回合、释放 `active_turn_id` 并返回 `410 APPROVAL_EXPIRED`；回合已启动后发生等待失败或瞬时读错误时保持 `IN_PROGRESS` 待核（`409 IDEMPOTENCY_IN_FLIGHT`），不把未知执行结果永久写成失败，重查自动与持久化终态对账。
- **通用可选结构化巡检复核模式**：
  - 保持已有 `ops_patrol` 自由文本与人工接管追问能力不变；请求携带可选 `review`（`batchId`、`subjectKind`、`items` 及 `requireRecoveryBasisForVerdicts`）时，拒绝与 `probe.healthy=true` 组合（`400 INVALID_REQUEST`），且不走已知噪音静默短路，确保每项均产出经校验的逐票结论。
  - 仅由服务端内部可信上下文（`__patrolReviewContext`）驱动 `submit_patrol_review`，忽略普通 `/chat` 与 `/chat/stream` 客户端 `metadata`，并在 HITL 审批与 HA 恢复时严格沿用原巡检主体冻结的权限，不继承审批者额外角色或范围。缺省 `scopeRef` 时严格匹配请求默认门店 `store:<storeId>`；单回合仅允许一次有效提交，提交成功后末步 Soft Wrap-Up 不再重复要求调用。
  - 运行时按请求执行确定性校验：每项恰好出现一次（拒绝漏答、重复、未知项）、`authorizedScope` 与授权及项级/默认范围一致、每项含非空证据与影响、触发恢复/升级结论的项必须含非空 `recoveryBasis`。校验不通过、未提交、模型失败或 `WAITING_APPROVAL` 均不返回 `200` 成功；通过校验的结果经 HTTP 返回、写入 `ent_turn.final_result`、`ent_patrol_run.outcome_json` 及 `plugin:enterprise/patrol_review_submitted` 会话事件，人工 Attach 后可直接自由文本追问。业务规则与专有字段留在调用适配层及可选 `metadata`/`details` 中。
- **巡检会话资源释放**：
  - `MysqlSessionPersistence` 提供按会话隔离的 `flushSession(sessionId)` 并将关闭中的写句柄移出活跃表，确保并发关闭不向其他无关会话抛出 `SessionHandleClosedError`；`closeWriter(sessionId)` 同步等待队列落盘并清理 `persistence_incarnation`。
  - `EnterpriseExecutionCoordinator` 按 `sessionId` 串行化挂载、Attach、审批恢复、HA 续跑、释放与优雅关闭，且在回合结束/HITL 挂起时**先按对象实例驱逐空闲句柄，再释放 Redis 租约与配额**，避免延迟 `releaseQuota` 误删已恢复的新活跃会话；异常路径按本地实际创建的会话清理 `AgentHandle`、MCP 与 writer。授权人员可随时经 MySQL 重载接管追问，跨租户/工作区返回 `403`，历史副作用不重放。

### 4.7 六条不可妥协的架构不变量
1. **Zero-Secret-in-Context**：密钥仅存在于 Nacos 进程内存与出站 Header，绝不落盘、入模或出现在日志/API 响应中。
2. **Event-Sourced Single Truth**：一切状态迁移、策略拦截、审批决策与恢复进度均可由 `ent_session_event` 完整重放。
3. **Immutable Session Binding**：会话冻结创建时的模型、多 MCP 哈希与 Profile 版本，热更新仅对新会话生效。
4. **DML-Only Runtime**：应用启动仅做只读表探活，拒绝自动执行 DDL。
5. **Side-Effect Idempotency**：`NOTIFY` / `WRITE` 工具受唯一幂等账本保护，重试与故障切换 0 重复执行。
6. **Zero Core Forks**：不修改上游 `packages/core/*`，所有企业代码收拢于 `packages/enterprise/*` 与 `apps/enterprise-runtime/`。

---

## 5. 新仓库目录规划

```text
dsh-enterprise-runtime/
├── docs/enterprise/
│   └── architecture.md              # 本架构设计蓝图
├── packages/enterprise/             # 所有自研企业能力（@dsh-enterprise/*）
│   ├── core/                        # TenantContext, AuthProvider Seam (JWT), ProfileRegistry
│   ├── store-mysql/                 # SessionPersistence MySQL 实现 + 7 张核心表 SQL/DAO（含 ent_patrol_run）
│   ├── catalog-nacos/               # Nacos 3 客户端 + 多模型/多 MCP 联邦 + 版本冻结
│   ├── governance/                  # ToolPolicyEngine, 参数护栏, HITL 挂起恢复, 脱敏, 配额
│   ├── context-redis/               # RedisSpillStore (SpillStore Seam) + read_artifact 工具
│   ├── sandbox-docker/              # 断网一次性容器沙箱 (ctx.fs + ctx.subprocess)
│   ├── ops-memory/                  # 防投毒 Ops Memory (Write Gate + TTL/版本破窗 + 冷静期)
│   └── ha-runner/                   # Redis 租约 + 确定性前哨调度器 + Kill-9 续跑 + 幂等账本
├── apps/enterprise-runtime/         # 无头企业运行时装配、HTTP/SSE API、SIGTERM 排空、打包脚本
└── demos/retail-ops-lab/            # 脱敏合成零售门店运维与对账实验场
    ├── middleware/                  # 复用本地 MySQL 8 + Redis 7 + Nacos 3 一体化镜像与编排
    ├── mock-mcps/                   # 合成日志 / 指标 / 工单 / 通知 MCP Servers
    ├── scripts/                     # 确定性对账脚本、JWT 签发脚本、Thin CLI
    └── fixtures/                    # 15~20 条脱敏离线故障与对账评测集
```

---

## 6. 落地节奏与实施顺序（4 个垂直切片）

每个 Slice 交付**可运行代码 + 单元/集成测试 + 端到端验收脚本**，做到随时可演示、可量化：

### Slice 1：通用企业底座骨架（2~3 天）
- **交付模块**：`@dsh-enterprise/core`、`@dsh-enterprise/store-mysql`、`@dsh-enterprise/catalog-nacos`、`apps/enterprise-runtime`、`demos/retail-ops-lab/middleware`（迁移本地中间件编排与 JWT 签发脚本）。
- **核心能力**：
  - JWT `AuthProvider`（HS256/RS256）+ `TenantContext` 全链路穿透与跨租户拦截；
  - Nacos 3 动态控制面（多模型路由含自定义模型 ID + 多 MCP Server 联邦 + 5s 热更 + 会话级不可变冻结）；
  - MySQL 8 DML-only `SessionPersistence` + 声明式 Profile Registry（首批上线 `ops_rca`、`eval_runner`）；
  - HTTP/SSE API（`/health/live`、`/health/ready`、`/v1/capabilities`、`/v1/sessions`、`/chat`、`/chat/stream`）+ 结构化脱敏日志 + `SIGTERM` 两阶段排空。
- **验收标准**：
  - Nacos 5s 热更新生效且不中断已有会话；
  - 跨租户访问返回 `403`；
  - 真实模型跑通 `ops_rca` 多轮对话（含多 MCP 调用）与 `eval_runner` 结构化输出，MySQL 落库完整、日志 0 密钥泄露、`SIGTERM` 退出码 `0`。

### Slice 2：工具治理、HITL 审批流与问题排查闭环（3~4 天）
- **交付模块**：`@dsh-enterprise/governance` + `demos/retail-ops-lab/mock-mcps`（合成日志/指标/工单/通知 MCP）。
- **核心能力**：
  - 基于 `tools/pre-execute` + monotonic Guard 实现 `READ / NOTIFY / WRITE` 风险分级与参数级护栏（索引白名单、查询时间窗上限、授权门店范围校验）；
  - 基于 `tools/post-execute` 实现工具返回 PII/凭证脱敏；
  - 实现 HITL 持久化挂起审批（`WAITING_APPROVAL` 落盘释放内存 → 审批接口决策 → 跨请求无状态恢复执行）；
  - Redis 租户并发与速率配额。
- **验收标准**：
  - 构造 Prompt 注入越权参数（跨门店/全索引扫描）100% 拦截并落盘审计事件；
  - 触发工单写入/群告警自动挂起释放内存，审批通过后无缝续跑完成、审批拒绝后向模型返回拒绝原因；
  - 全链路响应与日志 0 敏感信息泄露。

### Slice 3：断网 Docker 沙箱、上下文治理与定时巡检对账闭环（4~5 天）
- **交付模块**：`@dsh-enterprise/sandbox-docker`、`@dsh-enterprise/context-redis`、`@dsh-enterprise/ops-memory`、`ops_patrol` Profile + 确定性前哨触发器 + 确定性对账脚本。
- **核心能力**：
  - 实现 `--network=none`、`--read-only`、资源受限的一次性 Docker 容器 `ctx.fs` / `ctx.subprocess` Provider；
  - 实现 `RedisSpillStore`（`SpillStore` Seam）+ `read_artifact` 工具，协同 DSH 原生 `spill-policy` 与 `compaction-tool-result-pruner`；
  - 实现防投毒 `OpsMemory`（Write Gate + TTL/版本失效 + 告警冷静期与频率突增破窗）；
  - 实现定时巡检「确定性探针先行 + 异常唤醒 LLM」与 `service → human` 会话 Attach 接管。
- **验收标准**：
  - 沙箱内安全跑通对账脚本与 500 条大日志 Python 聚合，确认容器断网、无宿主机挂载、无环境变量密钥；
  - 实测开启 Redis Spill + Compaction 前后的上下文与 Token 消耗降幅；
  - 正常巡检 0 LLM Token；已知噪音静默、版本升级/频次突增自动破窗告警；授权工程师 Attach 接管同一 Session 追问成功。

### Slice 4：多副本 Kill-9 高可用恢复与自评测 Benchmark 收官（3~4 天）
- **交付模块**：`@dsh-enterprise/ha-runner` + `subagent` 多门店并发隔离 + 15~20 条离线脱敏评测 Fixture + README 量化报告。
- **核心能力**：
  - Redis Turn 分布式租约与心跳续期；
  - 副作用工具唯一幂等账本（`ent_tool_idempotency`）；
  - `kill -9` 故障注入跨副本断点续跑；
  - 用同一底座的 `eval_runner` 对 `ops_rca` / `ops_patrol` 跑全量离线脱敏回放评测。
- **验收标准**：
  - 启动 **2 个 `enterprise-runtime` 实例**，Turn 执行中途 `kill -9` 实例 A，实例 B 接管续跑完成且通知/写工具执行次数严格为 `1`（0 重复）；
  - 自动输出量化 Benchmark 报告（P0 召回率、误报率、越权拦截率、Kill-9 恢复成功率、Token 成本降幅）并固化为仓库核心展示指标。
