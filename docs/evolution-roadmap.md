# NeoFlow 演进路线：控制面能力与内嵌 React UI

> **基线**：NeoFlow v0.3.1 · NeoTask 1.14.0（1.x 稳定线）· NeoTask 2.0.0rc1（`releases/release_2.x`，core 基线 1.13.1，1.14 能力尚未同步）· HelpenX Shared Contracts 0.4.0
> **关联文档**：[开发实施计划](./development-plan.md)、[版本兼容矩阵](./compatibility-matrix.md)、数字员工能力分析（helpenx 仓库 `NeoFlow与NeoTask数字员工能力嵌入路线图.md`）
> **定位**：本文是规划文档，不改变已发布版本号与发布门禁；版本节奏以官网 roadmap 为准。所有契约字段名均为示意，须在 contracts 仓库先行评审。
> **与 NeoTask 1.14 对齐**：BlackboardStore 端口与 Memory/SQLite/Redis 三后端、Session、Evals 写读、Checkpoint 历史与回退、验证/反思配方、本地只读 `neotask analytics` 已在 1.14.0 交付，但只存在于 1.x 线；`neotask[flow]` 所属的 2.0.0rc1 core 仍为 1.13.1。v0.5 及之后的跨面能力以 **NeoTask 2.x 同步 1.14 core** 为前置；NeoFlow 不重复实现本地存储、本地 analytics 或评分语义。

---

## 0. 原则与边界

- **控制面只决策、不执行、不解释业务内容**：全局权威状态、调度、传播策略、审批状态机在 NeoFlow；领域判断（评分标准、记忆策略、工具选择、降级内容）在 Agent。
- **契约先行**：跨面字段先改 Shared Contracts，再改两端；HTTP `/v1` 只做增量，保持向后兼容。
- **UI 只是 `/v1` 公共 API 的消费方**：不直连数据库、不承载业务逻辑、不新增 BFF 层。
- **内嵌 React 控制台整体属于 v2.0（Visual Authoring）里程碑**：v0.4 ~ v1.0 只交付控制面能力与 API，不交付 UI；控制台在 v2.0 内按 M1 → M4 分阶段，内嵌（`//go:embed` 进单一二进制）是它的实现方式，不是独立版本线。
- **不做清单**：MCP 协议适配（NeoTask）、记忆内容解析/摘要/向量检索（NeoTask 后端 + Agent 策略）、评分标准与 verify 提示词（Agent）、沙箱运行时（`neotask-sandbox`）、任务级限流（NeoTask）。

---

## 1. 控制面能力补充（按版本窗口）

### 1.1 小改动（v0.4 窗口，可提前插入补丁版本）

1. **`agent_version` 约束**
   - 契约：`workflow-definition` 的 node 增加可选 `agent_version`（如 `^2.0`）。
   - 落点：`internal/application/scheduler/service.go` 的 `matchAdvertisement` 增加 semver 兼容谓词（目前 `agent_version` 只透传不校验）；definition 校验同步接受新字段。
   - 验收：节点声明的版本与实例不兼容时不被调度；未声明时行为不变。
2. **观测设施补全**
   - 开发计划中标注的“指标计数器待观测设施”补齐，供 v2.0 控制台指标摘要与后续告警使用。
   - 说明：控制台所需的只读查询 API 不在本窗口，随 v2.0 控制台阶段（§2.2）补齐。
3. **沙箱执行面闭环（承接 v0.3 遗留）**
   - 现状：控制面沙箱准入、策略透传、证明校验已在 v0.3 交付（Phase 19 NF-178 ~ 183）；未完成的是**执行面隔离运行时**（`neotask-sandbox` 伴随组件，规划中）与 Phase 19 遗留的指标计数器（NF-184）。`neotask[flow]` 目前对带 `sandbox_policy` 的 Assignment 直接以 `SANDBOX_UNAVAILABLE` 拒绝。
   - v0.4 目标：NeoTask `neotask-sandbox` 1.0 作为首个真实使用方接入 `neotask[flow]`——注册真实 `sandbox_support`、接受带 `sandbox_policy` 的 Assignment、结果回传 `sandbox_attestation`；NeoFlow 侧补齐沙箱指标计数器、恢复 / 重排后策略保持的回归验证、Linux 跨面 E2E（Phase 27）。
   - 边界：沙箱运行时留在 NeoTask 伴随组件，不进入 NeoFlow；`neotask-sandbox` 1.0 不含 Handler-in-sandbox，v0.4 需先明确 UNTRUSTED 节点的执行模式（命令模型 / 沙箱感知 handler）。
   - 契约：复用既有 `execution-sandbox-policy` / `execution-sandbox-attestation` / `sandbox-support`，无新增 schema。

### 1.2 v0.5 窗口（触发 / 人工 / 编排增强）

1. **Human Interaction 实现（契约已冻结，缺实现）**
   - 契约：复用已有 `human-interaction` / `human-interaction-submission`（`APPROVAL/INPUT/CHOICE/CONFIRMATION/OTHER`；`PENDING/SUBMITTED/EXPIRED/CANCELLED`；含 `checkpoint_id`、`deadline_at`），不新增 schema。
   - 迁移与仓储：`human_interactions` 表 + 仓储端口；run / node 状态复用契约 `WAITING` 词表，**不新增 `WAITING_APPROVAL` 等枚举**。
   - API：`GET /v1/workflows/{workflow_id}/runs/{run_id}/human-interactions`、`POST .../human-interactions/{interaction_id}/submit`。
   - 控制通道：给 `control-request` 的 `SIGNAL` 补下发、ACK、result 路由（当前只处理 CANCEL/PAUSE/RESUME；NeoTask flow inbound 同样只受理这三类，需两端同窗口联调）；对应 Phase 28 `NF-278: Control SIGNAL Routing`。
   - 超时：`deadline_at` 到期置 `EXPIRED` 并唤醒失败分支，沿用现有 fail-closed 语义。
   - 审计铺垫：提交记录中带授权来源（自动放行 / 人工批准 / 拒绝），供 v0.9 审计投影。
   - 验收：NeoFlow → NeoTask v1.3 park → 人工提交 → `SIGNAL` → `runtime.report` → DAG 继续，全链路含授权来源字段。
2. **`on_failure` 传播策略**
   - 契约：node 增加 `on_failure`（`FAIL | FALLBACK:<node_id> | HUMAN`），与 `max_attempts` / `retry_backoff_ms` / ReplaySafety 正交。
   - 落点：DAG 校验（fallback 目标存在、不引入环）、completion propagation、execution service；non-retryable 失败（NeoTask 上报 `retryable=false`）跳过 retry 直接进入 `on_failure`。
   - 反思循环边界：NeoTask 1.14 的 `rollback_checkpoint` 与 `@with_verifier` 配方是执行面原语，2.x 同步 1.14 后由 flow bridge 映射为 NeoFlow 可见的 attempt 或 progress 子步骤，并受 `max_attempts` / timeout / budget 约束；不允许对控制面隐形的内部 verify 循环。质量信号触发的受控反思循环实现放 v0.5 后（见 §1.4）。
   - 验收：三类策略单测 + 跨面 E2E；恢复对账不改变既有 ReplaySafety 判定。
3. **run 级记忆上下文（方案 A：NeoFlow 持久化不透明 KV）**
   - 契约：新增 memory 域 schema（`memory-scope`、`memory-entry`）；`run_context` 存 key / value / revision，乐观并发。
   - 原则：控制面只持久化、不解释内容、不做向量检索；run 终态清理；按租户隔离。
   - NeoTask 对齐：NeoTask 1.14 已交付 `BlackboardStore` 端口、Memory/SQLite/Redis 本地后端与 `session_id`（仅 1.x 线，2.0.0rc1 core 1.13.1 未同步）；2.x 同步 1.14 后在 `neotask[flow]` 增加 bridge，执行器经 `BlackboardStore` 端口接 NeoFlow `run_context`（`scope="run:<run_id>"`），不在本地后端另存 run 级权威数据。flow bridge 默认把 `workflow_run_id` 映射为 `session_id`，让单次 run 复用 1.14 成本/评估汇总与 `scope="session:<id>"`；仅多个 run 共享同一会话时才在 `execution-context` 增加可选 `session_id`。`neotask[memory-redis]` / `[memory-sqlite]` 已交付，`neotask[memory-pg]` / vector extras 只按需评估。
   - 验收：并发写冲突按 revision 拒绝；跨 worker 同一 run 读写一致；session 映射不新增契约字段且旧任务行为不变。
4. **run 级 Reconciliation**（现有路线图项，照做）

### 1.3 v0.9 窗口（治理与规模）

1. **Identity · policy · audit**（已规划）：主体认证；租户从身份取而非浏览器自填 header；审计记录授权来源、人工操作、恢复决策。
2. **预算 / 配额维度**：`execution-context` 增加 `budget`（`max_cost` / `max_tokens`）；聚合执行面回传的 `cost_tracking`，做 run / 租户预算终止或降级判定；与“公平调度与配额”对齐。
3. **HA / 多实例 / Redis cache**（已规划）。

### 1.4 v1.0 及以后

1. **Evals 只读聚合 projection**：按 `task_type` / `session` / `group` 聚合评分 / 成功率 / 重试率 / 成本趋势与 bad case 列表（跨 run / 跨节点 / 租户隔离，冷启动沿用 `min_samples=20` / `cold_start` 口径）；初期只记录、不参与调度；之后再接“质量不达标触发 `on_failure`”。
   - 契约 `evaluation-result` 评审在 v0.5 窗口与 memory / `on_failure` 并行推进，实现留 v1.0；字段对齐 NeoTask 1.14 `report_evaluation` 的 `score` / `labels` / `evaluator`（可选补 `rubric_ref`、agent id / version）。
   - NeoTask 1.14 已提供 `report_evaluation` / `get_evaluation_summary` 与单机 `neotask analytics`（聚合成功率 / 重试率 / 成本，不含评分）；`task.evaluation_reported` 目前仅走 EventBus、未进入持久化事件白名单。NeoTask 2.x 同步 1.14 后，flow 适配层需经契约 / outbound 显式上报 evaluation，NeoFlow 只做控制面 projection，不重复本地 analytics 或解释分数。
2. **受控反思循环**：质量不达标由控制面依据 evaluation 结果决定重跑 / 降级，复用 v0.5 的 `on_failure`。NeoTask 1.14 的 `rollback_checkpoint` 与 `@with_verifier` 配方作为执行面原语，2.x 同步后映射为 NeoFlow 可见的新 attempt 或 progress 子步骤，受 `max_attempts` / timeout / budget 与迭代次数上限约束；不采用对控制面不可见的隐藏循环。
3. **Definition diff 与模板复用**：配合 v2.0 可视化编排。
4. **多租户、SLA / Backfill、数据生命周期**（已规划）。
5. **v2.0（Visual Authoring）**：内嵌 React 控制台与拖拽式编排、运行可视化、时间线诊断、diff / 模板复用，详见 §2。

---

## 2. 内嵌 React 控制台（v2.0 / Visual Authoring）

> v2.0 就是 UI 里程碑；内嵌 React 是它的交付形态（构建产物 `//go:embed` 进 NeoFlow 单一二进制，随二进制同版本发布，不单独发版），不早于 v2.0 交付。v0.4 ~ v1.0 只交付控制面能力与 API，控制台在 v2.0 内按 M1 → M4 分阶段推进。

### 2.1 技术选型与仓库布局

- **栈**：React + TypeScript + Vite；路由 React Router；服务端状态 TanStack Query；DAG 编排 React Flow；中文优先，预留 i18n。
- **目录**：

```text
web/                         # 前端工程（Node 构建，不参与 Go 编译）
  src/{app,routes,api,features,components}
  e2e/                       # Playwright
internal/webui/              # Go 侧静态服务
  embed.go                   # //go:embed dist
  handler.go                 # SPA fallback / 缓存 / 安全头
  dist/.gitkeep              # 占位，保证纯 Go 构建可编译
```

- **构建链**：
  - `make ui`：`npm ci` + `vite build` → `internal/webui/dist`；`make build` 依赖 `ui`；`make ui-dev` 启动 Vite dev server（proxy `/v1` → 本地 Go 服务，免 CORS）。
  - Dockerfile 多阶段：node 构建 `web` → Go 构建拷贝 `dist` → 运行镜像。
  - 仅占位 dist 时返回“UI bundle 未构建”提示页，API 正常工作；前端构建失败不阻断纯 Go 构建。
- **路由与缓存**：
  - UI 挂 `/`；SPA fallback 仅对 GET/HEAD 且 `Accept: text/html`；`/v1/*`、`/healthz`、`/readyz`、`/version`、`/metrics` 的未知路径保持 JSON 404。
  - hashed 资源 `Cache-Control: public, max-age=31536000, immutable`；`index.html` `no-store`。
  - 安全头：CSP `default-src 'self'`（无 CDN、无外链字体、无 inline script）、`X-Content-Type-Options: nosniff`、`Referrer-Policy`。
- **API 边界与租户**：
  - 只调用 `/v1` 公共 API；写操作全部走现有 application service。
  - tenant 由网关或 v0.9 身份 session 决定，浏览器不自由填写；鉴权落地前 UI 只提供本机模式——默认关闭、显式开启、只听 `127.0.0.1`、可选 token（对齐 NeoTask `neotask[ui]` 单机面板的边界）。

### 2.2 只读查询 API 补充清单（v2.0 前置）

| 端点（示意） | 用途 | v2.0 里程碑 |
|---|---|---|
| `GET /v1/workflows` | workflow 列表 | M1 |
| `GET /v1/workflows/{workflow_id}/definition-versions` | 定义版本列表 | M1 |
| `GET /v1/workflows/{workflow_id}/runs/{run_id}` | run + 节点状态 + 进度（**已有**） | M1 |
| `GET .../runs/{run_id}/events` | 节点事件与状态时间线 | M1 |
| `GET .../runs/{run_id}/recoveries` | 恢复记录（**已有**） | M1 |
| `GET .../runs/{run_id}/human-interactions` | 审批收件箱 | M2 |
| `GET /v1/workers` | 实例、能力声明与沙箱支持 | M3 |
| `GET .../audit` | 审计查询（v0.9） | M3 |
| 指标 / 预算摘要 JSON | 运维看板 | M3 |

### 2.3 安全与供应链

- 提交 lockfile、`npm ci`、锁定 Node 版本；CI 跑 typecheck / lint / build / e2e；依赖最小化；优先系统字体。
- 不引入外部 CDN；CSP 严格；文件上传/下载 v1.0 视需要再开放。
- UI 随 NeoFlow 二进制同版本发布（`/version` 可查），不单独发版。

### 2.4 测试

- 组件单测使用 vitest；API 客户端类型来自 OpenAPI 或手写 TS 类型 + 契约黄金用例。
- Playwright E2E 基于现有 docker-compose（PostgreSQL + Redis）启动真实 NeoFlow，复用 `scripts/cross_repo_fault_matrix.py` 等场景。
- Go 测试不受前端影响；CI 拆分 job。

### 2.5 v2.0 控制台内部里程碑

| 阶段（均在 v2.0 内） | 后端前置（此前版本已交付） | UI 交付 | 退出门槛 |
|---|---|---|---|
| **M1 只读运行控制台** | 只读 API 最小集（§2.2 标 M1，v2.0 内补齐）；run / recovery API 已有；内嵌构建链 | 内嵌骨架（go:embed、SPA fallback、安全头）；运行列表；run 详情（节点状态 / attempt / progress）；暂停 / 取消 / 恢复；recovery 列表与 resolve；Workflow 定义查看 | 单二进制内嵌构建链打通；本机 token 模式完成一次恢复操作；Playwright 冒烟通过 |
| **M2 审批与定义管理** | v0.5 的 human-interaction API + `SIGNAL`；definition versions 列表；校验 / 发布 API 已有 | 审批收件箱（approve / reject，走 submission）；节点 `WAITING` 展示；YAML 定义编辑 + 校验 + 发布 | 审批闭环可从 UI 完成并留下授权来源；发布前强制校验 |
| **M3 运维与治理** | v0.9 的 identity / policy / audit、budget / quota；workers / audit / 指标 API（§2.2 标 M3） | 登录 / 租户 / 权限；审计查询；预算配额看板；worker 实例拓扑；指标摘要；outbox 重试 / 死信视图 | 浏览器场景租户隔离由身份保证，不再接受自填 header |
| **M4 可视化编排** | v1.0 的 eval projection / backfill / SLA；v2.0 的 definition diff / 模板与定义编辑 API | 拖拽 DAG 编排（React Flow）+ 节点面板联动 agent-definition / capability；模板库；Definition diff；评分趋势与 bad case；SLA / 补数 | 对齐 v2.0 Visual Authoring 四项：拖拽编排 / 运行可视化 / 时间线诊断 / diff 与模板复用 |

> 边界：v2.0 之前不交付控制台；M1 / M2 可先以本机回环 + token 内测；M3 必须等待 v0.9 身份与审计落地——若 v0.9 延期则 M3 / M4 顺延，不反向把 UI 切片摊回 v0.4 ~ v1.0。

---

## 3. 里程碑总表

| 窗口 | 控制面（NeoFlow） | 内嵌 React 控制台 | 契约前置（contracts 仓） | 跨面（NeoTask） |
|---|---|---|---|---|
| **v0.4 窗口** | `agent_version` 谓词、观测计数器、沙箱执行面闭环（指标 / 恢复保持 / 跨面验收） | —（不交付 UI） | workflow node `agent_version`；memory 域 schema 评审；sandbox 契约已就绪（无新增） | NeoTask 2.0.0 GA；**NeoTask 2.x 同步 1.14 core**（Blackboard / Session / Evals / Checkpoint 回退 / 本地 analytics）作为跨面前置；`neotask-sandbox` 1.0 + flow 沙箱桥接 |
| **v0.5** | human-interaction + `SIGNAL`、`on_failure`、run_context、Reconciliation | —（不交付 UI；提供审批 API） | `on_failure`；memory（若未定稿）；`evaluation-result` 与 `budget` 评审（评审先行、实现后置） | flow inbound `SIGNAL`、WAITING 上报；flow bridge 复用 1.14 `BlackboardStore` 接 `run_context`；可选 `workflow_run_id` → `session_id` 映射 |
| **v0.9** | Identity · policy · audit、预算/配额维度、HA | —（不交付 UI；提供身份 / 审计 / 配额 API） | `execution-context` 增 `budget`（对齐 `max_cost` / `max_tokens`）；审计相关字段（如需） | budget 透传、费用聚合（任务级强制复用 2.x core 已有 budget guard） |
| **v1.0** | Evals 跨 run / 租户只读 projection、受控反思循环、SLA / Backfill、多租户、Definition diff / 模板数据基础 | —（不交付 UI） | `evaluation-result` schema 定稿与增量（如需） | 2.x 同步 1.14 后经 flow 显式上报 evaluation；`rollback_checkpoint` / verify 映射为可见 attempt / progress |
| **v2.0（Visual Authoring）** | 只读查询 API 最终集、定义编辑 / diff API | 内嵌 React 控制台 M1 → M4（只读运行 → 审批 / 定义 → 运维治理 → 拖拽编排），随单一二进制发布 | 无新增（消费既有 `/v1`） | — |

**依赖关系**：

1. 契约评审（`agent_version`、memory、`on_failure`、`budget`、`evaluation-result`）先于两端实现；
2. 控制台只读查询 API 随 v2.0 的 M1 补齐，不占用 v0.4 窗口；
3. M2 依赖 v0.5 的 human-interaction API 与 `SIGNAL`；
4. M3 依赖 v0.9 的 identity / policy / audit 与预算数据，是控制台从“本机工具”转为“正式产品面”的分界点；
5. M4 依赖 v1.0 的 evaluation projection 与 v2.0 的定义编辑类 API（definition diff / 模板）；
6. **NeoTask 2.x 同步 1.14 core** 是 v0.5 flow bridge（Blackboard / Session）与 v1.0 evaluation 上报的前置；未同步前不得在 `neotask[flow]` 依赖 1.14 能力，也不得在两端重复实现本地 analytics 或 run 级存储。

---

## 4. 风险与缓解

| 风险 | 缓解 |
|---|---|
| UI 范围与既有路线图重复 | UI 整体归 v2.0（Visual Authoring 即 UI 里程碑）；v0.4 ~ v1.0 只交付后端与 API，不塞 UI 切片 |
| v2.0 依赖 v0.9 身份体系 | M1 / M2 先以本机回环 + token 内测；M3 强制等待身份与审计落地，v0.9 延期则 M3 / M4 顺延 |
| tenant 来自 header 的信任问题 | 浏览器不自填 tenant；由网关注入，v0.9 起改为身份 session；`ResolveTenant` 接口保持不变 |
| 沙箱执行面依赖 Linux 运行时 | `neotask-sandbox` 1.0 的 OCI / 进程 Adapter 仅 Linux，跨面 E2E 用 Linux runner + 容器运行时；本地 Windows 只跑控制面单测；Handler-in-sandbox 不在 1.0 范围，v0.4 明确 UNTRUSTED 节点执行模式后再联调 |
| NeoTask 2.x 未同步 1.14 导致跨面排期落空 | 把 **NeoTask 2.x 同步 1.14 core** 列为 v0.5 / v1.0 前置；flow bridge 复用 1.14 `BlackboardStore` 端口与 `session_id`，不重复实现本地后端；`evaluation-result` 契约评审 v0.5 先行，避免等 2.x 同步后才定字段 |
| `evaluation_reported` 仅 EventBus / 本地 analytics 不含评分 | NeoTask 2.x flow 通过契约 / outbound 显式上报 evaluation；本地 `neotask analytics` 保留单机定位；NeoFlow v1.0 projection 只消费控制面已有事件与评估结果，不依赖内存事件回放 |
| 只读 API 蔓延 | 只补控制台实际需要的端点；统一 `/v1` 增量风格与错误格式；聚合逻辑复用 application service |
| 前端供应链与构建复杂度 | 锁 Node 版本与 lockfile、`npm ci`、最小依赖、系统字体；前端构建失败不阻断纯 Go 构建 |
| 前后端同仓节奏 | 控制台不单独发版，随 v2.0 二进制嵌入；发布前跑 Playwright 冒烟 |

---

## 5. 文档维护

- 版本号、发布门禁与兼容性仍以官网 roadmap 与 [版本兼容矩阵](./compatibility-matrix.md) 为准；本文件只描述规划顺序与拆分方式。
- 每完成一个窗口：更新对应条目的状态（已交付 / 延后），并把实际落点回填到 [开发实施计划](./development-plan.md) 的实施状态表。
- 新增能力时先按三层分工（NeoFlow / NeoTask / Agent）判定归属，再进入本表；跨面字段先走 contracts 仓库评审。
