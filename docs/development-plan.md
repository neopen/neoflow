# NeoFlow 开发实施计划与 AI 开发任务拆解规范

> **项目名称：** NeoFlow  
> **所属项目：** HelpenX  
> **项目定位：** Distributed Workflow Control Plane  
> **主要语言：** Go  
> **架构模式：** Control Plane + Distributed Execution Plane  
> **契约基线：** HelpenX Shared Contracts 0.4.0  
> **执行接口：** `helpenx-shared-contracts/docs/integration/neoflow-neotask-protocol.md`（HEPX-SC-INT-002）
> **开发模式：** 从零开始，AI 辅助、分阶段实施  
> **文档版本：** 1.0.0；**版本映射：** 本文保持 NF 任务编号稳定，版本批次与发布门槛见 [官网路线图](https://flow.helpenx.com/docs/roadmap)

## 实施状态（2026-12-28）

| 范围 | 状态 | 说明 |
|---|---|---|
| Phase 0 ~ Phase 8 | 已实现 | 工程底座、定义/DAG、注册/心跳、调度、Assignment、Lease、Execution 主链路 |
| Phase 19（NF-178 ~ NF-184） | 已实现 | 沙箱准入、证明校验与审计日志；指标计数器待观测设施 |
| Phase 20 ~ Phase 24（NF-185 ~ NF-240） | 规划中 | v0.4 执行语义、v0.5 触发/人工、v0.9 公平调度与治理、v1.0 验证与生命周期 |
| Phase 25（NF-241 ~ NF-252） | 核心范围已完成（NeoFlow 0.3.0 已发布，NeoTask 2.0.0rc1 已预发布） | 契约 0.4.0 已对齐；NeoTask 2.0 Redis Streams 三端口、Lease 续期、Checkpoint、Inventory 主动端口与任务级暂停/恢复通过真实 NeoFlow 0.3 联调（5 例，2026-12-22）；跨仓 CI 工作流、6 节点双进程 DAG 与 6 类跨面故障矩阵验收脚本已交付，本地真实 PostgreSQL/Redis 环境与远端跨仓 CI（Run 51771538763）通过；恢复重排深度对账、检查点生命周期与版本兼容矩阵（NF-252）已补齐；沙箱执行面（隔离运行时）延后至后续版本或伴随组件，不作为 v0.3.0 发布阻塞；NeoFlow 0.3.0 已于 2026-12-25 发布，NeoTask 2.0.0rc1 已预发布（core 仍为 1.13.1，1.14 能力未同步），GA 待发布；原 v0.2.1 最小闭环并入 v0.3 |
| Phase 26（NF-253 ~ NF-262） | 规划中 | 内嵌 React 控制台（v2.0 里程碑，随 v2.0 交付）：M1 只读运行控制台（go:embed 管线、本机访问边界、只读查询 API、运行 / 时间线 / 恢复视图、前端质量门）→ M2 审批与定义 → M3 运维治理 → M4 拖拽编排；v0.4 ~ v1.0 不交付 UI；详见 `docs/evolution-roadmap.md` |
| Phase 27（NF-263 ~ NF-268） | 规划中 | 沙箱执行面闭环（v0.4，承接 v0.3 遗留）：Phase 19 指标计数器补齐、恢复后策略保持、neotask-sandbox 1.0 + flow 沙箱桥接、Linux 跨面 E2E |
| Phase 28（NF-269 ~ NF-278） | 规划中 | 数字员工能力对齐（v0.4 ~ v1.0）：`agent_version`、`on_failure`、run_context 契约与持久化、Blackboard/Session flow bridge、evaluation-result 与 Evals projection、受控反思循环、budget 契约、control-request `SIGNAL` 路由、跨面 E2E；NeoTask 2.x 同步 1.14 core 为跨面前置 |
| Outbox 重试/退避/死信（Phase 13 部分） | 已实现 | 迁移 0008；死信查询/重放 CLI 与 `/metrics` 投递计数已交付 |
| 活动 Lease 过期回收（Phase 7 部分） | 已实现 | 有重试额度且 ReplaySafety 为 `SAFE`、无未完成人工恢复时退回 READY；不安全/未知安全级别或额度耗尽 fail-closed 终止运行；Lease 续租已交付 |
| 取消/暂停/恢复控制闭环（Phase 25 控制通道部分） | 已实现 | CANCEL/PAUSE/RESUME 下发；ACK/result 跟踪；PAUSE 结果完成后进入 PAUSED；拒绝/失败/超时 fail-closed 终止运行；真实 NeoTask 2.0 已通过取消控制与暂停/恢复（含检查点续跑）闭环联调 |
| Checkpoint 生命周期与恢复（Phase 10） | 已实现 | 迁移 0010/0016；引用注册/校验/Outbox ACK；`ACTIVE`/`SUPERSEDED`/`EXPIRED` 生命周期、同节点取代、`StateVersion` 防回退、终态后台过期与检查点兼容性校验已交付；真实 NeoTask 2.0 上报/确认已联调 |
| Recovery 记录与深度对账（Phase 9） | 已实现 | 迁移 0011/0015；记录恢复请求、ReplaySafety 与审计；终态 ABORT；仅 `SAFE`、无未完成 `MANUAL` 且检查点兼容时自动重排；心跳超时与清单对账支持 `PENDING` 丢失 ACK 补认领、Lease 过期安全判级与检查点引用校验；支持恢复记录查询与 `MANUAL` 人工闭环（`REQUEUE`/`ABORT`，幂等与状态冲突保护） |
| 执行超时最终化（Phase 8 部分） | 已实现 | 迁移 0012 记录 started_at；RUNNING 节点按节点/默认超时进入 TIMED_OUT 并终止运行；暂停恢复后重新计时 |
| 实例心跳过期标记（Phase 4 部分） | 已实现 | 过期实例标记 UNAVAILABLE 并停止新派发；已接受授权进入恢复对账；重新注册/心跳恢复；执行状态清单消费与 `PENDING` 补认领已接入；真实 NeoTask 2.0 Inventory 上报与消费已联调 |
| Lease 续租（Phase 7 部分） | 已实现 | 迁移 0014 记录续期幂等；校验 lease/assignment/fencing/worker；按最大续期窗口延长并返回执行面；真实 NeoTask 2.0 续期往返已联调 |
| v0.2 功能 | 控制面完成 | 优先级/容量匹配、节点超时与重试、Assignment 接受超时、执行进度；真实 NeoTask 2.0 成功/取消、主动端口与暂停恢复闭环已联调，跨仓 CI、故障矩阵与版本兼容门禁已交付 |
| v0.2 环境验证 | 并入 v0.3 | 原 v0.2.1 最小跨面闭环并入 v0.3；NeoTask 2.0 已完成成功、取消、Lease 续期、Checkpoint/Inventory 与 pause-resume 真实联调，跨仓 CI、6 节点双进程 DAG、6 类故障矩阵与版本兼容矩阵本地验收通过；沙箱执行面（隔离运行时）延后至后续版本，NeoFlow 0.3.0 已发布，NeoTask 2.0.0rc1 已预发布（core 1.13.1，1.14 未同步），GA 待发布 |
| Phase 9 ~ Phase 19（除沙箱/Outbox/Checkpoint/Recovery 全链路、自动重排、心跳超时与清单对账、检查点生命周期） | 未开始 | Human Interaction、HA、生产观测 |
| NeoTask 2.0 执行面接入（D3/C6） | 已预发布（2.0.0rc1） | 四端口、HTTPS Webhook、多目标出站、指标/Prometheus、结构化日志、混沌/性能验收与示例已完成；2.0.0rc1 core 基线仍为 1.13.1，1.14 能力（Blackboard / Session / Evals / Checkpoint 回退 / 本地 analytics）尚未同步，GA 待发布 |

---

# 1. 项目概述

## 1.1 项目定位

NeoFlow 是 HelpenX 的分布式工作流控制面，负责工作流生命周期管理、DAG 编排、全局任务调度、执行授权、执行状态管理、故障恢复和人工介入协调。

NeoFlow 不直接执行 Agent，而是通过 Shared Contracts 与多个 NeoTask 执行实例通信，管理任务从创建到最终完成的完整生命周期。

NeoFlow 是 HelpenX 中执行控制权的唯一权威。

## 1.2 核心目标

NeoFlow 必须具备：

1. Workflow 创建与管理。
2. Workflow 生命周期管理。
3. DAG 解析与依赖推进。
4. Node Execution 管理。
5. 全局任务调度。
6. 全局优先级管理。
7. NeoTask 实例注册与发现。
8. NeoTask 心跳监控。
9. NeoTask 健康状态管理。
10. Worker 能力与执行资源信息管理。
11. Assignment 创建与管理。
12. Assignment ACK 处理。
13. Lease 管理。
14. FencingToken 管理。
15. 执行状态管理。
16. Checkpoint 引用管理。
17. 故障检测。
18. 状态对账。
19. Recovery 决策。
20. 跨实例任务重新分配。
21. Human Interaction 协调。
22. Artifact 引用管理。
23. 事件记录及状态审计。
24. 多实例高可用运行。
25. 分布式一致性及并发控制。

## 1.3 架构原则

### 控制面与执行面分离

NeoFlow 是 Control Plane。

NeoTask 是 Execution Plane。

NeoFlow 管理执行决策，NeoTask 管理本地执行过程。

### 控制权唯一

同一时刻，只有有效授权对应的 Assignment 可以被认可为当前执行授权。

NeoFlow 负责决定新的执行授权，NeoTask 负责执行授权校验。

### 状态持久化优先

不能仅依赖内存维护 Workflow、Execution、Assignment、Lease 等核心状态。

数据库是控制面权威状态的持久化来源。

### 事件驱动与状态对账并存

事件用于及时推进状态。

Reconciliation 用于发现并修正控制面与执行面之间的状态差异。

不能仅依赖事件消息保证系统最终一致。

### 故障检测与故障恢复分离

实例心跳超时不等于任务失败。

NeoFlow 必须先检测故障，再对账、判断执行安全性，最后决定是否恢复。

### 不承诺天然 Exactly-once

分布式任务可能发生重复消息、重复请求和执行重试。

系统必须使用幂等键、唯一约束、Assignment、Lease、FencingToken 和状态机来控制重复执行及副作用。

对于无法支持幂等或 fencing 的外部副作用，必须明确其恢复限制。

---

# 2. 总体架构

## 2.1 系统架构

```mermaid
flowchart TD
    BP[Business Platform]:::blue
    API[NeoFlow API]:::orange
    WM[Workflow Manager]:::orange
    DAG[DAG Engine]:::orange
    EM[Execution Manager]:::orange
    SCH[Scheduler]:::orange
    PM[Priority Manager]:::orange
    SR[Service Registry]:::green
    HM[Health Monitor]:::green
    AM[Assignment Manager]:::green
    LM[Lease Manager]:::purple
    RM[Recovery Manager]:::purple
    RC[Reconciliation]:::purple
    HI[Human Interaction]:::purple
    DB[(Persistent Database)]:::blue
    BUS[Transport / Message Adapter]:::blue
    NT[NeoTask Instances]:::green

    BP --> API
    API --> WM
    WM --> DAG
    DAG --> EM
    EM --> SCH
    PM --> SCH
    SR --> SCH
    HM --> SR
    SCH --> AM
    AM --> LM
    AM --> BUS
    BUS <--> NT
    RM --> RC
    RC --> EM
    RC --> AM
    HI --> RM

    WM --> DB
    DAG --> DB
    EM --> DB
    SCH --> DB
    AM --> DB
    LM --> DB
    RM --> DB
```

## 2.2 核心模块

| 模块 | 职责 |
|---|---|
| API Gateway | 对外 API、认证、请求校验 |
| Workflow Manager | Workflow 生命周期 |
| Workflow Definition | Workflow 定义及版本 |
| DAG Engine | DAG 校验、依赖关系及节点推进 |
| Execution Manager | Execution 生命周期 |
| Scheduler | 全局任务分配决策 |
| Priority Manager | 优先级管理 |
| Service Registry | NeoTask 实例注册 |
| Health Monitor | 实例健康状态 |
| Capability Manager | 执行能力与资源需求匹配 |
| Assignment Manager | Assignment 管理 |
| Lease Manager | Lease 生命周期及授权 |
| Fencing Manager | FencingToken 生成与管理 |
| Checkpoint Manager | Checkpoint 引用及版本管理 |
| Recovery Manager | 恢复决策 |
| Reconciliation Engine | 状态对账 |
| Human Interaction Manager | 人工介入协调 |
| Artifact Manager | ArtifactRef 管理 |
| Event Manager | 内部事件处理 |
| Persistence Layer | 数据持久化 |
| Transport Layer | 跨服务通信适配 |
| Observability | 日志、指标、追踪 |

## 2.3 控制面核心数据流

```mermaid
sequenceDiagram
    participant BP as Business Platform
    participant NF as NeoFlow
    participant DB as Database
    participant NT as NeoTask
    participant AG as Agent

    BP->>NF: Create Workflow
    NF->>DB: Persist Workflow
    NF->>DB: Create Execution
    NF->>DB: Initialize DAG State

    NF->>NF: Evaluate Dependencies
    NF->>NF: Schedule Node
    NF->>DB: Create Assignment + Lease

    NF->>NT: TaskAssignment
    NT-->>NF: AssignmentAck

    NT->>AG: Execute Agent
    AG-->>NT: ExecutionProgress
    NT-->>NF: ExecutionProgress

    AG-->>NT: Execution Result
    NT-->>NF: Execution Result

    NF->>DB: Persist Result
    NF->>NF: Update Node State
    NF->>NF: Advance DAG

    NF-->>BP: Workflow Status
```

---

# 3. 技术选型

## 3.1 核心语言

Go。

建议使用当前稳定 Go 版本，并在仓库中固定版本要求。

## 3.2 基础技术选型

| 领域 | 建议 | 说明 |
|---|---|---|
| 语言 | Go | 控制面核心语言 |
| HTTP API | 标准 net/http 或成熟 Go Web 框架 | 以团队现有技术栈为准 |
| 数据库 | PostgreSQL | 核心状态持久化 |
| SQL | sqlc 或显式 Repository | 避免过度 ORM 抽象 |
| Migration | golang-migrate 或 Atlas | 数据库版本管理 |
| 缓存/传输 | Redis Streams | 任务/事件传输与缓存；非权威状态 |
| 消息传输 | Adapter 模式 | 默认 Redis；其他适配器按需扩展 |
| RPC | HTTP/gRPC Adapter | 对外 API 与同步控制；不作为任务/事件主线 |
| 日志 | slog 或结构化日志库 | 统一结构化日志 |
| Metrics | Prometheus | 运行指标 |
| Tracing | OpenTelemetry | 分布式追踪 |
| 测试 | testing + testify 等 | 单元与集成测试 |
| 配置 | 环境变量 + 配置文件 | 配置校验 |
| 部署 | Docker | 初期部署 |
| 高可用 | PostgreSQL + 多实例 | 分阶段建设 |

## 3.3 数据存储原则

PostgreSQL 是 NeoFlow 核心状态的权威存储。

必须持久化：

- Workflow。
- Workflow Definition。
- Workflow Execution。
- Node Execution。
- Assignment。
- Lease。
- FencingToken 相关状态。
- Checkpoint Reference。
- Recovery Record。
- Human Interaction。
- Event / Audit Record。
- Scheduler 必要状态。

Redis 可以用于：

- 任务/事件传输（Redis Streams）。
- 缓存。
- 非权威性调度索引。
- 分布式限流。
- 短期临时数据。
- 可重建的性能优化数据。

不得将 Redis 中的传输消息或缓存数据作为唯一的执行授权依据；权威状态必须落 PostgreSQL。

不得将内存队列作为唯一的任务状态来源。

## 3.4 消息传输原则

Shared Contracts 定义消息内容和语义。

NeoFlow 的 Transport Adapter 负责具体传输。

当前版本以 Redis Streams 作为默认（1.x 唯一主线）Transport Adapter 完成最小闭环。

HTTP/gRPC 仅用于对外 API、同步查询、控制与管理接口；不引入 MQ 作为并行传输主线，MQ/RPC 适配器仅在明确需求触发时评估。

Redis 同时承担任务/事件传输与缓存，但不替代 PostgreSQL 权威状态。

领域层不得直接依赖具体消息中间件 SDK。

---

# 4. 领域模型与状态管理

## 4.1 核心领域对象

| 对象 | 说明 |
|---|---|
| Workflow | 工作流定义及实例 |
| WorkflowVersion | 工作流定义版本 |
| WorkflowExecution | 一次工作流运行 |
| WorkflowNode | 工作流中的节点定义 |
| NodeExecution | 某个节点的一次执行 |
| Assignment | 一次执行授权及分配 |
| Lease | Assignment 的有效执行租约 |
| FencingToken | 执行授权代际标识 |
| NeoTaskInstance | 执行服务实例 |
| WorkerCapability | Worker 执行能力描述 |
| CheckpointRef | Checkpoint 引用 |
| RecoveryRecord | 恢复过程记录 |
| HumanInteraction | 人工介入记录 |
| ArtifactRef | 执行产物引用 |
| DomainEvent | 领域状态变化事件 |

## 4.2 标识符原则

必须区分：

- workflow_id：工作流定义标识。
- workflow_execution_id：工作流运行实例标识。
- node_id：工作流节点定义标识。
- node_execution_id：节点运行实例标识。
- execution_id：执行实例标识，若与 node_execution_id 使用不同概念，必须明确映射。
- assignment_id：执行分配标识。
- lease_id：执行租约标识。
- recovery_id：恢复过程标识。
- instance_id：NeoTask 实例标识。
- worker_id：Worker 标识。
- interaction_id：人工介入标识。

不得混用 Workflow ID、Execution ID 和 Assignment ID。

所有跨服务标识必须与 Shared Contracts 保持一致。

## 4.3 Workflow 状态

建议内部状态：

- DRAFT。
- VALIDATING。
- READY。
- RUNNING。
- PAUSING。
- PAUSED。
- CANCELLING。
- CANCELLED。
- SUCCEEDED。
- FAILED。
- TIMED_OUT。

具体跨服务状态必须遵循 Shared Contracts 定义。

## 4.4 Node Execution 状态

建议内部状态：

- BLOCKED。
- PENDING。
- READY。
- SCHEDULING。
- ASSIGNED。
- ACCEPTED。
- RUNNING。
- PAUSING。
- PAUSED。
- WAITING_HUMAN。
- RECOVERING。
- RETRY_WAIT。
- CANCELLING。
- CANCELLED。
- SUCCEEDED。
- FAILED。
- SKIPPED。

必须明确每个状态的合法转换。

不得直接通过任意数据库字段更新跳过状态机。

## 4.5 Assignment 状态

建议：

- CREATED。
- DISPATCHING。
- ACKNOWLEDGED。
- ACCEPTED。
- REJECTED。
- RUNNING。
- COMPLETED。
- FAILED。
- CANCELLED。
- EXPIRED。
- SUPERSEDED。

Assignment 是一次执行授权，不等同于 Workflow Node。

同一个 Node Execution 在不同恢复周期中可以存在多个 Assignment，但同一时刻只能有一个被控制面认可的有效执行授权。

## 4.6 Lease 状态

建议：

- ACTIVE。
- RENEWING。
- EXPIRED。
- REVOKED。

Lease 与 Assignment 绑定。

Lease 的续租、失效及撤销必须具备明确的并发控制。

## 4.7 状态转换原则

每个领域状态转换必须：

1. 验证当前状态。
2. 验证目标状态是否合法。
3. 验证操作权限。
4. 验证关联对象。
5. 持久化状态。
6. 记录必要事件。
7. 产生后续动作。

涉及数据库状态变更和事件发布时，应使用事务性 Outbox 或等价可靠机制。

不得出现数据库已提交但必要事件永久丢失的情况。

---

# 5. Workflow 与 DAG Engine

## 5.1 Workflow Definition

Workflow Definition 描述：

- Workflow ID。
- Workflow Version。
- Workflow Metadata。
- Node Definitions。
- Dependency Definitions。
- Execution Configuration。
- Timeout Configuration。
- Retry Configuration。
- Priority。
- Input / Output Definitions。

具体跨服务结构必须遵循 Shared Contracts。

## 5.2 DAG 校验

Workflow 启动前必须进行：

- 节点唯一性检查。
- 依赖节点存在性检查。
- DAG 环路检查。
- 节点配置检查。
- 输入输出关系检查。
- 不支持依赖关系检查。
- 必要能力声明检查。

发现环路时必须拒绝启动。

## 5.3 DAG 推进

节点满足所有前置依赖后才能进入 READY。

DAG Engine 负责判断节点是否具备执行条件。

Scheduler 负责决定分配给哪个 NeoTask。

两者必须保持职责分离。

## 5.4 节点依赖

初期建议支持：

- ALL_SUCCESS。
- ALL_COMPLETED。

后续可以扩展：

- ANY_SUCCESS。
- 条件分支。
- 显式跳过。
- 动态子图。

不要在 MVP 阶段实现过度复杂的 DAG 语义。

## 5.5 并行执行

多个互不依赖的节点可以并行执行。

必须考虑：

- Workflow 并发上限。
- 租户并发限制。
- 全局并发限制。
- Node 并发限制。
- Worker Capacity。
- NeoTask 实例健康状态。

---

# 6. Scheduler

## 6.1 调度职责

Scheduler 负责从 READY Node Execution 中选择任务，并确定目标 NeoTask 实例。

调度决策必须考虑：

- Workflow Priority。
- Node Priority。
- 租户限制。
- 全局并发限制。
- NeoTask 健康状态。
- NeoTask 可用容量。
- Agent Capability。
- Worker Capability。
- 资源需求。
- 区域或部署约束。
- 任务类型。
- 任务亲和性及排斥性。

## 6.2 优先级规则

Workflow 优先级是节点默认优先级来源。

Node 可以继承 Workflow Priority，也可以根据 Workflow Definition 的明确规则调整。

建议优先级模型：

1. 人工提交后等待恢复的任务。
2. 人工介入完成后需要恢复的任务。
3. 普通高优先级任务。
4. 普通任务。
5. 低优先级任务。

以上顺序是系统策略，不应把人工介入前的等待任务误当成正在执行的高优先级任务。

人工待办和恢复任务的优先级应区分：

- 等待人工：不占用 Worker，不参与普通执行队列。
- 人工提交后恢复：进入最高优先级恢复队列。

优先级必须支持公平性机制，避免低优先级任务永久饥饿。

## 6.3 调度决策

Scheduler 必须：

1. 获取 READY Node Execution。
2. 获取有效优先级。
3. 获取可用 NeoTask 实例。
4. 过滤不健康实例。
5. 匹配能力。
6. 匹配资源。
7. 检查并发限制。
8. 选择目标实例。
9. 创建 Assignment。
10. 创建 Lease。
11. 分配递增 FencingToken。
12. 持久化调度结果。
13. 投递 Assignment。

Assignment、Lease、FencingToken 的创建和持久化必须具备事务一致性。

## 6.4 调度公平性

至少考虑：

- Priority。
- Tenant Fairness。
- Queue Fairness。
- Starvation Prevention。
- Capacity Limits。

初期可以采用优先级队列与公平性权重的组合，不必实现复杂的资源优化算法。

## 6.5 调度与执行分离

Scheduler 只负责决策。

Assignment Manager 负责分配状态和通信。

Execution Manager 负责执行生命周期。

不得把所有逻辑塞进一个 Scheduler 方法。

---

# 7. NeoTask Registry 与 Health Monitor

## 7.1 Service Registry

管理每一个 NeoTask 实例。

至少维护：

- service_id。
- instance_id。
- instance_name。
- version。
- capabilities。
- resource_report。
- heartbeat_at。
- health_status。
- runtime_status。
- available_capacity。

字段必须与 Shared Contracts 对齐。

## 7.2 实例监控

必须监控具体 instance_id，而不只是 service_id。

同一个 service_id 可以对应多个实例。

## 7.3 心跳超时

心跳超时只是故障检测信号，不等于执行失败。

需要区分：

- 正常。
- 延迟。
- 不健康。
- 疑似失联。
- 确认失联。
- 恢复通信。

具体超时阈值可配置，并考虑网络抖动及心跳间隔。

## 7.4 实例恢复

实例恢复通信后，必须进行状态对账。

不能直接把该实例此前的任务恢复成 RUNNING。

必须检查：

- 当前 Assignment。
- Lease 状态。
- FencingToken。
- Execution 状态。
- Checkpoint。
- NeoFlow 当前认可的执行权。

---

# 8. Assignment、Lease 与 FencingToken

## 8.1 Assignment

每次执行分配都创建唯一 Assignment。

Assignment 需要关联：

- Workflow Execution。
- Node Execution。
- Execution。
- NeoTask Instance。
- Agent。
- Lease。
- FencingToken。

字段以 Shared Contracts 为准。

## 8.2 Assignment ACK

必须处理：

- 已接收。
- 已接纳。
- 已拒绝。
- ACK 超时。
- 重复 ACK。
- ACK 丢失。
- 目标实例失联。

ACK 不能直接等同于执行完成。

## 8.3 Lease

NeoFlow 是 Lease 的权威管理者。

必须支持：

- 创建。
- 续租。
- 到期。
- 撤销。
- 失效。
- 与 Assignment 关联。

Lease 更新必须具备并发保护。

## 8.4 FencingToken

FencingToken 必须单调递增，且其作用域必须明确。

建议以 Node Execution 或其他明确的执行授权资源作为递增作用域。

必须保证：

- 不会因进程重启而回退。
- 并发恢复不会产生相同的有效代际。
- 新授权能够使旧授权失效。
- 旧执行即使继续运行，也不能提交有效结果。

对于要求强一致的场景，FencingToken 的生成必须依赖持久化的原子操作，而不是本地计数器。

## 8.5 结果提交

NeoFlow 接收结果时必须检查：

- Assignment 是否有效。
- Lease 是否有效。
- FencingToken 是否为当前有效代际。
- Execution 是否允许接收结果。
- 是否已经完成。
- 是否存在重复提交。

不满足条件的结果不得覆盖当前有效状态。

---

# 9. Recovery Manager

## 9.1 恢复原则

Recovery Manager 是 NeoFlow 的核心能力。

它负责根据执行面状态和持久化状态，决定是否恢复、何时恢复以及恢复到哪里。

## 9.2 故障场景

至少支持：

- NeoTask 心跳超时。
- NeoTask 进程退出。
- Worker 崩溃。
- Agent 执行异常。
- Assignment ACK 超时。
- Lease 过期。
- Execution 超时。
- Checkpoint 不可用。
- 网络分区。
- NeoTask 恢复通信。
- NeoFlow 自身重启。

## 9.3 恢复流程

```mermaid
flowchart TD
    A[检测到异常]:::orange
    B[标记实例异常]:::orange
    C[停止向该实例分配新任务]:::orange
    D[查询相关 Assignment]:::blue
    E[执行状态对账]:::blue
    F{是否存在有效执行权?}:::orange
    G[继续观察或等待状态]:::blue
    H[判断 ReplaySafety]:::purple
    I{是否可以安全恢复?}:::orange
    J[创建 Recovery Record]:::purple
    K[撤销旧授权]:::purple
    L[递增 FencingToken]:::purple
    M[创建新 Assignment]:::green
    N[调度到健康实例]:::green
    O[监控恢复结果]:::green

    A --> B --> C --> D --> E --> F
    F -->|是| G
    F -->|否| H
    H --> I
    I -->|否| G
    I -->|是| J --> K --> L --> M --> N --> O
```

## 9.4 恢复决策

恢复前必须检查：

- 当前 Node Execution 状态。
- 旧 Assignment。
- 旧 Lease。
- 旧 FencingToken。
- Checkpoint 是否存在。
- Checkpoint 是否有效。
- Agent ReplaySafety。
- 是否有外部副作用。
- 是否支持幂等恢复。
- 是否已经产生最终结果。

## 9.5 ReplaySafety

必须区分：

- SAFE。
- CONDITIONAL。
- UNSAFE。

具体枚举及字段遵循 Shared Contracts。

处理规则：

- SAFE：满足其他恢复条件后可以自动恢复。
- CONDITIONAL：必须满足附加条件。
- UNSAFE：不得直接自动重放。

## 9.6 Recovery Record

每次恢复必须创建唯一 recovery_id。

必须记录：

- 原 Assignment。
- 新 Assignment。
- 原 NeoTask Instance。
- 目标 NeoTask Instance。
- Checkpoint Reference。
- 原 FencingToken。
- 新 FencingToken。
- Recovery Reason。
- Recovery Status。
- Recovery Time。

## 9.7 防止旧实例复活

旧 NeoTask 实例恢复通信后：

- 不能自动恢复旧 Assignment 的有效性。
- 不能覆盖新 Assignment 的状态。
- 不能提交旧 FencingToken 的有效结果。
- 必须重新进行状态对账。
- 必须识别已经被替代的 Assignment。

---

# 10. Reconciliation

## 10.1 设计目标

Reconciliation 用于修复控制面与执行面之间的状态差异。

它不是普通的定时任务扫描器，而是分布式执行可靠性的关键机制。

## 10.2 对账范围

至少包括：

- Workflow。
- Node Execution。
- Assignment。
- Lease。
- NeoTask Instance。
- Execution。
- Checkpoint。
- Human Interaction。

## 10.3 对账场景

例如：

- NeoFlow 认为任务 RUNNING，但 NeoTask 已经失联。
- NeoTask 认为任务 RUNNING，但 NeoFlow 已经撤销 Lease。
- NeoFlow 已经创建 Assignment，但 NeoTask 没有收到。
- NeoTask 已经执行完成，但结果消息丢失。
- 旧 Assignment 仍在执行，但新 Assignment 已经创建。
- NeoTask 重启后存在本地执行记录，控制面没有对应授权。

## 10.4 对账原则

- 以 NeoFlow 持久化状态为控制面权威。
- 以 NeoTask 报告为执行面观测信息。
- 以 Lease 和 FencingToken 判断执行授权。
- 以 Checkpoint 和 ReplaySafety 判断恢复条件。
- 不直接将两个状态覆盖为相同值。
- 每种状态冲突必须有明确处理策略。
- 不确定状态不得盲目自动恢复。

## 10.5 对账周期

必须支持：

- 定时全量或分片对账。
- 事件触发对账。
- 实例恢复后对账。
- NeoFlow 启动后对账。
- Assignment 超时后对账。

对账任务必须支持幂等、限流及并发控制。

---

# 11. Human Interaction Manager

## 11.1 职责

NeoFlow 负责人工介入的全局协调。

人工介入可能发生在：

1. Workflow Node 边界。
2. Agent 内部执行过程中。

## 11.2 Agent 内部人工介入

Agent 发起 Human Interaction Request 后：

1. NeoTask 通知 NeoFlow。
2. NeoFlow 记录 Human Interaction。
3. NeoTask 将 Agent 推进到安全点。
4. NeoTask 保存 Checkpoint。
5. NeoTask 释放 Worker。
6. NeoFlow 将 Execution 标记为等待人工。
7. 等待人工结果。

等待期间不得占用 Worker。

## 11.3 人工提交结果

人工提交后：

1. 验证 Interaction ID。
2. 验证 Interaction 状态。
3. 保存人工提交结果。
4. 更新 Interaction 状态。
5. 生成恢复请求。
6. 将恢复任务放入最高优先级队列。
7. 创建新的 Assignment。
8. 创建新的 Lease。
9. 生成新的 FencingToken。
10. 重新调度。
11. 恢复 Agent 执行。

## 11.4 优先级

人工提交后的恢复任务优先级最高。

但等待人工的任务不应长期占用普通调度队列和 Worker。

## 11.5 超时

必须支持：

- Interaction Deadline。
- Timeout Detection。
- Timeout Policy。
- Timeout Notification。
- Timeout Cancellation。
- Manual Escalation。

超时后的具体业务决策由 Workflow 策略控制。

---

# 12. Event Manager 与持久化

## 12.1 事件驱动

内部事件用于推进：

- Workflow 状态。
- DAG 状态。
- Execution 状态。
- Assignment 状态。
- Recovery。
- Human Interaction。

## 12.2 Outbox

数据库状态变更和消息投递必须避免双写不一致。

建议使用 Transactional Outbox：

1. 开启数据库事务。
2. 更新业务状态。
3. 写入 Outbox。
4. 提交事务。
5. 后台投递 Outbox。
6. 成功后标记已投递。

## 12.3 Inbox 与幂等

对外部消息应考虑 Inbox 或等价去重机制。

消息重复不能导致重复状态转换或重复创建有效执行授权。

## 12.4 Event Sourcing 边界

初期不建议将整个 NeoFlow 设计成完全 Event Sourcing。

采用：

- 关系型数据库保存当前状态。
- Domain Event 记录重要变化。
- Outbox 保障事件可靠发布。
- 审计记录支持追踪。

在明确需求之前，不引入复杂 Event Sourcing 基础设施。

---

# 13. 数据库设计

初期建议 PostgreSQL。

建议核心表：

| 表 | 用途 |
|---|---|
| workflows | Workflow 定义及元数据 |
| workflow_versions | Workflow 版本 |
| workflow_executions | Workflow 运行实例 |
| workflow_nodes | 节点定义 |
| node_dependencies | 节点依赖 |
| node_executions | 节点运行实例 |
| assignments | Assignment |
| leases | Lease |
| fencing_counters | FencingToken 递增状态 |
| neotask_instances | NeoTask 实例 |
| worker_capabilities | 执行能力 |
| resource_reports | 资源报告 |
| execution_checkpoints | Checkpoint 引用（已落地） |
| recovery_records | 恢复决策审计（已落地） |
| human_interactions | 人工介入 |
| artifacts | Artifact 元数据或引用 |
| domain_events | 领域事件 |
| outbox_messages | Outbox |
| inbox_messages | Inbox 去重 |
| audit_logs | 审计记录 |

实际数据库结构应根据领域模型设计，不能为了对应上述清单而机械创建表。

## 13.1 数据一致性要求

必须考虑：

- 唯一约束。
- 外键约束。
- 乐观锁或版本号。
- 行级锁。
- 事务边界。
- 幂等键。
- 递增计数器。
- 状态转换条件。

涉及 Assignment 与 FencingToken 的关键操作必须通过事务或原子操作保证一致性。

---

# 14. API 与通信

## 14.1 外部 API

建议分为：

### Workflow API

- 创建 Workflow。
- 查询 Workflow。
- 启动 Workflow。
- 暂停 Workflow。
- 恢复 Workflow。
- 取消 Workflow。
- 查询 Workflow Execution。

### Execution API

- 查询 Execution。
- 查询 Node Execution。
- 查询执行进度。
- 查询执行结果。

### Human Interaction API

- 查询待处理人工任务。
- 提交人工结果。
- 取消人工任务。

### Operations API

- 查询 NeoTask 实例。
- 查询健康状态。
- 查询调度状态。
- 查询恢复记录。
- 闭环人工恢复记录。
- 查询系统运行状态。

所有 API 必须进行身份验证、授权和租户隔离。

## 14.2 NeoTask 内部通信

建议按功能分组：

- Service Registration。
- Heartbeat。
- Resource Report。
- Task Assignment。
- Assignment ACK。
- Execution Progress。
- Execution Result。
- Lease Renewal。
- Checkpoint Report。
- Human Interaction。
- Cancellation。

具体消息类型必须来自 Shared Contracts。

## 14.3 传输抽象

不得将 HTTP、gRPC 或消息中间件写死在领域服务中。

建议：

- Transport Interface。
- Inbound Handler。
- Outbound Client。
- Message Encoder/Decoder。
- Contract Validator。

---

# 15. Go 项目结构

建议采用清晰的分层结构。

```text
neoflow/
├── AGENTS.md
├── README.md
├── go.mod
├── go.sum
├── Makefile
├── Dockerfile
├── .env.example
├── .gitignore
│
├── cmd/
│   └── neoflow/
│       └── main.go
│
├── configs/
│   └── config.example.yaml
│
├── docs/
│   ├── development-plan.md
│   ├── architecture.md
│   ├── domain-model.md
│   ├── state-machine.md
│   ├── scheduler.md
│   ├── recovery.md
│   ├── database.md
│   ├── api.md
│   ├── deployment.md
│   └── operations.md
│
├── migrations/
│
├── internal/
│   ├── bootstrap/
│   ├── config/
│   ├── api/
│   │   ├── handler/
│   │   ├── middleware/
│   │   └── router/
│   │
│   ├── domain/
│   │   ├── workflow/
│   │   ├── dag/
│   │   ├── execution/
│   │   ├── assignment/
│   │   ├── lease/
│   │   ├── scheduler/
│   │   ├── service/
│   │   ├── recovery/
│   │   ├── human/
│   │   └── artifact/
│   │
│   ├── application/
│   │   ├── workflow/
│   │   ├── execution/
│   │   ├── scheduling/
│   │   ├── assignment/
│   │   ├── recovery/
│   │   └── human/
│   │
│   ├── infrastructure/
│   │   ├── persistence/
│   │   ├── transport/
│   │   ├── messaging/
│   │   ├── registry/
│   │   ├── clock/
│   │   └── storage/
│   │
│   ├── contracts/
│   │   ├── loader/
│   │   ├── validator/
│   │   └── mapper/
│   │
│   ├── scheduler/
│   │   ├── queue/
│   │   ├── policy/
│   │   └── dispatcher/
│   │
│   ├── reconciliation/
│   ├── observability/
│   └── shared/
│
├── pkg/
│   └── [仅放确实需要公开复用的包]
│
├── tests/
│   ├── integration/
│   ├── contract/
│   ├── fault/
│   ├── concurrency/
│   └── e2e/
│
└── .github/
    └── workflows/
```

## 15.1 目录约束

- `domain` 不依赖具体数据库和通信 SDK。
- `application` 编排领域用例。
- `infrastructure` 实现数据库、通信及外部依赖。
- `api` 只处理接口适配。
- `scheduler` 实现调度策略与队列机制。
- `reconciliation` 实现状态对账。
- `contracts` 负责跨语言协议校验及映射。
- `cmd` 负责程序入口。
- `pkg` 仅放确实需要对外复用的包。

不得为了追求目录完整而提前创建大量空包。

---

# 16. 开发阶段

## Phase 0：项目初始化

目标：建立可运行、可测试、可扩展的 Go 项目基础。

任务：

- NF-000：技术栈与架构初始化审查。
- NF-001：Go 项目初始化。
- NF-002：配置管理。
- NF-003：日志与错误处理。
- NF-004：应用生命周期。
- NF-005：HTTP API 基础。
- NF-006：数据库连接。
- NF-007：数据库迁移。
- NF-008：健康检查。
- NF-009：CI 与测试框架。
- NF-010：Shared Contracts 接入。

验收：

- 服务可以启动和关闭。
- 配置可以加载和验证。
- 数据库连接正常。
- Migration 可执行。
- API 可以正常工作。
- 日志和错误处理统一。
- CI 可以执行。
- Shared Contracts Schema 可以加载和验证。

## Phase 1：领域模型与持久化

目标：建立核心领域对象及状态管理基础。

任务：

- NF-011：Workflow Domain Model。
- NF-012：Workflow Version。
- NF-013：Workflow Execution Model。
- NF-014：Workflow Node Model。
- NF-015：Node Execution Model。
- NF-016：Assignment Model。
- NF-017：Lease Model。
- NF-018：Recovery Record Model。
- NF-019：Human Interaction Model。
- NF-020：Repository Interfaces。
- NF-021：PostgreSQL Repository。
- NF-022：状态机基础设施。
- NF-023：事务及并发控制。

验收：

- 核心对象模型明确。
- 状态转换合法。
- Repository 正常。
- 数据持久化正常。
- 事务和并发测试通过。

## Phase 2：Workflow Manager

目标：实现 Workflow 定义及生命周期。

任务：

- NF-024：Workflow Create。
- NF-025：Workflow Query。
- NF-026：Workflow Version Management。
- NF-027：Workflow Validation。
- NF-028：Workflow Start。
- NF-029：Workflow Pause。
- NF-030：Workflow Resume。
- NF-031：Workflow Cancel。
- NF-032：Workflow Status。
- NF-033：Workflow Execution History。

验收：

- Workflow 生命周期完整。
- Workflow 版本可管理。
- Workflow 定义可校验。
- Workflow 状态可查询。
- 重复操作具备幂等性。

## Phase 3：DAG Engine

目标：实现 Workflow DAG 解析及节点依赖推进。

任务：

- NF-034：DAG Model。
- NF-035：DAG Validation。
- NF-036：Cycle Detection。
- NF-037：Dependency Resolver。
- NF-038：Node Readiness。
- NF-039：Node State Transition。
- NF-040：Parallel Node Execution。
- NF-041：Node Completion Propagation。
- NF-042：Workflow Completion Evaluation。
- NF-043：DAG Recovery After Restart。

验收：

- DAG 环路检测正常。
- 节点依赖正确。
- 并行节点推进正确。
- 节点完成后下游推进正确。
- 重启后 DAG 状态可以恢复。

## Phase 4：NeoTask Registry

**状态**：部分实现。NF-044 ~ NF-047 已交付；NF-048 ~ NF-051 部分；实例超时标记、执行状态清单消费与 `PENDING` 丢失 ACK 补认领已交付；实例重新上线后的完整重连对账待补。

目标：实现执行实例注册和监控。

任务：

- NF-044：Service Registration。
- NF-045：Instance Identity。
- NF-046：Heartbeat Receiver。
- NF-047：Health State。
- NF-048：Resource Report。
- NF-049：Capability Registry。
- NF-050：Instance Timeout Detection。
- NF-051：Instance Recovery Detection。

验收：

- 能管理多个 NeoTask 实例。
- 能区分逻辑服务与具体实例。
- 能检测心跳超时。
- 能获取资源及能力信息。
- 实例恢复通信后能够触发对账。

## Phase 5：Scheduler

目标：实现全局任务调度。

任务：

- NF-052：Ready Node Queue。
- NF-053：Priority Model。
- NF-054：Priority Queue。
- NF-055：Tenant Fairness。
- NF-056：Capacity Matching。
- NF-057：Capability Matching。
- NF-058：Resource Matching。
- NF-059：Target Instance Selection。
- NF-060：Scheduling Policy。
- NF-061：Scheduling Concurrency Control。

验收：

- 只调度 READY 节点。
- 不调度不健康实例。
- 能匹配能力与资源。
- 支持优先级。
- 支持并发限制。
- 不发生无授权重复调度。

## Phase 6：Assignment Manager

目标：实现任务分配及执行授权。

任务：

- NF-062：Assignment Creation。
- NF-063：Assignment Persistence。
- NF-064：Assignment Dispatch。
- NF-065：Assignment ACK。
- NF-066：Assignment Reject。
- NF-067：Assignment Timeout。
- NF-068：Assignment Retry。
- NF-069：Duplicate Message Handling。
- NF-070：Assignment State Machine。
- NF-071：Transactional Outbox。

验收：

- Assignment 可以可靠创建。
- Assignment 可以发送。
- ACK 可以正确处理。
- 重复消息不会重复授权。
- 网络失败后可以安全重试。
- 数据库状态与消息投递具备可靠性保障。

## Phase 7：Lease & FencingToken

**状态**：基本完成。NF-072 ~ NF-081 已实现 Lease 创建、续期、过期、撤销、FencingToken 与旧授权保护；跨面联调仍依赖 NeoTask bridge。

目标：建立执行授权控制。

任务：

- NF-072：Lease Manager。
- NF-073：Lease Creation。
- NF-074：Lease Renewal。
- NF-075：Lease Expiration。
- NF-076：Lease Revocation。
- NF-077：FencingToken Generator。
- NF-078：FencingToken Persistence。
- NF-079：FencingToken Validation。
- NF-080：Stale Assignment Protection。
- NF-081：Concurrent Assignment Protection。

验收：

- Lease 生命周期完整。
- FencingToken 单调递增。
- 数据库并发条件下不会产生重复有效代际。
- 旧 Assignment 不能覆盖新授权。
- Lease 过期后不能继续认可旧结果。

## Phase 8：Execution Manager

**状态**：部分实现。NF-082 ~ NF-087（状态机、进度、结果、失败、取消、超时）已交付；幂等、最终化与结果校验随执行面联调收口。

目标：实现执行状态及结果管理。

任务：

- NF-082：Execution State Machine。
- NF-083：Execution Progress。
- NF-084：Execution Result。
- NF-085：Execution Failure。
- NF-086：Execution Cancellation。
- NF-087：Execution Timeout。
- NF-088：Execution Idempotency。
- NF-089：Execution Finalization。
- NF-090：Result Validation。

验收：

- Execution 状态转换正确。
- Progress 可处理。
- Result 可验证。
- 重复结果不覆盖有效结果。
- 超时及取消正常。
- 旧授权结果被拒绝。

## Phase 9：Recovery Manager

**状态**：已实现。NF-091（Recovery Record）、NF-092（心跳失联检测）、NF-093（Assignment 授权对账）、NF-094/NF-095 核心路径（执行清单补认领与 Lease 过期 ReplaySafety/未完成 MANUAL 防护）、NF-096/NF-107/NF-108 恢复前检查点兼容性校验、NF-097（ReplaySafety Evaluation）、NF-098（Recovery Decision）、NF-099（Old Assignment Revocation）、NF-100（New Assignment Creation）、NF-101（Recovery Scheduling）、NF-102（Recovery Result Tracking 与人工恢复闭环）与 NF-103（实例恢复清单对账）均已交付。

目标：实现执行故障检测、状态对账和恢复决策。

任务：

- NF-091：Recovery Record。
- NF-092：Failure Detection。
- NF-093：Assignment Reconciliation。
- NF-094：Execution Reconciliation。
- NF-095：Lease Reconciliation。
- NF-096：Checkpoint Inspection。
- NF-097：ReplaySafety Evaluation。
- NF-098：Recovery Decision。
- NF-099：Old Assignment Revocation。
- NF-100：New Assignment Creation。
- NF-101：Recovery Scheduling。
- NF-102：Recovery Result Tracking。
- NF-103：Instance Rejoin Reconciliation。

验收：

- 心跳超时不直接认定任务失败。
- 恢复前执行状态对账。
- 恢复前检查 ReplaySafety。
- 恢复产生新 Assignment。
- 恢复产生新 Lease。
- 恢复生成新的 FencingToken。
- 旧实例恢复后不能恢复旧授权。
- 不安全任务不会被盲目重放。

## Phase 10：Checkpoint Manager

**状态**：已实现。NF-104 ~ NF-106（引用、注册、校验）、NF-107（版本防回退）、NF-108（`ACTIVE`/`SUPERSEDED`/`EXPIRED` 生命周期与终态后台过期）与 NF-109（仅 ACTIVE 检查点的恢复上下文下发与兼容性校验）已交付。

目标：管理 Checkpoint 引用及恢复上下文。

任务：

- NF-104：Checkpoint Reference。
- NF-105：Checkpoint Registration。
- NF-106：Checkpoint Validation。
- NF-107：Checkpoint Version。
- NF-108：Checkpoint Lifecycle。
- NF-109：Checkpoint Recovery Context。

验收：

- Checkpoint 引用可持久化（已实现）。
- Checkpoint 与 Execution 关联（已实现）。
- Checkpoint 可验证（已实现授权代际、租约、运行代际、单调序号与 StateVersion 防回退）。
- 新检查点取代旧 ACTIVE 检查点，终态运行检查点自动过期（已实现）。
- 不兼容 Checkpoint 不会直接恢复（已实现：转 `MANUAL` 并记录不兼容原因）。

## Phase 11：Human Interaction

目标：实现人工介入协调。

任务：

- NF-110：Human Interaction Registration。
- NF-111：Interaction State Machine。
- NF-112：Interaction Query。
- NF-113：Human Result Submission。
- NF-114：Interaction Validation。
- NF-115：Interaction Timeout。
- NF-116：Resume Scheduling。
- NF-117：Highest Priority Recovery Queue。

验收：

- 人工介入可以持久化。
- 人工提交结果可验证。
- 人工等待期间不占用 Worker。
- 提交后恢复任务进入最高优先级队列。
- 恢复使用新 Assignment、Lease、FencingToken。

## Phase 12：Artifact Manager

目标：管理执行产物引用。

任务：

- NF-118：Artifact Reference。
- NF-119：Artifact Registration。
- NF-120：Artifact Validation。
- NF-121：Artifact Association。
- NF-122：Artifact Lifecycle。

验收：

- ArtifactRef 与契约一致。
- Artifact 可关联 Execution。
- 不通过普通消息传输大文件。
- 产物引用具备基本安全校验。

## Phase 13：Transport & Messaging

目标：完善与 NeoTask 的通信层。

任务：

- NF-123：Transport Interface。
- NF-124：Inbound Message Handler。
- NF-125：Outbound Message Client。
- NF-126：Message Encoder/Decoder。
- NF-127：Message Schema Validation。
- NF-128：Retry & Backoff。
- NF-129：Message Deduplication。
- NF-130：Inbox Processing。
- NF-131：Outbox Delivery。
- NF-132：Transport Failure Handling。

验收：

- 传输与领域逻辑解耦。
- 消息可验证。
- 消息重试安全。
- 重复消息可处理。
- Outbox 可以恢复投递。
- 传输中断不会丢失权威状态。

## Phase 14：Reconciliation Engine

目标：完善长期状态对账能力。

任务：

- NF-133：Reconciliation Framework。
- NF-134：Instance Reconciliation。
- NF-135：Assignment Reconciliation。
- NF-136：Execution Reconciliation。
- NF-137：Lease Reconciliation。
- NF-138：Checkpoint Reconciliation。
- NF-139：Human Interaction Reconciliation。
- NF-140：Reconciliation Scheduling。
- NF-141：Reconciliation Concurrency Control。

验收：

- 定时对账正常。
- 事件触发对账正常。
- 对账具备幂等性。
- 对账不会无条件覆盖状态。
- 冲突可以记录和追踪。

## Phase 15：High Availability

目标：支持 NeoFlow 多实例部署。

任务：

- NF-142：Multi-Instance Runtime。
- NF-143：Leader Election / Ownership。
- NF-144：Scheduler Ownership。
- NF-145：Distributed Concurrency Control。
- NF-146：Leader Failover。
- NF-147：Startup Recovery。
- NF-148：Outbox Multi-Instance Safety。
- NF-149：Background Job Ownership。

验收：

- 多实例可同时运行 API。
- 调度权不会被无保护地重复持有。
- 后台任务有明确所有权。
- Leader 变更后可恢复。
- 进程重启不会丢失核心状态。

## Phase 16：Observability & Security

任务：

- NF-150：Structured Logging。
- NF-151：Metrics。
- NF-152：Distributed Tracing。
- NF-153：Audit Logging。
- NF-154：Authentication。
- NF-155：Authorization。
- NF-156：Tenant Isolation。
- NF-157：Secret Management。
- NF-158：API Rate Limiting。

验收：

- 核心任务可追踪。
- 调度和恢复指标可观测。
- 审计记录完整。
- API 有身份验证。
- 租户数据隔离。
- Secrets 不泄露。

## Phase 17：Deployment & Operations

任务：

- NF-159：Dockerfile。
- NF-160：Docker Compose。
- NF-161：Configuration Documentation。
- NF-162：Database Backup / Restore。
- NF-163：Operational Health API。
- NF-164：Graceful Shutdown。
- NF-165：Deployment Documentation。

验收：

- Docker 可运行。
- 配置可管理。
- 数据可备份和恢复。
- 服务可优雅关闭。
- 部署文档完整。

## Phase 18：Integration & Fault Testing

任务：

- NF-166：Contract Tests。
- NF-167：Workflow Integration Tests。
- NF-168：DAG Tests。
- NF-169：Scheduler Tests。
- NF-170：Assignment Tests。
- NF-171：Lease/Fencing Tests。
- NF-172：Recovery Tests。
- NF-173：Human Interaction Tests。
- NF-174：Reconciliation Tests。
- NF-175：Multi-Instance Tests。
- NF-176：Fault Injection Tests。
- NF-177：End-to-End Tests。

验收：

- 契约测试通过。
- DAG 测试通过。
- 调度测试通过。
- 恢复测试通过。
- 并发测试通过。
- 故障测试通过。
- 多实例测试通过。
- 端到端测试通过。

## Phase 19：Sandbox Admission & Attestation（跨 Phase 5/6）

目标：控制面只做信任级别与沙箱策略的透传、调度准入和证明审计；沙箱运行时由 NeoTask 提供。

任务：

- NF-178：Sandbox Contract Integration。接入 Shared Contracts 的 `execution_trust`、`sandbox_policy`、`sandbox_support` 与 `sandbox_attestation`，完成加载、Schema 校验、持久化与迁移。
- NF-179：Trust Propagation。创建 Assignment 时复制 Task 的信任级别与策略；缺省或与 Task 不一致时拒绝授权，不按 `taskType` 推断。
- NF-180：Sandbox Capability Index。消费注册与心跳中的 `sandbox_support`，维护实例沙箱能力快照与 TTL，缓存失效回源 PostgreSQL。
- NF-181：Sandbox Admission Filter。调度时将沙箱覆盖作为硬性条件；无满足条件的实例时 fail-closed，不降级派发。
- NF-182：Sandbox Rejection Handling。处理 `SANDBOX_UNAVAILABLE` 与策略不匹配拒绝，记录原因并进入等待人工、重新匹配或终止路径。
- NF-183：Attestation Validation。校验执行证明的隔离强度不降级、`policy_digest` 一致；缺失或不一致拒绝结果并触发审计。
- NF-184：Sandbox Audit & Metrics。记录准入决策、拒绝、证明校验与降级尝试；输出缺口率和拒绝率指标与告警。

依赖：

- NF-178 先于其余任务；NF-180 先于 NF-181；NF-181 先于 NF-182；NF-183 依赖 NF-178。
- 若 v0.2 接入处理不可信内容的 Agent，NF-178 ~ NF-182 必须随 v0.2 提前交付。

验收：

- 带沙箱策略的 Task 只会落到 `sandbox_support` 覆盖策略的实例。
- 无可用沙箱实例时任务不可调度，不产生降级授权。
- Assignment 与 Task 的信任级别、策略不一致时被拒绝。
- 执行证明缺失、降级或摘要不一致时结果被拒并审计。
- 集成测试覆盖不可信任务、无沙箱实例、证明篡改与实例沙箱能力变化。

实现状态（2026-12-04）：

- NF-178 ~ NF-183 已实现并通过单元、契约与全量测试。
- NF-184 已输出准入拒绝、授权拒绝与证明校验失败的审计日志；指标计数器待观测基础设施接入后补齐。
- 真实 PostgreSQL 迁移与仓储集成用例需在具备数据库的环境执行。

---

## Phase 20：Execution Semantics & Run History（v0.4）

目标：让 DAG 具备显式数据传递、结果持久化、可审计运行时间线与可重建状态；这是复杂 DAG 与运行重放的前置条件。

任务：

- NF-185：Run Input Contract。定义 Workflow 输入参数 Schema，启动运行时冻结输入快照并校验；需要先扩 Shared Contracts。
- NF-186：Node I/O Schema。节点声明 `inputs`、`outputs`、`params`，限制数量与字节大小，禁止隐式共享内存。
- NF-187：Parameter Mapping。使用受限 CEL 完成输入映射、输出选择与条件取值；禁止任意脚本、网络与副作用。
- NF-188：Node Result Store。小结果存 JSON，大结果只存 Artifact 引用；按 Schema 校验并执行保留策略。
- NF-189：Run Event History。新增 append-only `run_events`，记录运行/节点状态迁移、授权、租约、重试、结果与人工操作。
- NF-190：Run Timeline & Rebuild。提供按运行查询时间线；基于定义快照与事件重建状态，先用于诊断与单步查看。
- NF-191：Durable Timers。新增 `workflow_timers`，支持超时、SLA、延迟重试与人工等待；重启与主备切换后不丢失。
- NF-192：Incident Model。失败达到阈值或不可重放时进入 Incident，支持重试、跳过、终止、转人工与审计。
- NF-193：DLQ Replay。Outbox/死信受控重放，必须幂等、可审计、可限速，不得绕过状态机。
- NF-194：Worker / Task Version。引入 `worker_version` 与 `task_type_version`，定义兼容矩阵、固定版本、drain 与灰度升级。
- NF-195：Node Result Cache。仅对显式声明可缓存的节点启用，键包含定义版本、任务版本与输入摘要。
- NF-196：Execution Semantics Acceptance。覆盖 20+ 节点数据 DAG、大结果、定时器重启、重复/迟到结果与版本升级。

依赖：

- 先完成 Phase 7/9/10/13 的 Lease 续租、自动恢复重排、Checkpoint 恢复上下文与 Outbox 重试。
- 跨面依赖：Phase 25 的 NF-243/246/248 必须先于或并行于结果、checkpoint 与版本字段落地。
- NF-185 ~ NF-188 先扩 Shared Contracts；NF-189 依赖 NF-185/188；NF-191 依赖 NF-189；NF-194 依赖 NF-188。

验收：

- 节点输入/输出可追踪、可校验，大结果不进入主表与消息体。
- 杀死控制面或执行面后，事件时间线完整，运行状态可由快照与事件重建。
- 定时器跨重启不丢失；重复结果、迟到结果与旧版本结果被拒绝。
- Worker 滚动升级期间在途运行不因实现版本变化失败。

## Phase 21：Triggers, Human & Compensation（v0.5）

目标：补齐复杂 DAG 的触发、人工协作与清理语义，保持 YAML 为唯一编排入口。

任务：

- NF-197：Cron Schedules。时区/DST、暂停/恢复、错过窗口策略与计划审计。
- NF-198：Event & Asset Triggers。事件过滤、资产/数据集触发、去重与幂等键。
- NF-199：Backfill / Catch-up。按时间窗补跑，限制并发与影响面，保留审计。
- NF-200：Trigger Concurrency Policy。allow/forbid/replace/queue 策略与参数覆盖。
- NF-201：Dynamic Fan-out / Map。运行期按输入展开子任务，设置上限与失败策略。
- NF-202：Synchronization Primitives。跨运行 Mutex/Semaphore，避免共享资源并发冲突。
- NF-203：Exit Handler / Cleanup。成功、失败、取消与超时后的统一清理与补偿钩子。
- NF-204：Human Task Form。表单 Schema、候选组、认领、提交与超时策略。
- NF-205：Human Escalation & SLA。提醒、升级、转派与超时处理。
- NF-206：External Signal / Message Correlation。按业务键唤醒等待中的运行，禁止绕过状态机。
- NF-207：Artifact Lineage Basic。记录节点输入/输出与产物的最小血缘，参考 OpenLineage 模型。
- NF-208：Trigger & Automation Audit。触发、backfill、人工操作与自动化的审计与指标。

依赖：NF-197 ~ NF-200 依赖 Phase 20 的定时器与运行输入；NF-201 ~ NF-203 与既有 NF-037 ~ NF-043 协同；NF-204 ~ NF-206 是既有 NF-110 ~ NF-117 的增强；NF-207 依赖 NF-188。

验收：100+ 节点、条件/汇聚/动态扇出、人工等待、Cron/事件/资产触发与 backfill 行为确定；72 小时稳定性通过。

## Phase 22：Scheduling Fairness & Resource Model（v0.9）

目标：多租户下不饥饿、不互相拖垮，并能按真实资源与隔离要求调度。

任务：

- NF-209：Hierarchical Queue。租户/工作流/taskType 分层队列与公平出队。
- NF-210：WFQ / DRF。加权公平与主导资源公平，支持权重与上限。
- NF-211：Priority Aging。优先级老化与饥饿检测，避免低优先级永久等待。
- NF-212：Tenant / Workflow / Task Quota。配额、突发额度与超限拒绝。
- NF-213：Reservation & Preemption。预留容量与受限抢占，保护已授权任务。
- NF-214：Isolation Group。按租户/任务域隔离，限制故障与噪声扩散。
- NF-215：Resource Model。CPU/内存请求与容量槽位，支持装箱与约束匹配。
- NF-216：GPU / VRAM Capacity。GPU 型号、显存、拓扑与独占/共享策略。
- NF-217：Admission Control & Backpressure。令牌桶、队列深度、过载降级与拒绝准入。
- NF-218：Fairness & Capacity Tests。多租户压测、饥饿检测、资源碎片与抢占正确性。

依赖：NF-209 ~ NF-214 依赖 Scheduler 现有 READY 队列；NF-215/216 依赖 Worker 能力与心跳资源报告；NF-217 依赖指标与配额。

验收：多租户压测下无饥饿；GPU/VRAM 匹配正确；过载时保护已授权任务并拒绝新准入；不发生重复有效授权。

## Phase 23：Identity, Policy & Observability（v0.9）

目标：建立零信任身份、统一策略入口与端到端可观测，支撑生产多租户。

任务：

- NF-219：OIDC / JWT Authentication。服务端校验令牌，不再信任客户端租户头。
- NF-220：mTLS / SPIFFE Workload Identity。控制面、执行面与 Agent 的工作负载身份。
- NF-221：RBAC / ABAC。租户、角色、资源与动作级授权。
- NF-222：Policy Engine。OPA/CEL 统一处理准入、配额、沙箱与恢复自治，决策留痕。
- NF-223：Secret & Key Management。外部 Secret Manager/KMS，短期凭证与轮换。
- NF-224：Audit Integrity。审计哈希链、WORM/导出与 SIEM 对接。
- NF-225：OTel Trace Propagation。跨 Outbox、Redis、NeoTask 与 Agent 调用的上下文传播。
- NF-226：Metrics & SLO。调度、Outbox、消费组、恢复、定时器、Incident 指标与错误预算。
- NF-227：OpenAPI 3.1。完整描述公开 API、错误码、幂等键与分页。
- NF-228：Multi-language SDK。Go/Python/Java SDK 与跨语言 Conformance Kit。
- NF-229：Webhook Delivery。HMAC 签名、重试、死信与订阅管理。
- NF-230：Security & Observability Acceptance。越权、缺失身份、策略拒绝、Trace 完整性与审计测试。

验收：任一次运行可仅凭 Trace 与事件时间线定位跨服务故障；越权与策略拒绝可审计；SDK 通过一致性测试。

## Phase 24：Verification, Governance & Lifecycle（v1.0 / v1.x）

目标：把正确性、兼容性、性能与数据生命周期变成持续可验证的能力。

任务：

- NF-231：Deterministic Simulation Harness。可控时钟、网络与故障的确定性模拟。
- NF-232：Property-based / Model-based Tests。对状态机、调度与幂等性做属性测试。
- NF-233：Formal Models。用 TLA+/Alloy 验证 Lease、Fencing、Assignment 与恢复不变量。
- NF-234：Chaos / Fault Matrix。实例、网络、Redis、PostgreSQL、定时器与旧实例复活。
- NF-235：Contract Compatibility & Fuzzing。跨版本契约兼容、非法消息与模糊测试。
- NF-236：Definition Lint & Breaking Change。语义 lint、差异检测、弃用与迁移建议。
- NF-237：Performance & Capacity。调度延迟、Outbox、消费组、恢复与公平性基准。
- NF-238：Data Lifecycle。分区、保留、归档、PITR、租户级删除与冷热分层。
- NF-239：Plugin / Worker SDK。任务插件、Worker SDK 与 Conformance Kit。
- NF-240：v1.x Design Gate。Saga/补偿、多集群/多地域、成本感知与 Agent 质量门禁的设计评审。

验收：故障矩阵与长稳通过；正式模型覆盖关键不变量；契约兼容与性能基准进入 CI；数据保留与删除演练通过。

## Phase 25：NeoTask Execution Bridge & Cross-Plane Closure（v0.3 ~ v1.0）

目标：把 NeoFlow 与 NeoTask 从“各自有协议文档”推进到“真实进程、真实消息、真实故障下闭环”。原 v0.2.1 的最小跨面闭环已并入 v0.3；v0.3.0 以该最小跨面闭环和 NeoTask 2.0 真实集成为发布范围，沙箱执行面（隔离运行时）延后至后续版本或伴随组件。

背景：

- NeoTask 1.x 是独立任务队列，没有 NeoFlow consumer/reporter；NeoTask 2.0「NeoFlow 执行面接入」已在 `releases/release_2.x` 实现四端口、Redis Streams 与 HTTPS Webhook 适配器、多目标出站与可观测性，并与 NeoFlow 0.3 完成成功、取消、Lease 续期、Checkpoint/Inventory 上报与任务级暂停/恢复共 5 条真实闭环联调（2026-12-22）；NeoTask 2.0.0rc1 已预发布，core 基线仍为 1.13.1（1.14 能力未同步），GA 待发布。
- NeoTask 1.x 的 `task.*` 线协议与 Shared Contracts HEPX-SC-INT-002 不是同一协议；必须在适配层映射，不能把两套协议都当控制面标准。
- Lease 续期、Checkpoint/Inventory 上报、任务级暂停/恢复与 6 类跨面故障矩阵已通过真实 NeoTask 2.0 进程验证；恢复重排与检查点生命周期的新增路径已有单元测试与真实 PostgreSQL 集成测试覆盖；版本兼容矩阵与发布门禁已交付；沙箱执行面（隔离运行时）延后至后续版本或伴随组件，不作为 v0.3.0 发布阻塞。

任务：

- NF-241：Contract Delta 0.3.0。补齐 checkpoint、recovery、artifact、control fencing、error-code、worker_version 与运行 I/O 字段；同步 NeoFlow/NeoTask profile 与 Fixture。
- NF-242：NeoTask TaskConsumer。消费 Shared Contracts assignment，映射为 NeoTask 本地 Task；保证 task_id/attempt/idempotency_key 稳定。
- NF-243：NeoTask EventReporter。把 `task.progress/completed/failed/checkpointed/waiting` 映射为 `execution.progress/result` 与 checkpoint/human 消息。
- NF-244：Assignment / Lease / Fencing Bridge。传递 assignment_id、lease_id、fencing_token；续租、过期、撤销与旧结果拒绝在执行面生效。
- NF-245：Control Channel。取消/暂停/恢复/重试指令携带 assignment_id + fencing_token；旧指令不得影响新授权（`SIGNAL` 下发/ACK/result 路由见 Phase 28 NF-278）。
- NF-246：Checkpoint / Recovery Mapping。NeoTask 本地 checkpoint/恢复能力映射为契约引用；控制面拥有全局恢复决策。
- NF-247：Sandbox Attestation Adapter。NeoTask 注册上报真实 sandbox_support；结果携带 attestation 或明确不支持。
- NF-248：Capability / Version Registration。注册 worker_version、task_type_version、能力与资源报告；建立兼容矩阵。
- NF-249：Human Signal Bridge。NeoTask waiting/signal 映射为 Human Interaction；等待不占 Worker，跨重启可恢复。
- NF-250：Cross-Repo Integration CI。固定 NeoFlow/NeoTask/Contracts 版本，真实启动 PostgreSQL、Redis 与两个 NeoTask 进程。
- NF-251：Cross-Plane Fault Matrix。覆盖重复 assignment/ACK/result、消息丢失、Redis 重启、Worker 崩溃、旧 FencingToken 复活、版本不匹配。
- NF-252：NeoTask Compatibility Gate。发布前验证 NeoTask 1.x/2.0 兼容矩阵、迁移说明与回滚路径。

依赖：

- NF-241 先于所有跨面实现；NF-242/243 先于 NF-244/245；NF-250 覆盖 NF-242 ~ NF-249。
- 原 v0.2.1 并入 v0.3：v0.3 要求 NF-241 ~ NF-245 + NF-250 的最小跨面闭环，并包含 NF-244/246；v0.4 要求 NF-243/246/248；v0.5 要求 NF-249 与 Phase 28 NF-278；v1.0 要求 NF-251/252。
- NeoTask 2.0 已启动，跨面实现统一落在 NeoTask 2.0 的 `neotask[flow]` 适配包，不再新建独立 bridge；不得改变 NeoTask 1.x 公开 API，也不得让适配层成为第二套控制面。

验收：

- 两个真实 NeoTask 进程完成 5+ 节点 DAG；重复消息不产生重复副作用，旧结果被拒绝。
- 杀死 Worker、Redis 重启、控制面重启后状态可收敛；取消/暂停能到达执行面。
- 所有跨面消息通过 Shared Contracts Schema；NeoTask 本地线协议不出现在控制面。
- 固定三仓版本的跨仓 CI 通过；不得用 mock、空实现或契约兼容 Worker 替代真实验收。

实现状态（2026-12-25）：

- Shared Contracts 0.4.0 已对齐；0.3.0 起已包含 control fencing、checkpoint/recovery、artifact 公告与 worker/task 版本 Schema。
- NeoTask 2.0 的 `neotask[flow]` 已在 `releases/release_2.x` 实现四端口、Redis Streams 与 HTTPS Webhook 适配器、多目标出站、任务级暂停/恢复、可观测性与混沌/性能验收；NeoTask 2.0.0rc1 已预发布，core 基线仍为 1.13.1（1.14 能力未同步），GA 待发布。
- 已在真实 NeoFlow 0.3 上通过 5 例联调（2026-12-22）：成功闭环、取消控制、Lease 续期、Checkpoint/Inventory 上报消费确认、任务级 pause-resume（含检查点续跑）；真实结果同时确认 NeoFlow 心跳续期注册有效期与结果先于确认到达等阻塞点已修复。
- NF-250 跨仓 CI 已交付（2026-12-24）：`.github/workflows/cross-repo-ci.yml` 固定 NeoFlow 当前提交、NeoTask `2c21a7fd` 与 Shared Contracts v0.4.0，启动 PostgreSQL 17、Redis 7 与真实 NeoFlow，再运行 `scripts/cross_repo_e2e.py`；脚本启动两个真实 NeoTask 进程完成 6 节点 fan-out/join DAG，断言 6 节点各执行 1 次且恰好使用两个 worker，并逐条校验跨面 Redis Streams 消息符合 Shared Contracts Schema。本地等价环境（Contracts v0.4.0 Release 包、PostgreSQL 17、Redis 7、干净虚拟环境安装 `neotask[flow]`）与远端跨仓 CI（Run 51771538763）验证通过。
- NF-251 跨面故障矩阵已交付（2026-12-24）：新增 `scripts/cross_repo_fault_matrix.py`，真实启动 NeoFlow、PostgreSQL 17、Redis 7 与 NeoTask 进程，覆盖重复 assignment/ACK/result、assignment 丢失后的接受超时重排、杀死 Worker 后的心跳过期自动重排与旧 FencingToken 结果拒绝、控制面重启、Redis 重启及契约版本不匹配；runtime.register 的 `contract_version` 与当前契约画像不一致时由 NeoFlow 拒绝并转入死信，不参与调度。每个场景结束后逐条校验跨面消息符合 Shared Contracts Schema；本地 6 个场景、完整顺序执行与远端跨仓 CI 故障矩阵作业均通过。
- 恢复重排深度对账与检查点生命周期已交付（2026-12-25）：迁移 0016 引入 `ACTIVE`/`SUPERSEDED`/`EXPIRED` 检查点生命周期、同节点取代、`StateVersion` 防回退、终态后台过期与仅 ACTIVE 恢复上下文；恢复决策校验检查点兼容性并由未完成 `MANUAL` 记录阻断后续自动重排；Lease 过期仅对 `SAFE` Agent 自动重排，不安全/未知优先 fail-closed；Worker 清单可补认领丢失 ACK 的 `PENDING` 授权并校验检查点引用。已通过单元测试、真实 PostgreSQL 迁移/仓储集成测试与本地全量测试验证。
- NF-252 版本兼容矩阵与发布门禁已交付（2026-12-25）：新增 `docs/compatibility-matrix.md`、`scripts/compatibility_matrix.json`、`scripts/version_compatibility_gate.py` 与 CI `compatibility-gate` 作业；固定 NeoFlow 0.3.x × NeoTask 2.0.x × Shared Contracts 0.4.0 支持矩阵，自动验证 NeoTask 1.x 独立基线、2.0 契约与消息 Schema、无 `FlowIntegration` 时回退路径、迁移/回退文档以及工作流固定版本一致性；2026-12-28 起 1.x 独立基线更新为 `1.14.0`（`NEOTASK_1X_REF=v1.14.0`）。
- NF-102 人工恢复结果闭环已交付（2026-12-25）：新增运行级恢复记录查询与受控闭环接口；未完成 `MANUAL` 记录可按 `REQUEUE` 撤销旧授权并派发新 Assignment/FencingToken，或按 `ABORT` fail-closed 终止运行并中止运行内其他未完成人工恢复；重复相同动作幂等，异动、状态、检查点与无可用 Worker 冲突返回稳定错误码；已通过单元测试与真实 PostgreSQL 集成测试验证。
- 发布待办：NeoFlow 0.3.0 与 NeoTask 2.0.0 的正式版本号、tag 与 Release（版本号与发布时间由发布流程确认）；沙箱执行面（隔离运行时）已明确延后至后续版本或伴随组件，不属于 v0.3.0 阻塞项。原 v0.2.1 不再单独发版，上述最小跨面闭环作为 v0.3 的完成门槛，该门槛已达成。

## Phase 26：Embedded Web UI (React) & Read Model（v2.0）

目标：v2.0（Visual Authoring）是 UI 里程碑。在 NeoFlow 二进制内嵌 React 控制台（`/`），以 `/v1` 公共 API 为唯一数据源，在 v2.0 内按 M1 → M4 分阶段交付（不早于 v2.0 交付；v0.4 ~ v1.0 只交付后端与 API）。UI 不直连数据库、不承载业务逻辑、不引入独立前端部署或 BFF。完整阶段划分见 `docs/evolution-roadmap.md`。

任务（M1：只读运行控制台，v2.0 首个里程碑）：

- NF-253：UI 工程骨架与内嵌管线。`web/`（React + TypeScript + Vite + Router + TanStack Query）；`internal/webui/` 以 `//go:embed dist` 提供 SPA fallback、缓存头（hashed 资产 immutable、`index.html` no-store）与安全头（CSP `self`、nosniff、Referrer-Policy）；`make ui` / `make ui-dev` / Docker 多阶段构建；占位 dist 保障纯 Go 构建；`/v1/*`、`/healthz` 等未知路径保持 JSON 404；仅占位 dist 时返回“UI 未构建”提示页。
- NF-254：UI 本机访问边界。UI 默认关闭、显式开启，仅监听 `127.0.0.1`，可选 token（对齐 NeoTask `neotask[ui]` 单机面板定位）；租户由网关注入，浏览器不自填 header；Phase 23 身份落地后由身份 session 决定。
- NF-255：只读查询 API 最小集。`GET /v1/workflows`（分页）、`GET /v1/workflows/{workflow_id}/definition-versions`、`GET /v1/workers`（实例、能力声明与沙箱支持）；复用现有 run / recovery 接口；沿用 `/v1` 错误格式与既有 tenant 解析。
- NF-256：运行列表与详情视图。workflow 选择、run 列表、run 详情（节点状态、attempt、进度 percent / stage / message、时间戳）；轮询 / 刷新策略由 TanStack Query 管理，不新增推送通道。
- NF-257：运行时间线与事件视图。消费 Phase 20 的 NF-189 / NF-190（`run_events` / timeline 查询）；接口未就绪时显示降级提示，不直读数据库。
- NF-258：运行控制操作。暂停 / 恢复 / 取消（复用现有 control API）；二次确认、防重复提交、错误码映射与状态刷新。
- NF-259：恢复记录视图与人工处理。列表 / 详情与 `REQUEUE` / `ABORT` 操作（复用现有 recovery resolve API），展示 ReplaySafety 与原因，操作留痕。
- NF-260：Workflow 定义查看。当前定义与版本内容只读展示（YAML / JSON），校验结果展示复用 `POST /v1/workflow-definition-validations`。
- NF-261：前端质量门与 E2E。vitest 组件测试、typecheck / lint、Playwright 基于 docker-compose（PostgreSQL + Redis）的冒烟：启动 → 运行 → 暂停 / 恢复 / 取消 → recovery resolve；CI 独立 job，前端构建失败不阻断纯 Go 构建。
- NF-262：M1 验收。内嵌构建链打通；本机 token 模式完成一次恢复操作；运行详情 / 时间线与 API 数据一致；无外链资源，CSP 校验通过。

依赖：

- 契约无改动（UI 仅消费 `/v1` 公开 API）。
- NF-255 依赖现有 api 层与查询仓储补分页；NF-257 依赖 Phase 20 的 NF-189 / NF-190。
- 后续里程碑均在 v2.0 内：M2（审批 + 定义管理）依赖 Phase 21 的 NF-204 ~ NF-206 与 v0.5 human-interaction / `SIGNAL` 落地；M3（运维与治理）依赖 Phase 22 / Phase 23；M4（编排与进化）依赖 Phase 24 与 v2.0 Visual Authoring。

验收：

- `make build` 产出单一二进制并内嵌 UI；占位 dist 下纯 Go 构建与全部 Go 测试仍通过。
- Playwright 冒烟通过；运行详情、控制操作、恢复处理与 API 行为一致。
- 安全头与 CSP 生效，不加载任何外部资源。
- 未构建 UI 时 `/v1` API 行为不变。

## Phase 27：Sandbox Execution Plane Closure（v0.4）

目标：承接 v0.3 遗留的沙箱执行面缺口。控制面侧准入、策略透传与证明校验已在 Phase 19 交付；本阶段把执行面隔离运行时（NeoTask 伴随组件 `neotask-sandbox` 1.0）与 `neotask[flow]` 沙箱桥接纳入 v0.4 窗口，完成跨面闭环与验收。沙箱运行时留在 NeoTask 侧，不进入 NeoFlow。

任务：

- NF-263：Sandbox Observability Closure。补齐 Phase 19 遗留的 NF-184：准入拒绝、授权拒绝、证明校验失败的指标计数器与告警字段，接入观测设施。
- NF-264：Sandbox Policy Preservation on Recovery。验证并补齐测试：节点重试、恢复自动重排、手动 `REQUEUE` 后新 Assignment 仍携带原 `sandbox_policy` 且只派发到沙箱能力覆盖的实例；旧授权证明不得复用。
- NF-265：Sandbox Flow Bridge。NeoTask `neotask[flow]` 检测 `neotask[sandbox]` 可用性：注册上报真实 `sandbox_support`，接受带 `sandbox_policy` 的 Assignment 并交给沙箱执行，结果回传 `sandbox_attestation`；未安装时保持 `SANDBOX_UNAVAILABLE` 拒绝，不降级执行。
- NF-266：`neotask-sandbox` 1.0 交付（伴随组件，详见 NeoTask `docs/neotask-sandbox-plan.md`）：Sandbox / Workspace / Execution / Lease 资源核心、OCI 与进程 Adapter、策略强制（文件系统 / 网络 / 凭证 / 资源 / 输出配额）、证明与能力上报、仓储与启动对账。
- NF-267：Sandbox Execution Mode Seam。`neotask-sandbox` 1.0 不含 Handler-in-sandbox；明确 NeoFlow `UNTRUSTED` 节点在命令模型 / 沙箱感知 handler 下的执行约定（输入、输出与产物引用映射），不得把沙箱逻辑放进 NeoFlow。
- NF-268：Sandbox Cross-Plane E2E & Acceptance。Linux CI 启动真实 NeoFlow + PostgreSQL + Redis + NeoTask（`neotask[flow]` + `neotask[sandbox]`）与容器运行时：无沙箱实例不派发、弱于策略的证明被拒、缺失证明被拒、沙箱内执行成功、Worker 失联 / 重启对账与恢复重排仍满足策略。

依赖：

- 契约无新增：复用既有 `execution-sandbox-policy` / `execution-sandbox-attestation` / `sandbox-support` 与 `assignment.sandbox_policy` / `execution-result.sandbox_attestation`。
- NF-263、NF-264 为 NeoFlow 侧补齐，可先落地；NF-266 是 NF-265 与 NF-268 的前置；NF-267 先于 NF-268 联调。
- 跨仓：`neotask-sandbox` 1.0 按独立版本线交付（不占 NeoTask 核心 minor），与 Phase 20 的 v0.4 其他任务并行。

验收：

- 带 `sandbox_policy` 的节点只在具备相应 `sandbox_support` 的实例执行，无可用实例时 fail-closed，不降级。
- 沙箱内执行结果携带与策略一致的 `sandbox_attestation`；缺失、弱于策略或摘要不一致时结果被拒并审计。
- 重试 / 恢复重排 / 手动 `REQUEUE` 后策略约束不丢失；旧授权结果被拒。
- Linux 跨面 E2E 通过，且不引入 mock 沙箱替代真实 Adapter。

## Phase 28：Digital Employee Capability Alignment（v0.4 ~ v1.0）

目标：把数字员工能力分析中尚未落入开发计划的任务补齐，并与 NeoTask 1.14.0 对齐。NeoTask 1.14.0 已交付 BlackboardStore 端口与 Memory/SQLite/Redis 三后端、`session_id`、Evals 写读、Checkpoint 历史与回退、验证/反思配方及本地只读 `neotask analytics`，但只存在于 1.x 稳定线；`neotask[flow]` 所在的 2.0.0rc1 core 仍为 1.13.1。**NeoTask 2.x 同步 1.14 core** 是 NF-272 / NF-273 / NF-274 / NF-277 的跨面前置。NeoFlow 不重复实现本地存储、本地 analytics 或评分语义。

任务：

- NF-269：`agent_version` Semver Constraint（v0.4）。workflow node 增加可选 `agent_version`（如 `^2.0`）；definition 校验接受新字段；`matchAdvertisement` 增加 semver 兼容谓词，不兼容实例不被调度，未声明时行为不变。
- NF-270：`on_failure` 传播契约与实现（v0.5）。node 定义增加 `on_failure`（`FAIL | FALLBACK:<node_id> | HUMAN`），DAG 校验 fallback 目标存在且不引入环；non-retryable 失败（NeoTask `retryable=false`）跳过 retry 直接进入 `on_failure`；与 ReplaySafety / 恢复对账兼容。
- NF-271：Run Context Contract & Persistence（v0.5）。新增 memory 域 schema（`memory-scope`、`memory-entry`）；NeoFlow 持久化 `run_context` 不透明 KV（key / value / revision，乐观并发），run 终态清理、按租户隔离，不做内容解释或向量检索。
- NF-272：Blackboard / Session Flow Bridge（v0.5，跨面）。NeoTask 2.x 同步 1.14 core 后，`neotask[flow]` 复用已交付 `BlackboardStore` 端口接 NeoFlow `run_context`（`scope="run:<run_id>"`），不在本地后端另存 run 级权威数据；默认将 `workflow_run_id` 映射为 `session_id` 以复用 1.14 成本/评估汇总与 `session:<id>` scope，多 run 共享会话时再为 `execution-context` 增加可选 `session_id`。
- NF-273：`evaluation-result` 契约与上报（v0.5 契约评审 / v1.0 实现）。字段对齐 NeoTask 1.14 `report_evaluation` 的 `score` / `labels` / `evaluator`（可选 `rubric_ref`、evaluator 的 `agent_id` / `agent_version`）；NeoTask 2.x flow 适配层在同步 1.14 后经契约 / outbound 显式上报 evaluation（不得依赖仅 EventBus 的 `task.evaluation_reported`）；NeoFlow 只记录与投影，不解释分数。
- NF-274：受控反思循环（v0.5 后 ~ v1.0）。质量不达标由 NeoFlow 依据 evaluation 结果决定重跑 / 降级，复用 `on_failure`；NeoTask 1.14 `rollback_checkpoint` / `@with_verifier` 配方经 2.x 同步后映射为 NeoFlow 可见的新 attempt 或 progress 子步骤，受 `max_attempts` / timeout / budget 与迭代次数上限约束，不允许控制面不可见的隐藏循环。
- NF-275：Evals 只读 Projection（v1.0）。NeoFlow 仅做跨 run / 跨节点 / 租户隔离的只读聚合，按 `task_type` / `session` / `group` 汇总评分、成功率、重试率、成本与 bad case，冷启动沿用 `min_samples=20` / `cold_start` 口径；单机 `neotask analytics` 留在 NeoTask，不重复实现；初期不参与调度。
- NF-276：Budget Contract & Cost Aggregation（v0.9）。`execution-context` 增加 `budget`（`max_cost` / `max_tokens` / `currency`，语义对齐 NeoTask 既有字段）；NeoFlow 聚合 `cost_tracking` 与运行时回传做 run / 租户预算终止或降级；任务级强制继续由 NeoTask budget guard 承担。
- NF-277：Digital Employee Cross-Plane E2E & Acceptance（v1.0）。真实 NeoFlow（PostgreSQL + Redis）+ NeoTask 2.x（已同步 1.14 core）联调：run_context 跨 worker 读写与 revision 冲突、`workflow_run_id` → `session_id` 聚合、evaluation 上报与 projection、checkpoint 回退映射为可见 attempt/progress、budget 超限终止；所有跨面消息通过 Shared Contracts Schema 校验，不以 mock 替代。
- NF-278：Control SIGNAL Routing（v0.5）。为 `control-request` 的 `SIGNAL` 补齐 NeoFlow 侧下发、ACK、result 路由与幂等/过期授权校验（复用 `assignment_id` + `fencing_token`），与 NeoTask flow inbound `SIGNAL`、`WAITING` 上报及 NF-249 Human Signal Bridge 同窗口联调；不新增独立审批状态机，沿用 `human-interaction` 与 `WAITING` 词表。

依赖：

- 契约评审先于实现：NF-269（`agent_version`）、NF-271（memory）、NF-270（`on_failure`）、NF-273（`evaluation-result`，v0.5 先评审）、NF-276（`budget`，v0.5 可选评审）；NF-278 复用已冻结的 `control-request` / `human-interaction` 契约，无需新增 schema。
- 跨面前置：NeoTask 2.0.0 GA 与 **NeoTask 2.x 同步 1.14 core**；NF-272 依赖 NF-271 与 2.x 同步；NF-273 / NF-274 依赖 NF-270 与 2.x 同步；NF-275 依赖 NF-273 与 Phase 20 的 NF-189 / Outbox；NF-276 依赖 Phase 22 / 23 的配额与身份；NF-277 依赖上述任务与 NF-250 真实跨面基座；NF-278 依赖 NF-245、NF-249 与 NeoTask flow inbound `SIGNAL` 联调窗口。
- NF-269 ~ NF-271 / NF-276 可在 NeoFlow 侧先于 NeoTask 2.x 同步启动；NF-272 ~ NF-275 / NF-277 不得在 2.x 同步前宣称支持 1.14 能力。

验收：

- 节点 `agent_version` 不兼容实例不被调度；`on_failure` 三类策略单测与跨面 E2E 通过。
- run_context 并发写冲突按 revision 拒绝，跨 worker 同一 run 读写一致；run 级数据只有 NeoFlow `run_context` 一个权威，NeoTask 本地后端不另存。
- evaluation 经契约 / outbound 到达 NeoFlow，projection 与 NeoTask 本地 `neotask analytics` 口径一致且不重复；评分只读、不参与调度。
- 反思重跑对控制面可见并受上限约束；隐藏内部循环被测试判定为违规。
- 真实跨面 E2E 通过：run_context、session 聚合、evaluation、checkpoint 回退与 budget 终止均完成契约校验。
- `SIGNAL` 下发/ACK/result 路由在旧授权与过期代际下拒绝，人工提交后 WAITING 任务按 `human-interaction-submission` 唤醒并经 `runtime.report` 回到 DAG。

---

# 17. MVP 实施范围

不建议第一阶段实现所有功能。

先完成最小可用控制面。

## 17.1 MVP 功能

### 基础设施

- Go 服务启动。
- 配置管理。
- PostgreSQL。
- Migration。
- HTTP API。
- 日志。
- Health。

### Workflow

- Workflow Create。
- Workflow Query。
- Workflow Start。
- Workflow Status。

### DAG

- DAG Validation。
- Dependency Resolver。
- Node Readiness。
- Sequential Execution。
- Parallel Execution。

### NeoTask

- Service Registration。
- Heartbeat。
- Health Monitoring。
- Resource Report。

### Scheduler

- READY Node Queue。
- Priority。
- Capability Matching。
- Capacity Matching。
- Instance Selection。

### Assignment

- Assignment Creation。
- Assignment Dispatch。
- Assignment ACK。
- Assignment Retry。
- Duplicate Protection。

### Execution

- Execution Status。
- Execution Progress。
- Execution Result。
- Execution Failure。

### Transport

- Redis Streams 投递与消费组。
- Outbox 投递、Inbox 去重。
- 基础缓存：实例心跳与能力快照。

### Contract

- Shared Contracts 0.3.0。
- Schema Validation。
- Contract Fixtures。

## 17.2 MVP 暂不要求

- 多 NeoFlow 实例高可用。
- 完整跨实例 Recovery。
- 复杂 DAG 条件分支。
- 复杂租户公平调度。
- 多种消息中间件。
- 完整人工介入流程。
- 复杂资源优化算法。
- 完整审计平台。
- Kubernetes Operator。

但是，MVP 必须从架构上为这些功能预留合理扩展边界，不能通过后期推倒重来才能实现。

## 17.3 MVP 验收闭环

```mermaid
sequenceDiagram
    participant BP as Business Platform Mock
    participant NF as NeoFlow
    participant DB as PostgreSQL
    participant NT as NeoTask Mock
    participant AG as Test Agent

    BP->>NF: Create Workflow
    NF->>DB: Persist Workflow
    BP->>NF: Start Workflow

    NF->>DB: Create Workflow Execution
    NF->>NF: Evaluate DAG
    NF->>NF: Schedule Node
    NF->>DB: Persist Assignment

    NF->>NT: TaskAssignment
    NT-->>NF: AssignmentAck

    NT->>AG: Execute
    AG-->>NT: Progress
    NT-->>NF: ExecutionProgress

    AG-->>NT: Result
    NT-->>NF: Execution Result

    NF->>DB: Persist Result
    NF->>NF: Advance DAG
    NF-->>BP: Workflow Completed
```

---

# 18. 任务管理清单

| Task ID | 任务 | 阶段 |
|---|---|---|
| NF-000 ~ NF-010 | 项目初始化与契约接入 | Phase 0 |
| NF-011 ~ NF-023 | 领域模型与持久化 | Phase 1 |
| NF-024 ~ NF-033 | Workflow Manager | Phase 2 |
| NF-034 ~ NF-043 | DAG Engine | Phase 3 |
| NF-044 ~ NF-051 | NeoTask Registry | Phase 4 |
| NF-052 ~ NF-061 | Scheduler | Phase 5 |
| NF-062 ~ NF-071 | Assignment Manager | Phase 6 |
| NF-072 ~ NF-081 | Lease & FencingToken | Phase 7 |
| NF-082 ~ NF-090 | Execution Manager | Phase 8 |
| NF-091 ~ NF-103 | Recovery Manager | Phase 9 |
| NF-104 ~ NF-109 | Checkpoint Manager | Phase 10 |
| NF-110 ~ NF-117 | Human Interaction | Phase 11 |
| NF-118 ~ NF-122 | Artifact Manager | Phase 12 |
| NF-123 ~ NF-132 | Transport & Messaging | Phase 13 |
| NF-133 ~ NF-141 | Reconciliation | Phase 14 |
| NF-142 ~ NF-149 | High Availability | Phase 15 |
| NF-150 ~ NF-158 | Observability & Security | Phase 16 |
| NF-159 ~ NF-165 | Deployment & Operations | Phase 17 |
| NF-166 ~ NF-177 | Integration & Fault Testing | Phase 18 |
| NF-178 ~ NF-184 | Sandbox Admission & Attestation | Phase 19（跨 Phase 5/6，v0.3） |
| NF-185 ~ NF-196 | Execution Semantics & Run History | Phase 20（v0.4） |
| NF-197 ~ NF-208 | Triggers, Human & Compensation | Phase 21（v0.5） |
| NF-209 ~ NF-218 | Scheduling Fairness & Resource Model | Phase 22（v0.9） |
| NF-219 ~ NF-230 | Identity, Policy & Observability | Phase 23（v0.9） |
| NF-231 ~ NF-240 | Verification, Governance & Lifecycle | Phase 24（v1.0 / v1.x） |
| NF-241 ~ NF-252 | NeoTask Execution Bridge & Cross-Plane Closure | Phase 25（v0.3 ~ v1.0） |
| NF-253 ~ NF-262 | Embedded Web UI (React) & Read Model | Phase 26（v2.0；M1 ~ M4 里程碑） |
| NF-263 ~ NF-268 | Sandbox Execution Plane Closure | Phase 27（v0.4） |
| NF-269 ~ NF-278 | Digital Employee Capability Alignment | Phase 28（v0.4 ~ v1.0；前置 NeoTask 2.x 同步 1.14） |

任务可以并行，但必须遵守依赖关系及数据库、领域模型的变更约束。

---

# 19. 开发完成标准

NeoFlow 的完成标准不是能够将任务发送给 NeoTask。

最终必须能够：

1. 创建并管理 Workflow。
2. 校验 Workflow Definition。
3. 正确推进 DAG。
4. 管理 Workflow Execution。
5. 管理 Node Execution。
6. 发现 NeoTask 实例。
7. 监控实例心跳和健康状态。
8. 根据能力和资源调度任务。
9. 管理优先级。
10. 创建 Assignment。
11. 处理 ACK。
12. 管理 Lease。
13. 生成 FencingToken。
14. 管理 Execution 状态。
15. 验证执行结果。
16. 检测实例故障。
17. 进行状态对账。
18. 判断是否能够安全恢复。
19. 创建新的 Recovery Assignment。
20. 防止旧实例继续提交有效结果。
21. 协调人工介入。
22. 管理 Checkpoint 引用。
23. 管理 Artifact 引用。
24. 支持多实例运行。
25. 支持故障恢复。
26. 支持并发控制。
27. 支持完整审计与可观测性。
28. 通过跨语言契约测试。
29. 支持 Cron/事件触发、回填与 SLA 告警。
30. 支持多租户、配额与 Worker/能力池。
31. 支持 Redis Streams 传输与缓存，且缓存失效不影响正确性。
32. 支持运行输入、节点输入/输出、结果持久化与大产物引用。
33. 支持 append-only 运行事件史、时间线与状态重建。
34. 支持持久化定时器、Incident 与死信重放。
35. 支持 Worker/任务类型版本兼容与滚动升级。
36. 支持公平调度、资源模型、准入与背压。
37. 支持零信任身份、策略即代码与不可篡改审计。
38. 支持 OpenTelemetry Trace/Metrics/SLO 与多语言 SDK。
39. 支持数据保留、归档、PITR 与租户级删除。
40. 支持故障矩阵、属性测试与关键不变量形式化验证。
41. 支持真实 NeoTask 执行面接入与两个 NeoTask 进程闭环。
42. 支持 Shared Contracts 0.3+ 跨面协议、契约 Fixture 与版本兼容矩阵。
43. 支持取消/暂停/恢复的控制通道与 FencingToken 校验。
44. 支持固定 NeoFlow/NeoTask/Contracts 版本的跨仓集成 CI。
45. 支持跨面故障矩阵：重复、丢失、重启、旧实例复活与版本不匹配。

---

# 20. 实施建议

NeoFlow 从零开始，应严格按照以下顺序推进：

第一批：基础设施、领域模型、数据库、Shared Contracts。

第二批：Workflow Manager、DAG Engine。

第三批：NeoTask Registry、Heartbeat、Health Monitoring。

第四批：Scheduler、Priority、Assignment。

第五批：Execution、Lease、FencingToken。

第六批：Recovery、Reconciliation、Checkpoint。

第七批：Human Interaction、Artifact。

第八批：多实例高可用、Security、Observability。

第九批：跨服务集成与故障测试。

第十批：执行语义与运行历史（Phase 20），先于复杂 DAG。

第十一批：触发/人工/补偿（Phase 21）与公平调度/资源模型（Phase 22）。

第十二批：身份/策略/可观测（Phase 23）与验证/治理/生命周期（Phase 24）。

跨面批次：Phase 25 最小跨面闭环（原 v0.2.1 范围）并入 v0.3 并作为其发布门槛；其余跨面任务按 v0.4/v0.5/v1.0 增量交付。

其中，建议在第三批完成后就与 NeoTask 建立早期联调，不必等到所有模块开发完成。

**NeoFlow 的核心不是调度算法，而是可持久化、可恢复、可审计的执行控制权。**

这应当成为整个项目的设计主线。

---

**文档结束**