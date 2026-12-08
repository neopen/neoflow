---
sidebar_label: 路线图
description: NeoFlow 版本演进、已交付能力、退出条件与 v0.2.1 至 v2.0 规划。
---

# NeoFlow 版本演进路线图

**状态**：规划稿，待确认  
**文档版本**：1.2（2026-12-05 增补 v0.2.1 跨面闭环与契约门禁）
**契约基线**：HelpenX Shared Contracts 0.3.0  
**执行接口**：HEPX-SC-INT-002  
**关联文档**：`internal/development-plan.md`（内部）、[architecture.md](architecture.md)、[database.md](database.md)、[deployment.md](deployment.md)

## 0. 结论摘要

- 版本主线：`0.1 工程底座 + 基础 DAG → 0.2 控制面 MVP → 0.2.1 NeoTask 执行面接入 → 0.3 可靠执行 → 0.4 执行语义与运行历史 → 0.5 Alpha → 0.9 Beta → 1.0 GA → 1.x 规模化 → 2.0 可视化`。
- 当前实现状态：v0.1 已交付；v0.2 控制面功能完成，但 **NeoTask 1.x 尚无 assignment/lease 适配器，真实执行面闭环未完成**；当前双实例闭环只能由契约兼容 Worker 替身验证。v0.3 的沙箱准入、执行证明、Outbox 重试/死信与投递指标、活动 Lease 过期回收与续租、执行超时最终化、控制失败收口、Checkpoint 上报/确认、Recovery 记录/ReplaySafety 自动重排、心跳超时对账、执行状态清单对账与实例心跳过期标记已提前交付；真实 NeoTask 清单上报仍待联调。
- **跨面闭环是当前最大风险**：NeoTask 2.0「NeoFlow 执行面接入」仍处于后移状态；NeoFlow 的 v0.2 不能称为端到端完成。必须新增 v0.2.1 执行面接入，并把契约增量与跨仓集成测试作为版本退出条件。
- **v0.4 是本次增补的关键版本**：补齐输入/输出、结果持久化、运行事件史、持久化定时器、Incident 与 Worker/任务版本兼容。没有这层，复杂 DAG、重放与生产诊断都缺乏数据基础。
- 1.0 前必须通过四条硬门槛：崩溃一致性、执行语义完整性、运行可诊断性与跨面一致性（见第 10.1 节）。
- **Redis 同时承担任务/事件传输与缓存**；首个且默认传输采用 Redis Streams，不使用 Pub/Sub 承担任务通道，也不把 MQ 作为并行主线。
- **PostgreSQL 始终是控制面权威状态**；Redis 只承担传输、缓存、限流与可重建索引，不承担执行授权；MQ/RPC 仅保留 Transport 端口，是否实现由后续需求触发。
- 1.x 唯一编排入口是 YAML；2.0 可视化编辑器复用同一套定义模型，不引入第二套执行语义。
- **Agent 只做恢复顾问，不持有执行授权**；自动恢复由 Recovery Manager 在规则、Lease、FencingToken 与对账约束下执行。
- 1.0 前不承诺 Exactly-once；统一按 At-least-once + 幂等键 + 状态机 + 对账设计。

```mermaid
flowchart LR
    V01["v0.1 工程底座 + 基础 DAG<br/>已交付"] --> V02["v0.2 控制面 MVP<br/>功能完成"]
    V02 --> V021["v0.2.1 NeoTask 执行面接入<br/>真实跨面闭环"]
    V021 --> V03["v0.3 可靠执行<br/>进行中：沙箱已交付"]
    V03 --> V04["v0.4 执行语义与运行历史"]
    V04 --> V05["v0.5 Alpha"]
    V05 --> V09["v0.9 Beta"]
    V09 --> V10["v1.0 GA"]
    V10 --> V1X["v1.x 规模化"]
    V10 --> V20["v2.0 可视化编排"]
```

## 1. 目标、边界与原则

### 1.1 版本目标

| 阶段 | 目标 | 状态 |
|---|---|---|
| v0.1 | 可运行、可迁移、可校验的工程底座；基础 DAG 推进可用（测试执行器） | 已交付 |
| v0.2 | 单控制面、DAG 对接执行面、Redis 传输/缓存的控制面 MVP | 控制面完成；真实 NeoTask 接入未完成 |
| v0.2.1 | NeoTask 执行面接入：真实 consumer/reporter、两实例闭环、跨仓集成测试 | 规划中（阻塞 v0.3） |
| v0.3 | 具备 Lease/Fencing、重启恢复、安全重分配与不可信执行准入能力 | 进行中（沙箱已交付；契约 0.3.0 已发布；依赖 v0.2.1） |
| v0.4 | 执行语义与运行历史：输入/输出、结果持久化、事件史、定时器、Incident、Worker 版本 | 规划中 |
| v0.5 | 复杂 DAG、触发器、人工介入、Artifact 引用、Agent 影子模式 | 规划中 |
| v0.9 | 多实例 HA、节点健康监控、公平调度、身份与策略、OpenTelemetry、Agent 辅助恢复 | 规划中 |
| v1.0 | 可上线生产的调度控制面：回填、SLA、多租户、Redis Streams GA | 规划中 |
| v1.x | 规模化调度、按需扩展适配器、受限自治恢复 | 规划中 |
| v2.0 | 可视化拖拽编排与运行视图 | 规划中 |

### 1.2 不变约束

1. Workflow、Execution、Node Execution、Assignment、Lease、FencingToken、Recovery、Human Interaction 以 PostgreSQL 为权威来源。
2. Redis 不可作为唯一执行授权依据；Redis 丢失后必须能从 PostgreSQL 重建必要状态或阻断调度。
3. 跨服务消息必须来自 Shared Contracts，不自行扩展字段、状态或事件名。
4. 领域层不依赖 Redis、MQ、HTTP、gRPC 等具体 SDK。
5. 心跳超时不等于任务失败；故障检测、对账、恢复决策必须分离。
6. 恢复必须使用新 Assignment、新 Lease、新 FencingToken；旧授权结果不得覆盖新状态。
7. 不承诺 Exactly-once；必须说明 At-least-once 边界与幂等要求。
8. 2.0 之前不提供可视化编排；YAML 是唯一编排入口。
9. Agent 不得绕过 Recovery Manager、状态机、事务和审计直接修改执行状态。
10. NeoFlow 不执行模型生成的代码或命令，也不提供沙箱运行时；控制面只负责信任级别与沙箱策略的透传、调度准入、拒绝降级与执行证明审计。
11. 节点间数据必须通过显式输入/输出、参数映射与 Artifact 引用传递，不依赖进程内共享内存或隐式全局状态。
12. 每次运行必须保留可审计的事件时间线；状态应能由快照与事件重建，不能只保留最终状态。
13. 身份、租户、策略与配额必须在服务端强制执行；不得信任客户端自报的租户头或执行结果。
14. NeoTask 只能通过 Shared Contracts 的 HEPX-SC-INT-002 与控制面交互；NeoTask 1.x 的本地线协议不得直接成为控制面协议。
15. 任一版本闭环必须在真实 NeoTask + PostgreSQL + Redis 上通过；没有真实执行面的版本只能称控制面里程碑，不能称端到端完成。
16. 契约先行：先发布 Shared Contracts 增量与 NeoTask profile，再实现两侧；跨仓版本升级必须有兼容矩阵与回滚路径。

### 1.3 版本与发布原则

- 版本按**退出条件**推进，不绑定固定日历日期。
- 每个版本必须可独立构建、部署、回滚，并有可复现验收用例。
- 0.x 允许破坏性变更，但必须在 CHANGELOG 中说明迁移方式。
- 1.0 起对外 API、Workflow Definition 版本与消息契约提供兼容性保证。
- 同一 NF 任务可跨版本增量交付；版本是交付批次，不重新编号 NF 任务。

## 2. 当前基线

### 2.1 版本状态矩阵

| 能力 | 版本 | 状态 | 说明 |
|---|---|---|---|
| 工程骨架、配置、日志、探针、契约加载 | v0.1 | 已交付 | — |
| YAML Definition、DAG 校验与基础推进 | v0.1 | 已交付 | 测试执行器验证 |
| PostgreSQL 迁移与生产 Repository | v0.2 | 已交付 | 含工作流、定义、节点、授权、Worker、Outbox/Inbox |
| NeoFlow 侧注册、心跳与 Inbox 去重 | v0.2 | 已交付 | Schema 校验与幂等；NeoTask 侧适配未实现 |
| NeoTask 执行面接入 | v0.2.1 | 未开始 | NeoTask 1.x 无 consumer/reporter；2.0 仍后移 |
| Redis Streams Transport、Outbox 投递 | v0.2 | 已交付 | 含消费组、ACK、Pending 回收与死信 |
| Scheduler、Assignment、Lease/Fencing 基础闭环 | v0.2 | 已交付 | 单控制面、单 Worker 并发上限 |
| Workflow 启动、查询、取消与运行视图 | v0.2 | 已交付 | 取消仅落库，尚未下发执行面 |
| 节点优先级、超时与基础重试 | v0.2 | 已交付 | 定义声明、调度排序、失败重排与退避 |
| 容量匹配 | v0.2 | 已交付 | 取数据库活跃授权与心跳上报负载的较大值 |
| Assignment 接受超时与重新匹配 | v0.2 | 已交付 | 超过截止未确认则撤销并退回 READY |
| 执行进度回传 | v0.2 | 已交付 | 运行视图展示进度、阶段与消息 |
| 真实两实例闭环与 PG/Redis 故障验证 | v0.2.1 | 阻塞 | 需真实 NeoTask 适配，当前仅契约兼容 Worker 替身 |
| 节点输入/输出与结果持久化 | v0.4 | 未开始 | 当前定义无 I/O 字段，派发任务输入为空，结果只回写状态 |
| 运行事件史与重放基础 | v0.4 | 未开始 | 无 append-only 运行时间线，无法做重放与单步诊断 |
| 持久化定时器、Incident 与 DLQ 重放 | v0.4 | 未开始 | 长等待、毒消息与人工接管缺少持久模型 |
| Worker/任务类型版本兼容 | v0.4 | 未开始 | 无 worker_version/task_type_version 兼容矩阵 |
| 契约 0.3.0 发布（checkpoint/recovery/control fencing） | v0.3 | 已发布 | 2026-12-06；NeoFlow 接入进行中 |
| 沙箱准入、执行证明与审计 | v0.3 | 已提前交付 | 无匹配实例时不降级派发；NeoTask 侧证明仍缺 |
| 活动 Lease 过期回收 | v0.3 | 已交付 | 有重试额度退回 READY，额度耗尽终止运行；旧结果被拒绝 |
| 执行超时最终化 | v0.3 | 已交付 | 迁移 0012 记录 started_at；RUNNING 运行按节点超时或默认超时置为 TIMED_OUT 并终止运行 |
| 取消/暂停/恢复控制闭环 | v0.3 | 已交付 | CANCEL/PAUSE/RESUME 下发、ACK/result 跟踪；PAUSE 完成确认后进入 PAUSED；拒绝/失败/超时按 fail-closed 终止运行 |
| Checkpoint 上报/确认 | v0.3 | 已交付 | 校验代际、租约、运行代际与单调序号；ACK 经 Outbox 定向回执；重排派发携带检查点恢复上下文 |
| Recovery 请求/记录/安全决策 | v0.3 | 已交付 | 终态执行自动 ABORT；ReplaySafety=SAFE、次数未耗尽且有可用 Worker 时自动重排并返回新代际，其余转 MANUAL |
| 实例心跳过期标记 | v0.3 | 已交付 | 过期实例标记 UNAVAILABLE 并停止新派发；已接受授权进入恢复对账；执行状态清单对账已接入控制面；重新注册后可恢复 |
| Lease 续租 | v0.3 | 已交付 | 契约请求类型为 `execution.lease.renewal`（Unreleased）；按 renewal_id 幂等续期并返回 `execution.lease.renew` |
| Outbox 重试、退避与死信 | v0.3 | 已交付 | 迁移 0008；单条失败不阻断同批；死信查询/重放 CLI 与投递指标已交付 |
| 公平调度、资源模型、配额与背压 | v0.9 | 未完成 | 当前仅静态优先级与活跃授权计数 |
| 身份、策略、OpenTelemetry 与 OpenAPI/SDK | v0.9 | 未完成 | 目前只信任网关注入的租户头 |
| 对账与 HA 收口、Redis 缓存层 | v0.5 ~ v0.9 | 未完成 | 按路线图推进 |

### 2.2 结论

- 不能再把“PostgreSQL 迁移、YAML/DAG、注册、调度、Assignment、Redis Transport”列为未完成。
- v0.2 控制面功能已落地：优先级/容量匹配、Assignment 接受超时、节点超时/基础重试与进度回传。
- **v0.2 不能称为端到端闭环**：NeoTask 1.x 没有 NeoFlow consumer/reporter，真实执行面接入与两实例验证移至 v0.2.1；当前只能用契约兼容 Worker 替身验证。
- v0.3 已提前交付沙箱、Outbox 重试、控制通道、活动租约回收、执行超时最终化、Checkpoint 上报/确认与恢复上下文、Recovery 记录/安全决策，但可靠执行主体仍未完成，且依赖 v0.2.1 与契约 0.3.0。
- 当前定义没有节点输入/输出，派发 `task_input` 为空，结果只回写状态；在 v0.4 补齐前，复杂 DAG、运行重放与生产诊断都不具备数据基础。
- 契约 0.3.0 已覆盖 control fencing、checkpoint/recovery、artifact 引用与 worker/task 版本；运行输入/输出、Incident 与统一错误码仍留待后续版本，不得私扩通道。

## 3. 版本范围与退出条件

### 3.1 v0.1 工程底座与基础 DAG

**状态**：已交付。

**定位**：把“能创建、能校验、能持久化”的定义管理闭环做扎实，并实现基础 DAG 推进功能。

交付：

- PostgreSQL 迁移：`workflows`、`workflow_versions`、`workflow_nodes`、`node_dependencies`、`outbox_messages`、`inbox_messages`。
- 生产 Repository：Workflow 聚合读写、乐观锁 `revision`、事务性 Outbox。
- YAML Definition `neoflow.io/v1alpha1`：加载、严格校验、规范化存储。
- DAG 基础校验：节点唯一、边合法、无环、START/END、可达性、资源上限。
- 基础 DAG 引擎：依赖解析、节点就绪判定、节点状态迁移、并行推进、完成传播、工作流完成判定（`ALL_SUCCESS`）。
- DAG 引擎经测试执行器驱动，验证推进语义；执行器是端口替身，不接 NeoTask、不经 Redis。
- Definition API：创建、查询、校验、发布版本。
- CLI 或 API 校验入口，便于 CI 与本地使用。

退出条件：

- YAML 定义可创建、校验、发布、查询，重启后从 PostgreSQL 恢复。
- 非法 DAG 被拒绝并返回结构化错误。
- 含扇出/扇入的多节点 DAG 在测试执行器下从 START 推进到 END，并行与汇聚行为确定。
- Outbox 与业务状态同事务写入。
- 单元测试、Repository 测试、迁移测试、契约校验测试、DAG 推进测试通过。

不做：实例调度与真实执行面派发、Redis 通信、NeoTask 联调、HA、可视化。

### 3.2 v0.2 控制面 MVP

**状态**：控制面功能完成；真实 NeoTask 执行面接入未完成，端到端闭环移至 v0.2.1。

**定位**：单控制面、多节点 DAG、Redis 传输/缓存的控制面 MVP，不是端到端交付版本。

交付：

- DAG Engine 对接执行面：复用 v0.1 推进核心，补充基础重试与超时，经 Scheduler/Assignment 驱动执行。
- NeoTask Registry：实例注册、能力声明、容量上报、心跳接收（NeoFlow 侧）。
- Scheduler：READY 节点队列、优先级、能力匹配、容量匹配、实例选择。
- Assignment：创建、持久化、投递、ACK、拒绝、超时、重复消息处理。
- 最小 Lease/Fencing：每个 Assignment 绑定 Lease 与单调递增 FencingToken。
- Execution Manager：进度、结果、失败、取消、重复结果拒绝。
- Redis Streams Transport：Outbox 投递、消费组、ACK、Pending 回收、死信流。
- 基础缓存：实例心跳/能力快照，TTL 失效回源 PostgreSQL，仅用于加速。
- Inbox 去重：按契约消息 ID 幂等。
- Workflow API：启动、查询、取消、状态。

退出条件：

- 至少 5 节点、包含扇出/扇入的 YAML 工作流，在**契约兼容 Worker 替身**上完成控制面闭环。
- 重复投递、重复 ACK、重复结果不产生重复有效执行。
- Redis 重启后 PostgreSQL 状态不丢失，Outbox 可重放；缓存失效可回源，不影响调度正确性。
- NeoFlow 重启后可从 PostgreSQL 继续推进。
- 旧 FencingToken 的结果被拒绝。
- 控制面集成测试覆盖完整闭环；真实 NeoTask 联调不在本版本。

不做：真实 NeoTask 适配、多 NeoFlow 实例、跨实例自动恢复、复杂条件 DAG、Agent 顾问、MQ/RPC 适配器（仅保留端口）、可视化。

### 3.2.1 v0.2.1 NeoTask 执行面接入

**状态**：规划中；阻塞 v0.3。

**定位**：把 NeoFlow 从“控制面可运行”推进到“真实 NeoTask 跨面闭环”，不再依赖契约兼容 Worker 替身。

交付：

- NeoTask 可选适配层（`neotask[neoflow]` 或独立 bridge）：新增 TaskConsumer 与 EventReporter，不改变 NeoTask 1.x 公开 API。
- 协议映射：Shared Contracts `assignment/task` → NeoTask 本地 Task；`task.progress/completed/failed` → Shared Contracts `execution.progress/result`。
- 身份与幂等：`registration_id`、`worker_instance_id`、`task_id`、`attempt` 与 `idempotency_key` 的映射规则；重复 assignment 不产生重复执行。
- 控制通道：取消/暂停/恢复的目标必须携带 `assignment_id` 与 `fencing_token`，旧授权指令不得生效。
- 沙箱能力：NeoTask 注册时上报真实 `sandbox_support`；结果携带 `sandbox_attestation` 或明确不支持。
- 跨仓集成：两个真实 NeoTask 进程 + PostgreSQL + Redis 的启动、停止、消息重复/丢失/乱序、Redis 重启测试。
- 集成 CI：固定 NeoFlow、NeoTask、Shared Contracts 版本与 Fixture，真实跨仓运行。

依赖与契约：

- 需要 Shared Contracts 0.3.0 的最小控制字段（`assignment_id`、`fencing_token`、`apply_deadline`）与错误码；复用 0.3.0 的 assignment/task/result 主体。
- NeoTask 2.0 当前后移；若不启动 NeoTask 2.0，则必须实现独立 bridge，不得把 NeoTask 1.x 本地线协议直接暴露给 NeoFlow。

退出条件：

- 5+ 节点 DAG 在两个真实 NeoTask 进程上完成，结果与输入/输出摘要可追踪。
- 重复投递、重复 ACK、重复结果不产生重复有效执行；旧 FencingToken 结果被拒绝。
- 杀死任一 NeoTask 进程，未完成节点回到可重新匹配状态；旧结果不得覆盖新授权。
- 取消/暂停指令能到达执行面；Redis 重启后 Outbox 可重放，Inbox 去重有效。
- 跨仓 CI 使用真实 NeoTask 版本通过，Contract Fixture 全部通过。
- 不得以 mock、空实现或契约兼容 Worker 替代真实 NeoTask 验收。

不做：Lease 续租、运行中失联恢复、Checkpoint、Incident、运行输入/输出完整模型（v0.3/v0.4）。

### 3.3 v0.3 可靠执行

**状态**：进行中。沙箱准入、执行证明、Outbox 重试/死信、活动 Lease 过期回收与续租、执行超时最终化、控制失败收口、控制通道、Checkpoint 上报/确认与恢复上下文、Recovery 记录/ReplaySafety 自动重排、心跳超时对账、执行状态清单对账与实例心跳过期标记已提前交付；真实 NeoTask 清单上报仍待联调。契约 0.3.0 已发布，剩余依赖 v0.2.1 的真实 NeoTask 接入。

**定位**：从“能跑通”进入“故障后可安全收敛”，并完成执行面控制通道。

交付：

- Lease 续租、过期、撤销、并发保护：续期与过期扫描已交付；过期后结果不得再被接受。
- FencingToken 数据库原子自增与并发代际校验。
- Execution 完整状态机、取消、超时、最终化、结果校验：控制面执行超时扫描已交付，超时节点进入 `TIMED_OUT` 并终止运行；暂停期间不计时，恢复后重新开始计时。
- 取消/暂停/恢复控制通道：CANCEL/PAUSE/RESUME 下发与 ACK/结果跟踪已交付；暂停需执行面结果完成后进入 PAUSED；PAUSE/RESUME 拒绝、失败或超过生效截止时 fail-closed 终止运行。
- 恢复 V1：心跳超时 → 对账 → 判断 ReplaySafety → 安全场景重新分配（心跳超时对账、执行状态清单对账与 SAFE 自动重排已交付控制面）。
- Recovery Record：原/新 Assignment、Lease、FencingToken、原因、结果（已交付记录、ReplaySafety 与 MANUAL/ABORT/REQUEUE 决策；自动 RETRY 待补）。
- Checkpoint 引用注册与校验：校验授权代际、租约、运行代际与单调序号，确认经 Outbox 定向回执；与 NeoTask 本地 checkpoint 通过 bridge 映射，不复制两套状态（引用上报/确认与重排恢复上下文已交付）。
- Outbox 重试、退避、死信（已交付；死信查询/重放 CLI 与投递指标已交付）。
- 实例健康状态与滞回；不健康实例停止接单；恢复通信后对账（心跳过期标记、停止派发、已接受授权对账与执行状态清单对账已交付控制面）。
- 执行面安全基线：信任级别与沙箱策略透传、沙箱能力准入、无可用沙箱实例时 fail-closed、执行证明校验与审计。
- 契约 0.3.0：checkpoint 上报/确认、recovery 决策/中止、control fencing、artifact 公告与统一错误码。

退出条件：

- 执行中杀死 NeoTask，控制面完成对账后创建新 Assignment/Lease/FencingToken。
- 旧实例恢复通信后不能提交有效结果；活动 Lease 过期后的结果同样被拒绝。
- 取消/暂停指令到达执行面并携带正确 fencing；旧指令被拒绝。
- 带沙箱策略的任务只会落到具备对应沙箱能力的实例；无可用实例时拒绝调度而非降级。
- 心跳超时不会直接标记任务失败。
- 不安全任务进入等待人工或失败，不盲目重放。
- 契约 0.3.0 与 NeoTask profile 通过跨语言 Fixture。
- 故障注入测试通过。

### 3.4 v0.4 执行语义与运行历史

**状态**：规划中。

**定位**：让 DAG 从“能推进”升级为“能传数据、能诊断、能重放”，是 v0.5 复杂 DAG 与 v1.0 运行重放的前置版本。

交付：

- **运行输入**：Workflow 输入参数 Schema；启动运行时冻结输入快照；支持参数化运行与输入校验。
- **节点输入/输出**：节点声明 `inputs`、`outputs`、`params`；支持受限 CEL 参数映射与输出选择；禁止任意脚本、网络访问与副作用。
- **结果持久化**：小结果以 JSON 存 `node_results`，大结果只存 Artifact 引用；结果必须按 Schema 校验并限制大小。
- **运行事件史**：新增 append-only `run_events`，记录运行/节点状态迁移、Assignment、Lease、重试、结果、人工操作与策略决策；提供运行时间线查询。
- **重放基础**：基于事件史与定义快照重建运行状态；先提供诊断与单步查看，不在本版本承诺完整时间旅行调试。
- **持久化定时器**：新增 `workflow_timers`，支撑超时、SLA、延迟重试、人工等待与后续 Cron；重启后定时器不丢失。
- **Incident 与毒消息隔离**：失败达到阈值或不可重放时进入 Incident，支持重试、跳过、终止、转人工；DLQ 支持受控重放。
- **Worker/任务版本兼容**：引入 `worker_version` 与 `task_type_version`，在途运行固定实现版本；支持 drain、固定与灰度升级。
- **节点结果缓存（可选）**：仅对显式声明可缓存的节点启用，键包含定义版本、任务版本与输入摘要。

依赖与契约：

- 先完成 v0.3 的 Checkpoint 恢复上下文与完整对账，否则事件史与定时器无法保证一致性。
- 运行输入、结果、事件、Incident 与 Worker 版本字段必须先扩 Shared Contracts，再实现端点与表结构；不得在 NeoFlow 私扩跨服务字段。
- 真实输入/输出与结果回传依赖 v0.2.1/v0.3 的 NeoTask bridge（Phase 25 NF-243/246/248）；控制面不能凭空生成执行结果。

退出条件：

- 20+ 节点、含扇出/扇入与参数映射的 DAG 能正确传参、完成，并可在运行视图中查看每个节点的输入/输出摘要。
- 大结果不进入主表或消息体，Artifact 引用可校验、可过期、不可越权读取。
- 杀死 NeoFlow 或 NeoTask 后，事件时间线完整；用快照与事件可重建运行状态。
- 持久化定时器在预期窗口触发，进程重启与主备切换后不丢失。
- 重复结果、迟到结果、旧 FencingToken 结果被拒绝；Worker 滚动升级期间在途运行不因版本变化失败。
- Incident 可查询、可处理，处理动作有审计记录；DLQ 重放具备幂等保护。

不做：条件边、`ANY_SUCCESS`/`N_OF_M`、动态扇出、人工表单与可视化（v0.5/v2.0）。

### 3.5 v0.5 Alpha

**定位**：复杂 DAG 与恢复体系成形，Agent 进入只读影子模式。

交付：

- 复杂 DAG：条件边、`ANY_SUCCESS`、`N_OF_M`、跳过传播、失败策略、子工作流、并发上限。
- 高级 DAG 语义：动态扇出/Map、`finally`/Exit Handler 清理钩子、跨运行 Mutex/Semaphore 同步原语。
- 人工介入节点：暂停、等待、提交、恢复调度，等待期间不占 Worker；支持表单 Schema、候选组、升级与 SLA。
- 外部信号与消息关联：按业务键唤醒等待中的运行，参考 Camunda Message Correlation；不得绕过状态机。
- Reconciliation Engine：实例、Assignment、Execution、Lease、Checkpoint、Human Interaction 收口。
- Artifact 引用管理，大结果不进入消息与 DAG 状态；建立基础 Artifact 血缘。
- Recovery Advisor 影子模式：只输出根因假设与建议，不执行动作。
- 调度触发：手动、Cron（含时区/DST）、事件/资产触发、Webhook；参数化运行、计划暂停、backfill/catch-up 与并发策略。
- 运行历史增强与任务日志：节点输入/输出摘要、重试记录、失败原因、运行时间线。
- 开发者接入：OpenAPI 3.1 定义与最小 CLI（validate/start/status/backfill）。
- 观测基线：调度、恢复、Outbox、消费组积压、定时器、Incident 指标；接入 OpenTelemetry Trace 上下文。

退出条件：

- 100+ 节点 DAG 可校验、启动、推进。
- 条件分支、汇聚、跳过、失败策略、动态扇出、同步原语与 Exit Handler 行为确定。
- Cron/事件/资产触发、参数化运行、计划暂停、backfill 与并发策略行为确定。
- 72 小时稳定性测试通过。
- 故障注入覆盖心跳丢失、ACK 丢失、Redis 重启、结果重复、定时器丢失。
- Agent 建议有准确率与误报率报告，但无自动动作。

### 3.6 v0.9 Beta

**定位**：多实例分布式部署与生产前最后验证。

交付：

- 无状态 API 多副本；调度、Outbox、对账采用数据库抢占或所有权租约。
- 后台任务所有权、Leader 失效、启动恢复、滚动升级。
- Outbox 多实例安全；`FOR UPDATE SKIP LOCKED` 批量抢占与分区扩展。
- Redis Sentinel/Cluster、TLS、ACL、独立前缀、Streams 不驱逐策略。
- **公平调度与资源模型**：分层队列、WFQ/DRF、优先级老化、租户/工作流/任务类型配额、预留、隔离组与受限抢占；资源维度覆盖 CPU/内存/GPU/VRAM。
- **准入与背压**：按租户、工作流、taskType 与实例的并发上限、令牌桶限流、队列深度上限与过载降级。
- 节点健康监控覆盖执行面与控制面；告警与仪表盘。
- Agent 恢复辅助模式：建议 + 人工批准；SAFE 场景确定性自动恢复。
- Redis 缓存层：心跳、调度索引、限流；缓存失效可回退 PostgreSQL。
- LLM/Agent 治理基线：模型与 Prompt 版本固定、Token 预算、按租户成本核算。
- **零信任安全**：OIDC/JWT、RBAC/ABAC、mTLS/SPIFFE 工作负载身份、租户隔离、限流、外部 Secret 管理、审计。
- **策略即代码**：OPA/CEL 统一处理准入、配额、沙箱与恢复自治，策略决策留痕可审计。
- **可观测**：OpenTelemetry 指标、Trace 与结构化日志；Run/Node/Assignment/Lease/Recovery Span 跨 Outbox/Redis 传播；SLO 与错误预算。
- **开发者接入**：OpenAPI 3.1、Go/Python/Java SDK、幂等键、游标分页、Webhook 签名与重试。

退出条件：

- 3 个 NeoFlow 副本运行，杀死任意实例后调度与投递继续。
- PostgreSQL 主备切换、Redis 故障转移、滚动升级测试通过。
- 不发生脑裂或重复有效执行授权。
- 恢复检测与恢复时延达到阶段目标。
- Redis 传输、缓存与故障转移测试通过；缓存失效可回退。
- 多租户压测下公平性与配额生效，无饥饿；GPU/VRAM 资源匹配正确。
- 越权访问、缺失身份、策略拒绝与审计链路测试通过。
- 任一次运行可凭 Trace 与事件时间线定位跨服务故障。

### 3.7 v1.0 GA

**定位**：可上线生产的调度控制面。

交付：

- 生产加固：SLO、容量规划、压测、混沌测试、灾备、升级/回滚、运行手册。
- 完整认证授权、租户隔离、审计、限流、Secret 管理。
- Redis Streams GA；Redis 传输与缓存双角色达到生产可用。
- 回填/补跑/catch-up、SLA/基线告警、Cron 日历/时区增强、批量暂停与恢复。
- 调度体验：批量重跑/取消、从失败节点重跑、Worker/能力池、多租户配额。
- 复杂 DAG 生产可用；定义版本不可变、执行固定版本；Artifact 引用、基础血缘与保留策略。
- **运行重放与时间旅行**：基于事件史重放运行、对比差异、从失败节点重跑；重放不产生重复外部副作用。
- **数据生命周期**：Execution、事件、审计按租户保留期分区归档；支持 PITR、租户级删除与冷热分层。
- 对外通知：Webhook 订阅（完成/失败/SLA 违约），签名、重试与死信。
- 开发者接入收口：OpenAPI、CLI/SDK 生产可用，跨语言 Conformance Kit；2.0 前端复用同一 API。
- LLM 治理强制：Token 预算硬限制、成本报表、模型/Prompt 变更审计；成本可按租户/工作流分摊。
- Agent 恢复：L2 辅助默认开启，L3 受限自治可选开启。
- 全量契约、集成、并发、故障、E2E、长稳测试。

退出条件：

- 24 小时以上满载稳定性与 7 天常规负载通过。
- 故障注入矩阵通过：实例崩溃、网络分区、Redis 故障、数据库故障、消息重复/乱序、旧实例复活。
- 回填/补跑、SLA/基线告警、多租户配额、批量重跑与从失败节点重跑测试通过。
- Webhook 重试、数据保留/归档、Token 预算与成本报表测试通过。
- 备份恢复、滚动升级、回滚演练通过。
- 无严重级别缺陷；安全扫描与审计通过。
- 文档、告警、仪表盘、运行手册齐备。

建议初始目标（待压测校准）：

| 指标 | 目标 |
|---|---|
| 控制面可用性 | 99.9% / 月 |
| READY → ASSIGNED p95 | ≤ 1s |
| Outbox 投递延迟 p95 | ≤ 5s |
| 故障检测 | ≤ 2 个心跳周期 |
| SAFE 场景恢复 p95 | ≤ 60s |
| 消息丢失 | 保留期内为 0；超出保留期由对账修复 |

### 3.8 v1.x 规模化

- 按需求扩展 MQ/RPC 适配器；默认仍以 Redis 为主，不追求适配器数量。
- 高级调度：租户配额、预留、公平性、成本感知、多集群。
- 动态扇出、子图展开、跨工作流依赖等高级 DAG 能力。
- Agent 受限自治范围扩大，仍保留策略引擎否决与审计。
- 副作用补偿：Saga/补偿节点，与 ReplaySafety、人工审批联动。
- Agent 质量门禁：输出 Schema 校验、评测集回归、模型灰度切换；恢复机制保证“跑完”，质量门禁保证“跑对”。
- A2A 北向适配器（按需）：接入第三方 Agent，仅做契约映射，不授予直接执行权。
- 插件/适配器 SDK、运行分析、容量预测。
- 多地域部署按需求评估，不作为 1.0 前置条件。

### 3.9 v2.0 可视化编排

**定位**：独立可视化编排与运行视图，复用 1.x 的定义与执行语义。

交付：

- 独立 Web 应用，通过 Definition API 读写，不直连数据库。
- 画布拖拽：节点、边、条件、汇聚、子工作流、人工节点。
- 表单化配置：任务类型、Agent、超时、重试、并发、失败策略。
- 校验与预览：实时 DAG 校验、错误定位、模拟运行、差异对比。
- 版本管理：草稿、发布、历史、回滚；YAML 导入/导出。
- 运行视图：节点状态、Assignment、Lease、恢复记录、人工待办。
- 节点库与模板；AI 辅助生成草稿（需人工确认）。
- 画布内单步调试、运行重放、失败节点重跑。
- 权限、审计、模板、协作编辑按版本逐步加入。

退出条件：

- 可视化与 YAML 双向转换语义一致，往返无字段丢失。
- 大图编辑性能满足交互要求。
- 2.0 不改变执行面协议；旧 YAML 工作流可继续运行。
- 可视化编辑器不是第二个执行引擎。

### 3.10 NF 与版本映射

| 版本 | 主要 Phase / NF | 说明 |
|---|---|---|
| v0.1 | Phase 0：NF-000 ~ NF-010；Phase 1：NF-011 ~ NF-023 部分；Phase 2：NF-024 ~ NF-027；Phase 3：NF-034 ~ NF-042（测试执行器） | 定义、持久化、校验、基础 DAG 推进 |
| v0.2 | NF-028 ~ NF-033；NF-037 ~ NF-042 对接执行面；NF-043；NF-044 ~ NF-051；NF-052 ~ NF-061；NF-062 ~ NF-071；NF-072 ~ NF-081 最小子集；NF-082 ~ NF-090 部分；NF-123 ~ NF-132 的 Redis 适配器 | 控制面 MVP（无真实 NeoTask） |
| v0.2.1 | Phase 25：NF-241 ~ NF-245 最小子集、NF-250 | NeoTask 执行面接入与真实跨面闭环 |
| v0.3 | NF-072 ~ NF-081 收口；NF-082 ~ NF-090 收口；NF-091 ~ NF-103 部分；NF-104 ~ NF-109；NF-133 ~ NF-141 部分；NF-178 ~ NF-184；Phase 25：NF-244、NF-246 | 可靠执行 + 不可信执行准入 + 执行面控制通道 |
| v0.4 | Phase 20：NF-185 ~ NF-196；Phase 25：NF-243、NF-246、NF-248 | 执行语义、运行历史与结果回传 |
| v0.5 | Phase 21：NF-197 ~ NF-208；Phase 25：NF-249；NF-037 ~ NF-043 增强；NF-110 ~ NF-117；NF-118 ~ NF-122；NF-133 ~ NF-141 收口；NF-150 ~ NF-158 部分；NF-159 ~ NF-165 部分；NF-166 ~ NF-177 部分 | Alpha |
| v0.9 | Phase 22：NF-209 ~ NF-218；Phase 23：NF-219 ~ NF-230；NF-123 ~ NF-132 收口；NF-142 ~ NF-149；NF-150 ~ NF-158 收口；NF-159 ~ NF-165 收口；NF-166 ~ NF-177 收口 | Beta |
| v1.0 | Phase 24：NF-231 ~ NF-240；Phase 25：NF-251 ~ NF-252；生产验收与加固；补齐回填、SLA、多租户、Worker 池等生产必需能力 | GA |
| v1.x | 规模化与差异化能力；Phase 24/25 收口 | 规模化 |
| v2.0 | 新增可视化编辑器任务组 | 2.0 |

同一 NF 可跨版本增量交付；表中标注的是首批交付与收口版本。Phase 20 ~ Phase 25（NF-185 ~ NF-252）已作为 2026-12-05 增补写入 development-plan；后续新增任务编号仍须先确认，不擅自扩展现有 NF 范围。MQ/RPC 适配器仅在明确需求触发时新增。

### 3.11 跨面闭环与 NeoTask 接入门禁

**当前事实**：NeoFlow 侧协议和消息处理已实现，但 NeoTask 1.4 没有 NeoFlow consumer/reporter；NeoTask 2.0「NeoFlow 执行面接入」仍后移。当前端到端验证只能使用契约兼容 Worker 替身，不能据此宣称 v0.2 完成。

**闭环矩阵**：

| 版本 | 控制面 | 执行面 | 契约 | 闭环判定 |
|---|---|---|---|---|
| v0.2 | 完成 | 契约兼容 Worker 替身 | 0.2.0 | 仅控制面里程碑 |
| v0.2.1 | 完成 | 真实 NeoTask bridge 最小闭环 | 0.3.0 最小控制字段 | 第一条真实跨面闭环 |
| v0.3 | 可靠执行 | bridge + lease/cancel/checkpoint | 0.3.0 | 故障后可安全收敛 |
| v0.4 | 执行语义/历史 | bridge + result/event/version | 0.4.0 | 可诊断、可重放 |
| v0.5 | 触发/人工/复杂 DAG | bridge + human signal | 0.5.0 | Alpha |
| v1.0 | 生产化 | 版本兼容矩阵 | 1.0.0 | GA |

**NeoTask bridge 设计约束**：

- 适配层必须是独立可选包（建议 `neotask[neoflow]`）或独立 bridge，不改变 NeoTask 1.x 公开 API。
- 只允许 Shared Contracts HEPX-SC-INT-002 作为跨面协议；NeoTask 1.x 的 `task.*` 线协议只在执行面内部使用，通过 adapter 映射。
- 控制面拥有 Assignment/Lease/Fencing、全局重试与恢复决策；NeoTask 拥有本地执行、本地重试、Checkpoint 与等待信号。两者职责不得重叠。
- `task_id`、`attempt`、`idempotency_key` 必须形成稳定映射；同一 Assignment 重投不得产生第二次副作用。
- 取消/暂停/恢复必须携带 `assignment_id` 与 `fencing_token`；NeoTask 本地 pause 目前是队列级，v0.3 需补任务级控制或由 bridge 声明不支持。

**契约增量（0.3.0 建议）**：

- checkpoint 上报/确认与加载请求/响应。
- recovery 请求/决策/中止。
- artifact 公告；`execution-result.artifacts` 改为 `resource-reference` 引用。
- 统一 error-code 枚举；assignment/lease 续租/控制拒绝码。
- control 增加 `assignment_id`、`fencing_token`、`apply_deadline` 与 SIGNAL。
- task 增加 workflow/definition 版本与节点 IO 绑定；worker-heartbeat 增加 `worker_version`。
- 补齐 progress/result/cancellation 的 trace_context 与幂等序号。

**跨仓集成门禁**：

- CI 必须固定 NeoFlow、NeoTask、Shared Contracts 三个版本，真实启动 PostgreSQL、Redis、两个 NeoTask 进程。
- 必测：重复 assignment、重复 ACK、重复结果、消息丢失、Redis 重启、Worker 崩溃、旧 FencingToken 复活、版本不匹配。
- 未通过前，不得把对应版本标记为闭环或发布生产镜像。

## 4. 通信演进

### 4.1 Transport 端口

应用层只依赖端口，适配器由配置选择：

```go
type Envelope struct {
    MessageID string
    Type      string
    Subject   string
    Payload   json.RawMessage
    Headers   map[string]string
}

type Transport interface {
    Publish(ctx context.Context, env Envelope) error
    Subscribe(ctx context.Context, sub Subscription, handler Handler) error
    Capabilities() Capabilities
    Close(ctx context.Context) error
}
```

要求：

- 编解码、Schema 校验、Trace 传播、去重、重试、死信在适配器或统一装饰器中完成。
- 领域层只处理已校验的业务消息。
- `Capabilities` 暴露顺序、延迟、批量、最大消息、ACK 语义，调度器据此降级。
- 当前发行版只装配 Redis 适配器；`amqp`、`kafka`、`grpc`、`http` 仅保留端口契约，不进入 1.x 默认发行版。
- 引入其他适配器的条件：Redis 无法满足吞吐、合规、部署隔离或已有强制基础设施，且团队具备对应运维能力。

### 4.2 Redis 传输与缓存

选择 Streams 的原因：

- 消费组、Pending List、ACK、重读、阻塞读取，适合任务与事件通道。
- Pub/Sub 不持久化，断线即丢，不作为任务通道。
- List 缺少消费组与确认语义，不作为首选。

建议键布局（可配置前缀，最终与 NeoTask 联调确认）：

| Key | 类型 | 用途 |
|---|---|---|
| `neoflow:{env}:out:{message_type}` | Stream | 控制面 → NeoTask |
| `neoflow:{env}:in:{message_type}` | Stream | NeoTask → 控制面 |
| `neoflow:{env}:dlq` | Stream | 重试耗尽消息 |
| `neoflow:{env}:heartbeat` | Stream | 实例心跳与资源报告 |

投递流程：

1. PostgreSQL 事务内更新状态并写 Outbox。
2. Dispatcher 使用 `FOR UPDATE SKIP LOCKED` 抢占 Outbox。
3. `XADD` 到目标 Stream，成功后标记已投递。
4. 消费端 `XREADGROUP`，校验 Schema，Inbox 去重。
5. 处理成功并提交事务后 `XACK`。
6. 失败不 ACK，进入 Pending；超过空闲时间由 `XAUTOCLAIM` 回收。
7. 超过最大投递次数进入死信流并告警。

可靠性约束：

- At-least-once；消费端必须幂等。
- 不依赖 Stream 顺序；以 `revision`、状态机、幂等键处理乱序。
- Redis 故障时暂停投递，Outbox 保留；恢复后重放。
- Streams 使用独立实例或 `noeviction` 策略，禁止被缓存淘汰。
- 设置保留期与最大长度；审计与权威记录留在 PostgreSQL。
- 启用 TLS、ACL、独立逻辑库/前缀，不暴露公网。

**Redis 缓存职责**

- 缓存心跳、实例能力、调度索引、限流计数、短期幂等结果，降低 PostgreSQL 读压力。
- 缓存只做加速，不作为执行授权、状态迁移或幂等判定的唯一依据。
- 采用 Cache-aside + TTL + 防击穿；缓存失效后从 PostgreSQL 重建。
- 缓存与 Streams 使用不同逻辑库或前缀；缓存可驱逐，Streams 不可驱逐。
- Redis 整体不可用时，读路径回退 PostgreSQL，写路径暂停或 fail-closed。

### 4.3 MQ 与 RPC：仅保留扩展端口

当前选择 Redis 作为任务/事件传输与缓存。MQ/RPC 不进入 1.x 主线，也不进入 1.0 退出条件；保留 Transport 端口是为了未来需求到来时不必重写领域层。

| 适配器 | 远期场景 | 语义 | 注意 |
|---|---|---|---|
| Redis Streams | 首选任务/事件与缓存 | 消费组 + ACK + Pending | 非权威、容量与驱逐 |
| AMQP | 已有企业消息队列 | ACK/NACK、路由 | 交换机/队列映射 |
| Kafka | 高吞吐与回放 | 分区 + Offset | 顺序按 Key；延迟重试 |
| gRPC | 同步查询/控制 | 请求/响应 | 超时、重试、幂等键 |
| HTTP | 兼容与管理接口 | 请求/响应 | 不作为高吞吐事件主通道 |

只有 Redis 无法满足明确需求时才立项实现其他适配器；实现前必须通过同一套一致性测试：Schema 校验、重复投递、ACK 丢失、重试、死信、Trace、关闭与限流。

RPC 即使实现，也不替代事件流：

- 同步 RPC 用于查询、控制、健康探测。
- 任务派发与状态回报仍以 Redis Streams 为主。
- RPC 重试必须携带幂等键，避免重复授权。

### 4.4 契约边界

- 消息类型、字段、状态枚举以 Shared Contracts 0.3.0 为准。
- Redis 键名、Stream 名称、消费组名称属于部署与集成配置，不写入领域模型，不作为跨服务 Schema。
- 契约缺失时暂停实现，提交变更建议，等待新版本；不得私自扩字段。

### 4.5 A2A 与 MCP 的边界

- **内部执行链路不使用 A2A**：Assignment/Lease/FencingToken、心跳、Checkpoint、ReplaySafety、对账由 Shared Contracts 定义，A2A 不覆盖这些执行控制语义。
- **A2A 仅作北向适配器**：用于跨厂商 Agent 互操作（Agent Card 发现、任务委托、产物交换、流式响应），1.x 按需评估；外部任务经适配器映射为内部 Assignment，不直接获得执行授权。
- **MCP 归执行面**：MCP 是 Agent 调用工具的协议，属于 NeoTask/Agent 内部，不进入 NeoFlow 编排层。
- 任何 A2A/MCP 接入都必须经过契约转换、租户隔离、限流与审计；不得因此形成第二条绕过 Shared Contracts 的控制链路。

## 5. DAG 与 YAML

### 5.1 能力分层

| 能力 | v0.1 基础 | v0.2 MVP | v0.5 Alpha | v1.x |
|---|---|---|---|---|
| 多节点 DAG | 支持（测试执行器） | 支持 | 支持 | 支持 |
| 扇出/扇入 | 支持 | 支持 | 支持 | 支持 |
| `ALL_SUCCESS` | 支持 | 支持 | 支持 | 支持 |
| 条件边 | 不支持 | 不支持 | 支持 | 支持 |
| `ANY_SUCCESS` / `N_OF_M` | 不支持 | 不支持 | 支持 | 支持 |
| 跳过传播 | 不支持 | 基础 | 完整 | 完整 |
| 重试/超时 | 不支持 | 基础 | 完整 | 完整 |
| 子工作流 | 不支持 | 不支持 | 支持 | 支持 |
| 人工节点 | 不支持 | 不支持 | 支持 | 支持 |
| 动态扇出 | 不支持 | 不支持 | 不支持 | 按需 |
| 可视化编辑 | 不支持 | 不支持 | 不支持 | 2.0 |

v0.1 的 DAG 推进经测试执行器验证；v0.2 起对接真实执行面，推进语义不变。

### 5.2 Definition 示意

```yaml
apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: document-pipeline
  version: 1
spec:
  timeout: 30m
  concurrency:
    maxParallelNodes: 8
  nodes:
    - id: extract
      taskType: llm_extract
      agent: extractor
      timeout: 5m
      retry:
        maxAttempts: 3
        backoff: 2s
    - id: summarize
      taskType: llm_summarize
      join: all
    - id: review
      taskType: human_review
      join: any
  edges:
    - from: START
      to: extract
    - from: extract
      to: summarize
      condition: "outputs.extract.confidence > 0.8"
    - from: extract
      to: review
      condition: "outputs.extract.confidence <= 0.8"
    - from: summarize
      to: END
    - from: review
      to: END
```

说明：

- `START` / `END` 为保留节点标识。
- `join` 支持 `all`、`any`、`n_of_m`；`n_of_m` 需配置阈值。
- `condition` 使用受限表达式，首选 CEL；禁止任意脚本、网络访问与副作用。
- 表达式上下文仅包含工作流元数据、节点输出、输入参数摘要；大对象通过 Artifact 引用。
- 字段最终以 v0.1 的 JSON Schema 与 Go 类型为准；本文只定义方向。

### 5.3 校验规则

- 节点 ID 唯一；边端点存在；禁止自环。
- 必须无环；必须从 START 可达每个节点；必须能到达 END。
- `join` 阈值合法；条件表达式可编译且类型可推断。
- `taskType` 与执行面能力声明可匹配。
- 重试、超时、并发、节点数、边数有上限。
- 节点 `priority` 在 0–100；`timeout` 必须为正时长；`maxAttempts` 在 1–10；`backoff` 不得为负。
- 子工作流版本存在且已发布。
- 人工节点必须配置交互类型与超时策略。
- 大输出必须声明 Artifact 引用策略。

### 5.4 版本与执行固定

- Definition 版本不可变；修改产生新版本。
- Execution 启动时固定 Definition 版本；运行中不自动迁移。
- 草稿、校验、发布、弃用有明确状态。
- 2.0 可视化编辑器与 YAML 共用同一版本模型。

### 5.5 2.0 可视化边界

- 独立前端应用，通过 Definition API 操作，不直连 PostgreSQL。
- YAML 导入/导出；往返语义一致。
- 画布是编辑视图，不是第二套执行模型。
- 运行视图读取 Execution、Node Execution、Assignment、Lease、Recovery、Interaction。
- 编辑器发布动作仍经过后端校验、版本化与权限控制。

### 5.6 调度触发与回填

| 能力 | 版本 | 说明 |
|---|---|---|
| 手动触发 | v0.2 | API 启动一次执行 |
| Cron / 时区 / 暂停 | v0.5 | 周期性调度，计划可暂停与恢复 |
| 事件触发 | v0.5 | Redis Stream 事件驱动启动 |
| 参数化运行 | v0.5 | 每次运行可覆盖输入参数 |
| 回填 / 补跑 / 并发控制 | v1.0 | 按时间窗补跑，限制并发与影响面 |
| SLA / 基线 / 超时告警 | v1.0 | 到期未完成、超时、SLA 违约告警 |
| 分区 / 资产感知 | v1.x | 按数据分区与依赖资产触发 |

调度触发与 DAG 推进分离：Trigger 只负责创建 Execution，DAG Engine 负责节点推进，Scheduler 只负责分配。

### 5.7 信任级别与沙箱准入

沙箱运行时属于 NeoTask 执行面；NeoFlow 只做准入与审计，不执行不可信内容。

- 信任级别由任务生产方在 Task 中显式声明，不得按 `taskType`、Agent 名称或历史行为推断。
- 判定标准是输入是否可能不可信、执行是否可能产生超出预期的副作用，而不是“是否接触本地文件命令”。
- Task 带 `sandbox_policy` 时，调度必须过滤 `sandbox_support` 不覆盖策略的实例，并与能力、容量、健康状态一起作为硬性条件。
- 无满足条件的实例时 fail-closed：任务保持不可调度并上报原因，不得改派到非沙箱实例。
- 授权中的 `execution_trust`、`sandbox_policy` 必须与 Task 一致；接入时必须先扩 Shared Contracts。
- 执行结果携带 `sandbox_attestation` 时，校验隔离强度不降级、`policy_digest` 与下发策略一致；缺失或不一致按安全异常审计。
- 若 v0.2 就要接入处理不可信内容的 Agent，本能力必须随 v0.2 提前启用，不得无沙箱运行。

## 6. 节点健康监控

### 6.1 执行面

监控对象是具体 `instance_id`，不只是逻辑服务：

- 心跳时间、间隔、连续丢失次数。
- 注册能力、资源报告、可用容量。
- Assignment ACK 延迟、Lease 续租失败、进度停滞。
- 错误率、重试率、队列积压。
- Agent 执行异常与 ReplaySafety 声明。
- 沙箱能力缺口、`SANDBOX_UNAVAILABLE` 拒绝率、执行证明缺失或降级次数。

建议内部健康状态：

| 状态 | 含义 | 动作 |
|---|---|---|
| HEALTHY | 心跳正常、容量可用 | 正常调度 |
| DEGRADED | 心跳延迟、资源紧张、错误率升高 | 降权、减少新任务 |
| SUSPECT | 心跳超过阈值，尚未确认 | 暂停新任务、开始探测 |
| UNREACHABLE | 超过确认阈值或连接失败 | 停止调度、触发对账 |
| RECOVERING | 恢复通信，等待对账 | 不接新任务，完成对账后恢复 |

健康状态以 PostgreSQL 心跳为权威，Redis TTL 只能作为快速缓存。状态枚举与 Shared Contracts 的映射在集成时确认，不自行扩展跨服务枚举。

### 6.2 控制面

- API 延迟与错误率。
- Scheduler READY 队列长度、抢占冲突、调度延迟。
- Outbox 积压、投递失败、死信数量。
- Redis 消费组 Pending、积压、回收次数。
- Reconciliation 延迟与冲突数量。
- PostgreSQL 连接池、慢查询、复制延迟。
- 恢复次数、成功率、人工介入数量。

### 6.3 动作

- 停止向不健康实例分配新任务。
- 对 SUSPECT 实例只探测、不判定失败。
- 对 UNREACHABLE 实例触发对账，再决定恢复。
- 对 RECOVERING 实例完成对账后恢复接单。
- 对控制面自身故障执行限流、只读或 fail-closed。

## 7. Agent 智能恢复

### 7.1 两个 Agent 概念

| 角色 | 职责 | 是否持有执行授权 |
|---|---|---|
| Execution Agent | 执行专业任务、报告进度、声明 ReplaySafety、保存 Checkpoint、发起人工介入 | 否 |
| Recovery Advisor | 分析异常、给出根因假设与恢复建议、评估影响面 | 否 |

NeoFlow 是执行授权唯一权威；Recovery Advisor 不直接修改数据库、不直接创建 Assignment、不直接调度。

### 7.2 恢复流水线

```mermaid
flowchart TD
    A["检测异常"] --> B["状态对账"]
    B --> C{"存在有效授权?"}
    C -->|是| D["继续观察或探测"]
    C -->|否| E["判定 ReplaySafety"]
    E --> F{"策略引擎是否放行?"}
    F -->|否| G["转人工或等待"]
    F -->|是| H["Recovery Advisor 给出建议"]
    H --> I{"自治级别与置信度达标?"}
    I -->|否| G
    I -->|是| J["撤销旧授权"]
    J --> K["新 Assignment + Lease + FencingToken"]
    K --> L["调度到健康实例"]
    L --> M["验证结果并审计"]
```

### 7.3 自治级别

| 级别 | 行为 | 引入版本 |
|---|---|---|
| L0 人工 | 只提示，人工执行 | v0.3 |
| L1 确定性自动 | SAFE 且规则明确的恢复自动执行 | v0.5 影子验证，v0.9 开启 |
| L2 辅助 | Advisor 建议，人工批准后执行 | v0.9 试用，v1.0 默认 |
| L3 受限自治 | 白名单动作、置信度与影响面达标后自动执行 | v1.0 可选，v1.x 扩大 |

默认策略：v1.0 开启 L1 + L2；L3 默认关闭，按租户/工作流白名单开启。

### 7.4 安全护栏

- 所有动作经过应用服务、状态机、事务与 Outbox。
- 恢复必须创建新 Assignment、新 Lease、新 FencingToken。
- 旧授权结果一律拒绝，旧实例恢复通信后先对账。
- 检查 Checkpoint 是否存在、有效、兼容。
- 检查 ReplaySafety；`UNSAFE` 不自动重放；`CONDITIONAL` 必须满足附加条件。
- 策略引擎拥有一票否决权；Advisor 不能覆盖。
- 限制单次影响面：租户、工作流、节点数、并发、时间窗、重试预算。
- 限流、熔断、人工接管、全局 kill switch。
- 所有建议、决策、执行、结果写入审计。
- Advisor 不可用时回退确定性规则，不阻塞关键路径。
- 发送给模型的日志与指标必须脱敏、租户隔离、最小化。

### 7.5 恢复剧本

| 场景 | 默认处理 |
|---|---|
| 心跳超时 | 先标记 SUSPECT，探测与对账；确认无有效授权再恢复 |
| Assignment ACK 超时 | 幂等重投；超过阈值撤销旧授权并新建 Assignment |
| Lease 过期 | 对账旧执行状态；SAFE 则新 Lease + 新 FencingToken 重排 |
| 执行反复失败 | 指数退避、隔离实例、熔断；区分可重试与永久失败 |
| Checkpoint 损坏 | 回退到更早兼容 Checkpoint；否则失败或人工 |
| Redis 故障 | 暂停投递，Outbox 保留；不基于缺失事件做恢复判断 |
| PostgreSQL 故障 | fail-closed，停止状态变更；恢复后对账 |
| 旧实例复活 | 不恢复旧授权；对账后以新 Assignment 为准 |
| 外部副作用不可回滚 | 标记 UNSAFE，人工决策，不自动重放 |

### 7.6 指标

- 平均检测时间、平均恢复时间。
- 自动恢复率、人工介入率、回滚率。
- Advisor 建议采纳率、误报率、漏报率。
- 旧授权拒绝次数、重复执行拦截次数。
- 按故障类型、租户、工作流维度的恢复分布。

## 8. 分布式部署与 HA

### 8.1 拓扑

- API：无状态多副本，前置负载均衡。
- Scheduler：优先无 Leader，使用 PostgreSQL `SKIP LOCKED` 抢占 READY 节点；唯一约束保证单节点单有效授权。
- Outbox Dispatcher：多副本抢占，天然可水平扩展。
- Reconciler：分片任务 + 所有权租约。
- Health Monitor：任一实例可处理心跳，状态写 PostgreSQL。
- Redis：Sentinel 或 Cluster，独立前缀，TLS/ACL。
- PostgreSQL：主库权威写入；只读副本可用于查询，不用于授权决策。
- NeoTask：多实例注册，按能力、容量、健康状态调度。

### 8.2 所有权与并发

优先使用数据库原子能力，而不是单点 Leader：

- READY 节点抢占：`FOR UPDATE SKIP LOCKED` + 状态条件更新。
- 单有效授权：Assignment 部分唯一索引。
- FencingToken：数据库原子自增。
- 后台任务：所有权表 + 租约 + `owner_id`，到期可被抢占。
- 必须单写者的作业才使用 Leader/所有权，避免全局单点。

### 8.3 升级与迁移

- 迁移采用 expand/contract，先兼容后清理。
- 滚动升级期间新旧版本并存，消息与 API 保持向后兼容。
- Workflow Execution 固定 Definition 版本，不受升级影响。
- Outbox 消息格式变更必须兼容旧消费者。
- 回滚路径在发布前验证。

### 8.4 部署形态

| 阶段 | 形态 |
|---|---|
| v0.2 | 单二进制 + PostgreSQL + Redis |
| v0.5 | Docker Compose / 单机多进程 |
| v0.9 | 多副本容器编排，滚动升级 |
| v1.0 | Kubernetes 或等价平台；不强制 Operator |
| v2.0 | 前端独立部署，后端 API 不变 |

### 8.5 容量与背压

- 限制单实例在途消息、并发调度数、Outbox 批量大小。
- 监控 Outbox、消费组、READY 队列、恢复队列、定时器与 Incident 积压。
- 采用分层队列 + WFQ/DRF + 配额，避免单一优先级导致饥饿；对紧急租户保留容量。
- 支持租户配额、工作流并发上限、taskType/Agent 并发上限、全局并发上限。
- 资源匹配不止计数：覆盖 CPU、内存、GPU、VRAM、沙箱能力与拓扑约束。
- 过载时优先保证已授权任务，降级新任务与低优先级任务；必要时拒绝准入而非无限排队。
- 不允许无限重试与无界内存队列；毒消息进入 Incident/DLQ，不阻塞正常队列。

## 9. 契约与兼容性

- 契约基线固定为 Shared Contracts 0.3.0；升级需单独评估与测试。
- 不复制 Schema、不私扩字段、不绑定 Go/Python/Java 类型。
- 消息版本升级采用兼容字段与消费者灰度；破坏性变更走新契约版本。
- YAML Definition 是 NeoFlow 内部编排格式，不是跨服务契约。
- API 从 v1.0 起提供版本化路径与弃用周期。
- Redis 键名、Stream 名称、消费组名称由部署配置管理，不进入领域模型。
- 所有“恰好一次”表述必须附带边界说明；默认按 At-least-once 设计。

## 10. 生产验收清单

| 维度 | 验收项 |
|---|---|
| 功能 | YAML 复杂 DAG、Cron/事件/资产触发、回填、SLA、Assignment、Lease/Fencing、恢复、人工介入、Artifact 引用 |
| 执行语义 | 输入/输出、参数映射、结果持久化、大产物引用、事件时间线、Incident、重放基础 |
| 可靠性 | 重复、丢失、乱序、旧实例复活、Redis/PG 故障、定时器丢失、Outbox/死信重放 |
| HA | 多副本、故障转移、滚动升级、无脑裂、无重复有效授权、后台任务所有权 |
| 安全 | 认证、授权、租户隔离、Secret、TLS、mTLS/SPIFFE、策略引擎、限流、审计、依赖扫描、沙箱准入与执行证明 |
| 可观测 | OpenTelemetry 指标、日志、Trace、SLO、错误预算、告警、仪表盘、恢复审计 |
| 运维 | 备份恢复、PITR、容量规划、升级回滚、运行手册、故障演练 |
| 成本与保留 | Token/算力预算、按租户成本报表、数据保留与归档演练、租户级删除 |
| 性能 | 调度延迟、Outbox 延迟、消费积压、恢复时延、公平性、长稳 |
| 契约 | Schema 校验、Fixtures、跨语言契约测试、版本兼容、OpenAPI/AsyncAPI |
| 跨面 | NeoTask bridge、契约 0.3+、真实两实例、版本兼容矩阵与跨仓 CI |
| 文档 | API、部署、运维、集成、升级、限制与边界 |

### 10.1 一票否决门槛

无论版本号如何推进，以下四条不满足，不得把版本称为 1.0：

1. **崩溃一致性**：任意时刻杀死 NeoFlow、NeoTask、Redis，或切换 PostgreSQL 主备，不产生重复有效执行授权，状态最终收敛。
2. **执行语义完整性**：100 节点、扇出/扇入、条件、汇聚、重试、超时、子流程、人工等待、大产物可以被表达、执行、重放。
3. **运行可诊断性**：任一次运行都能仅凭事件时间线、Trace 与审计记录定位问题，不需要连数据库手工排查。
4. **跨面一致性**：真实 NeoTask + Shared Contracts + NeoFlow 三边版本固定且通过跨仓 CI；没有 NeoTask 真实适配的版本只能称控制面里程碑，不能称端到端完成。

## 11. 待确认决策

| 编号 | 决策 | 建议默认 | 影响 |
|---|---|---|---|
| D-01 | Redis 定位 | 任务/事件传输 + 缓存，默认唯一传输 | 决定 v0.2 通信实现与 NeoTask 联调 |
| D-02 | 条件表达式 | 受限 CEL | 决定 DAG 表达能力与安全边界 |
| D-03 | 分布式调度 | 数据库抢占优先，少量所有权租约 | 避免全局 Leader 单点 |
| D-04 | Agent 自治 | v1.0 L2 默认，L3 白名单可选 | 决定恢复自动化程度 |
| D-05 | 可视化形态 | 独立 Web 应用，复用 Definition API | 决定 2.0 仓库与发布方式 |
| D-06 | MQ/RPC 适配器 | 暂不实现，仅保留端口 | 避免双传输栈运维成本 |
| D-07 | 大结果传输 | Artifact 引用，不进 Stream | 防止状态与消息膨胀 |
| D-08 | 多地域 | 1.x 按需评估 | 不阻塞 1.0 |
| D-09 | Redis 驱逐 | 独立实例或 `noeviction` | 防止 Stream 被淘汰 |
| D-10 | 一致性表述 | At-least-once + 幂等 + 对账 | 对外承诺边界 |
| D-11 | 调度触发 | v0.5 手动/Cron/事件，v1.0 回填/SLA | 决定调度产品完整度 |
| D-12 | 多租户与配额 | v1.0 生产必需 | 决定能否对外服务 |
| D-13 | 竞品借鉴边界 | 借鉴能力，不照搬产品形态 | 防止范围膨胀 |
| D-14 | A2A/MCP 边界 | 内部链路不用 A2A；A2A 仅 1.x 北向适配，MCP 归执行面 | 防止双协议成本与控制权稀释 |
| D-15 | 沙箱归属 | 运行时归 NeoTask；NeoFlow 只做策略透传、准入与证明审计 | 防止控制面执行不可信代码导致全租户沦陷 |
| D-16 | 运行数据模型 | 输入/输出显式建模；小结果存 JSON，大结果存 Artifact 引用 | 决定 DAG 能否表达数据依赖 |
| D-17 | 运行历史 | append-only `run_events` + 快照；先诊断与重放基础，后完整时间旅行 | 决定可诊断性、审计与重放能力 |
| D-18 | 持久化定时器 | PostgreSQL `workflow_timers`，按到期批量抢占 | 决定长等待、SLA、Cron 的精度与成本 |
| D-19 | Worker 版本 | 在途运行固定 taskType/worker 版本；升级走 drain + 灰度 | 防止执行面升级破坏在途运行 |
| D-20 | 公平调度 | 分层队列 + WFQ/DRF + 配额 + 优先级老化 | 决定多租户下是否饥饿与互相干扰 |
| D-21 | 身份与策略 | OIDC/JWT + mTLS/SPIFFE + OPA/CEL，服务端强制执行 | 决定零信任与配额/恢复自治的统一入口 |
| D-22 | NeoTask 接入形态 | NeoTask 可选适配包或独立 bridge，不修改 1.x API | 决定 v0.2.1 交付边界与维护成本 |
| D-23 | 跨面协议 | 只用 Shared Contracts；NeoTask 1.x 线协议仅内部使用 | 防止出现第二套控制协议 |
| D-24 | task_id/attempt 映射 | 控制面生成稳定 task_id，attempt 由 bridge 映射为幂等键 | 防止重投产生重复副作用 |
| D-25 | 本地重试/Checkpoint 归属 | 控制面负责全局授权与恢复；NeoTask 负责本地执行重试与 checkpoint | 避免两套重试/checkpoint 互相覆盖 |
| D-26 | 控制通道 | 取消/暂停/恢复携带 assignment_id + fencing_token | 防止旧指令影响新授权 |
| D-27 | 跨仓版本门禁 | NeoFlow/NeoTask/Contracts 固定版本，CI 真实跨仓测试 | 防止只在单仓 mock 下通过 |
| D-28 | 契约缺口处理 | 先发 0.3.0 增量，再实现 checkpoint/recovery/control 等能力 | 防止私扩字段与版本漂移 |

## 12. 成熟产品借鉴与功能取舍

评估原则：借鉴“被生产验证过的能力”，不照搬产品形态；NeoFlow 的主线仍是 YAML + Shared Contracts + PostgreSQL 权威状态 + Redis 传输/缓存。下表基于公开产品资料与 2026 年公开评测，具体能力以各产品官方文档为准。

| 产品/类别 | 可借鉴能力 | 对 NeoFlow 的取舍 | 版本 |
|---|---|---|---|
| Temporal | 持久化执行、事件历史、确定性重放、Worker Versioning、Schedules、Signals/Updates、Continue-as-New | 借鉴事件史、执行版本固定、持久化定时器与运行重放；不把代码定义工作流作为主入口 | v0.4 ~ v1.0 |
| Apache Airflow | Cron、回填/补跑、catch-up、SLA、Assets 数据触发、Dynamic Task Mapping、Pools、Deferrable Operators | 借鉴定时/资产触发、回填、SLA、动态扇出、池化并发与长等待；不采用 Python-only DAG | v0.5 ~ v1.0 |
| Kestra | 声明式 YAML、触发器、命名空间、回填、插件 | 验证 YAML-first 方向；借鉴触发器、命名空间/租户、回填 | v0.5 ~ v1.0 |
| Dagster | 资产/分区、血缘、数据质量、新鲜度 | 借鉴分区回填、Artifact 血缘、新鲜度/SLA 检查；不做完整数据资产目录 | v1.x |
| Prefect | 动态流程、重试、缓存、并发限制、Work Pool、人工审核 | 借鉴并发限制、幂等缓存、Worker/能力池、人工审核 | v0.5 ~ v1.0 |
| Argo Workflows | 容器原生 DAG、suspend/resume、Exit Handler、Synchronization（Mutex/Semaphore）、Memoization、Artifact、Cron、TTL/GC | 借鉴清理钩子、跨运行同步、结果缓存、暂停/恢复、Artifact 与 Cron；不绑定 Kubernetes | v0.4 ~ v1.0 |
| AWS Step Functions | Choice/Map/Wait、Activity Heartbeat、Standard/Express | 借鉴条件、动态 Map、持久等待与心跳语义；不绑定 AWS | v0.4 ~ v0.5 |
| Netflix Conductor | 动态 Fork、Isolation Group、Rate Limit、Task Domain | 借鉴隔离组、速率限制与动态分支；不引入其 JSON DSL | v0.9 ~ v1.x |
| Camunda / Zeebe | 人工任务、消息/信号关联、Incident、DMN、定义版本 | 借鉴人工任务、消息关联、Incident 管理与决策表 | v0.4 ~ v1.0 |
| DolphinScheduler | 可视化 DAG、多租户、回填、SLA、Worker 分组、权限 | 借鉴多租户、Worker 分组、回填、SLA；可视化放 2.0 | v1.0 / v2.0 |
| n8n / Dify / Windmill | 可视化画布、模板、节点库、调试、运行历史、子流程 | 借鉴 2.0 画布、模板、调试/回放、AI 辅助草稿；不做任意脚本节点与连接器市场 | v2.0 |
| DataWorks / SchedulerX | AI 诊断、批量重跑、基线/SLA、实例诊断 | 借鉴 Recovery Advisor、批量操作、SLA/基线；AI 不持有执行授权 | v0.5 ~ v1.0 |
| OpenLineage | Job/Run/Dataset 血缘事件模型 | 作为 Artifact 血缘的交换格式参考，不引入完整数据平台 | v1.x |
| OpenTelemetry | Trace/Metrics/Logs 语义约定与跨服务传播 | 作为可观测统一标准，贯穿 Outbox、Redis、NeoTask 与 Agent 调用 | v0.5 ~ v0.9 |
| OPA / SPIFFE | 策略即代码、工作负载身份 | 统一准入、配额、恢复自治与零信任身份 | v0.9 |

### 12.1 建议直接纳入版本

| 版本 | 新增能力 |
|---|---|
| v0.2.1 | NeoTask 可选适配层、assignment/task 与 progress/result 映射、真实两实例闭环、固定三仓版本的跨仓 CI |
| v0.3 | 沙箱策略透传与调度准入、无可用沙箱实例时 fail-closed、执行证明校验与审计；Lease 续租/活动过期、取消/暂停控制通道、契约 0.3.0 |
| v0.4 | 运行输入、节点输入/输出、结果持久化、Artifact 引用、运行事件史、持久化定时器、Incident/DLQ 重放、Worker/任务版本、节点结果缓存 |
| v0.5 | 条件边、`ANY_SUCCESS`/`N_OF_M`、动态扇出、子工作流、同步原语、Exit Handler；Cron/事件/资产触发、参数化运行、计划暂停、backfill；人工任务表单与消息关联；OpenAPI/CLI 初版；OTel Trace 基线 |
| v0.9 | WFQ/DRF 公平调度、分层配额、优先级老化、隔离组、GPU/VRAM 资源模型、准入与背压；OIDC/JWT、mTLS/SPIFFE、RBAC/ABAC、OPA/CEL；OpenTelemetry 指标/Trace、SLO；OpenAPI 3.1 与多语言 SDK |
| v1.0 | 回填/补跑/catch-up；SLA/基线告警；多租户与配额；Worker/能力池；批量重跑与取消；Artifact 血缘；运行重放与从失败节点重跑；Webhook 订阅；数据保留、PITR 与归档；LLM/算力成本治理 |
| v1.x | 分区回填、动态扇出增强、跨工作流触发、成本感知、多集群、插件 SDK、Worker SDK；Saga 补偿；Agent 质量门禁；A2A 北向适配（按需） |
| v2.0 | 画布、模板/节点库、AI 辅助生成草稿、单步调试、运行回放、协作与权限 |

### 12.2 明确不照搬

- 不把 Temporal 式代码工作流作为主入口；YAML 是编排入口，代码只存在于 NeoTask/Agent 执行面。
- 不做 Dagster 式完整数据资产平台；只保留 Artifact 引用与必要血缘。
- 不开放任意脚本节点；节点必须映射到受控 taskType 与契约。
- 不追求 n8n 式连接器市场；跨系统集成由 NeoTask/Agent 承担。
- 不并行维护多套传输栈；Redis 是默认与唯一主线，MQ/RPC 仅按需扩展。
- 不把 A2A/MCP 引入内部控制链路；A2A 只作北向互操作适配，MCP 归执行面。
- 不承诺 Exactly-once；继续保持 At-least-once + 幂等 + 对账。

## 13. 与现有文档关系

- `internal/development-plan.md`：NF-000 ~ NF-240 的既有任务编号与阶段定义保持稳定；Phase 20 ~ Phase 25（NF-185 ~ NF-252）为 2026-12-05 增补，不重新编号既有任务。本文件提供版本映射。
- `internal/orchestrator-evolution.md`：早期“Redis 作为唯一状态权威”的独立编排服务草案，已被本路线图取代；Redis 仅保留传输/缓存角色。
- `internal/communication-protocol.md`：已废弃的 Redis 专用草案，不作为实现依据。
- [architecture.md](architecture.md)：分层与端口原则继续有效。
- [database.md](database.md)：PostgreSQL 权威存储、Outbox 与并发控制继续有效。

## 14. 下一步

1. 确认第 11 节 D-01 ~ D-28 的默认决策，特别是 NeoTask 接入形态、跨面协议、task_id/attempt 映射与控制通道。
2. 冻结 v0.1 范围：契约基线、PostgreSQL 迁移与 Repository、YAML v1alpha1 校验、基础 DAG 引擎（测试执行器）；Transport 端口与 Redis Streams 最小验证归 v0.2。
3. 按第 10.1 节的四条硬门槛建立验收基线；不满足前不提升 1.0。
4. 优先启动 v0.2.1：先完成 NeoTask bridge 最小闭环，再进入 v0.3 可靠执行；不得跳过真实执行面直接做复杂 DAG。
5. 发布 Shared Contracts 0.3.0：补齐 checkpoint/recovery/control fencing/error-code/artifact 引用；NeoFlow 与 NeoTask 同步升级 profile 与 Fixture。
6. 在 v0.3 补活动 Lease 过期扫描与取消/暂停控制通道；Outbox 重试与死信重放已落地，补投递指标；在 v0.4 补输入/输出、结果、事件史、定时器、Incident 与 Worker 版本。
7. 与 NeoTask 对齐 Redis Streams 键布局、消费组、心跳、执行版本与联调 Fixture；建立固定三仓版本的跨仓 CI。
8. 按 AGENTS.md 单任务推进，不并行铺开多个 Phase。

---

**本文件是版本规划，不替代 Shared Contracts、开发计划或架构约束。**
