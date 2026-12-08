---
sidebar_label: 领域模型
description: NeoFlow 标识符、聚合边界、领域事件与错误语义。
---

# 领域模型

**版本**：v1.0  
**契约基线**：HelpenX Shared Contracts 0.3.0

跨服务字段以 Shared Contracts 为准，本文描述 NeoFlow 内部模型与边界，不复制 Schema。

## 1. 标识符

| 标识 | 含义 | 说明 |
|---|---|---|
| `workflow_id` | 工作流定义标识 | 对应 `schemas/workflow/workflow-reference.schema.json` |
| `workflow_execution_id` | 工作流运行实例 | 每次启动产生新实例 |
| `node_id` | 节点定义标识 | 图内稳定标识，非运行时实例 |
| `node_execution_id` | 节点运行实例 | 恢复周期内保持不变，授权可多代 |
| `assignment_id` | 一次执行授权 | 每次分配唯一，不等同于节点 |
| `lease_id` | 租约标识 | 与 Assignment 绑定 |
| `recovery_id` | 恢复过程标识 | 一次恢复决策一条记录 |
| `instance_id` | NeoTask 实例标识 | 监控粒度是实例而非服务 |
| `interaction_id` | 人工介入标识 | 一次等待人工的完整生命周期 |
| `incident_id` | Incident 标识 | 毒消息、不可重放或待人工处理的失败 |
| `timer_id` | 持久化定时器标识 | 超时、SLA、延迟重试与人工等待 |

规则：

- 不得混用 Workflow ID、Execution ID、Assignment ID。
- 所有跨服务标识使用 `common/identifier.schema.json` 的约束：1–256 字符不透明字符串。
- 内部生成使用 UUIDv7，保证时间有序且全局唯一。

## 2. 聚合：Workflow（已实现）

`internal/domain/workflow` 承载 Workflow 生命周期与定义版本发布；定义内容由不可变快照持久化，不进入 Workflow 聚合。

字段：

| 字段 | 类型 | 说明 |
|---|---|---|
| `ID` | string | 工作流定义标识 |
| `TenantID` | string | 租户隔离维度 |
| `Name` | string | 展示名称，≤256 rune |
| `DefinitionVersion` | string | 定义版本 |
| `Status` | `Status` | 生命周期状态 |
| `Revision` | int64 | 乐观并发版本号，从 1 开始 |
| `CreatedAt` | time.Time | UTC |
| `UpdatedAt` | time.Time | UTC |

不变量：

- `ID`、`TenantID`、`Name`、`DefinitionVersion` 构造时非空。
- 新建聚合状态为 `DRAFT`，`Revision = 1`。
- 每次成功迁移 `Revision` 自增 1，`UpdatedAt` 更新为当前 UTC。
- 失败迁移不改变任何字段。
- 终态不可再迁移。

变更入口只有三个：`New`、`TransitionTo` 与 `PublishDefinition`。不存在直接赋值修改状态的路径。

`PublishDefinition` 仅允许 `DRAFT` / `READY` 状态调用，将 `DefinitionVersion` 指向新版本并递增 `Revision`；运行中与终态工作流拒绝发布，避免影响已启动的执行实例。

## 3. 其他聚合与值对象

已实现：

| 聚合/模型 | 关键职责 | 关联 |
|---|---|---|
| Definition Version | 不可变定义快照（YAML 规范化后的节点与依赖） | workflow_id + version |
| WorkflowRun | 一次运行的总状态、当前定义版本与 revision | workflow_id |
| NodeExecution | 节点运行状态、尝试次数、FencingToken、优先级/超时/重试、可用时间与进度 | run_id |
| WorkerInstance | 运行时注册、心跳序号、状态、能力申报、沙箱支持与负载计数 | worker_instance_id |
| Assignment | 执行授权：目标 Worker、Task 快照、接受截止、信任/沙箱策略 | node_execution_id |
| Lease | 授权有效期、续租计数与代际 | assignment_id |
| LeaseRenewal | 续期请求幂等记录：请求/批准到期、续期计数与响应载荷 | assignment / lease |
| FencingCounter | 授权代际，由数据库原子自增 | node_execution_id 作用域 |
| Sandbox Policy / Support / Attestation | 信任级别、沙箱策略、能力与执行证明；属于值对象而非聚合 | task / assignment / execution result |
| Checkpoint | 执行面持久化状态的受控引用；校验授权代际、运行代际与单调序号，不含检查点内容 | execution / assignment / node_execution |
| RecoveryRecord | 恢复请求与决策审计；记录原因、决策状态、旧/新授权代际 | assignment / checkpoint |

规划中：

| 聚合 | 关键职责 | 关联 |
|---|---|---|
| WorkflowRunInput | 运行输入参数快照与 Schema 校验 | workflow_run |
| NodeResult | 节点结果摘要、Artifact 引用、大小与校验信息 | node_execution |
| RunEvent | 仅追加的运行事件时间线，用于诊断、审计与状态重建 | workflow_run |
| WorkflowTimer | 持久化定时器：到期时间、类型、目标与状态 | workflow_run / node_execution |
| Incident | 毒消息、不可重放失败与人工处理动作 | workflow_run / node_execution |
| WorkerVersion | Worker 实现版本、任务类型版本与兼容矩阵 | worker_instance |
| PolicyDecision | 策略引擎的准入/配额/恢复决策留痕 | tenant / run / node_execution |
| HumanInteraction | 人工介入 | node_execution |
| ArtifactRef | 产物引用 | node_execution |
| WorkerCapability / ResourceReport | 细粒度能力与资源报告 | worker_instance |

规划阶段的聚合在对应 Phase 落地时创建，先定义不变量与状态机，再实现持久化。

## 4. 聚合边界

- **一个事务只修改一个聚合**；跨聚合一致性由用例编排与 outbox 事件达成。
- NodeExecution 不嵌入 Assignment 集合；Assignment 以 `node_execution_id` 外键独立存在，避免聚合无限增长。
- Lease 与 FencingToken 的权威在 NeoFlow，NeoTask 只持有校验副本。
- Workflow 聚合不感知 DAG 结构；DAG 属于 `domain/dag` 的独立模型。

## 5. 领域事件

已实现的事件通过 outbox 写入：

| 事件类型 | 触发 | Payload |
|---|---|---|
| `workflow.created` | 创建并进入 READY | workflow_id, tenant_id, status |
| `workflow.started` | READY → RUNNING | workflow_id, tenant_id, status |
| `workflow.succeeded` | 运行成功结束 | workflow_id, tenant_id, status |
| `workflow.failed` | 运行失败结束 | workflow_id, tenant_id, status, rejection_code, reason |
| `workflow.cancelled` | → CANCELLED | workflow_id, tenant_id, status |
| `execution.assign` | 调度派发执行授权 | assignment、task、lease 快照，定向到 Worker 的 Topic |

`execution.assignment`、`execution.progress`、`execution.result` 是 NeoTask → NeoFlow 的入站协议消息，不是 NeoFlow 写出的领域事件。

规划中的内部事件（v0.4 起）：

| 事件类型 | 触发 | 用途 |
|---|---|---|
| `run.event.appended` | 运行事件写入 | 时间线投影与调试 |
| `timer.fired` | 持久化定时器到期 | 触发超时、SLA 或唤醒等待 |
| `incident.opened` / `incident.resolved` | Incident 状态变化 | 告警、人工处理与审计 |
| `policy.denied` | 策略引擎拒绝 | 准入、配额与恢复自治审计 |

事件约定：

- 事件 ID 与消息 ID 由 `IDGenerator` 生成。
- `OccurredAt` 使用注入时钟的 UTC 时间。
- `SubjectType` / `SubjectID` 指向产生事件的聚合。
- Payload 为 JSON，字段使用 snake_case，与契约命名一致。
- 事件只描述已提交的事实，不携带未落库的意图。

## 6. 错误语义

`application/ports` 定义跨实现错误：

| 错误 | 含义 | 上层处理 |
|---|---|---|
| `ErrNotFound` | 聚合不存在或不属于该租户 | 返回 404 |
| `ErrAlreadyExists` | 唯一键冲突 | 返回冲突或按幂等语义处理 |
| `ErrRevisionConflict` | 乐观锁失败 | 重读后重试或返回 409 |

领域错误（如非法状态迁移）由 `statemachine.InvalidTransitionError` 表达，包含实体、当前状态、目标状态，便于定位。
