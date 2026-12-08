---
sidebar_label: 状态机
description: Workflow、Run、Node Execution 与 Assignment 的状态迁移、拒绝条件与建模步骤。
---

# 状态机

**版本**：v1.1

NeoFlow 的所有生命周期状态变更都必须经过状态机校验。禁止通过直接更新数据库字段绕过状态机。

## 1. 通用状态机

`internal/domain/statemachine` 提供泛型实现：

```go
type Machine[S comparable] struct { ... }

func New[S comparable](entity string, transitions []Transition[S]) (*Machine[S], error)
func (m *Machine[S]) CanTransition(from, to S) bool
func (m *Machine[S]) Ensure(from, to S) error
```

约束：

- 实体名为空、迁移列表为空、`from == to`、同一对状态重复定义时，`New` 返回错误。
- `Ensure` 返回 `*InvalidTransitionError{Entity, From, To}`，调用方可据此区分业务错误与系统错误。
- 自迁移被禁止；需要记录重复操作的场景由上层按幂等处理，不引入状态变化。

## 2. Workflow 状态

`internal/domain/workflow/status.go` 定义：

| 状态 | 含义 | 终态 |
|---|---|---|
| `DRAFT` | 已创建未就绪 | 否 |
| `READY` | 可启动 | 否 |
| `RUNNING` | 运行中 | 否 |
| `PAUSING` | 暂停处理中 | 否 |
| `PAUSED` | 已暂停 | 否 |
| `CANCELLING` | 取消处理中 | 否 |
| `CANCELLED` | 已取消 | 是 |
| `SUCCEEDED` | 成功结束 | 是 |
| `FAILED` | 失败结束 | 是 |
| `TIMED_OUT` | 超时结束 | 是 |

```mermaid
stateDiagram-v2
    [*] --> DRAFT
    DRAFT --> READY
    DRAFT --> CANCELLED
    READY --> RUNNING
    READY --> CANCELLED
    RUNNING --> PAUSING
    RUNNING --> CANCELLING
    RUNNING --> SUCCEEDED
    RUNNING --> FAILED
    RUNNING --> TIMED_OUT
    PAUSING --> PAUSED
    PAUSING --> CANCELLED
    PAUSING --> FAILED
    PAUSED --> RUNNING
    PAUSED --> CANCELLING
    CANCELLING --> CANCELLED
    CANCELLING --> FAILED
    CANCELLED --> [*]
    SUCCEEDED --> [*]
    FAILED --> [*]
    TIMED_OUT --> [*]
```

规则：

- `DRAFT` 仅在构造时出现；创建用例完成后立即迁移到 `READY`。
- `PAUSING` / `CANCELLING` 是中间态，表示已下发指令但执行面尚未确认；不得直接跳到终态之外的任意状态。
- PAUSE/RESUME 控制被拒绝、失败或超过 `apply_deadline_at` 时，控制面 fail-closed 将运行置为 `FAILED`，并撤销活动授权、取消未终态节点。
- 终态 `Terminal()` 为真，任何迁移返回 `InvalidTransitionError`。
- `PAUSED` 只允许恢复为 `RUNNING` 或进入 `CANCELLING`。

## 3. 迁移与持久化

一次合法迁移的完整流程：

1. 领域层 `TransitionTo` 校验并返回新状态与递增后的 `Revision`。
2. 应用服务携带 `expectedRevision` 调用仓储 `Update`。
3. 仓储以 `WHERE id = ? AND tenant_id = ? AND revision = ?` 更新，并写 `revision = revision + 1`。
4. 同一事务写入 outbox 事件。
5. 影响行数为 0 时返回 `ErrRevisionConflict`。
6. 提交后，投递器异步发送 outbox 事件。

非法迁移或并发冲突时，聚合字段不做任何修改。

## 4. WorkflowRun 状态机（已实现）

`internal/domain/execution` 定义运行状态与迁移：

| 源状态 | 允许目标 |
|---|---|
| `RUNNING` | `PAUSING`、`CANCELLING`、`SUCCEEDED`、`FAILED`、`TIMED_OUT` |
| `PAUSING` | `PAUSED`、`CANCELLING`、`FAILED` |
| `PAUSED` | `RUNNING`、`CANCELLING` |
| `CANCELLING` | `CANCELLED`、`FAILED` |

终态：`CANCELLED`、`SUCCEEDED`、`FAILED`、`TIMED_OUT`。暂停与恢复尚未通过 HTTP 暴露。

## 5. NodeExecution 状态机（已实现）

| 源状态 | 允许目标 |
|---|---|
| `PENDING` | `READY`、`CANCELLED` |
| `READY` | `RUNNING`、`CANCELLED` |
| `RUNNING` | `READY`（失败重试或接受超时重派）、`SUCCEEDED`、`FAILED`、`CANCELLED`、`TIMED_OUT` |

终态：`SUCCEEDED`、`FAILED`、`CANCELLED`、`TIMED_OUT`。`RUNNING → READY` 仅由控制面在授权过期、执行失败且仍有重试次数时触发。控制面超时扫描会把超过节点或默认超时的 `RUNNING` 节点置为 `TIMED_OUT` 并终止运行；暂停恢复后重新开始计时。

## 6. Assignment 与 Lease 状态（已实现）

Assignment：

| 源状态 | 允许目标 | 触发 |
|---|---|---|
| `PENDING` | `ACCEPTED`、`REJECTED` | Worker 确认 |
| `PENDING` | `EXPIRED`、`REVOKED` | 接受超时扫描、控制面撤销 |
| `ACCEPTED` | `COMPLETED`、`REVOKED` | 执行结束、撤销 |

Lease 与 Assignment 同步：`ACTIVE → EXPIRED`（完成或接受超时），`ACTIVE → REVOKED`（撤销）。Lease 续租尚未实现。

## 7. 规划中的状态机

以下状态迁移表在对应 Phase 落地，语义以 Shared Contracts 为准：

| 实体 | 源状态 | 说明 |
|---|---|---|
| HumanInteraction | PENDING, SUBMITTED, TIMED_OUT, CANCELLED | 等待人工不占用 Worker |
| NodeExecution 扩展 | WAITING_HUMAN, RECOVERING, RETRY_WAIT | 人工介入与恢复阶段引入 |
| Assignment 扩展 | SUPERSEDED | 恢复时旧授权被新授权取代 |
| Incident | OPEN, ACKNOWLEDGED, RESOLVED, CANCELLED | 毒消息/不可重放失败进入 OPEN；处理动作 retry/skip/terminate 必须走状态机并审计 |
| WorkflowTimer | SCHEDULED, FIRED, CANCELLED | 到期只允许触发一次；取消后不得再唤醒运行 |
| WorkerVersion | ACTIVE, DRAINING, RETIRED | 在途运行固定版本；DRAINING 停止接新任务，RETIRED 不再注册 |

## 8. 新增状态机的步骤

1. 在 `domain/<entity>` 定义状态枚举与 `transitions` 表。
2. 用 `statemachine.New` 构造并 panic-free 地处理构造错误（通常是编程错误，测试覆盖）。
3. 为每个状态至少写一条合法迁移与一条非法迁移测试。
4. 若状态为跨服务共享枚举，必须先核对契约仓库，不得自行新增取值。
5. 仓储更新必须携带 revision，禁止无条件覆盖。
