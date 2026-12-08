---
sidebar_label: 恢复与对账
description: 心跳失联、Lease 过期与执行失败后的对账流程、ReplaySafety 决策矩阵、自动重排与检查点恢复。
---

# 恢复与对账

NeoFlow 把“故障检测”和“恢复决策”分开：心跳超时、Lease 过期只是信号，必须先对账，再按 ReplaySafety 与执行状态决定是否重排。不是所有失败都可以自动重试。

## 1. 故障信号

| 信号 | 检测方式 | 是否等于失败 |
|---|---|---|
| 心跳超时 | Worker `ExpiresAt` 过期 | 否；标记 `UNAVAILABLE` 并进入对账 |
| 接受超时 | 超过 `accept_deadline_at` 未 ACK | 否；撤销授权并重新匹配 |
| Lease 过期 | `leases.expires_at` 过期 | 否；有额度则重排，否则运行失败 |
| 节点超时 | 执行超过节点/默认超时 | 是；节点 `TIMED_OUT` 并终止运行 |
| 执行失败 | Worker 上报失败结果 | 视尝试次数与结果而定 |

## 2. 心跳失联对账

1. 后台扫描心跳过期 Worker，标记 `UNAVAILABLE`，停止新派发。
2. 查询该 Worker 仍处于 `ACCEPTED` 的授权。
3. 对每条授权生成 `WORKER_UNREACHABLE` 恢复请求；请求 ID 由 `assignment_id` 派生，重复对账幂等。
4. 按决策矩阵处理：重排、人工或中止。
5. 记录 Recovery Record 与决策 Outbox 消息。

重复扫描不会重复创建授权或重复生成新代际。

## 3. ReplaySafety

Agent 在能力广告中声明 `replay_safety`：

| 值 | 含义 | 自动重排 |
|---|---|---|
| `SAFE` | 重复执行不产生额外副作用 | 允许（仍需满足其他条件） |
| `CONDITIONAL` | 满足附加条件才可重放 | 不自动；转人工 |
| `UNSAFE` | 重放可能产生不可回滚副作用 | 禁止；人工或中止 |
| `UNKNOWN` | 未声明或无法判断 | 禁止；按未知处理 |

同一 Agent 多条广告按最保守（最严重）的值生效。

## 4. 决策矩阵

| 条件 | 决策 | 状态 | 动作 |
|---|---|---|---|
| Run 或 Node 已终态 | `ABORT` | `ABORTED` | 不再恢复，记录审计 |
| `SAFE` + 节点仍 `RUNNING` + 代际匹配 + 尝试未耗尽 + 存在可用 Worker | `REQUEUE` | `COMPLETED` | 撤销旧授权、节点 `READY`、创建新 Assignment/Lease/FencingToken |
| 其他情况 | `MANUAL` | `IN_PROGRESS` | 保留审计记录，等待人工处理 |

`REQUEUE` 必须同时满足：

- Run 为 `RUNNING`，节点为 `RUNNING`。
- 节点当前 FencingToken 与旧授权一致。
- `attempt < maxAttempts`。
- 旧 Assignment 仍为活动状态。
- 排除旧授权后仍存在满足能力、容量、沙箱与健康条件的 Worker。
- Agent 的 ReplaySafety 为 `SAFE`。

## 5. 自动重排事务

重排在调用方事务内完成：

1. 旧 Assignment `REVOKED`，Lease `REVOKED`。
2. 节点回到 `READY`，尝试次数不变，记录退避时间。
3. 调度器立即尝试派发；若暂无 Worker，节点保持 `READY` 等待后续轮询。
4. 新授权生成更高 FencingToken。
5. 若存在可用检查点，派发 `task.recovery_context`，携带上一代执行/授权与检查点引用。

旧 Worker 恢复通信后，提交旧 `execution_id` 或旧 `fencing_token` 的结果会被拒绝。

## 6. 检查点恢复上下文

重排派发可携带：

| 字段 | 说明 |
|---|---|
| `checkpoint_id` | 最近检查点引用 |
| `execution_id` / `assignment_id` | 产生该检查点的上一代执行与授权 |
| `fencing_token` | 产生检查点时的代际 |
| `sequence` / `state_version` | 检查点单调序号与状态版本 |
| `resource` | 检查点资源引用，不包含内容 |
| `created_at` | 检查点生成时间 |

执行面只能从该引用恢复，不得沿用旧授权。检查点上报需通过代际、Lease、运行状态与单调序号校验；冲突或陈旧上报会被稳定拒绝。

## 7. 人工与审计

`MANUAL` 决策保留 Recovery Record，包含：

- 原因（`WORKER_UNREACHABLE`、`LEASE_EXPIRED`、`ASSIGNMENT_TIMEOUT` 等）
- 上一代 Assignment 与 FencingToken
- ReplaySafety
- 检查点引用（如有）
- 决策、状态与时间

人工处理可以通过重新触发恢复请求、取消运行或修复 Worker 后重新派发完成；控制面不提供“强制覆盖旧代际”的旁路。

## 8. 执行状态清单对账

实例重新注册或恢复通信后，NeoTask 通过 `in:runtime.inventory` 上报 `execution.inventory.reported`：

- `inventory_id`：清单快照标识，用于幂等与审计。
- `reported_at`：清单生成时间；控制面只对账该时间之前已派发的授权。
- `executions[]`：本地在途执行与结果尚未确认的终态执行，包含 `task_id`、`execution_id`、`assignment_id`、`fencing_token`、`state` 与可选检查点。

控制面逐条比对：

| 清单情况 | 处理 |
|---|---|
| 活动授权缺失 | 生成恢复请求；`SAFE` 且存在可用 Worker 时自动重排，否则转人工 |
| 报告终态（`SUCCEEDED`/`FAILED`/`CANCELLED`）但控制面无结果 | 只转人工，不自动重放 |
| `execution_id` 或 `fencing_token` 与授权不一致 | 只转人工，记录代际冲突 |
| 清单中的未知或旧授权 | 忽略并审计，不重新授予执行权 |
| 授权在清单生成后新派发 | 不参与本次缺失判断 |

对账请求 ID 由 `assignment_id` 派生（`inventory-<assignment_id>`），重复清单不会重复创建授权或审计记录。终态与代际冲突通过 `ForceManual` 跳过自动重排，避免把已完成或可疑执行再跑一遍。

当前控制面消费链路已实现，NeoTask 适配器尚未开始上报清单；真实联调前该能力由契约兼容 Worker 替身验证。

## 9. 当前边界

- 已实现心跳失联、Lease 过期、执行失败、检查点与执行状态清单对账。
- 真实 NeoTask 尚未上报 `execution-inventory`，跨仓闭环仍未完成。
- 自动 `RETRY`（区别于 `REQUEUE`）尚未实现；当前安全重排统一使用 `REQUEUE`。
- 事件缺口修复与运行重放属于后续版本，见[路线图](roadmap.md)。

相关：[执行授权](execution-authorization.md)、[传输与消息](transport.md)、[运维手册](operations.md)。
