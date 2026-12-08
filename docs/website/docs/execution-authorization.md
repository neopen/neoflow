---
sidebar_label: 执行授权
description: Assignment、Lease、FencingToken 的状态、续租、过期、撤销与旧代际拒绝规则。
---

# 执行授权

NeoFlow 使用 `Assignment + Lease + FencingToken` 表达“谁在什么时间窗口内、以哪个执行代际有权运行某节点”。三者必须在同一事务内创建，任何旧代际授权都不再有效。

## 1. 三个对象

| 对象 | 作用 | 关键字段 |
|---|---|---|
| Assignment | 一次执行授权的完整快照 | `assignment_id`、`execution_id`、`task_id`、`worker_instance_id`、`attempt`、`fencing_token` |
| Lease | 授权的有效时间窗口 | `lease_id`、`status`、`issued_at`、`expires_at`、`renew_count` |
| FencingToken | 单调递增的执行代际 | 由数据库原子计数生成，旧代际结果一律拒绝 |

`task_id` 标识逻辑任务，跨重试保持不变；`execution_id` 标识单次尝试，每次重排都会更新。Worker 必须按 `execution_id + fencing_token` 去重与校验。

## 2. Assignment 状态

| 状态 | 进入条件 | 后续 |
|---|---|---|
| `PENDING` | 派发后等待 Worker 确认 | 接受 → `ACCEPTED`；拒绝 → `REJECTED`；超时 → `EXPIRED` |
| `ACCEPTED` | Worker 确认并开始执行 | 结果完成 → `COMPLETED`；Lease 过期 → `EXPIRED`；恢复/取消 → `REVOKED` |
| `REJECTED` | Worker 明确拒绝 | 节点按重试策略处理 |
| `EXPIRED` | 接受超时或 Lease 过期 | 节点退回 `READY` 或运行失败 |
| `REVOKED` | 恢复重排、取消或控制终止 | 不再接受该授权的新结果 |
| `COMPLETED` | 结果被接受 | 终态 |

## 3. Lease 状态

| 状态 | 含义 |
|---|---|
| `ACTIVE` | 授权有效，可在窗口内执行与续租 |
| `EXPIRED` | 窗口结束，不得开始新工作或提交新结果 |
| `REVOKED` | 控制面主动撤销，常见于恢复重排与取消 |

Lease 与 Assignment 状态联动：Assignment 撤销或过期时 Lease 同步失效，不能只更新其中一个。

## 4. 接受与拒绝

Worker 收到 `execution.assign` 后必须：

1. 校验 `assignment_id`、`execution_id`、`task_id` 与本地任务一致。
2. 校验 `fencing_token` 是否高于本地已知代际。
3. 在 `accept_deadline_at` 前返回接受或拒绝。
4. 接受后按 `lease.expires_at` 安排续租，建议在有效期 2/3 处发起。

重复接受同一授权应返回相同结论，不创建新的本地执行。

## 5. 续租

续租请求 `execution.lease.renewal` 必须携带：

- `renewal_id`（幂等键）
- `lease_id`、`assignment_id`、`worker_instance_id`
- `fencing_token`
- 请求的到期时间

控制面校验：

| 校验 | 拒绝码 |
|---|---|
| Lease ID 匹配 | `LEASE_MISMATCH` |
| FencingToken 匹配当前代际 | `FENCING_TOKEN_MISMATCH` |
| Worker 拥有该授权 | `WORKER_MISMATCH` |
| Assignment 仍为 `ACCEPTED` | `ASSIGNMENT_NOT_ACTIVE` |
| Lease 仍为 `ACTIVE` | `LEASE_NOT_ACTIVE` |
| Lease 尚未过期 | `LEASE_EXPIRED` |
| 请求到期时间在未来 | `INVALID_REQUESTED_EXPIRY` |

批准后的到期时间不会超过 `now + 5m`（最大续期窗口）；相同 `renewal_id` 重复请求返回同一响应，不重复递增 `renew_count`。响应 `execution.lease.renew` 定向回执给 Worker。

## 6. 过期与撤销

| 事件 | 控制面动作 | 结果 |
|---|---|---|
| 接受超时 | Assignment `EXPIRED`、Lease 过期、节点 `READY` | 重新匹配 |
| Lease 过期 | Assignment `EXPIRED`；节点有额度则 `READY`，否则运行失败 | 旧结果拒绝 |
| 恢复重排 | Assignment `REVOKED`；节点 `READY`；创建新授权 | 新 FencingToken |
| 取消 | 撤销活动授权并下发控制指令 | 运行进入取消流程 |
| 暂停 | 保留授权但停止推进 | 结果完成后进入 `PAUSED` |

过期或撤销不是“尽力而为”：结果校验会拒绝非当前 `execution_id` 或旧 `fencing_token` 的提交，旧 Worker 恢复通信也不能重新获得旧授权。

## 7. 控制指令与代际

`execution.control` 指令必须携带 `assignment_id + fencing_token`：

- `CANCEL`：停止执行并尽快返回结果。
- `PAUSE`：在安全点暂停；控制面等待 ACK/结果后进入 `PAUSED`。
- `RESUME`：恢复暂停的执行。

拒绝、失败或超过 `apply_deadline_at` 未生效时，控制面 fail-closed 终止运行，避免“指令已发但执行面继续跑”的不可控状态。

## 8. 排障要点

| 现象 | 可能原因 |
|---|---|
| 结果被拒绝 | `execution_id` 不匹配、FencingToken 过期、Assignment 已撤销/过期 |
| 续租被拒绝 | Lease 已过期、Worker 不匹配、请求窗口超过上限 |
| 节点反复重排 | Worker 拒绝/失联、Lease 过短、执行超时配置过紧 |
| 暂停一直不生效 | Worker 未返回 ACK/结果，或 `apply_deadline_at` 已过 |

相关：[调度与派发](scheduling.md)、[状态机](state-machine.md)、[恢复与对账](recovery.md)。
