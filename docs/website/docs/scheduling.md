---
sidebar_label: 调度与派发
description: NeoFlow READY 队列、优先级、Worker 能力/容量/沙箱匹配、派发事务、接受超时与重试退避。
---

# 调度与派发

调度器只做一件事：把 `READY` 节点匹配到满足约束的 Worker，并在同一事务内创建执行授权与 Outbox 消息。它不推进 DAG、不执行任务，也不修改业务结果。

## 1. 默认参数

| 参数 | 默认值 | 作用 |
|---|---|---|
| 调度间隔 | 1s | 后台 `DispatchOnce` 轮询频率 |
| 单批扫描 | 50 | 单轮最多处理的 READY 节点数 |
| 单 Worker 并发 | 1 | 每个 Worker 同时可持有的活动授权上限 |
| Lease TTL | 5m | 新授权的初始租约有效期 |
| 接受超时 | 1m | 派发后等待 Worker ACK 的截止时间 |
| 默认任务超时 | 10m | 节点未声明 `timeout` 时的执行上限 |
| Worker 快照缓存 | 5s | 调度视图缓存时间，降低重复查询 |

这些参数当前由代码默认值提供，尚未开放为环境变量；修改需要调整调度器选项并重新构建。

## 2. READY 队列与优先级

节点在上游全部成功、且未超过重试退避时间后进入 `READY`。调度按以下顺序选择：

1. `priority` 升序（`0` 最高，`100` 最低）。
2. 同优先级按 `available_at`（可派发时间）升序。
3. 再按稳定标识排序，保证多副本下行为可复现。

运行快照保存节点优先级，后续修改定义不会改变已启动运行的顺序。

## 3. Worker 匹配硬条件

候选 Worker 必须同时满足：

| 条件 | 说明 |
|---|---|
| 运行状态 | 所属 Run 为 `RUNNING` |
| Worker 状态 | `READY` 或 `BUSY`；`DRAINING`、`UNAVAILABLE`、`STOPPED` 不接单 |
| 注册有效 | 心跳未过期，`ExpiresAt` 晚于当前时间 |
| 能力匹配 | 能力广告包含节点 `taskType`；节点声明 `agent` 时还必须匹配 Agent ID |
| 沙箱匹配 | 节点存在 `sandboxPolicy` 时，Worker 的 `sandbox_support` 必须覆盖隔离强度、网络、文件系统、凭证与资源上限 |
| 容量 | `max(数据库活动授权数, 心跳上报 active+queued)` 小于单 Worker 并发上限 |

没有候选时节点保持 `READY`，下一轮继续尝试；不会把节点标记为失败。

## 4. 选择策略

在满足硬条件的 Worker 中：

1. 选择当前负载最低者。
2. 负载相同优先 `READY` 而非 `BUSY`。
3. 仍相同则按 `worker_instance_id` 字典序，保证确定性。

容量计算取数据库活动授权数与 Worker 心跳上报负载的较大值，避免“数据库已释放但实例仍忙”或“实例上报滞后”导致超卖。

## 5. 派发事务

一次派发在单个数据库事务内完成：

1. 重新读取节点，确认仍为 `READY`、Run 仍为 `RUNNING`。
2. 节点进入 `RUNNING`，`attempt` 加一。
3. 通过 `fencing_counters` 原子自增获取新的 FencingToken。
4. 创建 Assignment 与 Lease（`PENDING` / `ACTIVE`）。
5. 写入 `execution.assign` Outbox 消息，定向到目标 Worker。
6. 提交后由 Outbox 投递到 Redis Streams。

任一步失败整体回滚；不会出现“节点已 RUNNING 但没有授权”或“授权已创建但节点未更新”的半状态。

## 6. 接受、拒绝与超时

- Worker 接受后 Assignment 进入 `ACCEPTED`，Lease 保持 `ACTIVE`。
- Worker 拒绝后 Assignment 进入 `REJECTED`，节点按重试策略处理。
- 超过 `accept_deadline_at` 未确认：Assignment 进入 `EXPIRED`、Lease 过期，节点退回 `READY` 重新匹配。
- 接受超时不是任务失败；只有尝试次数耗尽或执行失败才终止运行。

## 7. 重试与退避

| 触发 | 处理 |
|---|---|
| Worker 拒绝 | 节点在剩余尝试次数内退回 `READY`，按节点退避等待 |
| Lease 过期 | 节点返回 `READY` 并按退避重新派发；额度耗尽则运行失败 |
| 执行失败 | 结果校验通过后按 `maxAttempts` 决定重排或失败 |
| 节点超时 | 节点进入 `TIMED_OUT` 并终止运行，不做无限重试 |
| 心跳失联 | 标记 Worker `UNAVAILABLE`，对已接受授权执行恢复决策 |

重试会创建新的 Assignment、Lease 与更高 FencingToken；旧代际结果不会覆盖新执行。

## 8. 可观测与排障

- 日志：`nodes assigned`、`sandbox admission denied`、`assignments expired before acknowledgement`、`stale leases expired`。
- 指标：当前 `/metrics` 覆盖 Outbox 投递；调度/积压指标待后续版本。
- 常见“节点不派发”：
  1. 没有 Worker 注册或心跳过期。
  2. 能力广告缺少 `taskType` 或 Agent 不匹配。
  3. 沙箱能力不覆盖策略。
  4. 容量已满（数据库授权或心跳负载）。
  5. 节点仍在退避窗口内。

相关：[工作流定义](workflow-definition.md)、[执行授权](execution-authorization.md)、[运维手册](operations.md)。
