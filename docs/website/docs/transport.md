---
sidebar_label: 传输与消息
description: NeoFlow Transport 端口、Redis Streams 布局、消费语义、执行控制、检查点与恢复消息。
---

# 传输层

**版本**：v1.1  
**状态**：NeoFlow 侧 Redis Streams 适配器已实现；NeoTask 1.x 尚无 NeoFlow consumer/reporter，当前跨面闭环由契约兼容 Worker 替身验证。真实 NeoTask 接入归 v0.2.1 Phase 25。
**契约基线**：HelpenX Shared Contracts 0.3.0  
**执行接口**：HEPX-SC-INT-002

## 1. 边界

传输层只负责把已编码的消息送达对端，不解释业务状态。

- 端口：`application/ports.Transport`，应用与领域不依赖 Redis SDK。
- 适配器：`infrastructure/redisstream`，当前唯一生产适配器。
- 协议结构：以 Shared Contracts Schema 为准；Redis 键名与消费组属于部署配置。
- PostgreSQL 始终是控制状态权威；Redis 只承载消息，不承载执行授权。

新增 MQ、RPC 或 HTTP 适配器时，只需实现同一端口，业务用例与消息处理保持不变。

## 2. 端口

```go
type Transport interface {
    Publish(ctx context.Context, topic string, envelope Envelope) error
    Subscribe(ctx context.Context, subscription Subscription, handler Handler) error
    Capabilities() Capabilities
    Close(ctx context.Context) error
}
```

`Envelope` 包含 `MessageID`、`Type`、`Subject`、`Payload` 与 `Headers`。业务字段全部在 `Payload`，且必须通过 Schema 校验。`Capabilities` 暴露顺序、投递语义与最大载荷，便于后续调度策略降级。

## 3. Redis Streams 布局

物理键：`{prefix}:{environment}:{topic}`。

| Topic | Stream 键示例 | 方向 | 当前用途 |
|---|---|---|---|
| `in:runtime.register` | `neoflow:development:in:runtime.register` | NeoTask → NeoFlow | 运行时注册 |
| `in:runtime.heartbeat` | `neoflow:development:in:runtime.heartbeat` | NeoTask → NeoFlow | 心跳与注销 |
| `in:runtime.inventory` | `neoflow:development:in:runtime.inventory` | NeoTask → NeoFlow | 执行状态清单 (execution.inventory.reported) |
| `out:heartbeat.acknowledgement` | `neoflow:development:out:heartbeat.acknowledgement` | NeoFlow → NeoTask | 心跳确认 |
| `out:execution.assign.<worker_instance_id>` | `neoflow:development:out:execution.assign.w-1` | NeoFlow → Worker | 定向执行授权派发 |
| `out:execution.control.<worker_instance_id>` | `neoflow:development:out:execution.control.w-1` | NeoFlow → Worker | 取消等控制指令，携带 assignment_id + fencing_token |
| `in:execution.assignment` | `neoflow:development:in:execution.assignment` | Worker → NeoFlow | 授权接受/拒绝 |
| `in:execution.progress` | `neoflow:development:in:execution.progress` | Worker → NeoFlow | 执行进度、阶段与消息 |
| `in:execution.result` | `neoflow:development:in:execution.result` | Worker → NeoFlow | 执行成功/失败结果与沙箱证明 |
| `in:execution.control` | `neoflow:development:in:execution.control` | Worker → NeoFlow | 控制确认 (control.acknowledgement) 与最终结果 (control.result) |
| `in:execution.checkpoint` | `neoflow:development:in:execution.checkpoint` | Worker → NeoFlow | 检查点引用上报 (execution.checkpoint.persisted) |
| `out:execution.checkpoint.acknowledgement.<worker_instance_id>` | `neoflow:development:out:execution.checkpoint.acknowledgement.w-1` | NeoFlow → Worker | 检查点确认 (execution.checkpoint.acknowledged)，接受或带稳定错误拒绝 |
| `in:execution.recovery` | `neoflow:development:in:execution.recovery` | Worker → NeoFlow | 恢复请求 (execution.recovery.requested) |
| `out:execution.recovery.decision.<worker_instance_id>` | `neoflow:development:out:execution.recovery.decision.w-1` | NeoFlow → Worker | 恢复决策 (execution.recovery.decided / execution.recovery.aborted) |
| `in:execution.lease.renewal` | `neoflow:development:in:execution.lease.renewal` | Worker → NeoFlow | 租约续期请求 (execution.lease.renewal) |
| `out:execution.lease.renew.<worker_instance_id>` | `neoflow:development:out:execution.lease.renew.w-1` | NeoFlow → Worker | 续期后的 Lease 或稳定 error (execution.lease.renew) |
| `out:workflow.events` | `neoflow:development:out:workflow.events` | NeoFlow 内部 | 工作流状态事件 |
| `dlq` | `neoflow:development:dlq` | NeoFlow 内部 | 重投耗尽或永久非法消息 |

Stream 条目字段：

| 字段 | 必填 | 说明 |
|---|---|---|
| `message_id` | 是 | 幂等键；注册取 `registration_id`，心跳取 `heartbeat_id` |
| `message_type` | 是 | 如 `runtime.register`、`runtime.heartbeat` |
| `subject` | 否 | 关联实例标识 |
| `payload` | 是 | Shared Contracts JSON 文档 |
| `headers` | 否 | JSON 对象，承载 Trace 等传输元数据 |

## 4. 消费语义

1. `XGROUP CREATE` 从 `0` 开始，启动后可补消费积压消息。
2. `XREADGROUP` 阻塞读取，成功后执行消息处理。
3. 处理成功才 `XACK`；业务失败保留在 Pending List，等待重投。
4. 超过 `claim_min_idle` 的 Pending 由 `XAUTOCLAIM` 回收。
5. 投递次数超过 `max_deliveries` 进入死信流；`ErrInvalidMessage` 立即进入死信。
6. 消费成功后写入 `inbox_messages`，按 `message_id` 去重；失败消息不写 Inbox。

投递语义为 **at-least-once**，不保证顺序。业务处理必须幂等：注册按 `registration_id` 幂等，心跳按 `sequence` 单调丢弃旧消息，进度按 `sequence` 丢弃旧值，授权确认与结果按 `assignment_id` / FencingToken 拒绝陈旧消息。

## 5. 注册与心跳流程

注册与心跳由执行面适配器发送；NeoTask 1.x 原生 NodeManager 的 Redis hash 格式不兼容此协议，必须经 v0.2.1 bridge 转换。

```mermaid
sequenceDiagram
    participant NT as NeoTask bridge
    participant R as Redis Streams
    participant NF as NeoFlow
    NT->>R: XADD in:runtime.register
    R->>NF: XREADGROUP
    NF->>NF: Schema 校验、注册实例、写 Inbox、XACK
    loop 周期心跳
        NT->>R: XADD in:runtime.heartbeat
        R->>NF: XREADGROUP
        NF->>NF: 校验注册与序号、更新实例
        NF->>R: XADD out:heartbeat.acknowledgement
        NF->>NF: 写 Inbox、XACK
    end
```

注册没有独立响应；执行面通过后续心跳的 `RECEIVED` / `REJECTED` 确认注册是否生效。心跳 `sequence` 不大于已处理值时不更新状态，但仍返回 `RECEIVED`。

## 6. 配置

| 变量 | 默认值 | 说明 |
|---|---|---|
| `NEOFLOW_REDIS_URL` | 空 | `redis://` 或 `rediss://`，为空时禁用传输 |
| `NEOFLOW_REDIS_PREFIX` | `neoflow` | 键前缀 |
| `NEOFLOW_REDIS_CONSUMER_GROUP` | `neoflow` | 消费组名 |
| `NEOFLOW_REDIS_CONSUMER_NAME` | 主机名-进程号 | 消费者名，多副本部署时必须唯一 |
| `NEOFLOW_REDIS_POOL_SIZE` | `10` | 连接池大小 |
| `NEOFLOW_REDIS_CLAIM_MIN_IDLE` | `30s` | Pending 回收空闲阈值 |
| `NEOFLOW_REDIS_READ_BLOCK` | `5s` | 阻塞读取时长 |
| `NEOFLOW_REDIS_STREAM_MAX_LEN` | `10000` | Stream 近似最大长度 |
| `NEOFLOW_REDIS_DELIVERY_BATCH` | `16` | 单次读取/回收批量 |
| `NEOFLOW_REDIS_MAX_DELIVERIES` | `5` | 超过后进入死信 |

启用 Redis 传输必须同时配置 `NEOFLOW_DB_DSN`，因为实例注册与 Inbox 去重依赖 PostgreSQL。Redis 连通性纳入 `/readyz`；Redis 不可用时进程不退出，消费循环退避重连，恢复后继续消费。

## 7. 扩展其他传输
1. 在 `internal/infrastructure/` 新增适配器并实现 `ports.Transport`。
2. 保持 `Envelope` 与 Shared Contracts 不变；只映射逻辑 Topic 到物理资源。
3. 通过配置选择适配器，不得在应用服务中判断适配器类型。
4. 复用 `messaging.WithInbox` 与业务 Handler，保证幂等语义一致。
5. 使用同一套一致性测试：重复投递、ACK 丢失、重试、死信、关闭与重连。

## 8. 跨面接入与当前未覆盖

- **NeoTask 接入未完成**：NeoTask 1.x 只有本地 TaskPool/EventBus，没有 NeoFlow consumer/reporter；其 `task.*` 线协议不等同于 Shared Contracts。v0.2.1 需新增 TaskConsumer/EventReporter 或独立 bridge，并做 assignment/task/event 映射。
- **Capability Advertisement 独立消息**：契约消息目录尚无对应 message type，暂不实现。
- **Lease 续租**：`in:execution.lease.renewal` 校验 lease、assignment、FencingToken 与 Worker；批准后按最大续期窗口延长 Lease，`renewal_id` 幂等，响应 `execution.lease.renew` 定向回执。契约请求消息类型目前位于 Unreleased，NeoFlow 与本地 Community 视图已同步。
- **取消/暂停/恢复控制通道**：CANCEL/PAUSE/RESUME 指令携带 `apply_deadline_at`；ACK/结果写入 control_requests。PAUSE/RESUME 被拒绝、失败或超过生效截止时，控制面按 fail-closed 终止运行，避免停留在 PAUSING/RUNNING 不一致状态；PAUSE 结果完成后运行进入 PAUSED。
- **Checkpoint 上报/确认**：`in:execution.checkpoint` 消费检查点引用，校验授权代际、租约、运行代际与单调序号；确认经 Outbox 定向回执，重复上报返回相同结论。稳定拒绝码：`EXECUTION_MISMATCH`、`FENCING_TOKEN_MISMATCH`、`ASSIGNMENT_NOT_ACTIVE`、`LEASE_EXPIRED`、`EXECUTION_NOT_RUNNING`、`CHECKPOINT_CONFLICT`、`CHECKPOINT_STALE`。重排派发的 `task.recovery_context` 携带最近检查点引用。
- **Recovery 请求/决策**：`in:execution.recovery` 记录恢复请求、ReplaySafety 与审计记录；终态执行返回 `ABORT`；Agent 声明 `SAFE`、尝试次数未耗尽且存在可用 Worker 时撤销旧授权、退回 READY 并创建新 Assignment/FencingToken，返回携带新代际的 `REQUEUE`，否则安全转 `MANUAL`，决策经 Outbox 定向下发。恢复上下文加载待补。
- **心跳超时对账**：Worker 心跳过期后标记 `UNAVAILABLE`，并对其已接受授权逐条发起 `WORKER_UNREACHABLE` 恢复决策；SAFE 且存在可用 Worker 时自动重排，其余转人工。请求标识由授权派生，重复对账复用既有记录。
- **执行状态清单对账**：消费 `in:runtime.inventory`，将 Worker 本地在途/未确认终态执行与活动授权比对。清单缺失的授权按 ReplaySafety 重排或转人工；终态或代际冲突只转人工，不自动重放。
- **实例健康**：心跳过期后实例被标记为 `UNAVAILABLE` 并停止新派发；重新注册并上报新心跳后恢复。活动授权的清理仍由 Lease 过期扫描负责。
- **Worker/Task 版本**：心跳和结果尚无 worker_version/task_type_version；v0.4。
- **Outbox Dispatcher**：当前单控制面轮询投递；多实例抢占需增加行级锁定或所有权租约。
- **Redis 缓存层**：心跳/能力快照目前以进程内 TTL 缓存为主，尚未接入 Redis 缓存。