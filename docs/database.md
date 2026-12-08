---
sidebar_label: 数据库设计
description: PostgreSQL 权威状态、表结构、Outbox/Inbox、并发控制、迁移与后续数据模型。
---

# 数据库设计

**版本**：v1.1
**数据库**：PostgreSQL  
**当前状态**：迁移 `0001`–`0015` 已落地，覆盖定义、运行、节点执行（含开始时间）、授权/租约、Worker 注册、Outbox/Inbox、沙箱字段、优先级、进度、Outbox 重试/死信、控制请求（含生效截止）、检查点引用、恢复记录（含 ReplaySafety）与租约续期记录；人工介入、审计以及 v0.4 的运行输入/结果、事件史、定时器、Incident 与策略决策等表仍待后续迁移补充。

## 1. 权威存储原则

- PostgreSQL 是 Workflow、Execution、Assignment、Lease、Recovery 等核心状态的唯一权威来源。
- Redis 承担任务/事件传输、缓存、非权威调度索引、限流与可重建数据，不得作为执行授权的唯一依据。
- 内存适配器（`internal/infrastructure/memory`）仅用于测试与本地开发，不参与生产装配。

## 2. 已落地的表

由 `migrations/0001`–`0014` 创建并演进：

| 表 | 用途 | 关键约束与字段 |
|---|---|---|
| `workflows` | 工作流定义与元数据 | PK `id`；`tenant_id` 索引；`revision` 乐观锁 |
| `workflow_versions` | 不可变定义版本 | 唯一 `workflow_id, version` |
| `workflow_nodes` | 节点定义 | 唯一 `workflow_version_id, node_id`；含 `execution_trust`、`sandbox_policy`、`priority`、`timeout_ms`、`max_attempts`、`retry_backoff_ms` |
| `node_dependencies` | 节点依赖边 | 复合唯一，禁止自环 |
| `workflow_runs` | 运行实例 | PK `id`；`workflow_id` 外键；同一工作流至多一个活动运行（部分唯一索引） |
| `node_executions` | 节点运行实例 | 唯一 `run_id, node_id`；`revision` 乐观锁；含信任/沙箱、优先级、超时/重试、`started_at`、`available_at` 与 `progress_*` |
| `assignments` | 执行授权 | 部分唯一：同一 `node_execution_id` 至多一个 PENDING/ACCEPTED 授权；含 `accept_deadline_at`、信任/沙箱 |
| `leases` | 租约 | FK `assignment_id`（唯一）；`status, expires_at` 索引 |
| `fencing_counters` | 授权代际 | PK `scope_id`；数据库原子自增 |
| `worker_instances` | 实例注册与心跳 | PK `worker_instance_id`；`registration_id` 唯一；含 `sandbox_support`、活跃/排队执行数 |
| `outbox_messages` | 事务性 Outbox | `published_at IS NULL` 部分索引；`attempts`、`next_attempt_at`、`last_error`、`dead_lettered_at` 支持重试与死信 |
| `control_requests` | 控制命令跟踪 | `control_id` 主键；`run_id,status` 与 `assignment_id` 索引；`apply_deadline_at` 支持超时扫描；记录 ACK/结果与 revision |
| `execution_checkpoints` | 检查点引用 | `checkpoint_id` 主键；唯一 `execution_id, sequence`；关联授权、节点执行与运行；只追加不修改 |
| `lease_renewals` | 租约续期幂等记录 | `renewal_id` 主键；关联 assignment；保存请求/批准到期、续期计数与响应载荷 |
| `recovery_records` | 恢复决策审计 | `recovery_id` 主键；唯一 `request_id`、`decision_id`；记录原因、决策、状态、`replay_safety`、旧/新代际与时间 |
| `inbox_messages` | 消息去重 | 唯一 `message_id` |

后续迁移计划补充：

| 表 | 用途 |
|---|---|
| `worker_capabilities` | 细粒度能力声明 |
| `resource_reports` | 资源报告（可按时间分区） |
| `workflow_run_inputs` | 运行输入参数快照 |
| `node_results` | 节点结果：小 JSON + Artifact 引用与大小限制 |
| `run_events` | 运行事件时间线，仅追加；用于诊断、审计与状态重建 |
| `workflow_timers` | 持久化定时器：超时、SLA、延迟重试与人工等待 |
| `incidents` | Incident：毒消息、不可重放、待人工处理的失败 |
| `worker_versions` | Worker/任务类型实现版本与兼容矩阵 |
| `human_interactions` | 人工介入 |
| `artifacts` | 产物引用，只存引用与元数据 |
| `domain_events` | 领域事件记录，仅追加；用于跨服务集成，不是运行时间线 |
| `audit_logs` | 审计，仅追加；v0.9 增加哈希链/WORM 导出 |
| `policy_decisions` | 策略引擎决策留痕（v0.9） |

`run_events` 与 `domain_events` 职责不同：前者面向单次运行的时间线与重建，后者面向跨服务集成事件；不得用同一张表混合两类语义。

## 3. Outbox

应用层已定义端口：

```go
type OutboxMessage struct {
    ID          string
    Type        string
    Topic       string
    SubjectType string
    SubjectID   string
    OccurredAt  time.Time
    Payload     json.RawMessage
}
```

落表要求：

- 与业务更新处于同一事务；事务提交前不得投递。
- 投递器按 `SELECT ... FOR UPDATE SKIP LOCKED` 批量抢占，发送成功后写 `published_at`。
- 至少一次投递；消费端必须幂等。
- 单条投递失败按指数退避重试；超过上限进入死信，`next_attempt_at` 控制下次可投递时间。
- 死信不阻断同批其他消息；重放必须显式操作并保留审计。
- 多实例部署时依赖行锁抢占，不得使用进程内队列作为唯一来源。
- 保留清理策略，避免无限增长；清理必须在审计保留期之后。

## 4. 并发控制

| 场景 | 机制 |
|---|---|
| 聚合更新 | `revision` 乐观锁，冲突返回 `ErrRevisionConflict` |
| 唯一授权 | Assignment 部分唯一索引 + 状态条件更新 |
| FencingToken | `UPDATE fencing_counters SET value = value + 1 WHERE scope_id = $1 RETURNING value` |
| Outbox 投递 | `FOR UPDATE SKIP LOCKED` |
| 心跳更新 | 序号单调丢弃旧消息，更新携带期望 `revision`，冲突即失败 |

FencingToken 必须来自数据库原子操作，不得使用本地计数器，进程重启后不得回退。

## 5. 迁移策略

- 迁移文件按版本号顺序执行，只前进不回滚；修复通过新增迁移完成。
- 每个迁移在单事务内执行，DDL 与数据修复分开。
- 命名：`migrations/0001_init_workflows.up.sql` 与对应 `.down.sql`（down 仅用于本地）。
- 采用 `golang-migrate`，版本固定于 `go.mod`；迁移脚本通过 `//go:embed` 随二进制分发。
- 通过 `neoflow migrate` 子命令显式执行，服务启动不自动迁移；CI 在 PostgreSQL 服务上验证迁移可重复执行。
- 生产环境不得手工建表；结构变更一律新增迁移。

## 6. 性能与索引

- 主键使用 UUIDv7（时间有序），减少 B-tree 页分裂并提升范围扫描局部性。
- 高频查询按 `tenant_id`、`status`、`created_at` 建复合索引。
- READY 队列按 `priority DESC, available_at, created_at` 排序；高负载下建议补充 `(state, available_at, priority)` 部分索引，不以当前数据量提前添加。
- 大 payload 不入主表，使用 `result_ref` / Artifact 引用。
- 上线前用 `EXPLAIN (ANALYZE, BUFFERS)` 验证关键查询，不以猜测添加索引。

## 7. 备份与恢复

Phase 17 落地：定期全量备份 + WAL 归档，恢复演练记录在 `docs/operations.md`。当前阶段不提供生产备份承诺。
