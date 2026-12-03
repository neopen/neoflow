# 数据库设计

**版本**：v1.0  
**数据库**：PostgreSQL  
**当前状态**：连接池、就绪检查与迁移执行器（NF-007）已实现；已落地 `workflows`、`workflow_versions`、`workflow_nodes`、`node_dependencies`、`workflow_runs`、`node_executions`、`assignments`、`leases`、`fencing_counters`、`outbox_messages`、`inbox_messages`、`worker_instances`，其余按 Phase 2/3 任务以新增迁移补充。

## 1. 权威存储原则

- PostgreSQL 是 Workflow、Execution、Assignment、Lease、Recovery 等核心状态的唯一权威来源。
- Redis 承担任务/事件传输、缓存、非权威调度索引、限流与可重建数据，不得作为执行授权的唯一依据。
- 内存适配器（`internal/infrastructure/memory`）仅用于测试与本地开发，不参与生产装配。

## 2. 规划中的表

下表来自 [development-plan.md](development-plan.md) 第 13 节，按 Phase 1 逐步落地；落表前以领域模型最终定稿为准。

| 表 | 用途 | 关键约束 |
|---|---|---|
| `workflows` | 工作流定义与元数据 | PK `id`；`tenant_id` 索引；`revision` 乐观锁 |
| `workflow_versions` | 不可变定义版本 | 唯一 `workflow_id, version` |
| `workflow_runs` | 运行实例 | PK `id`；`workflow_id` 外键；同一工作流至多一个活动运行（部分唯一索引） |
| `workflow_nodes` | 节点定义 | 唯一 `workflow_version_id, node_id` |
| `node_dependencies` | 节点依赖边 | 复合唯一，禁止自环 |
| `node_executions` | 节点运行实例 | PK `id`；`run_id` 外键；唯一 `run_id, node_id`；`revision` 乐观锁 |
| `assignments` | 执行授权 | 部分唯一：同一 `node_execution_id` 至多一个有效授权 |
| `leases` | 租约 | FK `assignment_id`；`expires_at` 索引 |
| `fencing_counters` | 授权代际 | PK `scope_id`；原子自增 |
| `neotask_instances` | 实例注册 | PK `instance_id`；`heartbeat_at` 索引 |
| `worker_capabilities` | 能力声明 | FK `instance_id` |
| `resource_reports` | 资源报告 | 按时间分区可后置 |
| `checkpoints` | Checkpoint 引用 | FK `node_execution_id` |
| `recovery_records` | 恢复审计 | PK `recovery_id` |
| `human_interactions` | 人工介入 | `status`、`deadline_at` 索引 |
| `artifacts` | 产物引用 | 只存引用与元数据 |
| `domain_events` | 领域事件记录 | 仅追加 |
| `outbox_messages` | 事务性 Outbox | `published_at IS NULL` 部分索引 |
| `inbox_messages` | 消息去重 | 唯一 `message_id` |
| `audit_logs` | 审计 | 仅追加 |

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
- 多实例部署时依赖行锁抢占，不得使用进程内队列作为唯一来源。
- 保留清理策略，避免无限增长；清理必须在审计保留期之后。

## 4. 并发控制

| 场景 | 机制 |
|---|---|
| 聚合更新 | `revision` 乐观锁，冲突返回 `ErrRevisionConflict` |
| 唯一授权 | Assignment 部分唯一索引 + 状态条件更新 |
| FencingToken | `UPDATE fencing_counters SET value = value + 1 WHERE scope_id = $1 RETURNING value` |
| Outbox 投递 | `FOR UPDATE SKIP LOCKED` |
| 心跳更新 | 直接覆盖时间戳，不做 revision 校验 |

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
- READY 队列与超时扫描在 Phase 5 / 9 落地时建立部分索引，例如 `WHERE status = 'READY'`。
- 大 payload 不入主表，使用 `result_ref` / Artifact 引用。
- 上线前用 `EXPLAIN (ANALYZE, BUFFERS)` 验证关键查询，不以猜测添加索引。

## 7. 备份与恢复

Phase 17 落地：定期全量备份 + WAL 归档，恢复演练记录在 `docs/operations.md`。当前阶段不提供生产备份承诺。
