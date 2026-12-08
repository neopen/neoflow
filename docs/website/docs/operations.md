---
sidebar_label: 运维手册
description: NeoFlow 探针、指标、日志、后台循环、故障处置、死信重放与关闭流程。
---

# 运维手册

**版本**：v1.2
**适用**：v0.3 单控制面部署。已提供基础 Prometheus 指标；分布式追踪与审计尚未实现。

## 1. 探针语义

| 探针 | 端点 | 判定 | 失败动作 |
|---|---|---|---|
| 存活 | `GET /healthz` | 进程能响应即 200 | 连续失败由编排系统重启容器 |
| 就绪 | `GET /readyz` | 所有检查通过才 200，否则 503 | 从负载均衡摘除，不重启 |

就绪检查项：

- `contracts`：Schema 注册数量大于 0。

## 2. 指标

`GET /metrics` 以 Prometheus 文本格式输出进程内累计指标：

| 指标 | 含义 |
|---|---|
| `neoflow_outbox_publish_attempts_total` | Outbox 消息交给传输层的次数，失败也计入 |
| `neoflow_outbox_publish_succeeded_total` | 成功标记为已发布的消息数 |
| `neoflow_outbox_publish_retries_total` | 写入退避重试的消息数 |
| `neoflow_outbox_publish_dead_lettered_total` | 达到最大尝试次数并进入死信的消息数 |

指标在进程重启后归零；多副本部署时按实例抓取后聚合。重试与死信持续增长时，结合 `worker reconciled after heartbeat expiry`、`publish outbox message` 日志与 `outbox list` 排查。
- `database`：连接池 Ping，仅在配置 DSN 时存在。
- `redis`：Redis Ping，仅在配置 `NEOFLOW_REDIS_URL` 时存在。

不可用依赖不应导致进程退出；就绪失败只表示暂不接流量。Redis 不可达时注册/心跳消息暂时堆积在 Stream，恢复后由消费者继续拉取。

## 3. 日志

输出为 stdout 上的 JSON，字段固定：

| 字段 | 说明 |
|---|---|
| `time` | 时间戳 |
| `level` | 日志级别 |
| `msg` | 消息 |
| `service` | 固定为 `neoflow` |
| `env` | 运行环境标签 |

请求日志附加 `method`、`path`、`status`、`duration_ms`；panic 日志附加 `panic`、`stack`。

常用查询：

```bash
# 5xx 请求
docker logs neoflow 2>&1 | jq 'select(.status >= 500)'
# panic
docker logs neoflow 2>&1 | jq 'select(.msg == "panic recovered")'
# 慢请求
docker logs neoflow 2>&1 | jq 'select(.duration_ms > 1000)'
```

日志不记录请求体、DSN 或凭据。新增日志时不得写入秘密材料。

## 4. 启动失败排查

| 现象 | 可能原因 | 处理 |
|---|---|---|
| 进程立即退出，日志含配置错误 | YAML 未知字段、非法时长、非法日志级别、连接数越界 | 对照 `configs/config.example.yaml` 修正 |
| 进程立即退出，日志含契约错误 | `NEOFLOW_CONTRACTS_DIR` 不存在、无 `*.schema.json`、Schema 编译失败 | 确认目录挂载与契约仓库版本 |
| 进程启动但 `/readyz` 503 | 数据库或 Redis 不可达、契约检查失败 | 查看 `checks[].error` |
| 日志含 `redis transport requires a database dsn` | 配置了 `NEOFLOW_REDIS_URL` 但缺少 DSN | 补齐 `NEOFLOW_DB_DSN`，或移除 Redis 配置 |
| 404 且带 JSON 错误体 | 路径或方法不匹配 | 使用 `GET` 与已注册路径 |

启动失败属于快速失败设计，不做降级重试。

## 5. 运行时故障

| 场景 | 观察 | 处置 |
|---|---|---|
| 数据库短暂中断 | `/readyz` 503，`database` 检查报错；进程存活 | 恢复数据库后自动恢复就绪 |
| Redis 短暂中断 | `/readyz` 503，`redis` 检查报错；消费循环退避重连 | 恢复 Redis 后自动继续消费，无需重启 |
| 消费积压 | Stream 长度增长、Pending 条目增多 | 扩容消费者或提高 `delivery_batch`；先确认下游数据库无慢查询 |
| 调度循环失败 | 日志 `scheduler dispatch failed` | 检查数据库连接与 READY 节点/Worker 数据；循环每秒重试 |
| 接受超时扫描失败 | 日志 `assignment expiry scan failed` | 检查数据库连接；恢复后自动继续扫描 |
| 活动 Lease 过期扫描失败 | 日志 `lease expiry scan failed` | 检查数据库连接；恢复后自动继续扫描 |
| 活动 Lease 过期 | 日志 `lease expired; node requeued` 或 `lease expired; node exhausted attempts` | 有重试额度节点自动退回 READY；额度耗尽则运行失败，需按恢复流程处理 |
| 心跳过期 | 日志 `workers marked unavailable after heartbeat expiry` 与 `worker reconciled after heartbeat expiry` | 已接受授权按 ReplaySafety 自动重排或转人工；查看 `manual`/`failed` 计数与恢复记录 |
| 执行状态清单对账 | 日志 `execution inventory reconciled` | 查看 `missing`/`terminal`/`mismatched`/`requeued`/`manual` 计数；终态与代际冲突需人工核对待处理结果 |
| Outbox 投递失败 | 日志 `publish outbox message`；消息进入退避或 `dead_lettered_at` | 检查 Redis 与目标 Topic；修复后按 `next_attempt_at` 自动重试，死信需人工重放 |
| 节点长期不就绪 | 节点 `PENDING`/`READY` 不推进 | 查看能力匹配、Worker 心跳与容量、`available_at` 是否已到 |
| 执行证明校验失败 | 运行进入 `FAILED`，`rejection_code` 为 `SANDBOX_ATTESTATION_INVALID` | 检查 Worker 沙箱配置与策略摘要，禁止降级重试 |
| 消息反复失败进入死信 | `dlq` Stream 出现记录，含 `failure_reason` | 查看原因后修复 Handler 或数据，再人工重投 |
| 契约目录被卸载 | 启动期已加载进内存，运行期不受影响 | 重新部署时确保挂载 |
| 持续 5xx | 日志 `internal_error` 或 panic 堆栈 | 保留日志与版本号，回滚或修复 |
| 关闭缓慢 | 在途请求超过 `NEOFLOW_SHUTDOWN_TIMEOUT` | 提高终止宽限期或关闭超时 |

Redis 键布局为 `{prefix}:{environment}:{topic}`，死信为 `{prefix}:{environment}:dlq`。常用排查命令：

```bash
# 各主题积压长度
redis-cli XLEN neoflow:production:in:runtime.register
redis-cli XLEN neoflow:production:in:runtime.heartbeat
redis-cli XLEN neoflow:production:in:execution.assignment
redis-cli XLEN neoflow:production:in:execution.progress
redis-cli XLEN neoflow:production:in:execution.result
# 消费者组 Pending 概况
redis-cli XPENDING neoflow:production:in:runtime.heartbeat neoflow
# 死信内容
redis-cli XRANGE neoflow:production:dlq - + COUNT 20
```

控制面后台循环均以 1 秒间隔运行：调度派发、Assignment 接受超时扫描、活动 Lease 过期扫描、Outbox 投递。循环失败只记录告警并下一轮重试，不退出进程。Outbox 单条失败按指数退避，超过上限进入死信，不阻断同批其他消息。

### Outbox 死信人工重放

先列出死信，确认失败原因与目标 Topic：

```bash
go run ./cmd/neoflow outbox list --limit 50
```

修复 Redis、Topic 或消息数据后，按消息 ID 重放，或按时间顺序批量重放：

```bash
go run ./cmd/neoflow outbox replay --ids <id-1>,<id-2>
go run ./cmd/neoflow outbox replay --all --limit 100
```

重放会把 `attempts` 归零、`next_attempt_at` 置为当前时间并清空 `last_error` / `dead_lettered_at`，随后由 Outbox 投递循环按正常退避重新投递。重放只对未发布且仍处于死信状态的消息生效，重复执行返回 0；命令需要数据库 DSN，且不修改已发布消息。

Redis 只承担传输与缓存，权威状态始终以 PostgreSQL 为准；不要从 Redis 数据推导执行授权或任务状态。

## 6. 优雅关闭

发送 SIGTERM 后：

1. 取消运行上下文，停止消费循环、调度循环、接受超时扫描、活动 Lease 过期扫描与 Outbox 投递；在途消息处理完再退出循环，未 XACK 的消息保持 Pending，由重启后的消费者 reclaim。
2. HTTP 停止接收新连接。
3. 在 `NEOFLOW_SHUTDOWN_TIMEOUT` 内等待在途请求。
4. 关闭 Redis 客户端。
5. 关闭数据库连接池。
6. 进程退出。

编排系统的 termination grace period 必须大于关闭超时，例如关闭 10s 时设置宽限期 30s。若关闭时仍有未提交事务，消息不会被标记为已处理，重启后会重投并依赖 Inbox 去重。

## 7. 配置变更

- 修改环境变量或 YAML 后必须重启进程，当前不支持热加载。
- 变更契约目录内容同样需要重启，Registry 在启动时一次性加载。
- 生产变更前先在预发验证 `/readyz` 与 `/version` 的 `contract_schemas` 数量。

## 8. 升级与回滚

1. 构建带版本号的镜像，确认 `/version` 输出正确。
2. 单实例部署直接替换容器；数据库迁移必须先执行向后兼容迁移，再滚动应用。
3. 回滚使用上一版本镜像；若已执行不可逆迁移，需按迁移预案处理。

## 9. 当前可观测性缺口

- 指标覆盖有限：仅 Outbox 投递计数，缺少请求量、就绪失败次数、调度/恢复/消费组积压等指标。
- 无分布式追踪：跨 NeoFlow / NeoTask 的链路无法关联。
- 无审计日志：状态变更审计依赖未来的 `audit_logs`。

以上在 Phase 16 落地。在此之前，排障以结构化日志、探针与基础指标为主要依据。
