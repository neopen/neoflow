# NeoTask ↔ 编排服务通信与数据协议

> **已废弃（Superseded）**：本文件是早期 Redis 专用草案，不再是 NeoFlow 与 NeoTask 的权威接口。
> 权威执行接口见 [`helpenx-shared-contracts/docs/integration/neoflow-neotask-protocol.md`](https://github.com/neopen/helpenx-shared-contracts/blob/main/docs/integration/neoflow-neotask-protocol.md)；
> 数据结构与协议语义以 `helpenx-shared-contracts/schemas/` 和 `specs/` 为准。
> 实现 NeoFlow 时不得按本文的字段、Redis 键布局或事件名落地。

**版本**：v1.0
**前提**：Redis 为唯一基础设施；双方不直接网络互连。

## 1. Redis Key 规范

| Key                              | 类型         | 写入方  | 读取方    | 用途                                 |
| -------------------------------- | ------------ | ------- | --------- | ------------------------------------ |
| `neotask:queue:{task_type}`      | Stream       | 编排    | NeoTask   | 任务下发，消费者组 `neotask-workers` |
| `neotask:events`                 | Stream       | NeoTask | 编排      | 事件回报，消费者组 `orchestrator`    |
| `neotask:workflow:{workflow_id}` | Hash/String  | 编排    | 编排      | 工作流状态（私有）                   |
| `neotask:instance:{instance_id}` | String + TTL | NeoTask | 编排      | 心跳与能力注册                       |
| `neotask:deadletter`             | Stream       | NeoTask | 编排/人工 | 重试耗尽的事件                       |
| `neotask:result:{task_id}`       | String + TTL | NeoTask | 编排      | 可选，大结果引用                     |

## 2. 编排 → NeoTask：任务下发

**发送**：`XADD neotask:queue:{task_type} * ...`
**接收**：`XREADGROUP ... BLOCK 0`，有任务即唤醒，零轮询延迟。

### 字段

| 字段           | 必填 | 说明                          |
| -------------- | ---- | ----------------------------- |
| `message_kind` | 是   | `task` / `control`            |
| `task_id`      | 是   | 全局唯一，幂等依据            |
| `workflow_id`  | 是   | 工作流实例                    |
| `node_id`      | 是   | 图内节点标识                  |
| `task_type`    | 是   | 与队列 key 一致               |
| `input_data`   | 是   | JSON，该节点所需输入          |
| `priority`     | 否   | 透传 `pool.submit`            |
| `max_retries`  | 否   | 默认 0，重试由编排显式指定    |
| `attempt`      | 是   | 第几次尝试，从 1 开始         |
| `deadline`     | 否   | 最晚完成时间                  |
| `context_ref`  | 否   | 只读上下文引用，透传 executor |

### NeoTask 处理

按 `task_id` 去重 → `pool.submit(task_id=...)` → `XACK`。提交异常时不 ACK，消息待回收，并上报 `task.rejected`。

## 3. NeoTask → 编排：事件回报

**发送**：`XADD neotask:events * ...`
**失败处理**：落本地 SQLite 重试队列，指数退避补发，耗尽后进 `neotask:deadletter`。

### 通用信封字段

| 字段                                  | 必填 | 说明                        |
| ------------------------------------- | ---- | --------------------------- |
| `event_id`                            | 是   | 事件唯一 ID，编排侧幂等依据 |
| `event_type`                          | 是   | 见下表                      |
| `task_id` / `workflow_id` / `node_id` | 是   | 关联标识                    |
| `instance_id`                         | 是   | 上报实例                    |
| `timestamp`                           | 是   | 事件时间                    |
| `attempt`                             | 是   | 与下发一致                  |

### 事件类型与附加字段

| event_type       | 附加字段                                                     |
| ---------------- | ------------------------------------------------------------ |
| `task.started`   | `started_at`                                                 |
| `task.completed` | `result`、`completed_at`、`duration_ms`（大 payload 时 `result` 可为摘要 + `result_ref`） |
| `task.failed`    | `error`、`error_detail`、`failed_at`、`retryable`            |
| `task.cancelled` | `reason`                                                     |
| `task.progress`  | `progress`(0-1)、`message`                                   |
| `task.retry`     | `retry_count`、`next_retry_at`                               |
| `task.rejected`  | `reason`（`queue_full` / `duplicate_running`）               |

### 编排处理

按 `event_id` 去重 → 更新任务状态 → `task.completed` 合并 `result` 进 `WorkflowState` 并写检查点 → 查图路由 → 投递下一任务 → `XACK`。处理失败不 ACK。

## 4. 实例注册与心跳

- NeoTask 启动：为每个 `task_type` 创建消费者组；`SET neotask:instance:{instance_id} {json} EX 30`，每 10 秒刷新；正常关闭时 `DEL`。
- 心跳 JSON：`instance_id`、`task_types`、`version`、`started_at`。
- 编排层：扫描在线实例；无在线消费者的 `task_type` 暂缓投递或告警；实例过期后 `XAUTOCLAIM` 其未 ACK 消息。

## 5. 跨任务数据流转

- **唯一权威**：编排层 `WorkflowState`（Redis）。NeoTask 本地存储只服务自身幂等与恢复，编排层不读。
- **方案 A（默认）**：`task.completed` 的 `result` 合并进 State，下一任务从 State 取 `input_data`。适用于输出 < 几十 KB。
- **方案 B（大 payload）**：NeoTask 写 `neotask:result:{task_id}`，事件带 `result_ref`，编排按引用读取，按 TTL 清理。适用于 MB 级输出。
- 起步只用方案 A，遇大 payload 再引入 B。

## 6. 幂等与失败恢复

| 场景                 | 机制                                                         |
| -------------------- | ------------------------------------------------------------ |
| 重复投递同 `task_id` | NeoTask 去重，跳过执行，回报已有状态                         |
| 重复上报同事件       | 编排按 `event_id` 去重                                       |
| 执行完成但上报失败   | 本地重试队列补发；编排超时未收到可查 NeoTask 持久化记录      |
| 实例崩溃未 ACK       | 编排 `XAUTOCLAIM` 重新分配                                   |
| 编排崩溃             | 事件流未 ACK 重启重消费；State 从 Redis 检查点恢复           |
| 节点超时             | 编排下发 `control` 消息 `task.cancel`，NeoTask `pool.cancel` 后回报 `task.cancelled` |

## 7. 用户侧集成

```python
from neotask import TaskPool, OrchestratorClient

pool = TaskPool(executor=my_executor)
pool.start()

client = OrchestratorClient(
    pool=pool,
    redis_url="redis://...",
    instance_id="my-app-1",
    task_types=["llm_summarize", "file_convert"],
    progress_report_interval=2.0,
)
client.start()

# 关闭
client.stop()
pool.shutdown()
```

用户不写网络代码、不感知 Redis 结构、不处理幂等与重试。

## 8. 关键注意事项

1. **上下游关系只在编排层定义**，任务消息不带拓扑；NeoTask 不感知下游。
2. **`WorkflowState` 不可变**，每次节点执行产生新版本，恢复时加载最新。
3. **检查点粒度**：节点完成同步写；进度异步写。
4. **`result` 设大小阈值**，超限转 `result_ref`，避免 State 膨胀。
5. **幂等去重表设 TTL**，防无限增长。
6. **Redis 是单点**：需 Sentinel/Cluster 保障高可用；Redis 不可用则整条链路中断。
7. **不引入 HTTP 回调**：用户侧无入站端点要求，所有通信为出站 Redis 连接。
8. **编排服务不调用用户代码**，用户也不感知编排内部状态结构。
9. **Go 暂不引入**：编排层 Python `asyncio` 足够；仅在计算密集型 Worker 成为瓶颈时按需重写为独立服务。
10. **`node_id` 与 `task_type` 分离**：前者是图内标识，后者是队列选择依据，一个 `task_type` 可服务多个 `node_id`。