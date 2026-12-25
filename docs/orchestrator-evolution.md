# 编排服务（neotask-flow）功能演进方向

> **历史方案（Superseded）**：本文件描述早期“Redis 作为唯一状态权威”的独立编排服务草案。
> 当前设计以 PostgreSQL 为控制面权威状态，Redis 仅承担传输、缓存与可重建索引；
> 版本演进见 [官网路线图](https://flow.helpenx.com/docs/roadmap)。不得按本文的 Redis 状态模型实现。

**版本**：历史草案
**定位**：早期独立编排服务方案，已被当前控制面架构取代。

## 1. 核心职责

- 维护 `WorkflowState`，按 `workflow_id` 持久化到 Redis。
- 解析工作流定义（节点 + 条件边），决定下一个 `node_id`。
- 投递任务到 `neotask:queue:{task_type}`，消费 `neotask:events`。
- 检查点持久化与崩溃恢复。
- 实例心跳监控与失联任务回收。
- 超时检测与取消指令下发。

## 2. 工作流定义（上下游关系的唯一来源）

上下游关系**只在编排层定义**，形态为图配置：

```yaml
workflow: document_pipeline
nodes:
  - id: extract
    task_type: llm_extract
  - id: summarize
    task_type: llm_summarize
edges:
  - from: extract
    to: summarize
    condition: "state.extract_output.confidence > 0.8"
  - from: summarize
    to: END
```

- `node_id` 是图内标识，`task_type` 决定投递到哪个队列。
- 节点与实例是多对多：同一 `task_type` 可由多个实例消费。
- 任务消息**不携带**拓扑信息，NeoTask 不感知下游。

## 3. 演进阶段

### 阶段一：单工作流闭环

- 工作流定义加载（YAML/代码）。
- 投递任务、消费事件、更新 State、查图路由。
- `WorkflowState` 存 Redis Hash，节点完成后写入检查点。
- 单实例、无失联回收。

### 阶段二：可靠性与多实例

- 心跳扫描与 `XAUTOCLAIM` 任务回收。
- 事件按 `event_id` 幂等去重。
- 超时检测与 `task.cancel` 控制消息下发。
- 编排服务多副本（消费者组 `orchestrator` 天然负载均衡）。

### 阶段三：可观测性与历史恢复

- State 变更历史存 Redis Stream，支持从任意检查点恢复。
- `XINFO` 监控消费者组积压，背压告警。
- 人工审批节点：暂停工作流，等待外部信号后继续。
- 大 payload 场景对接 `result_ref` 引用模式。

### 阶段四（按需）

- 多工作流并行、优先级调度。
- 工作流可视化编辑（独立前端项目）。
- 若 Redis 状态查询成为瓶颈，再考虑外挂 PostgreSQL 做历史归档，**不替代** Redis 的实时状态存储。

## 4. 注意事项

- `WorkflowState` 设计是核心资产：区分必持久化字段与临时中间值，State 不可变（每次产生新版本）。
- 检查点写入时机：节点完成后同步写；进度事件异步写，不阻塞执行。
- 编排层不直接调用用户业务代码，只通过 Redis 与 NeoTask 交互。
- 编排层私有数据（工作流定义、State）NeoTask 不读不写。