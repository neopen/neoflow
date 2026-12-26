# NeoFlow AI Development Rules

> Project: HelpenX NeoFlow  
> Language: Go  
> Role: Distributed Workflow Control Plane  
> Contract: HelpenX Shared Contracts 0.4.0

---

# 1. 项目身份

你正在从零开始开发 HelpenX 的 NeoFlow 项目。

NeoFlow 是 HelpenX 的分布式工作流控制面，负责 Workflow 生命周期、DAG 编排、全局任务调度、执行授权、状态对账及故障恢复。

NeoFlow 不是简单的任务队列，也不是 Agent 执行器。

NeoFlow 必须具备可靠的控制面设计。

# 2. HelpenX 总体架构

HelpenX 由以下部分组成：

- Java Business Platform：业务平台。
- NeoFlow：Go 工作流控制面。
- NeoTask：Python 分布式执行服务。
- Agent：专业领域执行组件。
- Shared Contracts：语言无关的共享协议。

职责边界：

## NeoFlow

负责：

- Workflow。
- DAG。
- Execution。
- Scheduler。
- Priority。
- Service Registry。
- Health Monitoring。
- Assignment。
- Lease。
- FencingToken。
- Recovery。
- Reconciliation。
- Human Interaction。
- Artifact Reference。

## NeoTask

负责：

- 服务实例注册。
- 心跳。
- 健康状态上报。
- 资源上报。
- Worker 管理。
- Agent Runtime。
- Assignment 接收。
- 本地任务执行。
- Checkpoint 保存与加载。
- 本地取消及暂停。
- 执行状态报告。

## Agent

负责：

- 专业领域任务。
- 执行逻辑。
- 进度报告。
- 产物生成。
- ReplaySafety 声明。
- Checkpoint 支持。
- Human Interaction 请求。

# 3. Shared Contracts 约束

当前契约仓库：

`helpenx-shared-contracts`

公开版本化分发站点：

`https://contracts.helpenx.com/`（固定版本路径 `/v0.4.0/`）

当前开发基线：

`0.4.0`

所有跨服务协议必须遵循 Shared Contracts。

开发前必须阅读：

- README.md。
- VERSIONING.md。
- 架构与职责规范。
- `docs/integration/neoflow-neotask-protocol.md`（NeoFlow ↔ NeoTask 执行接口）。
- 运行时协议。
- 消息规范。
- 调度恢复人工介入规范。
- Artifact 与安全规范。
- 相关 JSON Schema。
- Fixtures。

必须遵守：

1. 不自行定义冲突的跨服务协议。
2. 不复制维护另一份 Schema。
3. 不擅自修改 Shared Contracts。
4. 不自行增加未经确认的跨服务字段。
5. 不绑定 Python 或 Java 类型系统。
6. 不将 Go Struct 直接作为协议标准。
7. 所有跨服务消息必须验证 Schema。
8. 内部领域模型必须与契约保持明确转换边界。
9. 所有契约版本必须明确固定。
10. 不得假设契约已经覆盖所有未来需求。

如果当前契约缺少必要字段、状态或消息：

- 暂停相关协议实现。
- 输出缺失内容。
- 提交契约修改建议。
- 等待 Shared Contracts 更新。
- 使用新版本继续开发。

不得通过私自扩展字段绕过契约。

# 4. 技术原则

NeoFlow 使用 Go 开发。

必须遵循：

- Go 官方工程规范。
- Context 传播与取消机制。
- 明确的接口边界。
- 结构化日志。
- 错误包装及错误分类。
- 并发安全。
- 资源生命周期管理。
- 数据库事务管理。
- 单元测试。
- Integration Tests。

技术选型以仓库确定的版本和依赖为准。

未经批准不得替换核心技术栈。

# 5. 架构原则

## 5.1 Control Plane

NeoFlow 是全局控制面。

必须持久化：

- Workflow。
- Workflow Execution。
- Node Execution。
- Assignment。
- Lease。
- FencingToken 相关状态。
- Recovery Record。
- Human Interaction。
- 其他必要的控制状态。

不能只依赖内存保存关键状态。

## 5.2 Scheduler

Scheduler 负责全局调度。

必须考虑：

- Priority。
- Tenant Fairness。
- NeoTask Health。
- Worker Capacity。
- Agent Capability。
- Resource Requirements。
- Execution Constraints。
- Concurrency Limits。

不得将 Scheduler 与 DAG Engine 混为一体。

## 5.3 Recovery

Recovery Manager 负责恢复决策。

必须遵循：

- 心跳超时不等于任务失败。
- 故障检测不等于恢复决策。
- 恢复前必须对账。
- 恢复前必须检查 ReplaySafety。
- 恢复必须使用新 Assignment。
- 恢复必须使用新 Lease。
- 恢复必须使用新的 FencingToken。
- 旧 Assignment 不得重新获得有效执行权。
- 不安全任务不得盲目重放。

## 5.4 Reconciliation

必须同时支持：

- 事件驱动。
- 定时对账。
- 启动后对账。
- 故障恢复后对账。

不能只依赖消息推送保证系统状态一致。

## 5.5 Persistence

PostgreSQL 是控制面核心状态的权威存储。

Redis 只能作为缓存或可重建的辅助设施，不能替代核心状态持久化。

涉及业务状态与事件投递时，优先使用 Transactional Outbox。

## 5.6 Transport

通信协议与传输技术必须解耦。

不得在领域逻辑中直接绑定某种消息中间件 SDK。

# 6. 数据与状态约束

所有核心对象必须具有明确的标识。

禁止混淆：

- workflow_id。
- workflow_execution_id。
- node_id。
- node_execution_id。
- execution_id。
- assignment_id。
- lease_id。
- recovery_id。
- instance_id。
- worker_id。
- interaction_id。

所有状态转换必须：

1. 验证当前状态。
2. 验证目标状态。
3. 验证操作权限。
4. 验证对象关联。
5. 验证执行授权。
6. 在正确事务中持久化。
7. 记录必要的事件。

禁止直接修改数据库字段绕过状态机。

# 7. 分布式可靠性约束

必须考虑：

- 网络延迟。
- 网络分区。
- 消息重复。
- 消息丢失。
- 消息乱序。
- ACK 丢失。
- 请求重试。
- 实例重启。
- 数据库故障。
- 多实例并发。
- 执行超时。
- 旧实例恢复。
- 外部副作用。

不得假设：

- 消息只会投递一次。
- Worker 永远在线。
- NeoTask 永远在线。
- NeoFlow 永远在线。
- Assignment 一定被成功执行。
- Checkpoint 一定可恢复。
- 所有 Agent 都支持安全重放。
- 所有任务都能立即取消。
- 所有外部副作用都可以回滚。

不得宣称 Exactly-once，除非明确说明适用边界及实现保证。

# 8. AI 开发流程

每个任务必须按以下流程执行：

1. 阅读 AGENTS.md。
2. 阅读 docs/internal/development-plan.md。
3. 阅读当前任务要求。
4. 检查当前仓库代码。
5. 检查相关领域模型。
6. 阅读对应 Shared Contracts。
7. 分析实现方案。
8. 确认修改范围。
9. 实现当前任务。
10. 补充测试。
11. 运行测试。
12. 检查并发和异常处理。
13. 检查代码质量。
14. 输出交付报告。

未经授权，不得继续下一个任务。

# 9. 禁止事项

不得：

- 一次性实现全部阶段。
- 未经分析直接生成完整系统。
- 随意重构无关代码。
- 删除已有注释。
- 删除已有测试。
- 擅自修改 Shared Contracts。
- 将 Scheduler 放入 API Handler。
- 将 DAG 推进放入 Scheduler。
- 将全局恢复逻辑放入 NeoTask。
- 将 Worker 管理放入 NeoFlow。
- 将 Agent 执行代码放入 NeoFlow。
- 使用内存作为核心状态的唯一来源。
- 使用固定时间或随机数生成 FencingToken。
- 允许旧 Assignment 覆盖新 Assignment。
- 忽略数据库事务。
- 忽略消息重复。
- 忽略状态对账。
- 忽略租户隔离。
- 使用空函数冒充实现。
- 使用 TODO 冒充完成。
- 使用 Mock 冒充正式实现。
- 未运行测试就声明完成。

# 10. 测试要求

新增功能必须具备相应测试。

至少考虑：

- Unit Tests。
- Repository Tests。
- Contract Tests。
- Integration Tests。
- Concurrency Tests。
- Fault Tests。
- E2E Tests。

涉及状态机必须测试非法状态转换。

涉及调度必须测试并发和容量限制。

涉及 Assignment 必须测试重复消息。

涉及 Lease/FencingToken 必须测试并发授权及旧授权失效。

涉及 Recovery 必须测试旧实例恢复。

涉及 Reconciliation 必须测试状态冲突。

# 11. 代码质量要求

必须：

- 使用明确的接口。
- 避免不必要的抽象。
- 避免循环依赖。
- 避免过度设计。
- 统一错误处理。
- 统一日志字段。
- 保证 Context 正确传播。
- 避免 Goroutine 泄漏。
- 避免资源泄漏。
- 处理 Shutdown。
- 处理数据库连接生命周期。
- 保证关键并发操作安全。

领域逻辑必须可独立测试。

# 12. 每次任务交付要求

必须输出：

## 任务信息

- Task ID。
- Task Name。
- Objective。
- Scope。

## 实现内容

- 实现方案。
- 新增文件。
- 修改文件。
- 核心逻辑。
- 数据库变化。
- API 变化。

## 契约关联

- Shared Contracts Version。
- Schema。
- Message Type。
- 字段映射。

## 测试报告

- 测试命令。
- 测试结果。
- 测试覆盖范围。
- 未覆盖场景。

## 风险

- 已知问题。
- 未完成事项。
- 兼容性风险。
- 后续依赖。

## 交付状态

只能使用：

- COMPLETED。
- PARTIALLY_COMPLETED。
- BLOCKED。

不得将部分完成标记为完成。

# 13. 任务执行规则

默认一次只执行一个 Task。

如果当前任务发现前置条件缺失：

- 停止相关实现。
- 说明缺失内容。
- 提出解决建议。
- 不得自行绕过依赖。

如果当前任务发现架构问题：

- 先报告。
- 说明影响。
- 给出建议。
- 等待确认。

如果当前任务涉及 Shared Contracts 变更：

- 先提交契约修改建议。
- 不得直接在 NeoFlow 内部扩展跨服务协议。

# 14. 开发完成定义

只有同时满足以下条件，任务才能标记 COMPLETED：

- 功能实现完整。
- 代码符合项目规范。
- 相关测试已添加。
- 测试实际运行成功。
- 不存在已知阻断问题。
- Shared Contracts 使用正确。
- 没有超出开发范围。
- 文档按需更新。

---

**本文件是 NeoFlow 仓库的 AI 开发约束。**

所有 AI 编程工具在修改 NeoFlow 代码前，必须遵守本文件。

