# Changelog

本文件格式遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，
版本号遵循 [Semantic Versioning](https://semver.org/lang/zh-CN/)。

## [0.2.0](https://github.com/neopen/neoflow/compare/v0.1.0...v0.2.0) (2026-12-03)


### ✨ Features (新功能)

* 锁定契约 0.1.0 并切换官网域名 ([1175cc3](https://github.com/neopen/neoflow/commit/1175cc370b7d2e2e9ea7366699722dd64f99b891))


### 🐛 Bug Fixes (问题修复)

* 修复 golangci-lint 错误链与整数溢出告警 ([e88cfdc](https://github.com/neopen/neoflow/commit/e88cfdc38ed1fb4842c254f0b6edb74a4c4a6893))


### 📝 Documentation (文档更新)

* 在 README 联系方式中补充官网地址 ([4c50a1e](https://github.com/neopen/neoflow/commit/4c50a1ed79845dbb1f2daadc1466a38b39dce5ad))

## [Unreleased]

### Added

- 版本演进路线图：v0.1 到 v1.0 GA、v2.0 可视化、Redis Streams 优先与 MQ/RPC 扩展、健康监控与 Agent 辅助恢复边界。
- Phase 0 服务骨架：配置加载、结构化日志、应用生命周期与优雅关闭。
- HTTP 探针：`/healthz`、`/readyz`、`/version`，统一 JSON 错误结构与请求日志。
- Shared Contracts 离线加载：按 `$id` 编译全部 `*.schema.json`，支持相对 `$ref`。
- PostgreSQL 连接池与就绪检查（未配置 DSN 时跳过）。
- 泛型状态机与 Workflow 聚合，含合法/非法迁移测试。
- 应用端口（Repository、Outbox、Transactor、Clock、IDGenerator）与 Workflow 用例。
- 内存事务适配器（仅测试与本地开发，非生产权威存储）。
- UUIDv7 标识生成与可控时钟。
- 开源工程文件：Dockerfile、docker-compose、golangci-lint、goreleaser、CI、CodeQL、Dependabot、Issue/PR 模板。
- 架构、领域模型、状态机、数据库、API、部署与运维文档。
- 数据库迁移执行器：内嵌 SQL + `golang-migrate`，`neoflow migrate` 子命令；首批迁移创建 `workflows`、`outbox_messages`、`inbox_messages`。
- PostgreSQL 集成测试按 `NEOFLOW_TEST_DSN` 门控，CI 增加 PostgreSQL 服务实跑连接池与迁移测试。
- DAG 基础模型：不可变图、结构校验（标识/端点/自环/重复边/START-END/规模）、可达性与环检测。
- DAG 推进引擎：波次并发派发、依赖完成传播、失败即停与上下文取消；节点状态经泛型状态机守门（v0.1 由测试执行器驱动）。
- YAML Definition 加载：严格解析 `neoflow.io/v1alpha1`，未知字段与 v0.1 未支持语义显式拒绝，校验后输出不可变 DAG。
- 定义持久化迁移：`workflow_versions`（`workflow_id + version` 唯一）、`workflow_nodes`、`node_dependencies`（禁止自环）。
- PostgreSQL Store：事务执行器与 Workflow/Outbox 仓储，覆盖唯一冲突、乐观锁冲突与事务回滚。
- 定义版本仓储：`ports.DefinitionRepository` 与内存/PostgreSQL 适配器，按 `workflow_id + version` 只增读，节点与依赖同事务写入。
- 工作流创建用例：以 `neoflow.io/v1alpha1` YAML 为入口，校验通过后聚合、定义版本与 outbox 事件同事务写入，名称与版本由文档推导。
- 定义查询用例：先校验工作流租户归属，再读取指定版本的定义快照；跨租户与缺失版本统一返回 `ErrNotFound`。
- 定义版本发布：`PublishDefinition` 允许 DRAFT/READY 工作流发布更高版本；名称一致性与版本单调性由用例校验，聚合更新与定义快照同事务写入，运行中拒绝发布。
- 定义校验入口：`definition.Validate` 将 YAML 与 DAG 错误归一化为稳定 `code`，新增 `neoflow validate <file>` 子命令输出 JSON 报告，非法定义以非零码退出。
- 重启恢复集成测试：重建连接池后从 PostgreSQL 恢复工作流状态与定义快照，并继续发布新版本。
- Workflow Definition HTTP API：`POST /v1/workflows`、`GET /v1/workflows/{workflow_id}`、`POST /v1/workflows/{workflow_id}/definition-versions`、`POST /v1/workflow-definition-validations`，请求/响应与 Shared Contracts `workflow` 0.1.0 对齐。
- `GetDefinitionView` 用例在同一事务内读取工作流摘要与当前定义版本，避免摘要与投影在并发发布下错位。
- 网关注入的 `X-NeoFlow-Tenant-ID` 作为租户身份来源；未配置数据库时 Definition API 返回 `503`，校验端点仍可用。
- 传输端口：`ports.Transport`、`Envelope`、`Subscription`、`Capabilities`，并新增 `ErrInvalidMessage` 区分永久失败。
- Redis Streams 适配器：`XADD`/`XREADGROUP`/`XACK`、消费组、Pending 回收、重投上限、死信流与 Redis 就绪检查；键布局为 `{prefix}:{environment}:{topic}`。
- NeoTask 运行时注册与心跳：Schema 校验、注册幂等、心跳序号单调、`RECEIVED`/`REJECTED` 确认发布，按契约结构收发。
- Worker 实例持久化：`worker_instances` 表与 PostgreSQL/内存仓储，支持重新注册与乐观并发。
- Inbox 去重：处理成功后才写入 `inbox_messages`，失败消息保留 Pending 等待重投。
- 配置与部署：Redis 分层配置、连接池与重投参数、compose Redis 服务、CI Redis 服务、`docs/transport.md`。

### Changed

- 配置改为“默认值 < YAML 文件 < 环境变量”的分层模型，YAML 严格拒绝未知字段。
- 开发计划契约基线更新为 0.1.0，明确 Redis Streams 为首个 Transport Adapter。
- Redis 定位收紧为任务/事件传输与缓存，MQ/RPC 降为按需扩展端口。
- 路线图补充竞品借鉴、调度触发、回填、SLA、多租户与 Worker 池能力。
- 路线图补充 LLM 成本/版本治理、Webhook、OpenAPI/CLI/SDK、数据保留归档，以及 Saga 补偿、Agent 质量门禁与 A2A/MCP 边界。
- v0.1 范围调整为工程底座 + 基础 DAG：推进核心经测试执行器验证，对接真实执行面顺延至 v0.2。
- 早期 Redis 状态编排草案标记为历史方案，不再作为实现依据。

### Fixed

- 修正 README 中与实现不一致的配置字段。
- 修正 PostgreSQL 集成测试的清理顺序，避免连接池先关闭导致测试数据残留。

## 说明

项目尚未发布正式版本。首个版本发布后，本文件将按 Added / Changed / Deprecated / Removed / Fixed / Security 归档。
