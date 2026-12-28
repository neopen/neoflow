# NeoFlow × NeoTask × Shared Contracts 版本兼容矩阵

> 适用版本：NeoFlow v0.3.x 控制面  
> 契约基线：HelpenX Shared Contracts `0.4.0`  
> 机器可读矩阵：[`scripts/compatibility_matrix.json`](../scripts/compatibility_matrix.json)  
> 自动门禁：[`scripts/version_compatibility_gate.py`](../scripts/version_compatibility_gate.py)

本文定义 NeoFlow 控制面与 NeoTask 执行面的受支持版本组合、契约约束、迁移步骤与回退路径。发布前必须通过兼容门禁与跨仓 CI；不得用“Schema 能解析”替代兼容性验证。

## 1. 兼容矩阵

| NeoFlow | NeoTask | Shared Contracts | 跨面执行接入 | 说明 |
| --- | --- | --- | --- | --- |
| `0.3.x` | `2.0.x`（`neotask[flow]`） | `0.4.0` | **支持** | 完整跨面协议：注册/心跳、Assignment/Lease/Fencing、控制通道、Checkpoint/Recovery、Inventory、恢复重排与暂停/恢复；NeoFlow 当前端到端使用 Redis Streams；NeoTask 另提供 HTTPS Webhook 适配器，可接入兼容接收端（NeoFlow 暂无 Webhook 接收端点） |
| `0.3.x` | `1.x`（基线 `1.14.0`） | 不适用 | **不支持** | NeoTask 1.x 没有 `neotask.flow` 入站/出站/注册/执行协调端口，不能作为 NeoFlow 执行面；其本地任务队列、Blackboard / Session / Evals / Checkpoint 回退与 `HelpenXContractAdapter` 保持独立可用 |
| `0.3.x` | `2.0.x` 但 `contract_version` 非 `0.4.0` | 不匹配 | **拒绝** | `runtime.register` 在入口校验契约版本；不一致的消息按无效消息拒绝并进入死信，不参与调度 |
| `0.3.x` | `1.x` 强行仅发本地线协议 | 不适用 | **不支持** | NeoFlow 不消费 NeoTask 1.x 的本地 `schema_version=1` 事件或任务 JSON；必须经 2.0 适配层映射为 Shared Contracts |

> **版本线说明**：`2.0.0rc1` 的 core 基线仍为 `1.13.1`，尚未同步 NeoTask 1.14.0 的 Blackboard / Session / Evals / Checkpoint 回退 / 本地质量报表能力；这些能力目前只属于 1.x 独立线，跨面接入需等待 NeoTask 2.x 同步 1.14 core 后再单独登记验证结果。

### 1.1 运行与传输基线

- **Python**：NeoTask 2.0 要求 Python `>=3.10`；CI 使用 Python 3.13 验证。
- **PostgreSQL**：PostgreSQL 17（NeoFlow 控制面权威存储）。
- **Redis Streams**：Redis 7+（选择 Redis Streams 传输时）。
- **控制面版本**：NeoFlow `0.3.x` 只接受 Shared Contracts `0.4.0` 画像；契约版本以 `contract_version` 显式固定，不依赖版本推断。
- **版本字段定位**：`runtime.register.runtime_version` 与心跳可选的 `worker_version`、`task_type_versions` 用于兼容性诊断与审计；调度能力匹配仍由能力声明与沙箱能力决定。缺省字段按未知版本处理，不伪造默认版本。

## 2. 兼容性规则

1. **契约版本精确匹配**：`runtime.register.contract_version` 必须等于控制面当前画像版本（当前 `0.4.0`）；不匹配时拒绝注册，不允许“猜测兼容”。
2. **能力与协议分离**：NeoTask 1.x 的本地公开任务 JSON、结果视图与事件结构保持不变；升级到 2.0 不要求 1.x 用户改动本地代码，只有接入 NeoFlow 时才挂载 `FlowIntegration`。
3. **新增字段可选**：跨面消息新增字段必须可选，消费方忽略未知字段；未知事件类型拒收并告警，未知任务状态按 `UNKNOWN` 兜底。
4. **破坏性变更走主版本**：删除字段、改变语义或收紧 Fencing/Lease 约束属于破坏性变更，必须提升契约主版本并保留并行窗口；不得在 0.x 分钟内静默切换。
5. **禁止私有扩展**：NeoFlow/NeoTask 不得通过私有字段绕过 Shared Contracts；缺字段先走契约变更流程。

## 3. 迁移：NeoTask 1.x → 2.0 执行面接入

1. 保持 1.x 业务代码、`TaskPool`/`TaskScheduler` 配置与公开 API 不变，升级到 NeoTask 2.0 包并运行原有测试；未挂载 `FlowIntegration` 时不导入 `neotask.flow`、不创建 flow 存储表、不启动后台循环。
2. 安装 `neotask[flow]`，在 `pool.start()` 前调用 `FlowIntegration.attach(...)`，按端口配置 Redis Streams 或 HTTPS Webhook；入站要求 SQLite/Redis 存储，出站要求启用 `EventStoreConfig(enabled=True)`。NeoFlow 当前端到端链路使用 Redis Streams；HTTPS Webhook 适配器需要部署兼容的接收端，NeoFlow 尚未提供 Webhook 接收端点。
3. 注册并核对 `contract_version=0.4.0`、Worker 能力声明、`agent_id`/`agent_version` 与任务 `taskType`；确认 NeoFlow 心跳确认与 `runtime.inventory` 正常后再切流。
4. 迁移期间不要让同一任务同时走 1.x 本地调度与 2.0 跨面授权；切换前等待在途 1.x 任务终态。
5. 完整配置示例与安全边界见 NeoTask 升级指南：<https://github.com/neopen/neotask/blob/releases/release_2.x/docs/neotask-v2.0-upgrade-guide.md>。

## 4. 回退：NeoTask 2.0 → 1.x 独立模式

1. 先停止向 NeoFlow 提交新的工作流运行，等待在途 Assignment 进入终态，或按恢复流程显式撤销；不要在仍有活动租约时直接降级进程。
2. 移除 `FlowIntegration.attach(...)` 并停止使用 `neotask[flow]`；降级包版本后不会再启动注册、入站、出站或执行协调后台循环。
3. 2.0 未修改 1.x 核心表结构；已有 `flow_outbound_deliveries`/`flow_outbound_cursors` 表与 Redis 键族在 1.x 中被忽略，不会污染任务数据。需要彻底清理时在确认无在途 Assignment 后单独归档/删除。
4. 已发送到外部系统的数据不会回滚；回退前确认下游可接受重复/未完成结果，并按至少一次语义做幂等收敛。
5. 2.0 创建的任务可能在 `data.__helpenx__` 携带平台元数据；1.x 读取该任务时原样保留，不会解释为本地字段。

## 5. 发布前门禁与验证

新版本发布前执行以下检查，并在版本兼容矩阵中更新对应版本行：

- **兼容门禁**：`python scripts/version_compatibility_gate.py`，验证矩阵、契约画像、工作流固定版本、1.x 独立可用性、2.0 契约与 Schema、无 `FlowIntegration` 时的回退路径，以及迁移/回退文档存在。
- **跨仓 E2E**：`scripts/cross_repo_e2e.py` 固定 NeoFlow、NeoTask、Shared Contracts 三仓版本，由两个真实 NeoTask 进程完成 6 节点 DAG 并逐条校验跨面 Schema。
- **故障矩阵**：`scripts/cross_repo_fault_matrix.py` 覆盖重复消息、丢失消息、Worker 崩溃与旧 FencingToken、控制面重启、Redis 重启与契约版本不匹配。
- **Go 契约用例**：`go test ./internal/contracts ./internal/messaging/registry` 验证画像契约版本与不匹配注册拒绝。
- **CI**：`.github/workflows/cross-repo-ci.yml` 的 `compatibility-gate`、`cross-repo-e2e`、`cross-repo-fault-matrix` 三个作业必须全绿。

### 5.1 版本发布时的更新步骤

1. 确定 NeoFlow、NeoTask 与 Shared Contracts 的发布版本号。
2. 更新 `scripts/compatibility_matrix.json` 中对应版本行、`contracts_version` 与 `neotask_1x_version`。
3. 更新 `.github/workflows/cross-repo-ci.yml` 的 `CONTRACTS_VERSION`、`NEOTASK_1X_REF` 与 `NEOTASK_REF` 固定值。
4. 运行兼容门禁与完整 CI，二者通过后才允许打 tag/发布。
