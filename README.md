# NeoFlow

HelpenX 分布式工作流控制面（Control Plane），负责 Workflow 生命周期、DAG 编排、全局调度、执行授权、状态对账与故障恢复。

NeoFlow 不执行 Agent 代码，通过 Shared Contracts 与多个 NeoTask 执行实例通信，是执行控制权的唯一权威。

## 仓库关系

| 项目 | 说明 |
|---|---|
| `helpenx-shared-contracts` | 跨服务协议与 JSON Schema，当前基线 **0.1.0** |
| `docs/integration/neoflow-neotask-protocol.md` | NeoFlow ↔ NeoTask 执行接口，规范号 **HEPX-SC-INT-002** |
| `../helpenx-shared-contracts` | 同机开发时的契约仓库位置 |

跨服务字段与消息以契约仓库为准，本仓库不复制维护另一份 Schema。

## 当前实现范围

已完成：

- Go 项目骨架与模块初始化（`github.com/neopen/neoflow`，Go 1.25）。
- 分层配置加载：内置默认值 < YAML（`NEOFLOW_CONFIG`）< 环境变量，YAML 严格未知字段，启动期校验。
- 结构化 JSON 日志（`slog`）。
- 应用生命周期与优雅关闭（SIGINT / SIGTERM）。
- HTTP 基础服务：`/healthz`、`/readyz`、`/version`，统一 JSON 错误结构，请求日志与 panic 恢复。
- Shared Contracts 离线加载：递归编译 `*.schema.json`，按 `$id` 解析相对 `$ref`，提供实例校验接口。
- PostgreSQL 连接池接入（`pgxpool`），连通性纳入就绪检查；未配置 DSN 时跳过。
- PostgreSQL 迁移执行器与首批表结构（`workflows`、`workflow_versions`、`workflow_nodes`、`node_dependencies`、`worker_instances`、Outbox/Inbox）。
- Workflow Definition HTTP API：创建、查询当前定义视图、发布新版本、无副作用校验，结构与 Shared Contracts `workflow` 领域 0.1.0 对齐。
- 领域内核：Workflow / Worker 实例聚合、通用状态机（Go 泛型）、乐观并发（revision）。
- 应用层端口：Repository / Unit of Work / Transactional Outbox / Transport / IDGenerator / Clock，业务服务只依赖接口。
- Redis Streams 传输适配器：消费组、ACK、Pending 回收、重投上限、死信流与就绪检查；键布局与扩展方式见 [docs/transport.md](docs/transport.md)。
- NeoTask 运行时注册与心跳：Schema 校验、注册幂等、心跳序号单调、`RECEIVED` / `REJECTED` 确认，Inbox 按消息 ID 去重。
- 内存适配器（仅测试与本地开发使用，非持久化）。
- 开源工程化：Dockerfile（distroless 非 root）、compose、golangci-lint、goreleaser、CI/CodeQL/Dependabot、Issue/PR 模板、社区文档。

未完成（按计划后续任务）：

- DAG 对接真实执行面：Assignment/Lease/FencingToken、调度匹配与 Execution Manager。
- NeoTask 其余消息：授权派发与确认、进度/结果/事件、控制命令、租约续期。
- Outbox Dispatcher 与 Redis 缓存层；当前传输仅覆盖注册、心跳与确认。
- Workflow 生命周期控制（启动、暂停、恢复、取消）与 Execution / Human Interaction API。
- Workflow Definition API 依赖 `NEOFLOW_DB_DSN`；未配置时相关端点返回 `503`。

## 目录结构

```text
cmd/neoflow/                    进程入口
configs/                        配置示例
internal/app/                   依赖装配与生命周期
internal/api/                   HTTP 路由与探针
internal/application/ports/     应用层端口（Repository / UoW / Outbox / Transport / Clock / ID）
internal/application/registry/  NeoTask 注册与心跳用例
internal/application/workflow/  工作流编排用例
internal/config/                分层配置加载与校验
internal/contracts/             Shared Contracts 加载与校验
internal/domain/registry/       Worker 实例聚合与心跳规则
internal/domain/statemachine/   通用状态机
internal/domain/workflow/       Workflow 聚合与状态
internal/health/                就绪检查聚合
internal/infrastructure/memory/ 内存适配器（测试/开发）
internal/infrastructure/postgres/ PostgreSQL 连接池与仓储
internal/infrastructure/redisstream/ Redis Streams 传输适配器
internal/messaging/             消息装饰器（Inbox 去重）
internal/messaging/registry/    注册/心跳消息处理
internal/observability/         结构化日志
internal/platform/clock/        时钟抽象（真实 + 可控 Fake）
internal/platform/httpx/        HTTP 响应与中间件
internal/platform/idgen/        UUIDv7 标识生成
internal/protocol/              消息类型、逻辑主题与 Schema 标识
internal/version/               构建版本信息
docs/                           架构、领域、数据库、运维文档
```

依赖方向固定为 `api / infrastructure → application → domain`，`platform` 可被各层使用；`domain` 不依赖任何框架、数据库或传输实现。

## 关键设计模式

| 模式 | 落点 | 目的 |
|---|---|---|
| Ports & Adapters（六边形） | `application/ports` + `infrastructure/*` | 存储与消息实现可替换，领域不感知 PostgreSQL |
| Aggregate + 状态机 | `domain/workflow` + `domain/statemachine` | 状态转换集中校验，非法迁移不可落库 |
| Unit of Work + Transactional Outbox | `application/ports`、服务用例 | 状态与事件同事务提交，避免双写不一致 |
| 构造器注入 | `app`、`workflowapp.NewService` | 依赖显式可见，测试可替换 |
| 时钟 / ID 注入 | `platform/clock`、`platform/idgen` | 测试确定性；UUIDv7 提升索引局部性 |
| 分层配置 | `config` | 默认值可覆盖，环境差异显式化 |
| 中间件链 | `platform/httpx` | 日志、恢复、统一错误与路由解耦 |
| Transport 端口 | `application/ports` + `infrastructure/redisstream` | Redis/MQ/RPC 可替换，业务不感知 SDK |
| Inbox 去重 | `messaging.WithInbox` | 至少一次投递下按消息 ID 幂等 |

## 本地运行

```bash
export NEOFLOW_CONTRACTS_DIR=../helpenx-shared-contracts/schemas
export NEOFLOW_DB_DSN='postgres://neoflow:neoflow@localhost:5432/neoflow?sslmode=disable'
export NEOFLOW_REDIS_URL='redis://localhost:6379/0'
docker compose up -d postgres redis
go run ./cmd/neoflow migrate   # 执行数据库迁移（显式执行，启动不自动迁移）
go run ./cmd/neoflow validate workflow.yaml   # 校验 YAML 定义并输出结构化 JSON
go run ./cmd/neoflow
```

`validate` 成功输出 `{"valid":true,...}`；定义非法时输出带稳定 `code` 的 `issues` 列表并以非零码退出，便于 CI 拦截。

或用 Make：

```bash
make run          # go run
make migrate      # 执行数据库迁移（需 NEOFLOW_DB_DSN）
make build        # 带版本信息的二进制到 bin/neoflow
make test         # 单元测试；设置 NEOFLOW_TEST_DSN 时包含 PostgreSQL 集成测试
make test-race    # 竞态检测（需要 CGO 工具链）
make tidy         # 依赖整理
```

默认监听 `:8080`：

| 端点 | 用途 |
|---|---|
| `GET /healthz` | 存活探针，进程可响应即返回 200 |
| `GET /readyz` | 就绪探针，聚合契约加载与数据库连通性，失败返回 503 |
| `GET /version` | 版本信息与已加载 Schema 数量 |
| `POST /v1/workflows` | 创建工作流及首个定义版本（需数据库与 `X-NeoFlow-Tenant-ID`） |
| `GET /v1/workflows/{workflow_id}` | 查询当前定义摘要与投影 |
| `POST /v1/workflows/{workflow_id}/definition-versions` | 发布更高版本定义 |
| `POST /v1/workflow-definition-validations` | 校验定义文档，无副作用 |

Definition API 的租户身份由网关注入的 `X-NeoFlow-Tenant-ID` 提供；NeoFlow 必须部署在完成认证并剥离客户端同名头的网关之后。请求/响应结构见 [docs/api.md](docs/api.md) 与 Shared Contracts `workflow` 领域 Schema。

## 配置

配置来源优先级：内置默认值 < YAML 文件 < 环境变量。YAML 通过 `NEOFLOW_CONFIG` 指定，结构见 [configs/config.example.yaml](configs/config.example.yaml)，发现未知字段时启动失败。

环境变量示例见 [.env.example](.env.example)。

| 变量 | 默认值 | 说明 |
|---|---|---|
| `NEOFLOW_CONFIG` | 空 | YAML 配置文件路径，可为空 |
| `NEOFLOW_ENV` | `development` | 运行环境标签 |
| `NEOFLOW_HTTP_ADDR` | `:8080` | HTTP 监听地址 |
| `NEOFLOW_LOG_LEVEL` | `info` | `debug` / `info` / `warn` / `error` |
| `NEOFLOW_SHUTDOWN_TIMEOUT` | `10s` | 优雅关闭超时 |
| `NEOFLOW_DB_DSN` | 空 | PostgreSQL DSN，为空时跳过数据库 |
| `NEOFLOW_DB_MAX_CONNS` | `10` | 连接池最大连接数（1–1000） |
| `NEOFLOW_DB_CONNECT_TIMEOUT` | `5s` | 建立连接超时 |
| `NEOFLOW_CONTRACTS_DIR` | `../helpenx-shared-contracts/schemas` | 契约 Schema 根目录 |
| `NEOFLOW_REDIS_URL` | 空 | Redis Streams 连接地址；为空时禁用传输，启用时要求数据库 |
| `NEOFLOW_REDIS_PREFIX` | `neoflow` | Stream 键前缀 |
| `NEOFLOW_REDIS_CONSUMER_GROUP` | `neoflow` | 消费组 |
| `NEOFLOW_REDIS_CONSUMER_NAME` | 主机名-进程号 | 消费者名，多副本必须唯一 |
| `NEOFLOW_REDIS_CLAIM_MIN_IDLE` | `30s` | Pending 回收空闲阈值 |
| `NEOFLOW_REDIS_MAX_DELIVERIES` | `5` | 超过后进入死信流 |

空白环境变量视为未设置，回退到 YAML 或默认值。完整传输配置与键布局见 [docs/transport.md](docs/transport.md)。

## 容器运行

```bash
docker compose up --build
```

compose 会启动 PostgreSQL 17 并挂载同级契约仓库的 `schemas` 目录到容器内只读路径。

## 测试与质量

```bash
go vet ./...
go test ./...
go test -race ./...   # Windows 无 CGO 工具链时不可用
golangci-lint run     # 需本地安装
```

契约测试需要可访问的契约仓库：优先使用 `NEOFLOW_CONTRACTS_DIR`，否则尝试同级 `../helpenx-shared-contracts/schemas`；CI 中会检出该仓库。

Redis 集成测试通过 `NEOFLOW_TEST_REDIS_URL` 启用，覆盖发布/订阅、ACK 与死信；PostgreSQL 集成测试通过 `NEOFLOW_TEST_DSN` 启用。CI 同时启动 PostgreSQL 17 与 Redis 7。

## 相关文档

- [AGENTS.md](AGENTS.md)：AI 开发约束。
- [docs/roadmap.md](docs/roadmap.md)：版本演进与发布门槛。
- [docs/architecture.md](docs/architecture.md)：分层架构与扩展点。
- [docs/domain-model.md](docs/domain-model.md)：领域模型与聚合边界。
- [docs/state-machine.md](docs/state-machine.md)：状态机与迁移规则。
- [docs/database.md](docs/database.md)：存储模型、Outbox 与迁移策略。
- [docs/api.md](docs/api.md)：HTTP 接口与错误结构。
- [docs/transport.md](docs/transport.md)：Transport 端口、Redis Streams 与注册心跳流程。
- [docs/deployment.md](docs/deployment.md)：构建、容器与发布。
- [docs/operations.md](docs/operations.md)：探针、日志与排障。
- [docs/development-plan.md](docs/development-plan.md)：阶段与任务拆解。
