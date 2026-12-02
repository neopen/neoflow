# NeoFlow 架构说明

**版本**：v1.0  
**契约基线**：HelpenX Shared Contracts 0.1.0  
**执行接口**：HEPX-SC-INT-002

## 1. 定位与边界

NeoFlow 是 HelpenX 的分布式工作流控制面。

- **负责**：Workflow 生命周期、DAG 推进、全局调度、执行授权、状态对账、故障恢复、人工介入协调。
- **不负责**：Agent 代码执行、本地 Worker 管理、大文件传输。这些由 NeoTask 执行面承担。
- **通信方式**：与 NeoTask 之间只通过 Shared Contracts 定义的消息交互；默认使用 Redis Streams 承担任务/事件传输与缓存，传输层通过端口可替换。

控制权唯一：任一时刻，同一 Node Execution 只有一个被认可的 Assignment + Lease + FencingToken 组合。

## 2. 分层与依赖方向

```mermaid
flowchart TB
    subgraph L1["接入层"]
        API["api / HTTP 路由与探针"]
        TRANSPORT["redisstream 传输适配器"]
    end
    subgraph L2["应用层"]
        APP["application 用例编排"]
        PORTS["application/ports 端口定义"]
    end
    subgraph L3["领域层"]
        DOMAIN["domain 聚合与状态机"]
    end
    subgraph L4["基础设施层"]
        MEM["infrastructure/memory 测试适配器"]
        PG["infrastructure/postgres 连接池与仓储"]
        REDIS["infrastructure/redisstream 消息传输"]
    end
    subgraph PLATFORM["平台通用"]
        CLOCK["platform/clock"]
        IDGEN["platform/idgen"]
        HTTPX["platform/httpx"]
    end
    API --> APP
    TRANSPORT --> APP
    APP --> DOMAIN
    APP --> PORTS
    PG -.实现.-> PORTS
    MEM -.实现.-> PORTS
    REDIS -.实现.-> PORTS
    DOMAIN --> PLATFORM
    APP --> PLATFORM
```

依赖规则：

| 层 | 允许依赖 | 禁止依赖 |
|---|---|---|
| `domain` | 标准库、`platform/statemachine` 等纯逻辑 | 数据库、HTTP、消息 SDK、配置 |
| `application` | `domain`、`application/ports`、`platform` | 具体驱动实现 |
| `api` | `application`、`platform/httpx` | `infrastructure` 细节 |
| `infrastructure` | `application/ports`、`domain` | `api` |

`cmd/neoflow` 与 `internal/app` 是唯一的装配点，负责把配置、适配器与用例拼装起来。

## 3. 运行时组件

```mermaid
flowchart LR
    CLIENT["调用方"] --> HTTP["net/http Server"]
    HTTP --> MW["中间件 日志 恢复"]
    MW --> ROUTER["路由 healthz readyz version"]
    ROUTER --> HEALTH["health.Service"]
    ROUTER --> REGISTRY["contracts.Registry"]
    HEALTH --> POOL["pgxpool"]
    HEALTH --> REDIS["Redis"]
    HEALTH --> REGISTRY
    BOOT["app.New 装配"] --> HTTP
    BOOT --> REGISTRY
    BOOT --> POOL
    BOOT --> STREAMS["redisstream + 注册/心跳 Handler"]
    STREAMS --> POOL
    STREAMS --> REDIS
    SIGNAL["SIGINT SIGTERM"] --> BOOT
```

启动顺序：加载配置 → 初始化日志 → 加载契约 Registry → 可选建立 PostgreSQL 连接池 → 可选建立 Redis 传输与消费者 → 装配健康检查 → 启动 HTTP → 等待信号 → 停止消费并限时优雅关闭。

契约加载失败、配置非法属于启动期致命错误；数据库或 Redis 不可用只影响 `/readyz`，不阻断进程启动。启用 Redis 传输时必须配置数据库，因为注册状态与 Inbox 去重以 PostgreSQL 为准。

## 4. 关键模式

| 模式 | 实现位置 | 解决的问题 |
|---|---|---|
| Ports & Adapters | `application/ports`、`infrastructure/*` | 存储与消息实现可替换，领域零泄漏 |
| Aggregate + State Machine | `domain/workflow`、`domain/statemachine` | 非法状态迁移无法落库 |
| Unit of Work | `ports.Store.WithinTx` | 一次用例内的多仓储操作共享事务 |
| Transactional Outbox | `ports.Outbox`、用例内写事件 | 状态与事件同事务，避免双写丢失 |
| 保守并发控制 | `WorkflowRepository.Update` 的 `expectedRevision` | 并发更新以 `ErrRevisionConflict` 失败 |
| 构造器注入 | `app.New`、`workflowapp.NewService` | 依赖显式，测试可替换 |
| 时钟注入 | `platform/clock` | 测试确定性，禁止业务代码直接 `time.Now` |
| ID 注入 | `platform/idgen` UUIDv7 | 可测试，且提升 B-tree 索引局部性 |
| 分层配置 | `internal/config` | 默认值 < YAML < 环境变量，严格校验 |
| 中间件链 | `platform/httpx` | 日志、恢复、错误输出与业务解耦 |
| 泛型状态机 | `domain/statemachine.Machine[S]` | 多类实体复用同一套迁移校验 |
| Transport 端口 | `ports.Transport` + `redisstream` | 传输技术可替换，应用不绑定 SDK |
| Inbox 去重 | `messaging.WithInbox` | 至少一次投递下按消息 ID 幂等 |

## 5. 可靠性主线

1. **权威状态在 PostgreSQL**：内存适配器只是测试替身，不参与生产装配。
2. **状态与事件同事务**：用例在同一事务内更新聚合并写入 outbox，提交后才可能投递。
3. **乐观并发**：每次聚合更新携带期望 revision，冲突即失败并由上层重试或返回。
4. **状态机守门**：所有状态迁移先经 `domain/statemachine` 校验，再进入持久化。
5. **故障检测与恢复分离**：心跳超时只是信号，恢复必须经对账、Lease/Fencing 校验后决策（Phase 9）。
6. **幂等优先**：外部消息按 `message_id` 写入 Inbox，注册按 `registration_id`、心跳按 `sequence` 再做业务幂等。

## 6. 当前实现与规划

已实现并有测试：

- 配置、日志、生命周期、HTTP 探针、契约校验、PostgreSQL 连接池。
- Workflow 与 Worker 实例聚合、状态机、应用服务、端口、内存适配器。
- PostgreSQL 事务 Store（Workflow/Definition/Outbox/Worker/Inbox 仓储）、内嵌迁移执行器。
- Workflow Definition HTTP API 与 DAG 基础内核。
- Redis Streams 传输端口与适配器、注册/心跳消息处理、Inbox 去重。

尚未实现，按 [development-plan.md](development-plan.md) 推进：

- 调度、Assignment、Lease/FencingToken、Execution、恢复与对账。
- 其余 NeoTask 消息：授权派发/确认、状态/进度/结果、控制命令、租约续期。
- Outbox Dispatcher、Redis 缓存、指标、追踪与审计。
- 指标、追踪、审计、认证与租户隔离。

## 7. 扩展点

| 需求 | 扩展方式 |
|---|---|
| 更换状态存储 | 新增 `infrastructure/postgres` 仓储实现 `ports.WorkflowRepository` |
| 新增传输方式 | 新增 `transport` 适配器，调用应用服务，不修改领域 |
| 新增实体 | 在 `domain/<entity>` 定义聚合与迁移表，复用泛型状态机 |
| 新增定时任务 | 在 `app` 装配，经由应用服务访问端口，后台任务需明确所有权 |
| 多实例部署 | 调度与后台任务加所有权/选举，Outbox 投递按行锁抢占 |

新增包的前提是已有真实职责与测试，不为目录完整性预建空包。
