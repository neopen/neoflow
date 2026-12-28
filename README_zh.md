<p align="center">
  <h1 align="center">🧭 NeoFlow 分布式工作流控制面</h1>
  <p align="center">
    <strong>NeoTask 的 DAG 编排 · 执行授权 · 可靠状态收敛</strong>
  </p>
  <p align="center">
    <a href="https://go.dev/"><img src="https://img.shields.io/badge/go-1.26+-00ADD8.svg?style=flat-square&logo=go&logoColor=white" alt="Go"></a>
    <a href="./LICENSE"><img src="https://img.shields.io/badge/License-Apache_2.0-blue.svg?style=flat-square" alt="License"></a>
    <a href="https://github.com/neopen/neoflow"><img src="https://img.shields.io/github/stars/neopen/neoflow?style=flat-square&logo=github" alt="GitHub Stars"></a>
  </p>
  <p align="center">
    <a href="https://flow.helpenx.com">官网</a> •
    <a href="./README.md">English</a> •
    <a href="https://flow.helpenx.com/docs">文档</a> •
    <a href="https://flow.helpenx.com/docs/architecture">架构</a> •
    <a href="https://flow.helpenx.com/docs/roadmap">路线图</a> •
    <a href="https://github.com/neopen/neoflow/issues/">反馈</a>
  </p>
</p>


> - 🧭 **控制面，不是执行器**：NeoFlow 负责工作流生命周期、DAG 推进、调度与执行授权；NeoTask 负责真正执行任务。
> - 🧱 **PostgreSQL 是权威状态**：Redis 只承担传输与缓存，绝不作为执行授权依据。
> - 📨 **传输可替换**：业务逻辑只依赖 `Transport` 端口，Redis Streams 是首个适配器，后续可接入 MQ/RPC。
> - 🧩 **契约优先**：所有跨服务消息都必须通过 Shared Contracts JSON Schema 校验，不私自扩展字段。



---

## 💡 为什么需要 NeoFlow？

现代 AI 与媒体流水线通常耗时较长，会扇出到大量 Worker，并且必须承受重试、重启与重复消息。单纯的队列无法回答：下一步该运行什么、谁有权运行、哪一份结果仍然有效。

| 痛点 | NeoFlow 的解决方式 |
| :--- | :--- |
| **跨服务 DAG 协同** | 校验后的 YAML 定义、依赖波次、扇出/扇入与确定的完成语义 |
| **执行状态丢失或重复** | PostgreSQL 权威状态、乐观并发、事务 Outbox 与 Inbox 幂等去重 |
| **不安全的重试与陈旧 Worker** | 基于契约的注册与心跳、Assignment/Lease/FencingToken、旧授权结果拒绝 |
| **绑定单一消息中间件** | 独立的 Transport 端口，Redis Streams 适配器，可扩展 MQ/RPC |

---

## 特性

- **定义即代码** — `neoflow.io/v1alpha1` YAML，严格加载、规范化存储与结构化校验错误
- **Definition API** — 创建工作流、查询当前定义视图、发布新版本、无副作用校验
- **DAG 引擎** — 依赖解析、节点就绪判定、并行波次、完成传播与失败即停，v0.2 起由真实执行面驱动
- **运行生命周期 API** — 启动、查询、暂停/恢复、取消与最近运行历史；同一工作流至多一个活动运行
- **持久化** — `workflows`、`workflow_versions`、`workflow_nodes`、`node_dependencies`、`workflow_runs`、`node_executions`、`assignments`、`leases`、`fencing_counters`、`worker_instances`、`control_requests`、`execution_checkpoints`、`recovery_records`、Outbox 与 Inbox 表，由内嵌迁移管理
- **Unit of Work + 事务 Outbox** — 业务状态与事件在同一事务内提交，支持重试、指数退避与死信
- **乐观并发** — 基于 `revision` 的更新拒绝冲突写入
- **传输抽象** — `ports.Transport`，Redis Streams 实现投递、消费组、ACK、Pending 回收、重投上限与死信流
- **NeoTask 运行时注册（NeoFlow 侧）** — 处理 `runtime.register` 与 `runtime.heartbeat`，包含 Schema 校验、注册幂等、心跳序号单调、`RECEIVED`/`REJECTED` 确认与沙箱能力申报；NeoTask 2.0 的四端口、HTTPS Webhook 与多目标适配已实现，并通过真实成功、取消、Lease 续期、Checkpoint/Inventory 上报与 pause-resume 联调；跨仓 CI 工作流、6 节点双进程 DAG 与 6 类跨面故障矩阵验收脚本已交付并在本地真实依赖环境通过（故障矩阵覆盖重复消息、消息丢失、Worker 崩溃与旧 FencingToken、控制面重启、Redis 重启与契约版本不匹配）
- **调度与授权** — READY 节点按优先级选取、能力与容量匹配、定向派发、接受/拒绝处理、Lease 与 FencingToken 签发
- **执行闭环** — 结果推进 DAG，失败终止运行，陈旧 FencingToken 结果被忽略；取消/暂停/恢复会下发携带 fencing 的控制指令并跟踪 ACK/结果；支持执行进度、节点超时与基础重试
- **Lease 续租** — 校验 lease/assignment/fencing/worker，按 renewal_id 幂等延长租约并定向返回 `execution.lease.renew`，单次续期受最大窗口约束
- **控制失败收口** — PAUSE/RESUME 携带生效截止时间；被拒绝、失败或超时后按 fail-closed 终止运行，避免停留在中间状态
- **执行超时兜底** — 运行节点超过节点超时或默认超时后置为 `TIMED_OUT` 并终止运行，迟到结果被拒绝；暂停恢复后重新开始计时
- **检查点生命周期** — 校验授权、租约、运行代际与单调序号，状态版本禁止回退；新检查点取代同节点旧 ACTIVE 检查点，终态运行检查点由后台对账过期；重排派发仅携带最近 ACTIVE 检查点恢复上下文
- **恢复决策与深度对账** — 幂等记录恢复请求、ReplaySafety 与审计；终态执行返回 `ABORT`；仅 `SAFE`、无未完成人工恢复且检查点兼容时自动重排；Lease 过期按 ReplaySafety fail-closed；Worker 清单可补认领丢失 ACK 的 `PENDING` 授权，代际/终态/检查点冲突只转 `MANUAL`；支持查询恢复记录，并通过 `REQUEUE`（签发新授权与 FencingToken）或 `ABORT`（fail-closed 终止运行）闭环未完成的人工恢复
- **版本兼容矩阵与发布门禁（NF-252）** — 固定 NeoFlow 0.3.x × NeoTask 2.0.x × Shared Contracts 0.4.0 支持矩阵；兼容门禁验证 NeoTask 1.x 独立基线、2.0 契约与消息 Schema、无 `FlowIntegration` 时的回退路径及迁移/回退文档，详见[版本兼容矩阵](docs/compatibility-matrix.md)
- **沙箱准入** — 信任级别与沙箱策略透传，能力不满足的实例被过滤；执行证明校验失败会终止运行并审计
- **实例健康** — 心跳过期后实例标记为 `UNAVAILABLE` 并停止新派发；重新注册与新心跳后恢复
- **Inbox 去重** — 在至少一次投递下按消息 ID 实现“有效一次”的业务处理
- **运维就绪** — `/healthz`、`/readyz`（契约、数据库、Redis）、`/version`、`/metrics`、结构化 JSON 日志与优雅关闭
- **分层配置** — 默认值 < YAML（`NEOFLOW_CONFIG`）< 环境变量，未知字段启动即失败
- **工程化** — distroless 非 root 镜像、Compose、GitHub Actions、CodeQL、Dependabot、GoReleaser 与契约校验



---

## 架构与演进

```mermaid
flowchart TB
    subgraph ACCESS["接入层与契约"]
        direction LR
        CALLER(["业务 API / CI / 运维"])
        HTTP["HTTP API<br/>工作流 · 运行 · 控制 · 查询"]
        PROBES["健康探针<br/>healthz · readyz · version"]
        CLI["NeoFlow CLI<br/>validate · migrate · outbox"]
    end

    subgraph ORCH["编排与应用层"]
        direction LR
        WF["Workflow Service<br/>定义 · 运行生命周期"]
        RUN["Run / Control<br/>启动 · 取消 · 暂停 · 恢复"]
        REG["Runtime Registry<br/>注册 · 心跳 · 能力申报"]
        DAG["DAG Engine<br/>就绪节点 · 边路由"]
    end

    subgraph EXECUTION["调度与执行管理"]
        direction LR
        SCHED["Scheduler<br/>优先级 · 容量<br/>能力匹配"]
        ASSIGN["Assignment Manager<br/>派发 · 确认 · 接受超时"]
        LEASE["Lease & Fencing<br/>签发 · 续租 · 过期 · 撤销"]
        EXEC["Execution Manager<br/>进度 · 结果<br/>超时最终化"]
        CP["Checkpoint<br/>引用 · 单调序号<br/>定向确认"]
        SAND["Sandbox Admission<br/>策略准入 · 证明校验"]
    end

    subgraph REL["可靠性与恢复"]
        direction LR
        INBOX["Inbox 去重<br/>消息幂等"]
        OUTBOX["Transactional Outbox<br/>重试 · 退避<br/>死信 · 重放"]
        REC["Recovery & Reconciliation<br/>ReplaySafety<br/>自动重排 / 人工"]
    end

    subgraph OPS["可观测与运维"]
        direction LR
        METRICS["Prometheus /metrics<br/>Outbox 投递计数"]
        LOGS["结构化日志<br/>请求 · 状态转换"]
    end

    subgraph DATA["状态、端口与消息"]
        direction LR
        PORTS["端口适配<br/>Store · Outbox · Transport"]
        PG[("PostgreSQL<br/>控制面权威状态")]
        RS[("Redis Streams<br/>仅传输 / 缓存")]
    end

    CONTRACTS[["Shared Contracts<br/>JSON Schema<br/>HEPX-SC-INT-002"]]:::contract
    NT["NeoTask 2.0 执行面<br/>消费授权 · 执行任务<br/>回传事件 / 主动上报"]:::external

    CALLER --> HTTP
    CALLER -. "运维" .-> CLI
    CONTRACTS -. "校验请求 / 消息" .-> HTTP
    CONTRACTS -. "校验注册与能力" .-> REG
    HTTP --> WF
    HTTP --> REG
    HTTP --> PROBES
    WF --> DAG
    WF --> RUN
    WF --> SCHED
    WF --> OUTBOX
    RUN --> ASSIGN
    DAG --> SCHED
    SCHED --> ASSIGN
    SCHED -. "准入策略" .-> SAND
    ASSIGN --> LEASE
    ASSIGN --> EXEC
    ASSIGN --> OUTBOX
    EXEC --> DAG
    EXEC -. "证明校验" .-> SAND
    REG --> OUTBOX
    INBOX --> WF
    INBOX --> EXEC
    INBOX --> CP
    INBOX --> REC
    CP --> OUTBOX
    CP -. "恢复上下文" .-> ASSIGN
    REC --> OUTBOX
    REC -. "重排 / 人工" .-> ASSIGN
    OUTBOX --> PORTS
    OUTBOX --> METRICS
    PORTS --> INBOX
    PORTS --> PG
    PORTS <-->|消费 / 投递| RS
    RS <-->|授权 · 结果 · 控制 · 主动上报| NT

    classDef entry fill:#EEF2FF,stroke:#6366F1,color:#1E1B4B,stroke-width:1.4px
    classDef api fill:#E0F2FE,stroke:#0284C7,color:#0C4A6E,stroke-width:1.4px
    classDef core fill:#ECFDF5,stroke:#059669,color:#064E3B,stroke-width:1.4px
    classDef context fill:#FFF7ED,stroke:#EA580C,color:#7C2D12,stroke-width:1.4px
    classDef reliability fill:#FEF2F2,stroke:#DC2626,color:#7F1D1D,stroke-width:1.4px
    classDef ops fill:#F5F3FF,stroke:#7C3AED,color:#4C1D95,stroke-width:1.4px
    classDef storage fill:#F8FAFC,stroke:#475569,color:#0F172A,stroke-width:1.4px
    classDef contract fill:#FFF7ED,stroke:#EA580C,color:#7C2D12,stroke-width:1.4px,stroke-dasharray:4 3
    classDef external fill:#FFFFFF,stroke:#94A3B8,color:#475569,stroke-dasharray:5 3

    class CALLER entry
    class HTTP,CLI api
    class WF,RUN,REG,DAG,SCHED,ASSIGN,LEASE,EXEC core
    class CP,SAND context
    class INBOX,OUTBOX,REC reliability
    class METRICS,LOGS,PROBES ops
    class PORTS,PG,RS storage

    style ACCESS fill:#F8FAFF,stroke:#C7D2FE,stroke-width:1px
    style ORCH fill:#F0FDF4,stroke:#A7F3D0,stroke-width:1px
    style EXECUTION fill:#ECFDF5,stroke:#86EFAC,stroke-width:1px
    style REL fill:#FFF7F7,stroke:#FECACA,stroke-width:1px
    style OPS fill:#FAF8FF,stroke:#DDD6FE,stroke-width:1px
    style DATA fill:#F8FAFC,stroke:#CBD5E1,stroke-width:1px
```

> 实线表示控制面主要调用路径，虚线表示契约校验、策略约束、恢复上下文或运维分支。PostgreSQL 是唯一权威状态源，Redis Streams 只承担传输与缓存；NeoTask 2.0 仅作为执行面，消费授权与控制指令，并回传事件及 Lease 续期 / Checkpoint / Inventory 主动上报。
>
> 依赖方向固定为 `api / infrastructure → application → domain`；`platform` 可被各层使用，`domain` 不依赖任何框架、数据库或传输 SDK。

**发展路线图**

```mermaid
timeline
    title NeoFlow 架构演进路线图

    section v0.1（已交付）
        工程底座 : 分层配置、日志、探针
                 : PostgreSQL 与迁移
                 : YAML 定义与 DAG 引擎
                 : Shared Contracts 离线校验
                 : 统一错误与请求日志

    section v0.2（已交付）
        执行面闭环 : Redis Streams 传输
                   : 注册、心跳、Inbox
                   : 调度、优先级、容量匹配
                   : 接受超时与基础重试
                   : 执行进度、结果与 Outbox

    section v0.3（已交付）
        可靠执行 : 沙箱准入与执行证明
                 : Lease 过期与续租
                 : 实例心跳过期
                 : 执行超时与最终化
                 : 控制与检查点确认
                 : 恢复记录与人工闭环
                 : 重启恢复与安全重新分配

    section v0.4
        执行语义 : 运行输入、节点 I/O、结果存储
                 : 运行事件历史、时间线重建
                 : 持久定时器、Incident、死信重放
                 : Worker / 任务版本化
                 : 沙箱执行面（neotask-sandbox 1.0）

    section v0.5
        高级编排 : 复杂 DAG
                 : 对账
                 : 人工介入、审批信号
                 : 失败降级策略（fallback、human）
                 : 运行级记忆上下文
                 : Cron / 事件 / 资产触发
                 : 动态扇出 · 退出清理

    section v0.9
        高可用 : 多实例控制面
               : 健康监控
               : Redis 缓存层
               : 公平调度与租户配额
               : 预算与成本配额
               : 身份认证 · 策略引擎 · 审计

    section v1.0
        生产控制面 : 回填与 SLA
                   : 多租户
                   : Redis Streams GA
                   : 混沌故障矩阵 · 长稳验收
                   : 数据生命周期 · PITR 与归档
                   : 评估投影与质量信号

    section v2.0
        可视化编排控制台 : 内嵌 React 控制台（单二进制）
                         : 拖拽式工作流设计
                         : 交互式运行视图
                         : 运行时间线与单步诊断
                         : 定义版本对比与模板复用
```

> 控制面能力与内嵌 React 控制台的详细拆分见[演进路线](docs/evolution-roadmap.md)。

---

## 快速上手

### 环境要求

- **Go 1.26+**（以 `go.mod` 为准）
- **PostgreSQL 17** 用于工作流持久化（仅做校验时可省略）
- **Redis 7** 用于传输适配器（可选）

[Shared Contracts `v0.4.0`](https://contracts.helpenx.com/) 不再提交到仓库：打包（`make build`、Docker 镜像、GoReleaser 发布包）会从版本化站点拉取并校验后内嵌进产物；源码直接 `go run` 或未内嵌契约的二进制会在运行时拉取固定版本到本地缓存，无需克隆契约仓库或准备同级目录。

### Docker 安装

```bash
docker pull neotems/neoflow:latest
# 或
docker pull ghcr.io/neopen/neoflow:latest
```

直接运行拉取到的镜像（已内嵌契约，无需挂载目录）：

```bash
docker run --rm -p 8080:8080 neotems/neoflow:latest
```

### 构建与运行

```bash
git clone https://github.com/neopen/neoflow.git
cd neoflow

export NEOFLOW_DB_DSN='postgres://neoflow:neoflow@localhost:5432/neoflow?sslmode=disable'
export NEOFLOW_REDIS_URL='redis://localhost:6379/0'

docker compose up -d postgres redis
make migrate        # 显式执行迁移；启动不会自动迁移
make run
```

仅在需要覆盖内置契约包时设置外部目录：

```bash
export NEOFLOW_CONTRACTS_DIR=/path/to/helpenx-community-contracts/schemas
```

如需为本地构建预生成内嵌契约包，可运行 `make contracts`（或 `go run ./cmd/contractsync --version 0.4.0`）；生成目录已加入 `.gitignore`。

容器一键启动（从公开的 Docker Hub 或 GHCR 拉取镜像，无需克隆契约仓库）：

```bash
docker compose up -d
```

Compose 会启动 PostgreSQL/Redis、执行迁移并启动 NeoFlow，详见[部署文档](https://flow.helpenx.com/docs/deployment)。

也可以直接使用 `go`：

```bash
go run ./cmd/neoflow migrate
go run ./cmd/neoflow validate workflow.yaml
go run ./cmd/neoflow
```

`validate` 输出结构化 JSON 报告；非法定义会带稳定 `code` 的 `issues` 并以非零码退出，适合作为 CI 门禁。

### 查看与重放 Outbox 死信

```bash
go run ./cmd/neoflow outbox list --limit 50
go run ./cmd/neoflow outbox replay --ids 01J...,01K...
go run ./cmd/neoflow outbox replay --all --limit 100
```

`outbox list` 输出死信消息的尝试次数、进入死信时间与最后一次投递错误。`outbox replay` 把选中的消息重置为立即到期、`attempts=0`；`--ids` 与 `--all` 互斥，`--all` 仅重放 `--limit` 条以内的消息。两个命令都要求 `NEOFLOW_DB_DSN`（或 `database.dsn`）。

### 校验定义

```bash
go run ./cmd/neoflow validate workflow.yaml
```

```json
{
  "valid": true,
  "node_count": 2,
  "edge_count": 3,
  "issues": []
}
```

### 通过 API 创建工作流

```bash
curl -X POST http://localhost:8080/v1/workflows \
  -H 'X-NeoFlow-Tenant-ID: tenant-1' \
  -H 'Content-Type: application/json' \
  -d '{
    "definition_format": "yaml",
    "definition_document": "apiVersion: neoflow.io/v1alpha1\nkind: Workflow\nmetadata:\n  name: demo\n  version: 1\nspec:\n  nodes:\n    - id: a\n      taskType: noop\n  edges:\n    - from: START\n      to: a\n    - from: a\n      to: END\n"
  }'
```

租户身份只能来自网关注入的 `X-NeoFlow-Tenant-ID`。NeoFlow 必须部署在完成认证并剥离客户端同名头的网关之后，不得直接暴露给不可信客户端。

---

## API 参考

| 方法 | 路径 | 说明 |
| :--- | :--- | :--- |
| `GET` | `/healthz` | 存活探针；进程可响应即返回 200 |
| `GET` | `/readyz` | 就绪探针；聚合契约、数据库与 Redis 检查 |
| `GET` | `/version` | 构建信息与已加载 Schema 数量 |
| `GET` | `/metrics` | Prometheus 文本指标；当前包含 Outbox 投递尝试、成功、重试与死信计数 |
| `POST` | `/v1/workflows` | 创建工作流及首个定义版本 |
| `GET` | `/v1/workflows/{workflow_id}` | 查询当前定义摘要与投影 |
| `POST` | `/v1/workflows/{workflow_id}/definition-versions` | 发布更高版本定义 |
| `POST` | `/v1/workflow-definition-validations` | 无副作用校验定义文档 |
| `POST` | `/v1/workflows/{workflow_id}/runs` | 启动一次运行；已有活动运行时幂等返回该运行 |
| `GET` | `/v1/workflows/{workflow_id}/runs` | 查询最近运行，`limit` 默认 20、上限 100 |
| `GET` | `/v1/workflows/{workflow_id}/runs/{run_id}` | 查询运行与节点执行状态、进度 |
| `POST` | `/v1/workflows/{workflow_id}/runs/{run_id}/cancel` | 取消运行；重复取消幂等 |
| `POST` | `/v1/workflows/{workflow_id}/runs/{run_id}/pause` | 请求暂停；执行面确认后进入 PAUSED |
| `POST` | `/v1/workflows/{workflow_id}/runs/{run_id}/resume` | 恢复 PAUSED 运行并下发 RESUME |
| `GET` | `/v1/workflows/{workflow_id}/runs/{run_id}/recoveries` | 查询运行内的恢复审计记录，包含决策、状态与闭环后的新代际 |
| `GET` | `/v1/workflows/{workflow_id}/runs/{run_id}/recoveries/{recovery_id}` | 查询单条恢复审计记录 |
| `POST` | `/v1/workflows/{workflow_id}/runs/{run_id}/recoveries/{recovery_id}/resolve` | 以 `REQUEUE` 或 `ABORT` 闭环未完成的 `MANUAL` 恢复；重复提交相同动作幂等 |

错误响应结构固定：

```json
{
  "error": {
    "code": "not_found",
    "message": "resource not found"
  }
}
```

> 状态码、载荷上限与校验错误映射见 [HTTP 接口文档](https://flow.helpenx.com/docs/api)。请求与响应遵循 Shared Contracts `workflow` 领域（`0.4.0`）。
>

---

## 配置

配置优先级：内置默认值 < YAML 文件 < 环境变量。通过 `NEOFLOW_CONFIG` 指定 YAML，结构见 [configs/config.example.yaml](configs/config.example.yaml) 与 [.env.example](.env.example)。

| 变量 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `NEOFLOW_CONFIG` | 空 | YAML 配置文件路径 |
| `NEOFLOW_ENV` | `development` | 运行环境标签 |
| `NEOFLOW_HTTP_ADDR` | `:8080` | HTTP 监听地址 |
| `NEOFLOW_LOG_LEVEL` | `info` | `debug` / `info` / `warn` / `error` |
| `NEOFLOW_SHUTDOWN_TIMEOUT` | `10s` | 优雅关闭超时 |
| `NEOFLOW_DB_DSN` | 空 | PostgreSQL DSN；为空时禁用数据库相关能力 |
| `NEOFLOW_DB_MAX_CONNS` | `10` | 连接池大小（1–1000） |
| `NEOFLOW_DB_CONNECT_TIMEOUT` | `5s` | 建立连接超时 |
| `NEOFLOW_CONTRACTS_DIR` | 空 | 可选的外部 Shared Contracts Schema 根目录；设置后覆盖内嵌与站点拉取 |
| `NEOFLOW_CONTRACTS_PROFILE` | `neoflow` | `profiles/` 下的消费者画像；置空时加载全部 Schema |
| `NEOFLOW_CONTRACTS_BASE_URL` | `https://contracts.helpenx.com` | 版本化契约站点地址；用于构建拉取与运行期缓存拉取 |
| `NEOFLOW_CONTRACTS_VERSION` | `0.4.0` | 固定契约版本；不跟随 `latest` |
| `NEOFLOW_CONTRACTS_CACHE_DIR` | 系统用户缓存目录 | 运行期拉取缓存根目录；最终目录为 `<cache>/v<version>` |
| `NEOFLOW_REDIS_URL` | 空 | Redis Streams 地址；启用时要求数据库 DSN |
| `NEOFLOW_REDIS_PREFIX` | `neoflow` | Stream 键前缀 |
| `NEOFLOW_REDIS_CONSUMER_GROUP` | `neoflow` | 消费组 |
| `NEOFLOW_REDIS_CONSUMER_NAME` | 主机名-进程号 | 消费者名，多副本必须唯一 |
| `NEOFLOW_REDIS_CLAIM_MIN_IDLE` | `30s` | Pending 回收的空闲阈值 |
| `NEOFLOW_REDIS_MAX_DELIVERIES` | `5` | 超过后进入死信流 |

空白环境变量视为未设置。键布局与消费语义见[传输与消息文档](https://flow.helpenx.com/docs/transport)。

---

## 目录结构

```text
cmd/contractsync/                  构建期契约同步工具
cmd/neoflow/                       进程入口与 CLI
configs/                           配置示例
internal/app/                      依赖装配与生命周期
internal/api/                      HTTP 路由、Handler 与探针
internal/application/ports/        Repository / UoW / Outbox / Transport / Clock / ID 端口
internal/application/registry/     NeoTask 注册与心跳用例
internal/application/workflow/     Workflow 定义用例
internal/config/                   分层配置
internal/contracts/                Shared Contracts 加载与校验
internal/domain/dag/               DAG 模型、校验与推进引擎
internal/domain/registry/          Worker 实例聚合与心跳规则
internal/domain/statemachine/      通用状态机
internal/domain/workflow/          Workflow 聚合与状态
internal/infrastructure/memory/    内存适配器（测试与本地开发）
internal/infrastructure/postgres/  PostgreSQL 连接池、仓储与迁移
internal/infrastructure/redisstream/ Redis Streams 传输适配器
internal/messaging/                Inbox 去重与消息处理
internal/platform/                 时钟、标识生成与 HTTP 基础能力
internal/protocol/                 消息类型、逻辑主题与 Schema 标识
migrations/                        内嵌 SQL 迁移
docs/                              版本兼容矩阵与内部演进文档（公开文档见官网）
```

---

## 开发

```bash
make contracts    # 从版本化站点拉取并校验内嵌契约包
make build        # 构建带版本信息的 bin/neoflow
make test         # 单元测试
make test-race    # 竞态检测（需要 CGO 工具链）
make vet          # go vet
make lint         # golangci-lint（需本地安装）
make tidy         # go mod tidy
```

集成测试按需启用：

```bash
NEOFLOW_TEST_DSN='postgres://neoflow:neoflow@localhost:5432/neoflow?sslmode=disable' \
NEOFLOW_TEST_REDIS_URL='redis://localhost:16379/0' \
go test -count=1 ./...
```

- PostgreSQL 测试覆盖迁移、仓储、事务 Outbox 与重启恢复。
- Redis 测试覆盖发布/订阅、ACK 与死信路由。
- 契约测试默认加载构建时内嵌的 Shared Contracts 契约包；源码未生成内嵌包时从版本化站点拉取并缓存，设置 `NEOFLOW_CONTRACTS_DIR` 时校验外部契约目录。

---

## 贡献指南

欢迎提交 Issue 和 Pull Request。

1. Fork 项目。
2. 创建特性分支（`git checkout -b feature/amazing`）。
3. 一个提交只解决一件事，并补充测试。
4. 运行 `gofmt`、`go vet` 与相关测试。
5. 提交信息遵循 [Conventional Commits](https://www.conventionalcommits.org/)。
6. 提交 Pull Request，说明动机、行为变化与测试证据。

跨服务字段与消息必须先修改权威契约源仓库，不得在 NeoFlow 内部扩展线协议。

---

## 问题反馈

- **提交 Issue**：https://github.com/neopen/neoflow/issues
- **功能建议**：使用 Enhancement 标签
- **Bug 报告**：使用 Bug 标签并提供复现步骤
- **安全漏洞**：请通过邮件私下报告，不要公开提交 Issue

---

## 许可证

Apache License 2.0 © 2026 neopen (余一叶知秋尽)

---

## 联系方式

- 官网：https://flow.helpenx.com
- GitHub：https://github.com/neopen/neoflow
- 邮箱：neopen.dev@gmail.com
- HelpenX：https://helpenx.com/
