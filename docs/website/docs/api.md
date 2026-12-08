---
sidebar_label: HTTP 接口
description: NeoFlow HTTP API：探针、指标、Workflow Definition、运行生命周期、错误码与中间件行为。
---

# HTTP 接口

**版本**：v1.2  
**状态**：已实现运维探针、Workflow Definition API 与 Workflow Run 生命周期（启动、查询、取消、历史）；Execution / Human Interaction API 待实现。v0.4 计划增加运行输入/输出、运行事件时间线、Incident 与定时器相关端点。

## 1. 通用约定

- 仅支持 JSON 响应，`Content-Type: application/json; charset=utf-8`。
- 路由使用 Go 1.22+ 的 method pattern，未注册路径或方法返回 404。
- 时间字段统一 UTC，RFC 3339。
- 错误响应结构固定：

```json
{
  "error": {
    "code": "not_found",
    "message": "resource not found"
  }
}
```

- 未知路径示例：`GET /unknown` → `404`，code `not_found`。
- 响应先序列化后写出，序列化失败不会产生半截 JSON。
- 创建、查询与发布端点要求配置 `NEOFLOW_DB_DSN`，未配置时返回 `503`，code `storage_unavailable`；校验端点不依赖存储，未配置数据库时仍可用。
- 租户身份从 `X-NeoFlow-Tenant-ID` 请求头读取，由完成认证的上游网关注入。请求体不携带租户，也不接受客户端可伪造的租户字段。部署时必须剥离客户端自带的同名头，且不得将 NeoFlow 直接暴露给不可信客户端。
- 校验端点只做纯计算，不读取或写入租户数据，因此不要求租户头。

## 2. 已实现端点

### GET /healthz

存活探针。进程可响应即 200，不检查外部依赖。

```json
{"status":"ok"}
```

### GET /readyz

就绪探针。聚合所有 `health.Checker`，每个检查有独立超时；任一失败返回 503。

```json
{
  "status": "ok",
  "checks": [
    {"name": "contracts", "status": "ok"},
    {"name": "database", "status": "ok"}
  ]
}
```

| 检查名 | 来源 | 说明 |
|---|---|---|
| `contracts` | `contracts.RegistryChecker` | 已加载 Schema 数量大于 0 |
| `database` | `postgres.PoolChecker` | 连接池 Ping；未配置 DSN 时不注册 |

失败示例（503）：

```json
{
  "status": "failed",
  "checks": [
    {"name": "contracts", "status": "ok"},
    {"name": "database", "status": "failed", "error": "database unavailable"}
  ]
}
```

### GET /version

构建信息与契约加载数量。

```json
{
  "version": "dev",
  "commit": "unknown",
  "build_date": "unknown",
  "contract_schemas": 97
}
```

`version`、`commit`、`build_date` 由构建时 `-ldflags` 注入；本地 `go run` 为占位值。

### GET /metrics

以 Prometheus 文本格式暴露进程内指标，当前覆盖 Outbox 投递：

```
# HELP neoflow_outbox_publish_attempts_total Total Outbox messages handed to the transport.
# TYPE neoflow_outbox_publish_attempts_total counter
neoflow_outbox_publish_attempts_total 42
# TYPE neoflow_outbox_publish_succeeded_total counter
neoflow_outbox_publish_succeeded_total 39
# TYPE neoflow_outbox_publish_retries_total counter
neoflow_outbox_publish_retries_total 2
# TYPE neoflow_outbox_publish_dead_lettered_total counter
neoflow_outbox_publish_dead_lettered_total 1
```

- `attempts`：每次调用传输层投递计数，失败也算一次。
- `succeeded`：成功标记为已发布的消息数。
- `retries`：成功写入退避重试的消息数。
- `dead_lettered`：达到最大尝试次数并进入死信的消息数。

指标为进程内累计值，进程重启后归零；多副本部署时由 Prometheus 按实例聚合。

### Workflow Definition API

请求与响应结构以 Shared Contracts `workflow` 领域（0.3.0）为准。定义文档以 YAML 文本传递，内部结构由 NeoFlow 定义文档规范约束。

| 方法 | 路径 | 用途 | 请求 Schema | 成功响应 |
|---|---|---|---|---|
| `POST` | `/v1/workflows` | 创建 Workflow 及首个定义版本 | `workflow-definition-create-request` | `201` + `workflow-definition-summary`，`Location` 指向新资源 |
| `GET` | `/v1/workflows/{workflow_id}` | 查询当前摘要与定义投影 | — | `200` + `workflow-definition-view` |
| `POST` | `/v1/workflows/{workflow_id}/definition-versions` | 发布更高版本定义 | `workflow-definition-publish-request` | `200` + `workflow-definition-summary` |
| `POST` | `/v1/workflow-definition-validations` | 无副作用校验定义文档 | `workflow-definition-validation-request` | `200` + `workflow-definition-validation-response` |

创建示例：

```bash
curl -X POST http://localhost:8080/v1/workflows \
  -H 'X-NeoFlow-Tenant-ID: tenant-1' \
  -H 'Content-Type: application/json' \
  -d '{"definition_format":"yaml","definition_document":"apiVersion: neoflow.io/v1alpha1\nkind: Workflow\nmetadata:\n  name: demo\n  version: 1\nspec:\n  nodes:\n    - id: a\n      taskType: noop\n  edges:\n    - from: START\n      to: a\n    - from: a\n      to: END\n"}'
```

校验始终返回 `200`，通过与否由 `valid` 与稳定 `issues` 表达：

```json
{
  "valid": false,
  "node_count": 0,
  "edge_count": 0,
  "issues": [
    {"code": "api_version_unsupported", "message": "apiVersion \"\" is not supported, want \"neoflow.io/v1alpha1\""}
  ]
}
```

发布请求体的 `workflow_id` 必须与路径一致，否则返回 `400`，code `workflow_id_mismatch`。创建与发布时定义非法返回 `422`，响应 code 使用稳定的定义校验码（如 `yaml_invalid`、`edge_endpoint_unknown`）。

| 状态码 | code | 场景 |
|---|---|---|
| `400` | `invalid_request` | 请求体非法、未知字段、格式不是 `yaml`、文档为空 |
| `401` | `unauthenticated` | 缺少网关租户头 |
| `404` | `not_found` | 工作流不存在或不属于当前租户 |
| `409` | `conflict` / `version_conflict` / `invalid_state` | 并发冲突、版本未递增、当前状态不允许发布 |
| `413` | `payload_too_large` | 请求体或定义文档超限 |
| `422` | 定义校验码 / `definition_name_mismatch` | 定义非法、发布名称与现有工作流不一致 |
| `503` | `storage_unavailable` | 未配置数据库 |

### Workflow Run API

运行接口要求租户头与数据库。启动会冻结当前定义版本并初始化节点执行状态：入口节点为 `READY`，其余为 `PENDING`。

| 方法 | 路径 | 用途 | 成功响应 |
|---|---|---|---|
| `POST` | `/v1/workflows/{workflow_id}/runs` | 启动一次运行；已有活动运行时幂等返回该运行 | `201` + 运行视图，`Location` 指向运行 |
| `GET` | `/v1/workflows/{workflow_id}/runs` | 查询最近运行，`limit` 默认 20、上限 100 | `200` + `{"runs":[...]}` |
| `GET` | `/v1/workflows/{workflow_id}/runs/{run_id}` | 查询运行与节点执行状态 | `200` + 运行视图 |
| `POST` | `/v1/workflows/{workflow_id}/runs/{run_id}/cancel` | 取消运行；重复取消幂等 | `200` + 运行视图 |
| `POST` | `/v1/workflows/{workflow_id}/runs/{run_id}/pause` | 请求暂停；有活动授权时进入 PAUSING，确认后 PAUSED | `200` + 运行视图 |
| `POST` | `/v1/workflows/{workflow_id}/runs/{run_id}/resume` | 恢复 PAUSED 运行并下发 RESUME | `200` + 运行视图 |

运行视图字段：

```json
{
  "run": {
    "run_id": "01a23c2e-5694-72bc-a4a7-829a9426a1fe",
    "workflow_id": "01a23c2e-555c-730c-9e0c-d5dce97f452b",
    "definition_version": "1",
    "state": "RUNNING",
    "revision": 1,
    "created_at": "2026-12-03T13:53:19Z",
    "started_at": "2026-12-03T13:53:19Z",
    "updated_at": "2026-12-03T13:53:19Z"
  },
  "nodes": [
    {
      "node_execution_id": "01a23c2e-5694-7b0f-9a91-9020d18a228a",
      "node_id": "a",
      "task_type": "noop",
      "state": "READY",
      "attempt": 0,
      "fencing_token": 0,
      "progress_percent": 0,
      "updated_at": "2026-12-03T13:53:19Z"
    }
  ]
}
```

运行状态：`RUNNING`、`PAUSING`、`PAUSED`、`CANCELLING`、`CANCELLED`、`SUCCEEDED`、`FAILED`、`TIMED_OUT`。节点状态：`PENDING`、`READY`、`RUNNING`、`SUCCEEDED`、`FAILED`、`CANCELLED`、`TIMED_OUT`。同一工作流同时至多一个活动运行；状态不允许的操作返回 `409`，code `invalid_state`。

取消/暂停/恢复会为活动授权写入控制消息（携带 assignment 与 FencingToken）；PAUSE 需执行面 ACK/结果完成后运行才进入 PAUSED。取消的 ACK/结果记录在 control_requests。

当前启动运行不接受业务输入，派发到执行面的 `task_input` 为空；节点输入/输出、结果查询与运行事件时间线属于 v0.4「执行语义与运行历史」范围。

## 3. 中间件行为

| 中间件 | 行为 |
|---|---|
| `Recover` | 捕获 panic，记录日志，返回 500 统一错误结构 |
| `LogRequests` | 记录 method、path、status、耗时 |

## 4. 规划中的外部 API

以下分组来自内部实施计划的第 14 节。Workflow 定义管理与运行生命周期（启动、查询、取消、历史）已实现；其余操作实施时须继续完成细粒度授权与审计：

- Run Inputs / Outputs：启动参数、输入快照、节点结果与 Artifact 引用（v0.4）。
- Run History：运行事件时间线、状态重建与重放基础（v0.4）。
- Incident / Timer：Incident 查询与处理、定时器与长等待（v0.4 ~ v0.5）。
- Execution：查询执行、节点执行、进度、结果。
- Human Interaction：待办查询、提交结果、取消。
- Operations：实例、健康、调度、恢复记录、系统状态。
- OpenAPI 3.1、幂等键、游标分页与 Webhook（v0.5 ~ v0.9）。

未实现接口的路径、请求体与响应字段需先与 Shared Contracts 对齐，不在本文预设未定稿的路径。

## 5. 与 NeoTask 的接口

NeoFlow ↔ NeoTask 的消息类型与字段以契约规范 **HEPX-SC-INT-002** 为准（由权威契约源仓库维护）。传输适配器不在 `api` 包内实现。
