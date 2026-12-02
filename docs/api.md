# HTTP 接口

**版本**：v1.1  
**状态**：已实现运维探针与 Workflow Definition API；Workflow 生命周期控制、Execution / Human Interaction API 待实现（Phase 2 起）。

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

### Workflow Definition API

请求与响应结构以 Shared Contracts `workflow` 领域（0.1.0）为准。定义文档以 YAML 文本传递，内部结构由 NeoFlow 定义文档规范约束。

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

## 3. 中间件行为

| 中间件 | 行为 |
|---|---|
| `Recover` | 捕获 panic，记录日志，返回 500 统一错误结构 |
| `LogRequests` | 记录 method、path、status、耗时 |

## 4. 规划中的外部 API

以下分组来自 [development-plan.md](development-plan.md) 第 14 节。Workflow 定义的创建、查询、版本发布与校验已实现；其余操作实施时须继续完成细粒度授权与审计：

- Workflow：启动、暂停、恢复、取消、查询执行。
- Execution：查询执行、节点执行、进度、结果。
- Human Interaction：待办查询、提交结果、取消。
- Operations：实例、健康、调度、恢复记录、系统状态。

未实现接口的路径、请求体与响应字段需先与 Shared Contracts 对齐，不在本文预设未定稿的路径。

## 5. 与 NeoTask 的接口

NeoFlow ↔ NeoTask 的消息类型与字段以契约仓库规范 **HEPX-SC-INT-002** 为准，见 `helpenx-shared-contracts/docs/integration/neoflow-neotask-protocol.md`。传输适配器不在 `api` 包内实现。
