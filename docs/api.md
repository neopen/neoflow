# HTTP 接口

**版本**：v1.0  
**状态**：当前仅提供运维探针；Workflow / Execution / Human Interaction API 尚未实现（Phase 2 起）。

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
  "contract_schemas": 90
}
```

`version`、`commit`、`build_date` 由构建时 `-ldflags` 注入；本地 `go run` 为占位值。

## 3. 中间件行为

| 中间件 | 行为 |
|---|---|
| `Recover` | 捕获 panic，记录日志，返回 500 统一错误结构 |
| `LogRequests` | 记录 method、path、status、耗时 |

## 4. 规划中的外部 API

以下分组来自 [development-plan.md](development-plan.md) 第 14 节，实施时须先完成认证、授权与租户隔离：

- Workflow：创建、查询、启动、暂停、恢复、取消、查询执行。
- Execution：查询执行、节点执行、进度、结果。
- Human Interaction：待办查询、提交结果、取消。
- Operations：实例、健康、调度、恢复记录、系统状态。

接口路径、请求体与响应字段需先与 Shared Contracts 对齐再实现，不在本文预设未定稿的路径。

## 5. 与 NeoTask 的接口

NeoFlow ↔ NeoTask 的消息类型与字段以契约仓库规范 **HEPX-SC-INT-002** 为准，见 `helpenx-shared-contracts/docs/integration/neoflow-neotask-protocol.md`。传输适配器不在 `api` 包内实现。
