---
sidebar_label: 工作流定义
description: NeoFlow YAML 定义结构、节点字段、DAG 规则、版本冻结、校验错误码与完整示例。
---

# 工作流定义

NeoFlow 以 `neoflow.io/v1alpha1` 的 YAML 文档作为唯一编排入口。定义通过严格解析与语义校验后转换为不可变 DAG；非法文档在入口即被拒绝，不把歧义留到运行期。

## 1. 文档结构

```yaml
apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: demo
  version: 1
spec:
  nodes:
    - id: fetch
      taskType: http.fetch
      agent: fetcher
      priority: 10
      timeout: 2m
      retry:
        maxAttempts: 3
        backoff: 5s
  edges:
    - from: START
      to: fetch
    - from: fetch
      to: END
```

| 字段 | 必填 | 规则 |
|---|---|---|
| `apiVersion` | 是 | 目前只接受 `neoflow.io/v1alpha1` |
| `kind` | 是 | 目前只接受 `Workflow` |
| `metadata.name` | 是 | 非空，最多 256 字符；发布时名称必须与已有 Workflow 一致 |
| `metadata.version` | 是 | `>= 1`；同一 Workflow 发布版本必须单调递增 |
| `spec.nodes` | 是 | 节点列表；节点 `id` 必须唯一 |
| `spec.edges` | 是 | 有向边列表；端点必须是 `START`、`END` 或已声明节点 |

YAML 使用严格字段校验：未知字段直接报错，避免拼写错误被静默忽略。定义文档大小与请求体限制由 API 层控制（超限返回 `413`）。

## 2. 节点字段

| 字段 | 类型 | 默认值 | 说明 |
|---|---|---|---|
| `id` | string | — | 节点唯一标识，不能与 `START` / `END` 冲突 |
| `taskType` | string | — | 任务类型；调度时与 Worker 能力广告匹配 |
| `agent` | string | 空 | 可选 Agent 约束；为空时匹配任意具备该能力的 Agent |
| `priority` | int | `50` | `0` 最高、`100` 最低；影响 READY 队列与派发顺序 |
| `timeout` | duration | 全局默认 `10m` | 节点执行超时；必须为正时长 |
| `retry.maxAttempts` | int | `1` | `1`–`10`；`1` 表示不自动重试 |
| `retry.backoff` | duration | `0s` | 失败重排前的退避时间，不得为负 |
| `join` | enum | `ALL` | v0.1 仅支持 `ALL`；条件汇聚留待后续版本 |
| `executionTrust` | enum | 空/`TRUSTED` | `UNTRUSTED` 时必须同时声明 `sandboxPolicy` |
| `sandboxPolicy` | object | 空 | 沙箱隔离要求，见[沙箱与执行证明](sandbox.md) |

节点优先级在运行启动时冻结到节点执行快照，后续修改定义不会影响已启动运行。

## 3. 边与 DAG 规则

- 必须能从 `START` 到达节点，并能从节点到达 `END`；孤立节点会被拒绝。
- 禁止自环与重复边；图必须无环。
- 一个节点可以扇出到多个下游，也可以等待多个上游汇聚。
- 汇聚默认 `ALL`：所有上游成功后才进入 `READY`。
- 边上的 `condition` 在 v0.1 不支持，声明即返回 `field_unsupported`；条件分支属于 v0.5 范围。
- `join` 仅接受 `ALL`；其他策略返回 `join_policy_unsupported`。

非法 DAG 不会进入调度；即使通过 API 直接写入，也会在执行前被定义校验拒绝。

## 4. 版本与不可变性

1. 创建 Workflow 时提交第一个定义版本。
2. 发布新版本时 `metadata.version` 必须高于当前版本，且 `metadata.name` 与现有 Workflow 一致。
3. 定义版本只追加、不修改；运行启动时冻结当时版本号与 DAG 快照。
4. 同一 Workflow 同时最多一个活动运行；新运行需等待或取消当前运行。
5. 并发发布同一版本会因乐观锁或唯一约束返回 `409`。

## 5. 校验流程与错误码

`neoflow validate` 与创建/发布接口使用同一套解析器：

1. YAML 语法与严格字段。
2. `apiVersion` / `kind`。
3. 名称、版本。
4. 节点字段、优先级、超时、重试、沙箱组合。
5. 边端点、重复、自环、环与可达性。

常见稳定错误码：

| 错误码 | 场景 |
|---|---|
| `yaml_empty` / `yaml_invalid` | 文档为空或 YAML 语法错误 |
| `api_version_unsupported` / `kind_unsupported` | 版本或资源类型不支持 |
| `name_empty` / `name_too_long` / `version_invalid` | 元数据不合法 |
| `priority_invalid` | 优先级不在 `0`–`100` |
| `timeout_invalid` | 超时不是正时长 |
| `retry_invalid` | 尝试次数或退避不合法 |
| `sandbox_policy_invalid` | 信任级别与沙箱策略组合非法 |
| `join_policy_unsupported` / `field_unsupported` | 使用了当前版本未支持的语义 |
| `edge_endpoint_unknown` / `edge_duplicate` / `cycle_detected` | DAG 结构非法 |

`validate` 始终以结构化 JSON 返回问题列表；创建与发布在定义非法时返回 `422`。

## 6. 完整示例

```yaml
apiVersion: neoflow.io/v1alpha1
kind: Workflow
metadata:
  name: media-pipeline
  version: 3
spec:
  nodes:
    - id: plan
      taskType: media.plan
      agent: planner
      priority: 10
      timeout: 1m
      retry:
        maxAttempts: 3
        backoff: 2s
    - id: render
      taskType: media.render
      agent: renderer
      priority: 30
      timeout: 10m
      retry:
        maxAttempts: 2
        backoff: 10s
      executionTrust: UNTRUSTED
      sandboxPolicy:
        isolationLevel: CONTAINER
        network:
          mode: DENY_ALL
        fileSystem:
          mode: READ_ONLY_INPUTS
        secrets:
          mode: NONE
    - id: publish
      taskType: media.publish
      agent: publisher
      priority: 50
      timeout: 30s
  edges:
    - from: START
      to: plan
    - from: plan
      to: render
    - from: render
      to: publish
    - from: publish
      to: END
```

## 7. 当前不支持的语义

以下能力不会静默忽略，而是明确拒绝或留待后续版本：

- 节点输入/输出映射与结果持久化（v0.4）。
- 条件边、动态分支、循环与子流程（v0.5）。
- 人工等待与信号节点（v0.5）。
- 运行级参数与模板表达式。

定义能力边界与版本映射见[路线图](roadmap.md)；字段级契约以 Shared Contracts 为准。
