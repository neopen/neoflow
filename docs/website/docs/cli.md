---
sidebar_label: CLI 命令
description: neoflow serve、migrate、validate 与 outbox 子命令的参数、退出码与使用示例。
---

# CLI 命令

`neoflow` 是单二进制入口，提供控制面启动、迁移、定义校验与 Outbox 死信运维命令。

```bash
neoflow <command> [flags]
```

| 命令 | 作用 | 是否需要数据库 |
|---|---|---|
| `serve`（默认） | 启动 HTTP 服务、消息消费与后台循环 | 可选；无 DSN 时仅提供只读探针 |
| `migrate` | 显式执行数据库迁移 | 是 |
| `validate <file>` | 无副作用校验工作流定义 | 否 |
| `outbox list` | 列出死信消息 | 是 |
| `outbox replay` | 重放指定或批量死信 | 是 |

未指定命令时等价于 `serve`。未知命令返回非零退出码并列出支持的命令。

## 1. serve

```bash
neoflow serve
# 等价于
neoflow
```

启动内容：

- HTTP API、探针与 `/metrics`。
- 调度、接受超时、Lease 过期、执行超时、控制超时与 Worker 健康扫描循环。
- Outbox 投递循环。
- 配置了 Redis 时启动消息订阅与 Inbox 去重。

无 `NEOFLOW_DB_DSN` 时数据库相关 API 与后台循环不可用，`/readyz` 只聚合契约检查；配置了 Redis 但缺少 DSN 会直接启动失败。

## 2. migrate

```bash
neoflow migrate
```

按内嵌迁移目录执行未应用的版本，成功后输出 `database migrated`。启动不会自动迁移；生产发布必须先执行向后兼容迁移，再滚动应用。

## 3. validate

```bash
neoflow validate workflow.yaml
```

输出结构化 JSON 报告：

```json
{
  "valid": true,
  "node_count": 2,
  "edge_count": 3,
  "issues": []
}
```

非法定义返回非零退出码，`issues` 中每个问题包含稳定 `code` 与消息，适合作为 CI 门禁。校验不写数据库、不创建 Workflow。

## 4. outbox list

```bash
neoflow outbox list --limit 50
```

| 参数 | 默认 | 说明 |
|---|---|---|
| `--limit` | `100` | 最多列出的死信数量，范围 `1`–`10000` |

输出列：`ID`、`TYPE`、`TOPIC`、`SUBJECT`、`ATTEMPTS`、`DEAD_LETTERED_AT`、`LAST_ERROR`。无死信时输出 `no dead-lettered messages`。

## 5. outbox replay

```bash
neoflow outbox replay --ids <id-1>,<id-2>
neoflow outbox replay --all --limit 100
```

| 参数 | 说明 |
|---|---|
| `--ids` | 逗号分隔的消息 ID；空项报错，重复项自动去重 |
| `--all` | 按死信时间顺序批量重放 |
| `--limit` | `--all` 的最大条数，默认 `100` |

`--ids` 与 `--all` 互斥。重放会把 `attempts` 归零、`next_attempt_at` 置为当前时间、清空 `last_error` 与 `dead_lettered_at`；仅影响未发布且仍处于死信状态的消息，重复执行返回 `0`。

## 6. 退出码

| 码 | 含义 |
|---|---|
| `0` | 成功 |
| 非零 | 参数错误、配置错误、数据库/迁移失败、定义非法或运行时启动失败 |

`validate` 的定义非法属于预期结果，但仍以非零码退出，便于流水线阻断。

相关：[快速开始](quickstart.md)、[配置参考](configuration.md)、[运维手册](operations.md)。
