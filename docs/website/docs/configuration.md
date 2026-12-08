---
sidebar_label: 配置参考
description: NeoFlow YAML 配置结构、环境变量、优先级、Redis Streams 参数与校验约束。
---

# 配置参考

配置优先级：**默认值 < YAML 文件（`NEOFLOW_CONFIG`） < 环境变量**。YAML 使用严格字段校验，未知字段会阻止启动。环境变量未设置时保留文件或默认值。

## 1. YAML 结构

```yaml
environment: production
server:
  addr: ":8080"
  read_header_timeout: 5s
  read_timeout: 30s
  write_timeout: 30s
  idle_timeout: 60s
  shutdown_timeout: 10s
log:
  level: info
database:
  dsn: postgres://neoflow:secret@postgres:5432/neoflow?sslmode=disable
  max_conns: 10
  connect_timeout: 5s
contracts:
  dir: /app/contracts/schemas
  profile: neoflow
transport:
  redis:
    url: redis://redis:6379/0
    prefix: neoflow
    consumer_group: neoflow
    consumer_name: neoflow-1
    pool_size: 10
    dial_timeout: 5s
    read_timeout: 5s
    write_timeout: 5s
    claim_min_idle: 30s
    read_block: 5s
    stream_max_len: 10000
    delivery_batch: 16
    max_deliveries: 5
```

## 2. 环境变量

### 基础

| 变量 | 默认 | 说明 |
|---|---|---|
| `NEOFLOW_CONFIG` | 空 | YAML 配置文件路径；不存在则启动失败 |
| `NEOFLOW_ENV` | `development` | 运行环境标识，进入日志字段 |
| `NEOFLOW_HTTP_ADDR` | `:8080` | HTTP 监听地址 |
| `NEOFLOW_LOG_LEVEL` | `info` | `debug` / `info` / `warn` / `error` |
| `NEOFLOW_SHUTDOWN_TIMEOUT` | `10s` | 优雅关闭等待时间 |

### 数据库与契约

| 变量 | 默认 | 说明 |
|---|---|---|
| `NEOFLOW_DB_DSN` | 空 | PostgreSQL DSN；为空时数据库 API 与循环禁用 |
| `NEOFLOW_DB_MAX_CONNS` | `10` | 连接池上限，`1`–`1000` |
| `NEOFLOW_DB_CONNECT_TIMEOUT` | `5s` | 连接超时 |
| `NEOFLOW_CONTRACTS_DIR` | `../helpenx-community-contracts/schemas` | Schema 目录 |
| `NEOFLOW_CONTRACTS_PROFILE` | `neoflow` | 消费方画像 |

### Redis Streams

| 变量 | 默认 | 说明 |
|---|---|---|
| `NEOFLOW_REDIS_URL` | 空 | 为空时禁用消息传输 |
| `NEOFLOW_REDIS_PREFIX` | `neoflow` | 键前缀 |
| `NEOFLOW_REDIS_CONSUMER_GROUP` | `neoflow` | 消费组 |
| `NEOFLOW_REDIS_CONSUMER_NAME` | 空 | 消费者名称；多副本必须唯一 |
| `NEOFLOW_REDIS_POOL_SIZE` | `10` | 连接池大小 |
| `NEOFLOW_REDIS_DIAL_TIMEOUT` | `5s` | 建连超时 |
| `NEOFLOW_REDIS_READ_TIMEOUT` | `5s` | 读超时 |
| `NEOFLOW_REDIS_WRITE_TIMEOUT` | `5s` | 写超时 |
| `NEOFLOW_REDIS_CLAIM_MIN_IDLE` | `30s` | Pending 回收最小空闲时间 |
| `NEOFLOW_REDIS_READ_BLOCK` | `5s` | `XREADGROUP` 阻塞时间 |
| `NEOFLOW_REDIS_STREAM_MAX_LEN` | `10000` | Stream 裁剪长度 |
| `NEOFLOW_REDIS_DELIVERY_BATCH` | `16` | 单批读取条数 |
| `NEOFLOW_REDIS_MAX_DELIVERIES` | `5` | 超过后进入死信流 |

## 3. 校验约束

启动前会校验：

- `environment`、`server.addr`、`contracts.dir` 非空。
- 所有超时为正值。
- 日志级别属于四个枚举。
- `database.max_conns` 在 `1`–`1000`。
- `contracts.profile` 仅含小写字母、数字与连字符。
- Redis 参数：Pool 大小、批大小、最大投递次数、Stream 长度必须为正；URL 为空时 Redis 参数不启用。

任一约束失败都会阻止启动，不做降级。

## 4. 配置组合

| 场景 | 必需配置 | 行为 |
|---|---|---|
| 仅探针/契约检查 | 无 DSN | 无数据库 API 与调度循环 |
| 本地完整控制面 | DSN + Redis | 全部 API、消费与后台循环 |
| 无 Redis 的 API 模式 | 仅 DSN | Definition/Run API 可用，无跨服务消息 |
| Redis 无 DSN | — | 启动失败：`redis transport requires a database dsn` |

## 5. 变更与重启

- 修改环境变量或 YAML 后必须重启进程，当前不支持热加载。
- 契约目录在启动时一次性加载；更新契约需要重启。
- 生产变更前先在预发确认 `/version` 的 `contract_schemas` 与预期一致。

相关：[部署](deployment.md)、[运维手册](operations.md)、[快速开始](quickstart.md)。
