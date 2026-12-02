# 运维手册

**版本**：v1.0  
**适用**：Phase 0 单实例部署。指标、追踪与审计尚未实现。

## 1. 探针语义

| 探针 | 端点 | 判定 | 失败动作 |
|---|---|---|---|
| 存活 | `GET /healthz` | 进程能响应即 200 | 连续失败由编排系统重启容器 |
| 就绪 | `GET /readyz` | 所有检查通过才 200，否则 503 | 从负载均衡摘除，不重启 |

就绪检查项：

- `contracts`：Schema 注册数量大于 0。
- `database`：连接池 Ping，仅在配置 DSN 时存在。

不可用依赖不应导致进程退出；就绪失败只表示暂不接流量。

## 2. 日志

输出为 stdout 上的 JSON，字段固定：

| 字段 | 说明 |
|---|---|
| `time` | 时间戳 |
| `level` | 日志级别 |
| `msg` | 消息 |
| `service` | 固定为 `neoflow` |
| `env` | 运行环境标签 |

请求日志附加 `method`、`path`、`status`、`duration_ms`；panic 日志附加 `panic`、`stack`。

常用查询：

```bash
# 5xx 请求
docker logs neoflow 2>&1 | jq 'select(.status >= 500)'
# panic
docker logs neoflow 2>&1 | jq 'select(.msg == "panic recovered")'
# 慢请求
docker logs neoflow 2>&1 | jq 'select(.duration_ms > 1000)'
```

日志不记录请求体、DSN 或凭据。新增日志时不得写入秘密材料。

## 3. 启动失败排查

| 现象 | 可能原因 | 处理 |
|---|---|---|
| 进程立即退出，日志含配置错误 | YAML 未知字段、非法时长、非法日志级别、连接数越界 | 对照 `configs/config.example.yaml` 修正 |
| 进程立即退出，日志含契约错误 | `NEOFLOW_CONTRACTS_DIR` 不存在、无 `*.schema.json`、Schema 编译失败 | 确认目录挂载与契约仓库版本 |
| 进程启动但 `/readyz` 503 | 数据库不可达或契约检查失败 | 查看 `checks[].error` |
| 404 且带 JSON 错误体 | 路径或方法不匹配 | 使用 `GET` 与已注册路径 |

启动失败属于快速失败设计，不做降级重试。

## 4. 运行时故障

| 场景 | 观察 | 处置 |
|---|---|---|
| 数据库短暂中断 | `/readyz` 503，`database` 检查报错；进程存活 | 恢复数据库后自动恢复就绪 |
| 契约目录被卸载 | 启动期已加载进内存，运行期不受影响 | 重新部署时确保挂载 |
| 持续 5xx | 日志 `internal_error` 或 panic 堆栈 | 保留日志与版本号，回滚或修复 |
| 关闭缓慢 | 在途请求超过 `NEOFLOW_SHUTDOWN_TIMEOUT` | 提高终止宽限期或关闭超时 |

## 5. 优雅关闭

发送 SIGTERM 后：

1. HTTP 停止接收新连接。
2. 在 `NEOFLOW_SHUTDOWN_TIMEOUT` 内等待在途请求。
3. 关闭连接池。
4. 进程退出。

编排系统的 termination grace period 必须大于关闭超时，例如关闭 10s 时设置宽限期 30s。

## 6. 配置变更

- 修改环境变量或 YAML 后必须重启进程，当前不支持热加载。
- 变更契约目录内容同样需要重启，Registry 在启动时一次性加载。
- 生产变更前先在预发验证 `/readyz` 与 `/version` 的 `contract_schemas` 数量。

## 7. 升级与回滚

1. 构建带版本号的镜像，确认 `/version` 输出正确。
2. 单实例部署直接替换容器；数据库迁移（未来）必须先执行向后兼容迁移，再滚动应用。
3. 回滚使用上一版本镜像；若已执行不可逆迁移，需按迁移预案处理。

## 8. 当前可观测性缺口

- 无 Prometheus 指标：无法直接观察请求量、就绪失败次数、Outbox 积压。
- 无分布式追踪：跨 NeoFlow / NeoTask 的链路无法关联。
- 无审计日志：状态变更审计依赖未来的 `audit_logs`。

以上在 Phase 16 落地。在此之前，排障以结构化日志与探针为主要依据。
