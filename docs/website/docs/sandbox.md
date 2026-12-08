---
sidebar_label: 沙箱与证明
description: 执行信任级别、沙箱策略字段、Worker 能力声明、准入过滤与执行证明校验。
---

# 沙箱与执行证明

NeoFlow 把“不可信内容”当作一等约束：声明 `UNTRUSTED` 的节点必须携带沙箱策略，调度只落到能力覆盖该策略的 Worker；执行结果必须提供匹配的证明，否则 fail-closed。

## 1. 信任级别

| 值 | 含义 | 策略要求 |
|---|---|---|
| 空 / `TRUSTED` | 可信任务 | 可省略沙箱策略 |
| `UNTRUSTED` | 可能处理第三方文件、模型生成代码或外部工具输出 | 必须声明 `sandboxPolicy` |

`UNTRUSTED` 缺少策略会在定义校验阶段被拒绝（`sandbox_policy_invalid`），不会进入调度。

## 2. 策略字段

```yaml
executionTrust: UNTRUSTED
sandboxPolicy:
  isolationLevel: CONTAINER
  network:
    mode: ALLOWLIST
    allowedHosts: ["api.example.com"]
  fileSystem:
    mode: READ_ONLY_INPUTS
  secrets:
    mode: TASK_SCOPED
  resourceLimits:
    cpuMillicores: 2000
    memoryBytes: 2147483648
    diskBytes: 10737418240
    maxProcesses: 64
    wallClockMs: 600000
  outputQuota:
    maxBytes: 104857600
    maxArtifacts: 16
```

| 字段 | 取值 | 说明 |
|---|---|---|
| `isolationLevel` | `PROCESS` / `CONTAINER` / `MICROVM` | 最低隔离强度；Worker 能力必须达到或超过 |
| `network.mode` | `DENY_ALL` / `ALLOWLIST` | `ALLOWLIST` 必须提供非空 `allowedHosts` |
| `fileSystem.mode` | `EPHEMERAL` / `READ_ONLY_INPUTS` | 输入文件只读或临时文件系统 |
| `secrets.mode` | `NONE` / `TASK_SCOPED` | 是否注入任务级凭证 |
| `resourceLimits` | CPU/内存/磁盘/进程/墙钟 | 未声明表示不额外限制 |
| `outputQuota` | 字节数/产物数 | 限制不可信内容产生的输出规模 |

数值必须为非负；策略一旦声明即视为强制执行，执行方不得降级。

## 3. Worker 能力声明

Worker 注册时通过 `sandbox_support` 声明：

- 支持的隔离强度列表。
- 支持的网络模式与文件系统模式。
- 支持的凭证模式。
- 可接受的最大资源上限。
- 运行时与版本（可选）。

调度器在派发前同时检查能力广告、沙箱支持、容量与健康状态；任一不满足都不派发。

## 4. 准入流程

1. 定义校验：`UNTRUSTED` 必须有策略，字段合法。
2. 运行快照：策略与信任级别冻结到节点执行。
3. 调度过滤：Worker 沙箱支持必须覆盖策略；无匹配时节点保持 `READY`，不会降级到不支持沙箱的实例。
4. 授权透传：Assignment 与 Task 携带完全一致的 `execution_trust` 与 `sandbox_policy`。
5. 结果校验：执行结果携带 `sandbox_attestation`，控制面校验隔离强度不降级、策略摘要一致。

无可用沙箱实例时记录 `sandbox admission denied` 日志，节点不会被派发到不安全实例。

## 5. 执行证明校验

| 校验 | 失败处理 |
|---|---|
| 证明缺失 | 拒绝结果，运行失败，稳定拒绝码 |
| 隔离强度低于要求 | 拒绝结果，禁止降级重试 |
| `policy_digest` 与下发策略不一致 | 拒绝结果并记录安全异常 |
| 证明与授权/任务不一致 | 拒绝结果 |

证明失败不会触发“换个 Worker 重试”的自动降级；是否人工处理由运行策略决定。

## 6. 运维建议

- 对处理外部文件、模型生成代码或命令的任务默认使用 `UNTRUSTED` + `CONTAINER` 起步，高风险场景使用 `MICROVM`。
- 网络默认 `DENY_ALL`；确需外部访问时使用最小主机白名单。
- 凭证默认 `NONE`；需要时使用 `TASK_SCOPED`，不要注入长期全局凭证。
- 同时设置资源与输出配额，避免不可信内容耗尽磁盘或产生超大产物。
- 排查无派发时先检查 Worker 的 `sandbox_support` 是否覆盖策略，再检查容量与心跳。

相关：[调度与派发](scheduling.md)、[工作流定义](workflow-definition.md)、[领域模型](domain-model.md)。
