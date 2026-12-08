---
id: index
title: NeoFlow 文档
slug: /
sidebar_label: 文档总览
description: NeoFlow 分布式工作流控制面的官方文档入口：能力总览、快速开始、架构、接口、部署与运维。
---

# NeoFlow 官方文档

NeoFlow 是 HelpenX 的分布式工作流控制面，用 Go 实现。它负责 Workflow 定义与生命周期、DAG 编排、全局调度、执行授权（Assignment / Lease / FencingToken）、状态对账与故障恢复，并通过 Shared Contracts 驱动 NeoTask 执行面。

如果你正在回答下面这些问题，本文档是入口：

- 一个长流程或 Agent 任务如何被可靠地拆分、调度、重试和恢复？
- 控制面如何保证同一节点不会被旧执行结果覆盖？
- NeoFlow 与 NeoTask 之间有哪些消息、契约和失败语义？
- 如何本地启动、验证、部署和排查 NeoFlow？

:::info 当前状态
控制面能力已推进到 v0.3：定义管理、调度、租约、超时、控制通道、检查点、恢复决策、心跳对账、执行状态清单对账、Outbox 死信与基础指标均已可用。**NeoTask 1.x 尚未接入 NeoFlow consumer/reporter，真实执行面闭环仍依赖契约兼容 Worker 替身验证**；运行输入/输出、事件史与 Incident 属于后续版本。
:::

## 30 秒了解

| 问题 | NeoFlow 的做法 |
|---|---|
| 工作流如何表达 | 严格校验的 YAML 定义，固定版本后不可变；非法 DAG 在入口即被拒绝 |
| 调度是否只看队列 | 同时考虑依赖波次、节点优先级、Agent 能力、Worker 容量、沙箱要求与健康状态 |
| 如何避免重复执行 | 每次派发创建新的 Assignment / Lease / FencingToken；旧代际结果一律拒绝 |
| 执行失败怎么办 | 先对账，再按 ReplaySafety 决策：`SAFE` 自动重排，其余转人工或中止 |
| 状态与事件如何一致 | PostgreSQL 权威状态 + 事务性 Outbox；Redis Streams 负责至少一次投递 |
| 跨服务字段从哪来 | Shared Contracts JSON Schema；禁止私有扩展 |

## 能力总览

| 能力 | 状态 | 你能得到什么 | 详细文档 |
|---|---|---|---|
| Workflow 定义与版本 | 已交付 | 创建、查询、发布、无副作用校验；定义版本不可变 | [工作流定义](workflow-definition.md) |
| DAG 编排 | 已交付 | 依赖波次推进、扇出/扇入、非法图拦截 | [工作流定义](workflow-definition.md) |
| 调度与优先级 | 已交付 | READY 队列、节点/租户优先级、Worker 容量与能力匹配 | [调度与派发](scheduling.md) |
| Assignment / Lease / Fencing | 已交付 | 原子派发、接受截止、续租、过期回收、旧代际拒绝 | [执行授权](execution-authorization.md) |
| 执行超时与重试 | 已交付 | 节点超时、最大尝试次数、退避重排、暂停期间不计时 | [执行授权](execution-authorization.md) |
| 取消/暂停/恢复 | 已交付 | 控制指令携带 fencing；拒绝、失败或超时 fail-closed | [执行授权](execution-authorization.md) |
| 检查点 | 已交付 | 引用上报/确认、代际与单调序号校验、重排下发恢复上下文 | [恢复与对账](recovery.md) |
| 故障恢复 | 已交付（控制面） | 心跳过期对账、ReplaySafety 评估、自动重排/人工/中止 | [恢复与对账](recovery.md) |
| 沙箱与执行证明 | 已交付（控制面） | 信任级别、沙箱策略准入、无能力实例 fail-closed、证明校验 | [沙箱与证明](sandbox.md) |
| Outbox / 死信 / 指标 | 已交付 | 退避重试、死信查询/重放 CLI、`/metrics` 投递计数 | [运维手册](operations.md) |
| 运行输入/输出与事件史 | 规划中 | v0.4 补齐数据基础与可诊断性 | [路线图](roadmap.md) |
| 执行状态清单对账 | 已交付（控制面） | 实例恢复后上报在途/未确认终态，缺失授权按 ReplaySafety 重排，终态/代际冲突转人工 | [恢复与对账](recovery.md) |
| HA 与生产级观测 | 规划中 | 多副本、拆分、调度/恢复指标与故障注入 | [路线图](roadmap.md) |

## 快速开始

5 分钟在本机拉起 PostgreSQL、Redis 与控制面：

```bash
docker compose up -d postgres redis
export NEOFLOW_DB_DSN='postgres://neoflow:neoflow@localhost:5432/neoflow?sslmode=disable'
export NEOFLOW_REDIS_URL='redis://localhost:6379/0'
go run ./cmd/neoflow migrate
go run ./cmd/neoflow
```

然后检查 `http://localhost:8080/healthz`、`/readyz` 与 `/metrics`。完整的本地运行、定义校验、API 调用和故障排查见[快速开始](quickstart.md)。

## 按角色阅读

| 角色 | 先读 | 再读 |
|---|---|---|
| 第一次接触 NeoFlow | [快速开始](quickstart.md) | [架构](architecture.md) → [能力总览](#能力总览) |
| 后端/平台开发者 | [HTTP 接口](api.md) | [领域模型](domain-model.md) → [状态机](state-machine.md) |
| 接入执行面（NeoTask / Worker） | [传输与消息](transport.md) | [状态机](state-machine.md) → [数据库](database.md) |
| 运维/SRE | [部署](deployment.md) | [运维手册](operations.md) → [数据库](database.md) |
| 评估版本与边界 | [路线图](roadmap.md) | [架构](architecture.md) → [数据库](database.md) |

## 文档地图

| 文档 | 内容 | 适合谁 |
|---|---|---|
| [快速开始](quickstart.md) | 环境变量、Compose/本地启动、定义校验、API 冒烟、常见失败 | 所有新用户 |
| [工作流定义](workflow-definition.md) | YAML 结构、节点字段、DAG 规则、版本冻结、错误码与完整示例 | 编排作者 |
| [调度与派发](scheduling.md) | READY 队列、优先级、能力/容量/沙箱匹配、派发事务、重试退避 | 平台与排障 |
| [执行授权](execution-authorization.md) | Assignment/Lease/Fencing 状态、续租、过期、撤销与控制指令 | 执行面接入 |
| [恢复与对账](recovery.md) | 心跳失联、ReplaySafety、决策矩阵、自动重排与检查点恢复 | 接入与 SRE |
| [沙箱与证明](sandbox.md) | 信任级别、沙箱策略、Worker 能力、准入过滤与证明校验 | 安全与接入 |
| [架构设计](architecture.md) | 分层、依赖规则、控制面与执行面边界、可靠性设计 | 架构与后端 |
| [领域模型](domain-model.md) | 标识符、聚合边界、领域事件、错误语义 | 二次开发 |
| [状态机](state-machine.md) | Workflow / Run / Node / Assignment 状态迁移与非法迁移 | 接入与排障 |
| [数据库设计](database.md) | 权威存储、表结构、Outbox/Inbox、并发与迁移 | 后端与运维 |
| [HTTP 接口](api.md) | 探针、Definition API、Run 生命周期、错误结构与规划接口 | API 使用者 |
| [传输与消息](transport.md) | Transport 端口、Redis Streams、消费语义、恢复与控制消息 | 执行面接入 |
| [部署](deployment.md) | 构建、镜像、Compose、GitHub Pages 与发布 | 运维 |
| [运维手册](operations.md) | 探针、指标、日志、后台循环、故障处置、死信重放 | SRE |
| [CLI 命令](cli.md) | serve / migrate / validate / outbox 参数与退出码 | 所有人 |
| [配置参考](configuration.md) | YAML 结构、环境变量、优先级与校验约束 | 部署与运维 |
| [路线图](roadmap.md) | 版本目标、已交付能力、退出条件与后续规划 | 所有人 |

## 契约与版本

- 契约基线：HelpenX Shared Contracts `0.3.0`（Unreleased `0.3.1` 增量已在源码中消费）。
- NeoFlow ↔ NeoTask 执行接口：`HEPX-SC-INT-002`，由权威契约仓库维护。
- 所有跨服务消息必须通过 JSON Schema 校验；字段缺失时先改契约，不在代码中私扩通道。
- 当前版本边界与退出条件以[路线图](roadmap.md)为准，不以本文的能力表推断生产就绪度。

## 不在官网发布的内容

仓库中的 `docs/internal/` 保存实施计划、历史草案与已废弃协议。这些内容不进入官网构建，避免把内部排期或历史方案误当作对外承诺：

- `internal/development-plan.md`：NF 任务编号与阶段拆分。
- `internal/orchestrator-evolution.md`：早期 Redis 状态方案草案。
- `internal/communication-protocol.md`：已废弃的 Redis 专用通信协议。

当前实现与版本演进只以本索引、[路线图](roadmap.md)与[架构设计](architecture.md)为准。
