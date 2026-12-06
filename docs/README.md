---
id: index
title: 文档索引
slug: /
sidebar_position: 0
---

# NeoFlow 文档索引

| 文档 | 内容 |
|---|---|
| [roadmap.md](roadmap.md) | 版本演进：v0.1 到 v2.0、v0.2.1 NeoTask 跨面闭环、v0.4 执行语义与运行历史、公平调度/零信任、恢复策略与竞品借鉴 |
| [development-plan.md](development-plan.md) | 阶段划分、任务清单 NF-000 ~ NF-252、Phase 20 ~ 25 增补、MVP 范围 |
| [architecture.md](architecture.md) | 分层架构、依赖规则、设计模式、扩展点 |
| [domain-model.md](domain-model.md) | 标识符、聚合边界、领域事件、错误语义 |
| [state-machine.md](state-machine.md) | 通用状态机、Workflow 迁移表、新增状态机步骤 |
| [database.md](database.md) | 权威存储原则、已落地表结构、v0.4 运行历史/结果/定时器规划、Outbox、并发与迁移 |
| [api.md](api.md) | 探针、Workflow Definition API、运行生命周期、错误结构与规划接口 |
| [transport.md](transport.md) | Transport 端口、Redis Streams 布局、消费语义、NeoTask 跨面接入缺口与扩展方式 |
| [deployment.md](deployment.md) | 构建、镜像、Compose、优雅关闭、发布 |
| [operations.md](operations.md) | 探针、日志、调度/执行循环、启动失败与运行时故障处置 |

跨服务协议以契约仓库为准：

- Shared Contracts 基线：0.3.0。
- NeoFlow ↔ NeoTask 执行接口：HEPX-SC-INT-002（由权威契约源仓库维护，未随 Community 视图发布）。

`communication-protocol.md` 已废弃，`orchestrator-evolution.md` 为早期 Redis 状态方案，两者仅保留历史记录，不再作为实现依据。当前版本演进以 [roadmap.md](roadmap.md) 为准。
