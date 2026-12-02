# Changelog

本文件格式遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，
版本号遵循 [Semantic Versioning](https://semver.org/lang/zh-CN/)。

## [Unreleased]

### Added

- Phase 0 服务骨架：配置加载、结构化日志、应用生命周期与优雅关闭。
- HTTP 探针：`/healthz`、`/readyz`、`/version`，统一 JSON 错误结构与请求日志。
- Shared Contracts 离线加载：按 `$id` 编译全部 `*.schema.json`，支持相对 `$ref`。
- PostgreSQL 连接池与就绪检查（未配置 DSN 时跳过）。
- 泛型状态机与 Workflow 聚合，含合法/非法迁移测试。
- 应用端口（Repository、Outbox、Transactor、Clock、IDGenerator）与 Workflow 用例。
- 内存事务适配器（仅测试与本地开发，非生产权威存储）。
- UUIDv7 标识生成与可控时钟。
- 开源工程文件：Dockerfile、docker-compose、golangci-lint、goreleaser、CI、CodeQL、Dependabot、Issue/PR 模板。
- 架构、领域模型、状态机、数据库、API、部署与运维文档。

### Changed

- 配置改为“默认值 < YAML 文件 < 环境变量”的分层模型，YAML 严格拒绝未知字段。

### Fixed

- 修正 README 中与实现不一致的配置字段。

## 说明

项目尚未发布正式版本。首个版本发布后，本文件将按 Added / Changed / Deprecated / Removed / Fixed / Security 归档。
