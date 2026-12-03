# 部署

**版本**：v1.0  
**状态**：可构建、可容器化运行；数据库迁移与生产备份尚未实现。

## 1. 构建

```bash
make build
# 等价于
go build -ldflags "-X github.com/neopen/neoflow/internal/version.Version=... \
  -X github.com/neopen/neoflow/internal/version.Commit=... \
  -X github.com/neopen/neoflow/internal/version.BuildDate=..." \
  -o bin/neoflow ./cmd/neoflow
```

产物为单文件静态二进制，无运行时依赖。

## 2. 运行前提

- Go 1.26+（仅构建需要，以 `go.mod` 为准）。
- 可访问的 Shared Contracts 仓库（默认 `../helpenx-shared-contracts`），并保留 `schemas/` 与 `profiles/` 的相对结构。
- 默认加载 `neoflow` 消费者画像；如需加载全部 Schema，将 `NEOFLOW_CONTRACTS_PROFILE` 置空。
- 可选：PostgreSQL。未配置 DSN 时进程可启动，但 `/readyz` 不包含数据库检查。

启动时契约加载失败属于致命错误，进程退出。

## 3. 配置

配置优先级：默认值 < YAML（`NEOFLOW_CONFIG`）< 环境变量。完整变量表见 [README](https://github.com/neopen/neoflow/blob/main/README.md#configuration)，示例文件：

- [configs/config.example.yaml](https://github.com/neopen/neoflow/blob/main/configs/config.example.yaml)
- [.env.example](https://github.com/neopen/neoflow/blob/main/.env.example)

生产建议：

- 使用环境变量注入敏感值（DSN），不把密钥写入镜像。
- 显式设置 `NEOFLOW_ENV=production` 与 `NEOFLOW_LOG_LEVEL=info`。
- 指定 `NEOFLOW_CONTRACTS_DIR` 为只读挂载路径。

## 4. 容器镜像

多阶段构建：

- 构建阶段：`golang:1.27-alpine`，`CGO_ENABLED=0`，`-trimpath`，剥离符号。
- 运行阶段：`gcr.io/distroless/static-debian12:nonroot`，非 root 用户，仅包含二进制。
- 默认监听 `:8080`，默认契约目录 `/contracts/schemas`。

```bash
docker build --build-arg VERSION=0.1.0 -t neoflow:0.1.0 .
docker run --rm -p 8080:8080 \
  -e NEOFLOW_CONTRACTS_DIR=/contracts/schemas \
  -e NEOFLOW_CONTRACTS_PROFILE=neoflow \
  -v "$PWD/../helpenx-shared-contracts:/contracts:ro" \
  neoflow:0.1.0
```

镜像内没有 shell，排障依赖日志与探针，不使用 `docker exec` 进入容器。

## 5. Docker Compose

```bash
docker compose up --build
```

行为：

- 启动 PostgreSQL 17，数据库与账号均为 `neoflow`，数据落在命名卷 `postgres-data`。
- NeoFlow 等待数据库健康后启动，DSN 通过环境变量注入。
- 契约仓库以只读方式挂载，要求同级存在 `helpenx-shared-contracts`，并保留 `schemas/` 与 `profiles/` 结构。

仅用于本地开发与联调；迁移尚未接入，compose 启动后不会自动建表。

## 6. 生命周期与优雅关闭

进程监听 SIGINT / SIGTERM：

1. 停止接受新连接。
2. 等待在途请求完成，上限为 `NEOFLOW_SHUTDOWN_TIMEOUT`。
3. 超时后强制关闭。
4. 关闭数据库连接池。

容器编排需保证 termination grace period 大于关闭超时。

## 7. 发布

- 合入 `main` 后，release-please 根据 Conventional Commits 创建或更新 release PR。
- 合并 release PR 会创建 `vX.Y.Z` Tag 与 GitHub Release。
- Release 发布后触发 `.github/workflows/release.yml`，由 GoReleaser 构建 linux / darwin / windows × amd64 / arm64，输出 tar.gz（Windows 为 zip）与 `checksums.txt`，并附加到已有 Release，保留 release-please 生成的发布说明。
- 需要回放某个 Tag 时，手动运行 Release 工作流并填写已有 Tag。
- 发布前确保 CI 全绿。仓库需配置 [CONTRIBUTING.md](https://github.com/neopen/neoflow/blob/main/CONTRIBUTING.md#ci-secrets) 中列出的 Secrets。

## 8. 当前限制

| 限制 | 影响 | 计划 |
|---|---|---|
| 无迁移执行器 | 数据库为空库，无法承载真实状态 | NF-007 |
| 无生产备份 | 不具备数据保护承诺 | Phase 17 |
| 无认证与租户隔离 | 仅限内网/开发 | Phase 16 |
| 无指标与追踪 | 排障依赖日志 | Phase 16 |
| 单实例 | 无调度所有权与故障切换 | Phase 15 |
