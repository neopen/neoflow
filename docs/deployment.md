# 部署

**版本**：v1.0  
**状态**：可构建、可容器化运行；Compose 会自动执行数据库迁移，生产备份尚未实现。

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

镜像发布到私有 GHCR：`ghcr.io/neopen/neoflow`。

- 多架构：`linux/amd64`、`linux/arm64`
- 标签：`0.1.0`、`0.1`、`latest`、`sha-<commit>`
- 构建阶段：`golang:1.27-alpine`，在构建平台交叉编译，`CGO_ENABLED=0`、`-trimpath`、剥离符号
- 运行阶段：`gcr.io/distroless/static-debian12:nonroot`，非 root 用户，仅包含二进制
- 默认监听 `:8080`，默认契约目录 `/contracts/schemas`
- 镜像不内置契约文件，运行时必须挂载

私有包拉取需要 `read:packages` 权限的 classic PAT：

```bash
docker login ghcr.io -u <github-user>
docker pull ghcr.io/neopen/neoflow:0.1.0
```

> **包可见性（首次发布后必做）**
>
> 本仓库是公开仓库，通过 `GITHUB_TOKEN` 发布的新包默认继承仓库权限，未登录用户也能拉取镜像。首次发布后请在包设置中收紧访问：
>
> 1. `Package settings` → `Manage Actions access` → `Add repository`，给 `neopen/neoflow` 授予 `Write`，避免后续发布失去推送权限。
> 2. `Package settings` → `Inherited access` → 取消 `Inherit access from repository`。
> 3. 验证：`docker logout ghcr.io` 后执行 `docker buildx imagetools inspect ghcr.io/neopen/neoflow:0.1.0`，应返回 `unauthorized`。
>
> 不要在 `Danger Zone` 中把包可见性改为 `Public`：GitHub 不支持将公开包改回私有，只能删除后重新发布。

直接运行：

```bash
docker run --rm -p 8080:8080 \
  -e NEOFLOW_CONTRACTS_DIR=/contracts/schemas \
  -e NEOFLOW_CONTRACTS_PROFILE=neoflow \
  -v "$PWD/../helpenx-shared-contracts:/contracts:ro" \
  ghcr.io/neopen/neoflow:0.1.0
```

本地构建：

```bash
make docker-build VERSION=dev
# 或
docker build -t ghcr.io/neopen/neoflow:dev .
```

镜像内没有 shell，排障依赖日志与探针，不使用 `docker exec` 进入容器。

## 5. Docker Compose 一键启动

前置条件：

1. Docker Compose v2。
2. 已登录私有 GHCR，PAT 至少包含 `read:packages`。
3. 同级目录存在 `helpenx-shared-contracts`，或通过 `NEOFLOW_CONTRACTS_PATH` 指定路径。

```bash
docker login ghcr.io -u <github-user>
docker compose up -d
```

启动顺序：

1. PostgreSQL 与 Redis 健康检查通过。
2. `migrate` 一次性服务执行数据库迁移。
3. NeoFlow 启动并监听 `http://localhost:8080`。

检查：

```bash
curl http://localhost:8080/readyz
```

常用变量：

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `NEOFLOW_IMAGE` | `ghcr.io/neopen/neoflow:0.1.0` | 镜像与标签 |
| `NEOFLOW_CONTRACTS_PATH` | `../helpenx-shared-contracts` | 契约仓库路径 |
| `NEOFLOW_PORT` | `8080` | NeoFlow 宿主端口 |
| `POSTGRES_PORT` | `5432` | PostgreSQL 宿主端口 |
| `REDIS_PORT` | `6379` | Redis 宿主端口 |

从源码本地构建并启动：

```bash
make up-build
# 等价于
docker compose -f docker-compose.yml -f docker-compose.build.yml up -d --build
```

停止：

```bash
docker compose down       # 保留数据卷
docker compose down -v    # 同时删除 PostgreSQL/Redis 数据，谨慎使用
```

日志：`docker compose logs -f neoflow`。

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
- 同一个 Release 也会触发 `.github/workflows/publish-image.yml`，构建并推送 `ghcr.io/neopen/neoflow` 的 `linux/amd64` 与 `linux/arm64` 镜像，标签为 `X.Y.Z`、`X.Y`、`latest` 与 `sha-<commit>`。
- GHCR 包默认私有；不要将其改为 public，GitHub 不支持公开后再改回私有。
- 需要回放某个 Tag 时，手动运行 Release 工作流并填写已有 Tag；镜像回放使用 `gh workflow run publish-image.yml -f tag=vX.Y.Z -f latest=false`。
- 发布前确保 CI 全绿。仓库需配置 [CONTRIBUTING.md](https://github.com/neopen/neoflow/blob/main/CONTRIBUTING.md#ci-secrets) 中列出的 Secrets；镜像发布使用 `GITHUB_TOKEN` 的 `packages: write`，无需额外 Secret。

## 8. 当前限制

| 限制 | 影响 | 计划 |
|---|---|---|
| 无生产备份 | 不具备数据保护承诺 | Phase 17 |
| 无认证与授权 | 依赖网关注入租户头，仅限内网/开发 | Phase 16 |
| 无指标与追踪 | 排障依赖日志 | Phase 16 |
| 单实例 | 无调度所有权与故障切换 | Phase 15 |
| 镜像依赖外部契约 | Compose 需额外挂载 `helpenx-shared-contracts` | 契约分发方案 |
