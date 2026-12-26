# Contributing

感谢参与 NeoFlow。提交前请先阅读 [AGENTS.md](AGENTS.md) 与 [docs/internal/development-plan.md](docs/internal/development-plan.md)。

## 环境准备

- Go 1.26 或更高版本（以 `go.mod` 为准）。
- PostgreSQL 17（可选，用于持久化相关验证）。

Shared Contracts `v0.4.0` 不再提交到本仓库：`make build`、`make test`、Docker 镜像与 GoReleaser 发布包会通过 `go run ./cmd/contractsync` 从 [版本化契约站点](https://contracts.helpenx.com/) 拉取并校验归档，写入已忽略的 `internal/contracts/bundle` 后内嵌进产物。源码直接 `go run` 或未内嵌契约的二进制会在运行时从同一站点拉取固定版本到本地缓存；只有调试外部契约时才设置 `NEOFLOW_CONTRACTS_DIR`。手动刷新内嵌契约使用 `make contracts`，或 `go run ./cmd/contractsync --version 0.4.0 --archive path/to/archive.zip`（离线归档）。

## 常用命令

```bash
make contracts  # 拉取并校验内嵌契约包（缺失或版本不匹配时）
make fmt        # gofmt
make vet        # go vet
make test       # go test ./...
make check      # vet + test
make build      # 构建 bin/neoflow
make lint       # golangci-lint run（需本地安装 v2）
```

## 代码约定

- 依赖方向：`api` / `infrastructure` → `application` → `domain`，`domain` 不依赖数据库、HTTP 或消息中间件。
- 跨服务协议以 Shared Contracts 为准，内部模型通过显式映射转换。
- 状态变更必须经过状态机，禁止直接改字段绕过校验。
- 外部依赖通过端口接口注入（Repository、Transactor、Clock、IDGenerator 等）。
- 使用 `context.Context` 传播取消与超时；错误使用 `%w` 包装并保留可判定类型。
- 测试优先使用真实适配器与内存实现，不以 Mock 代替核心行为验证。

## 测试要求

- 新增功能必须包含单元测试；涉及状态机需覆盖非法迁移。
- 涉及事务、并发或幂等的行为需覆盖回滚、重复请求与并发场景。
- 提交前至少执行 `go vet ./...` 与 `go test ./...`。

## 提交规范

使用 Conventional Commits，描述可用中文：

```text
feat(workflow): 增加工作流取消用例

FR: ...
AC: ...
```

`FR` 说明需求来源，`AC` 说明验收条件。一次提交聚焦一个问题，不混合无关重构。

## CI Secrets

仓库需要配置以下 Secrets，否则 CI、发布与 Dependabot PR 会失败：

| Secret / Variable | 范围 | 用途 |
|---|---|---|
| `RELEASE_PLEASE_TOKEN` | Actions secret | 创建 release PR 与 Release；使用 PAT 才能触发后续 GoReleaser 工作流 |
| `DOCKERHUB_USERNAME` | Actions secret | Docker Hub 登录用户名；需对 `neotems` 组织具备推送权限 |
| `DOCKERHUB_TOKEN` | Actions secret | Docker Hub Access Token（需具备 `neotems` 组织的推送权限） |

`SHARED_CONTRACTS_TOKEN` 不再需要：CI 与发布构建通过 `go run ./cmd/contractsync` 从公开的版本化契约站点 `https://contracts.helpenx.com` 拉取并校验归档，无需私有读取权限。`RELEASE_PLEASE_TOKEN` 需对 NeoFlow 具备 Contents 与 Pull requests 写入权限。镜像发布同时推送 GHCR 与 Docker Hub 固定组织 `neotems`（`docker.io/neotems/neoflow`），缺少 Docker Hub 凭据或无推送权限会使 `Publish Image` 失败。

## 契约变更流程

1. 契约由维护者在权威源仓库提交 Schema/Spec 变更并升级版本；公开仓与 `https://contracts.helpenx.com` 由 CI 发布，不接受直接修改。
2. 同步更新 NeoFlow 固定的契约版本（`internal/config/config.go`、`internal/contracts/bundle.go`、`Makefile`、`Dockerfile`、`.goreleaser.yaml`、CI 工作流）与映射代码。
3. 运行 `make contracts`、`go test ./...`，并确认 `make build` 产出的二进制内嵌新契约。
4. 不得在 NeoFlow 内私自扩展跨服务字段。

## Pull Request

- 关联 Issue，说明动机、改动范围与风险。
- 确认格式化、vet、测试、lint 通过。
- 涉及数据库或协议变化时，说明兼容性与回滚方式。
