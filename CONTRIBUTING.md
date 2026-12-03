# Contributing

感谢参与 NeoFlow。提交前请先阅读 [AGENTS.md](AGENTS.md) 与 [docs/development-plan.md](docs/development-plan.md)。

## 环境准备

- Go 1.26 或更高版本（以 `go.mod` 为准）。
- PostgreSQL 17（可选，用于持久化相关验证）。
- 与 NeoFlow 同级克隆契约仓库：

```bash
git clone git@github.com:HelpenX/helpenx-shared-contracts.git ../helpenx-shared-contracts
```

契约测试通过 `NEOFLOW_CONTRACTS_DIR` 或默认相对路径查找 Schema，不在本仓库复制契约文件。

## 常用命令

```bash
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

| Secret | 范围 | 用途 |
|---|---|---|
| `SHARED_CONTRACTS_TOKEN` | Actions secrets 与 Dependabot secrets | 只读检出私有仓库 `HelpenX/helpenx-shared-contracts` |
| `RELEASE_PLEASE_TOKEN` | Actions secrets | 创建 release PR 与 Release；使用 PAT 才能触发后续 GoReleaser 工作流 |

`SHARED_CONTRACTS_TOKEN` 需对契约仓库具备 Contents 读取权限。`RELEASE_PLEASE_TOKEN` 需对 NeoFlow 具备 Contents 与 Pull requests 写入权限。

## 契约变更流程

1. 在 `helpenx-shared-contracts` 提交 Schema/Spec 变更并升级版本。
2. 更新本文档与 NeoFlow 的映射代码。
3. 不得在 NeoFlow 内私自扩展跨服务字段。

## Pull Request

- 关联 Issue，说明动机、改动范围与风险。
- 确认格式化、vet、测试、lint 通过。
- 涉及数据库或协议变化时，说明兼容性与回滚方式。
