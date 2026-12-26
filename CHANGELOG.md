# Changelog

本文件格式遵循 [Keep a Changelog](https://keepachangelog.com/zh-CN/1.1.0/)，
版本号遵循 [Semantic Versioning](https://semver.org/lang/zh-CN/)。

## [0.4.0](https://github.com/neopen/neoflow/compare/v0.3.1...v0.4.0) (2026-12-26)


### ✨ Features (新功能)

* **contracts:** 构建期从契约站点同步内嵌，运行期按需拉取缓存 ([90d4e8e](https://github.com/neopen/neoflow/commit/90d4e8e546c6ea22a3dfbe98ac75f2d1d95b9a10))


### 🐛 Bug Fixes (问题修复)

* **ci:** 固定 Docker Hub 镜像命名空间为 neotems ([e9afbec](https://github.com/neopen/neoflow/commit/e9afbecf591ac14e1edb3f83546d99a6f9c85588))
* **ci:** 镜像元数据使用检出源码的 git 上下文 ([758db99](https://github.com/neopen/neoflow/commit/758db9929e3766618818b76efaed2522004c672c))


### 📝 Documentation (文档更新)

* **contracts:** 更新契约构建内嵌与运行期缓存说明 ([3cc4e15](https://github.com/neopen/neoflow/commit/3cc4e153473edc802186dff693c14ddf641a424f))
* README 补充 Docker Hub 与 GHCR 镜像拉取命令 ([c82a255](https://github.com/neopen/neoflow/commit/c82a25547d182781468608fffdf409e8d21893f6))
* 契约来源与访问链接改为 contracts.helpenx.com ([7d68ba9](https://github.com/neopen/neoflow/commit/7d68ba900c572399fae86e2ee7d5c7406fd45682))


### 🔧 Other Changes (其他变更)

* **github:** 添加赞助支持配置 ([460ab83](https://github.com/neopen/neoflow/commit/460ab839bab61efc75363b5a756c6d5bfaad9aa2))

## [0.3.1](https://github.com/neopen/neoflow/compare/v0.3.0...v0.3.1) (2026-12-25)


### 🐛 Bug Fixes (问题修复)

* **ci:** 镜像发布同时推送 Docker Hub ([12310ad](https://github.com/neopen/neoflow/commit/12310ad92aed2c17e567ee57bb30e689e4edda6b))
* **contracts:** 内嵌 Shared Contracts v0.4.0 契约包 ([5011193](https://github.com/neopen/neoflow/commit/5011193faca38083421423b14e28d95225f1b156))
* **docker:** 修复镜像与 Compose 默认契约加载 ([e454407](https://github.com/neopen/neoflow/commit/e454407f3798ea46ecd3e3599e2c0a95ef74e6bb))


### 📝 Documentation (文档更新)

* 同步内嵌契约、Docker 启动与 0.3.0 发布状态 ([0762f31](https://github.com/neopen/neoflow/commit/0762f31d19edb7002f7d049d1a2b28c7b503af1a))

## [0.3.0](https://github.com/neopen/neoflow/compare/v0.2.0...v0.3.0) (2026-12-25)


### ✨ Features (新功能)

* **checkpoint:** 重排派发携带检查点恢复上下文 ([21df09a](https://github.com/neopen/neoflow/commit/21df09a6e13fab3785678b512b82d3d74bce09ea))
* **ci:** 新增六类跨面故障矩阵与契约版本准入校验 ([6811806](https://github.com/neopen/neoflow/commit/68118064659fea6d69bd2776e2df037c335b257a))
* **ci:** 新增固定三仓版本的跨仓 CI 与六节点双进程验收 ([7c4006c](https://github.com/neopen/neoflow/commit/7c4006ceac235d6266d4205eccfdca330fac0c48))
* **ci:** 新增版本兼容矩阵与发布兼容门禁 ([1e1a9f1](https://github.com/neopen/neoflow/commit/1e1a9f18a667448e6091dd741b8bbf7f9acf34b6))
* **cli:** CLI help 与入口展示官网和仓库地址 ([d3d569e](https://github.com/neopen/neoflow/commit/d3d569ea575c1f659ff2d08db564f40f9a75e021))
* **contracts:** 对齐共享契约 0.4.0 并标记 NEOFLOW 来源 ([5ac8b81](https://github.com/neopen/neoflow/commit/5ac8b818bf850821b7832508c8add9cee30a5339))
* **control:** 增加控制生效截止与失败收口 ([4cf820f](https://github.com/neopen/neoflow/commit/4cf820f22104e324493fc9bad51f19a5887051b3))
* **execution:** 增加租约过期回收与取消控制下发 ([48cbf5f](https://github.com/neopen/neoflow/commit/48cbf5fc23e4440cdda4bfdb4eab2bcaf3e3ccaf))
* **execution:** 完成 v0.2 执行面收尾与沙箱准入 ([b3a9f93](https://github.com/neopen/neoflow/commit/b3a9f939c758cdaabf6e7e45be801f4011044e24))
* **execution:** 实现执行超时扫描与最终化 ([f671825](https://github.com/neopen/neoflow/commit/f6718252c38d0ff8a896a78c37593306a29a33ca))
* **execution:** 实现暂停恢复控制闭环 ([bedd7f4](https://github.com/neopen/neoflow/commit/bedd7f4bc6ca4c5846018dba270dd3468007093a))
* **execution:** 跟踪控制请求 ACK 与结果 ([5a5e359](https://github.com/neopen/neoflow/commit/5a5e359fb508c567b8e601baa4166a91a9763167))
* **lease:** 实现租约续期与定向响应 ([f2bd732](https://github.com/neopen/neoflow/commit/f2bd7329ea93d1474e03594639f1c970be5338d6))
* **metrics:** 增加 Outbox 投递指标与 Prometheus 端点 ([0fb27a4](https://github.com/neopen/neoflow/commit/0fb27a48dd7d52710e68635acae032ada6c389de))
* **outbox:** 增加死信查询与人工重放 CLI ([5a1fe6e](https://github.com/neopen/neoflow/commit/5a1fe6e3ff0a61f81415cb312862cd11fb7eb4c2))
* **outbox:** 增加重试退避与死信 ([8d352d7](https://github.com/neopen/neoflow/commit/8d352d70e83f5f626219bbbd8d828cc80f55ac7d))
* **recovery:** 增加心跳超时授权对账 ([52e25a6](https://github.com/neopen/neoflow/commit/52e25a6b07fbfed939f5e589e9bcf17f48525e15))
* **recovery:** 实现 ReplaySafety 评估与自动恢复重排 ([38def59](https://github.com/neopen/neoflow/commit/38def598ea6ea5e6c89595c79673d6a1d6d8f503))
* **recovery:** 实现恢复请求记录与安全决策 ([9998050](https://github.com/neopen/neoflow/commit/9998050487bd5c1717ccc095150214ec34c8457d))
* **recovery:** 实现检查点上报与确认闭环 ([cf61eb7](https://github.com/neopen/neoflow/commit/cf61eb7976ff743fa4b8f2a01651e657604c1e59))
* **recovery:** 接入执行状态清单对账 ([155e96e](https://github.com/neopen/neoflow/commit/155e96e605ff0923c479fd343266656b49c1d2a7))
* **recovery:** 补齐人工恢复结果闭环 ([8aa05b2](https://github.com/neopen/neoflow/commit/8aa05b281a04b9f6bd5472e05f908477c806f446))
* **recovery:** 补齐恢复重排深度对账与检查点生命周期 ([e507e39](https://github.com/neopen/neoflow/commit/e507e39e26dc8d89075039c6a7a88b29aaa3fe40))
* **registry:** 标记心跳过期实例不可用 ([c6cd8c6](https://github.com/neopen/neoflow/commit/c6cd8c67ad6c47835f9af4a4b45f601574f878d9))


### 🐛 Bug Fixes (问题修复)

* **ci:** 修正跨仓 CI 契约包解压目录嵌套 ([ecc0e10](https://github.com/neopen/neoflow/commit/ecc0e106fa23301dcbb7a2c5b55d3edc1fa8521e))
* **cli:** 修复 outbox 子命令切片边界 lint ([639548c](https://github.com/neopen/neoflow/commit/639548c79458ca60aae02ecf2036023f9d77aa9d))
* **execution:** 修复 NeoTask 联调中的注册过期与结果早到问题 ([a553fa4](https://github.com/neopen/neoflow/commit/a553fa4704867aef344cfcd81ec8e9d28e83665b))
* **recovery:** 修复人工恢复闭环错误包装 lint ([bfd0f95](https://github.com/neopen/neoflow/commit/bfd0f954bc8de9af8e798ee272925223b59bae91))


### 📝 Documentation (文档更新)

* **contracts:** 同步当前契约基线到 0.2.0 ([9deb524](https://github.com/neopen/neoflow/commit/9deb524f40e812d77701936ac4fd6f516504ea4f))
* **development-plan:** 同步 Lease 续租与恢复重排状态 ([2d50b3f](https://github.com/neopen/neoflow/commit/2d50b3f9414da59c0c2682e4292fd38eaab22191))
* **development-plan:** 同步 Outbox 死信重放状态 ([5b85d10](https://github.com/neopen/neoflow/commit/5b85d1071044b1c6295c2973fa373c0b7f12c604))
* **integration:** 明确 NeoTask 跨面闭环缺口与 v0.2.1 门禁 ([9114b81](https://github.com/neopen/neoflow/commit/9114b81817e0f4661f80143405b105f41fbed20b))
* Roadmap 优化 ([958dd0b](https://github.com/neopen/neoflow/commit/958dd0b0a7b4d79e181f735f1528a61e7ebe5397))
* **roadmap:** 同步 NeoTask 2.0 真实联调与 v0.3 收口状态 ([b7e76d8](https://github.com/neopen/neoflow/commit/b7e76d82e1075cbd98e9ea1c0eb0f9eedc230272))
* **roadmap:** 增补 v0.4 执行语义与生产门槛 ([3d20e27](https://github.com/neopen/neoflow/commit/3d20e274dd7c8a2bf4907987ef305efa8e1db2dd))
* **roadmap:** 将 v0.2.1 并入 v0.3 并同步执行面联调状态 ([5024398](https://github.com/neopen/neoflow/commit/502439885dbf2be1242b579d88122a5056c879fc))
* **website:** 细化官网功能文档并升级首页 ([c7d7f99](https://github.com/neopen/neoflow/commit/c7d7f99567b440544923ce7e7671fd37077f9f80))
* **website:** 迁移站点到 docs/website 并重构官网文档 ([bc179b8](https://github.com/neopen/neoflow/commit/bc179b8fda2a604936c00610938fa5ad16e3f5e9))
* 修复 README 断链并同步 v0.3.0 发布状态 ([9b67fa4](https://github.com/neopen/neoflow/commit/9b67fa47c250b55b2df9c7964fdaaf5a4a19fff7))
* 同步 v0.2 状态、运行 API 与沙箱文档 ([2609f93](https://github.com/neopen/neoflow/commit/2609f934f7390506971b4ac6f9a63ec912db2ba5))
* 文档结构优化 ([93cd527](https://github.com/neopen/neoflow/commit/93cd527da6f9cf46e0af083a2dffa5169db1c483))
* 架构图优化 ([fb4dc6f](https://github.com/neopen/neoflow/commit/fb4dc6fcbb7b0971787e9d7fc20f283ee6f4a4e5))


### 🔧 Other Changes (其他变更)

* **contracts:** 切换到 Shared Contracts 0.3.0 ([6794f06](https://github.com/neopen/neoflow/commit/6794f062ca3614492976d3a39b1fc9fb5dc1479d))
* **docs:** 文档 ([4eae42b](https://github.com/neopen/neoflow/commit/4eae42bbb3f7e34511d1aa63fac71175f2dc1979))
* **license:** 优化协议 Copyright 说明 ([9ea5562](https://github.com/neopen/neoflow/commit/9ea55626772c3e5f5bd7805b31dd6af106834e12))

## [0.2.0](https://github.com/neopen/neoflow/compare/v0.1.0...v0.2.0) (2026-12-03)


### ✨ Features (新功能)

* **compose:** 支持镜像一键启动与自动迁移 ([abff915](https://github.com/neopen/neoflow/commit/abff915239028e8135d797c1c322e1bf15849c96))
* **execution:** 回写执行结果并闭环 DAG ([85977b2](https://github.com/neopen/neoflow/commit/85977b2942411050cc5898870ca3b2ecf0d04c90))
* **runs:** 实现工作流运行启动、查询与取消 ([ff930d0](https://github.com/neopen/neoflow/commit/ff930d0bbb4453bc9ab7efac7889f065814b8b77))
* **scheduler:** 实现就绪节点派发与执行授权 ([6e51e5c](https://github.com/neopen/neoflow/commit/6e51e5c2b37b644e2620780118e4f80cb3655741))


### 🐛 Bug Fixes (问题修复)

* **execution:** 修复静态检查与调度集成测试隔离 ([a92b24d](https://github.com/neopen/neoflow/commit/a92b24d66a9d787fa30a2983ea5602ca5c89cca1))
* **outbox:** 容忍重复标记并隔离并行集成测试 ([4f70e29](https://github.com/neopen/neoflow/commit/4f70e29c8e08d2f47bc9d5e469741921def85adb))


### 📝 Documentation (文档更新)

* **deploy:** 补充 GHCR 包私有化设置步骤 ([aff0e69](https://github.com/neopen/neoflow/commit/aff0e6914f0b7a7ab330ca54b6344b3a2e3110b4))


### 🔧 Other Changes (其他变更)

* **contracts:** 切换到公开社区契约仓库 ([a649a79](https://github.com/neopen/neoflow/commit/a649a792c287eb8bc90249b4e98b2e62f550ed99))

## [Unreleased]

### Added

- 沙箱隔离准入：节点/授权透传 `execution_trust` 与 `sandbox_policy`，Worker 申报 `sandbox_support`，调度阶段按能力过滤并在执行结果中校验 `sandbox_attestation`。
- 沙箱证明失败审计：证明缺失、降级或策略摘要不一致时终止运行，记录稳定 `rejection_code`，不做降级重试。
- 节点优先级：定义、运行快照与 READY 队列按 `priority` 排序，派发使用节点优先级。
- 节点超时与基础重试：`timeout_ms`、`max_attempts`、`retry_backoff_ms` 进入定义与执行状态；执行失败在剩余次数内退回 READY 并按退避重新调度。
- Assignment 接受超时扫描：超过 `accept_deadline_at` 未确认的授权置为 EXPIRED，节点退回 READY 重新匹配。
- 执行进度：消费 `in:execution.progress`，运行视图返回百分比、阶段、消息与序号。
- Checkpoint 上报/确认：消费 `in:execution.checkpoint`，校验授权、租约、运行代际与单调序号；`execution_checkpoints` 持久化引用，确认经 Outbox 定向回执，重复上报返回相同结论或稳定拒绝错误码。
- 检查点生命周期：迁移 0016 为 `execution_checkpoints` 增加 `status`、`superseded_by` 与 `updated_at`；新检查点接受时取代同节点旧 `ACTIVE` 检查点，`StateVersion` 禁止回退，终态运行的检查点由后台对账标记 `EXPIRED`，恢复上下文只查询 `ACTIVE` 检查点。
- 检查点恢复上下文：重排派发携带最近 ACTIVE 检查点引用（`task.recovery_context`），包含上一代执行/授权、代际、序号与资源引用；恢复前校验检查点归属、代际与生命周期，不兼容时强制转 `MANUAL` 并记录原因。
- 恢复请求/决策：消费 `in:execution.recovery`，`recovery_records` 幂等记录请求、ReplaySafety 与审计；已终态执行返回 `ABORT`；Agent 声明 `SAFE`、尝试次数未耗尽且存在可用 Worker 时自动撤销旧授权、退回 READY 并创建新 Assignment/FencingToken，返回携带新代际的 `REQUEUE`，否则安全转 `MANUAL`，决策经 Outbox 定向下发。
- 执行超时最终化：`node_executions.started_at` 记录开始时间；RUNNING 节点超过节点超时或默认超时后进入 `TIMED_OUT` 并终止运行，迟到结果被拒绝；暂停恢复后重新计时。
- 控制失败收口：control-request 携带 `apply_deadline_at`；PAUSE/RESUME 被拒绝、结果 FAILED 或超过生效截止时 fail-closed 终止运行并过期同运行的未终结控制请求。
- 实例心跳过期：Worker 心跳过期后标记为 `UNAVAILABLE` 并停止新派发；重新注册与新心跳后恢复。
- 心跳超时对账：实例标记不可用后，对其仍处于 `ACCEPTED` 的授权逐条生成 `WORKER_UNREACHABLE` 恢复记录；Agent 声明 `SAFE` 且存在可用 Worker 时自动撤销旧授权并重排，否则转人工，重复对账幂等。
- 执行状态清单对账：消费 `in:runtime.inventory`，比对 Worker 本地在途/未确认终态执行与活动授权；缺失授权按 ReplaySafety 重排或转人工，终态、代际或检查点冲突只转人工，重复清单幂等。
- 恢复重排与深度对账：存在未完成 `MANUAL` 恢复时阻断后续自动重排与授权超时回收；Lease 过期按 Agent `ReplaySafety` 判断，不安全或未知时 fail-closed 终止运行；清单对账可补认领丢失 ACK 的 `PENDING` 授权并校验检查点引用。
- Lease 续租：消费 `in:execution.lease.renewal`，校验 lease、assignment、FencingToken 与 Worker；按 `renewal_id` 幂等延长租约，单次续期受最大窗口约束，`execution.lease.renew` 经 Outbox 定向回执。
- 控制请求 ACK/结果跟踪与取消/暂停/恢复控制闭环；活动 Lease 过期回收与 Outbox 重试/死信。
- Outbox 死信运维：`neoflow outbox list` 查看死信及最后错误，`neoflow outbox replay` 按 ID 或按上限批量把未发布死信重置为立即到期，支持重复执行且不影响已发布消息。
- Outbox 投递指标：`GET /metrics` 以 Prometheus 文本格式暴露投递尝试、成功、重试与死信计数。
- 官网功能详解：新增工作流定义、调度与派发、执行授权、恢复与对账、沙箱与证明、CLI 命令与配置参考页面。
- 官网首页：新增运行架构分层图与设计目标指标带，明确 READY→ASSIGNED、Outbox 投递与 SAFE 恢复的 p95 目标（待压测校准）。
- 跨仓 CI（NF-250）：新增 `.github/workflows/cross-repo-ci.yml` 与 `scripts/cross_repo_e2e.py`，固定 NeoFlow、NeoTask 与 Shared Contracts v0.4.0 三仓版本，启动真实 PostgreSQL 17、Redis 7 与两个 NeoTask 进程执行 6 节点 fan-out/join DAG，并逐条校验跨面 Redis Streams 消息符合 Shared Contracts Schema。
- 跨面故障矩阵（NF-251）：新增 `scripts/cross_repo_fault_matrix.py` 与 CI 故障矩阵作业，以真实 NeoFlow/PostgreSQL 17/Redis 7/NeoTask 进程覆盖重复 assignment/ACK/result、assignment 消息丢失、Worker 崩溃与旧 FencingToken 复活、控制面重启、Redis 重启与契约版本不匹配，并逐条校验跨面消息 Schema。
- 运行时注册版本校验：NeoFlow 拒绝 `contract_version` 与当前 Shared Contracts 画像不一致的 `runtime.register`，消息转入死信且不参与调度。
- 版本兼容矩阵与发布门禁（NF-252）：新增 `docs/compatibility-matrix.md`、`scripts/compatibility_matrix.json`、`scripts/version_compatibility_gate.py` 与 CI `compatibility-gate` 作业；校验 NeoFlow 0.3.x × NeoTask 2.0.x × Shared Contracts 0.4.0 支持矩阵、NeoTask 1.13.0 独立基线、2.0 契约版本与消息 Schema、无 `FlowIntegration` 时的回退路径，以及迁移/回退文档；工作流固定 NeoTask 1.x tag 并校验契约版本一致性。
- 人工恢复结果闭环（NF-102）：新增运行级恢复记录查询与受控闭环 API；未完成 `MANUAL` 记录可按 `REQUEUE` 撤销旧授权并签发新 Assignment/FencingToken，或按 `ABORT` fail-closed 终止运行并中止运行内其他未完成人工恢复；重复提交相同动作幂等，异动与状态冲突返回稳定错误码，闭环结果写入 `recovery_records` 的 `recovery_status`、`new_assignment_id`、`new_fencing_token` 与 `completed_at`。

### Changed

- 官网文档结构调整：Docusaurus 站点迁至 `docs/website`，公开内容迁至 `docs/website/docs`；内部实施计划与历史草案移入 `docs/internal/`，不再随官网发布。
- 官网导航重构：新增快速开始与分组侧边栏，文档总览补充能力矩阵、角色阅读路径与文档地图；落地页状态更新到 v0.3 控制面能力。
- 路线图：取消 v0.2.1 独立版本，将 Phase 25 最小跨面闭环并入 v0.3 发布门槛；README 状态同步到 NeoTask 2.0 真实联调进展。
- 跨面联调状态同步：NeoTask 2.0 已补齐 HTTPS Webhook/多目标、可观测性、混沌/性能验收，并在真实 NeoFlow 0.3 上通过成功、取消、Lease 续期、Checkpoint/Inventory 上报与任务级 pause-resume 共 5 例联调（2026-12-22）；NeoTask 2.0 版本仍为 1.13.0 待发布，沙箱执行面（隔离运行时）延后至后续版本或伴随组件，NeoFlow 0.3.0 核心范围已完成并待正式发布（跨仓 CI、6 节点双进程 DAG、6 类故障矩阵、恢复重排深度对账、检查点生命周期与 NF-252 版本兼容矩阵已交付；远端跨仓 CI Run 51771538763 已通过）。
- 调度容量匹配取数据库活跃授权数与 Worker 心跳上报 `active + queued` 的较大值。
- Outbox 投递的事件补充 `rejection_code` / `reason`，失败运行可追溯原因。

### Fixed

- 心跳续期注册有效期：`runtime.heartbeat` 命中有效注册后同步把 `expires_at` 延长到 `now + 30s`，默认注册有效期同样为 30s，避免长时间运行的 NeoTask Worker 因注册到期被调度器过滤。
- 结果先于授权确认到达：`execution.result` 与 `assignment-acknowledgement` 来自不同 Stream，结果在 `accept_deadline_at` 内先到时按同一授权代际接受并终结，迟到确认按重复忽略，避免节点永久停留在 RUNNING。
- 跨仓 CI 契约包解压路径：下载 Shared Contracts 发布包后改为复制目录内容，避免目标目录已存在导致版本目录嵌套、NeoFlow 与故障矩阵找不到 schemas；远端跨仓 E2E 与故障矩阵重新通过。


## [0.1.0] - 2026-12-03

### Added

- 版本演进路线图：v0.1 到 v1.0 GA、v2.0 可视化、Redis Streams 优先与 MQ/RPC 扩展、健康监控与 Agent 辅助恢复边界。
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
- 数据库迁移执行器：内嵌 SQL + `golang-migrate`，`neoflow migrate` 子命令；首批迁移创建 `workflows`、`outbox_messages`、`inbox_messages`。
- PostgreSQL 集成测试按 `NEOFLOW_TEST_DSN` 门控，CI 增加 PostgreSQL 服务实跑连接池与迁移测试。
- DAG 基础模型：不可变图、结构校验（标识/端点/自环/重复边/START-END/规模）、可达性与环检测。
- DAG 推进引擎：波次并发派发、依赖完成传播、失败即停与上下文取消；节点状态经泛型状态机守门（v0.1 由测试执行器驱动）。
- YAML Definition 加载：严格解析 `neoflow.io/v1alpha1`，未知字段与 v0.1 未支持语义显式拒绝，校验后输出不可变 DAG。
- 定义持久化迁移：`workflow_versions`（`workflow_id + version` 唯一）、`workflow_nodes`、`node_dependencies`（禁止自环）。
- PostgreSQL Store：事务执行器与 Workflow/Outbox 仓储，覆盖唯一冲突、乐观锁冲突与事务回滚。
- 定义版本仓储：`ports.DefinitionRepository` 与内存/PostgreSQL 适配器，按 `workflow_id + version` 只增读，节点与依赖同事务写入。
- 工作流创建用例：以 `neoflow.io/v1alpha1` YAML 为入口，校验通过后聚合、定义版本与 outbox 事件同事务写入，名称与版本由文档推导。
- 定义查询用例：先校验工作流租户归属，再读取指定版本的定义快照；跨租户与缺失版本统一返回 `ErrNotFound`。
- 定义版本发布：`PublishDefinition` 允许 DRAFT/READY 工作流发布更高版本；名称一致性与版本单调性由用例校验，聚合更新与定义快照同事务写入，运行中拒绝发布。
- 定义校验入口：`definition.Validate` 将 YAML 与 DAG 错误归一化为稳定 `code`，新增 `neoflow validate <file>` 子命令输出 JSON 报告，非法定义以非零码退出。
- 重启恢复集成测试：重建连接池后从 PostgreSQL 恢复工作流状态与定义快照，并继续发布新版本。
- Workflow Definition HTTP API：`POST /v1/workflows`、`GET /v1/workflows/{workflow_id}`、`POST /v1/workflows/{workflow_id}/definition-versions`、`POST /v1/workflow-definition-validations`，请求/响应与 Shared Contracts `workflow` 0.1.0 对齐。
- `GetDefinitionView` 用例在同一事务内读取工作流摘要与当前定义版本，避免摘要与投影在并发发布下错位。
- 网关注入的 `X-NeoFlow-Tenant-ID` 作为租户身份来源；未配置数据库时 Definition API 返回 `503`，校验端点仍可用。
- 传输端口：`ports.Transport`、`Envelope`、`Subscription`、`Capabilities`，并新增 `ErrInvalidMessage` 区分永久失败。
- Redis Streams 适配器：`XADD`/`XREADGROUP`/`XACK`、消费组、Pending 回收、重投上限、死信流与 Redis 就绪检查；键布局为 `{prefix}:{environment}:{topic}`。
- NeoTask 运行时注册与心跳：Schema 校验、注册幂等、心跳序号单调、`RECEIVED`/`REJECTED` 确认发布，按契约结构收发。
- Worker 实例持久化：`worker_instances` 表与 PostgreSQL/内存仓储，支持重新注册与乐观并发。
- Inbox 去重：处理成功后才写入 `inbox_messages`，失败消息保留 Pending 等待重投。
- 配置与部署：Redis 分层配置、连接池与重投参数、compose Redis 服务、CI Redis 服务、`docs/transport.md`。

### Changed

- 配置改为“默认值 < YAML 文件 < 环境变量”的分层模型，YAML 严格拒绝未知字段。
- 开发计划契约基线更新为 0.1.0，明确 Redis Streams 为首个 Transport Adapter。
- Redis 定位收紧为任务/事件传输与缓存，MQ/RPC 降为按需扩展端口。
- 路线图补充竞品借鉴、调度触发、回填、SLA、多租户与 Worker 池能力。
- 路线图补充 LLM 成本/版本治理、Webhook、OpenAPI/CLI/SDK、数据保留归档，以及 Saga 补偿、Agent 质量门禁与 A2A/MCP 边界。
- v0.1 范围调整为工程底座 + 基础 DAG：推进核心经测试执行器验证，对接真实执行面顺延至 v0.2。
- 早期 Redis 状态编排草案标记为历史方案，不再作为实现依据。

### Fixed

- 修正 README 中与实现不一致的配置字段。
- 修正 PostgreSQL 集成测试的清理顺序，避免连接池先关闭导致测试数据残留。

## 说明

`0.1.0` 是 NeoFlow 首个公开版本，已于 2026-12-03 发布。后续版本按 Added / Changed / Deprecated / Removed / Fixed / Security 归档。
