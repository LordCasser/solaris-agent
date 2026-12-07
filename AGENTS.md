# Solaris Agent monorepo

- `main` 维护可复用的云端 agent SDK；领域应用、业务客户端和前端由应用自行装配。
- 业务项目只依赖公开包入口，通过版本依赖更新核心；分支/worktree 用于开发隔离，不作为下游同步 SDK 的分发方式。内部状态、日志和投影不作为公共 API，包消费验证须在源码目录之外使用实际分发产物。
- 原生实现位于一级 `typescript/`、`rust/`、`python/`、`go/`。根 `openspec/` 只定义共同功能、公开接口和可观察执行语义；各语言 `openspec/` 定义实现约束，通过链接引用共同合同，不复制行为规格。
- 先读根共享 spec、对应语言 spec/docs 和实现，再改代码。语言设计遵循本语言惯例，不照译另一语言的结构；设计中的未来能力不等于当前交付。
- 共同功能 change 在根目录维护，tasks 逐语言链接实现与失败/恢复验证；四种语言均完成后才可宣称跨语言完成并归档。只改变一种语言内部结构且不改变共同语义的 change 放该语言目录；一旦改变公开行为，先更新根合同并安排四语言验收。
- 新行为在四种语言同步落地。语言 API 遵循各自惯例；公开 HTTP 资源、字段和可观察的执行语义保持一致。
- 整体版本在 `0.x.x` 阶段允许明确声明破坏性更新，不要求后向兼容；从 `1.0.0` 起必须评估并维护兼容性，同一大版本内默认兼容，常规破坏性更新延期到下一个大版本边界。无法延期的例外须说明原因、影响、升级路径和验证证据。
- `0.1.0` 是首个正式发布版本。自该发布基线起，任何影响已发布产物的修改都必须在下次发布时使用更高版本；不得原地重定义已发布版本。自 `1.0.0` 起，各语言包采用原生三段式 SemVer（`MAJOR.MINOR.PATCH`）：`MAJOR.MINOR` 对齐根规格基线（根合同或共同 schema 变更时四语言齐升至同一 `MAJOR.MINOR.0`），根 spec 未变更时单个语言自身的 bug 修复独立递增该语言的 `PATCH`（如 `1.0.1`、`1.0.2`，对应语言发布标签 `typescript/vX.Y.Z`、`python/vX.Y.Z`、`rust/vX.Y.Z`、`go/vX.Y.Z` 与 `go/mcp/vX.Y.Z`），不强制未改动语言或根基线一起升版；共同 schema 仅在结构或语义变化时独立递增；本地打包和消费验证不构成 registry 发布。
- 跨语言共同数据契约须在根 spec 注明独立的 schema 标识与版本；结构或语义变化须评估 schema 升版并同步四语言验收。schema 版本不等于包版本、channel 内容版本或语言内部 JSONL 格式版本。
- 根 README 维护整体版本、四语言包版本与各共同 schema 版本的明确对应关系；发布时保留历史映射，尚未定义或实现的契约不得登记为已交付版本。
- `docs/implementation-matrix.md` 记录已有 change 的补齐进度。历史归档任务是当时 TypeScript 的验收记录，不应改写为其他语言已经通过。
- 保持最小闭环；不加无关兼容层、产品依赖或假设性的防御包装。优先标准库、成熟 runtime 和官方 SDK；MCP 等可选依赖按需安装。
- 对抗性验证持久接纳、幂等、当前授权、停止优先级、冻结请求、工具配对和显式恢复。受控测试与真实联调分别记录。
- 确定性、简单子任务使用 Luna 子代理。Rust 验证结束及时清理本项目 `target/`，保留锁文件，不清理全局依赖缓存。

## 文档分层与同步

项目文档分为三层，各层记录自身职责，通过链接关联，避免重复维护同一事实：

1. **根层**：根 `README.md` 维护项目特性树及文档入口；根 `docs/` 维护整体架构、产品范围、跨语言验收与研究依据；根 `openspec/` 维护共同合同，`openspec/changes/` 记录架构级变更及共同功能、公开行为变更的动机、设计与验收。
2. **语言分包层**：`typescript/`、`rust/`、`python/`、`go/` 的 `README.md` 与 `docs/` 维护本语言的实现架构、API、模块关系、并发与资源管理、依赖和开发部署细节；各自的 `openspec/changes/` 记录该语言内部的变更，涉及共同合同的部分链接根 change。不要求四种语言采用相同目录树、类型或内部记录编码。
3. **代码模块目录层**：每个承载代码的模块目录，包括最小叶子目录，必须有随代码维护的 `README.md`，说明模块用途、在整体架构中的位置与职责边界、当前具备的功能，并按文件简洁介绍本目录中每个代码文件的功能。子模块通过链接关联其 README，具体实现说明就近维护。

- 修改代码时，必须在同一变更中同步更新受影响的文档，尤其是代码所在模块目录的 `README.md`；新增、删除、移动代码文件或调整职责时，同步更新文件介绍、模块关系和相关链接。
- 功能、架构或公开行为发生变化时，同步更新对应层级的特性树、架构说明、spec 与 change；涉及多个层级时逐层保持一致。change 记录变更过程，README 和架构文档描述当前实际状态，不能仅追加 change 而保留过时说明。
- 完成变更前检查文档与代码是否一致；受影响模块缺少 README 或文件介绍时，应随本次变更补齐。文档同步是代码变更的完成条件。

验证入口：`cd typescript && PATH=/opt/homebrew/bin:$PATH npm test`；`cd python && .venv/bin/python -m pytest -q tests`；`cd rust && cargo test`（可选 MCP 用 `--features mcp`）；`cd go && GOWORK=off GOTOOLCHAIN=local go test -race -count=1 ./...`、`cd go && GOTOOLCHAIN=local go test -race -count=1 ./mcp/...` 与 `python3 go/scripts/check-package.py --mcp`。

TypeScript 测试必须用 Node.js >= 24（`package.json` 的 `engines` 已声明）：`src/storage/lock.ts` 依赖 `node:sqlite`，而在 Node 22 下 `npm test` 会以 `ERR_UNKNOWN_BUILTIN_MODULE` 让 32 项失败，看起来像代码回归。本机默认 PATH 是 Node 22，因此命令前必须带 `PATH=/opt/homebrew/bin:$PATH`（详见 [typescript/README.md](typescript/README.md)）。

Go 核心模块测试必须显式带 `GOWORK=off GOTOOLCHAIN=local`：`GOWORK=off` 防止读取 `go/go.work` 引入可选 `go/mcp` 子模块以保持核心模块零 MCP 依赖隔离，`GOTOOLCHAIN=local` 守卫本地 Go `1.24.0` 工具链基线不被自动切换（详见 [go/README.md](go/README.md)）。
