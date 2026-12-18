# 本地开发与验证指南

TypeScript、Rust、Python、Go 四套原生 SDK 各自独立构建，共同满足根 [OpenSpec](../openspec/README.md) 合同（完整逐层特性与用法见 [Kernel Reference Manual](manual/README.md)）。业务应用在进程内装配声明式 `Profile`、三协议模型目录（`providers`）、本机与 MCP 工具、可选 `storage` 布局/锁配置及凭证解析器（`resolveCredential`）；对外 HTTP/SSE 路由、业务 IAM 身份认证与容器部署由宿主应用负责。

| 语言 | 原生实现规格 | 包文档与源码导航 |
|---|---|---|
| TypeScript | [native-runtime](../typescript/openspec/specs/native-runtime/spec.md) | [README.md](../typescript/README.md) · [中文](../typescript/README.zh-CN.md) · [src/](../typescript/src/README.md) |
| Rust | [native-runtime](../rust/openspec/specs/native-runtime/spec.md) | [README.md](../rust/README.md) · [中文](../rust/README.zh-CN.md) · [src/](../rust/src/README.md) |
| Python | [native-runtime](../python/openspec/specs/native-runtime/spec.md) | [README.md](../python/README.md) · [中文](../python/README.zh-CN.md) · [src/](../python/src/solaris_agent/README.md) |
| Go | [native-runtime](../go/openspec/specs/native-runtime/spec.md) | [README.md](../go/README.md) · [中文](../go/README.zh-CN.md) · [internal/](../go/internal/README.md) |

## 原生测试与规格校验

在仓库根目录可直接运行四语言原生测试套件与五目录 OpenSpec 严格校验：

```sh
(cd typescript && PATH=/opt/homebrew/bin:$PATH npm test)
(cd python && .venv/bin/python -m pytest -q tests)
(cd rust && cargo test --locked && cargo test --locked --all-features)
(cd go && GOWORK=off GOTOOLCHAIN=local go vet ./... && GOWORK=off GOTOOLCHAIN=local go test -race -count=1 ./...)
(cd go && GOTOOLCHAIN=local go vet ./mcp/... && GOTOOLCHAIN=local go test -race -count=1 ./mcp/...)
for dir in . typescript python rust go; do
  (cd "$dir" && openspec validate --all --strict --no-interactive)
done
```

Go 静态分析与跨平台编译检查（如已安装 `staticcheck`）：

```sh
(cd go && GOWORK=off GOTOOLCHAIN=local staticcheck ./... && GOTOOLCHAIN=local staticcheck ./mcp/...)
(cd go && GOWORK=off GOTOOLCHAIN=local GOOS=linux GOARCH=amd64 go build ./... && GOWORK=off GOTOOLCHAIN=local GOOS=windows GOARCH=amd64 go build ./...)
```

环境与资源注意事项：

- **TypeScript 运行时要求 Node.js >= 24**：`src/storage/lock.ts` 使用内置 `node:sqlite` 模块。若系统默认 `node` 为 Node 22，直接运行 `npm test` 会因 `ERR_UNKNOWN_BUILTIN_MODULE` 报错，需在命令前显式设置 `PATH=/opt/homebrew/bin:$PATH`。
- **Go 核心模块隔离要求 `GOWORK=off GOTOOLCHAIN=local`**：`GOWORK=off` 阻止工具链自动读取 `go/go.work` 拉入独立可选子模块 `go/mcp`，证明核心模块对 `github.com/modelcontextprotocol/go-sdk` 零依赖；`GOTOOLCHAIN=local` 守卫本地 Go `1.24.0` 基线不被自动切换。验证 `go/mcp` 时保留 `GOTOOLCHAIN=local` 经由 `go/go.work` 解析本地主模块。
- **Rust 构建目录清理**：Rust 编译产物占用空间较大，完成本地验证或打包检查后应执行 `cargo clean --manifest-path rust/Cargo.toml` 清理本项目 `target/`，保留 `Cargo.lock` 与全局 Cargo 缓存。
- **数据卷与会话双粒度排他锁约束**：默认 `lockScope: 'volume'` 下同一 `dataDir` 同时只能由一个 `AgentServer` 实例持有卷锁（`.lock`）；若需多终端无守护进程共享 `dataDir` 并发操作不同会话，请配置 `storage.lockScope: 'session'`（详见 [存储与排他锁手册](manual/01-storage-and-locking.md)）。读取、等待与观察流断开不会取消已接纳工作；进程重启后需由宿主显式调用 `recover` 推进未完结工作。

## SDK 包消费与发布检查

业务项目只通过公开包入口消费 SDK，不直接引用仓库源码树或内部模块。包消费验证必须在源码目录之外安装实际打包产物（npm tarball、Python wheel、Rust `.crate` 或独立 Go consumer 模块），再通过公开导出接口运行装配、生成与冷重开幂等检查：

```sh
python/.venv/bin/python scripts/check-release.py --tag v2.0.0
PATH=/opt/homebrew/bin:$PATH npm --prefix typescript run test:package
python/.venv/bin/python python/scripts/check-package.py
python/.venv/bin/python python/scripts/check-package.py --mcp
python/.venv/bin/python rust/scripts/check-package.py
python3 go/scripts/check-package.py --mcp
```

各脚本验证范围：

- [scripts/check-release.py](../scripts/check-release.py)：核对根 `README.md` 与 `README.zh-CN.md` 的根规格基线版本、四语言包版本映射（各语言 `MAJOR.MINOR` 与根基线对齐，`PATCH` 允许独立递增）、12 项共同 schema 版本与各 `openspec/specs/*/spec.md` 声明一致，检查 `package-lock.json`、`uv.lock`、`Cargo.lock` 与 `go/go.mod`、`go/mcp/go.mod`、`go/go.work` 版本同步，并校验根与四语言目录的 `LICENSE` 及发布元数据。支持传入 `--tag vX.Y.Z` 或 `--tag <lang>/vX.Y.Z` 校验拟发布标签。
- [typescript/scripts/check-package.mjs](../typescript/scripts/check-package.mjs)：执行 `npm pack`（触发 `prepack` 构建 `dist/`），校验归档仅包含 `package.json`、`README.md`、`LICENSE` 与 `dist/src/**`，在临时目录安装 tarball 后运行 ESM 运行时消费与 `tsc --noEmit --strict` 类型声明解析检查。
- [python/scripts/check-package.py](../python/scripts/check-package.py)：在临时目录构建 wheel 并安装到独立虚拟环境，验证默认安装不含可选 `mcp` 依赖、`--mcp` 模式正确安装并暴露 `define_mcp_tools`。
- [rust/scripts/check-package.py](../rust/scripts/check-package.py)：在独立 `CARGO_TARGET_DIR` 中执行 `cargo package --locked`，校验 `.crate` 归档严格落在 `Cargo.toml` 的 `include` 白名单内，并在源码外构造独立 consumer crate 执行编译与运行验证。
- [go/scripts/check-package.py](../go/scripts/check-package.py)：在仓库外的临时目录以 `GOWORK=off GOTOOLCHAIN=local` 构造独立 Go consumer 模块，验证根包 `github.com/LordCasser/solaris-agent/go/v2`（`package solarisagent`）端到端执行与冷重开、核查 `go list -m all` 零 MCP 依赖、执行编译期负向封装校验（包含 Go 编译器拒绝导入 `go/internal/...` 与零遗留别名），并在 `--mcp` 模式下以第二套独立模块验证 `github.com/LordCasser/solaris-agent/go/mcp/v2` 真实 stdio MCP 往返。

本地生成 npm / Python / Rust 标准分发产物的命令如下（Go 按多模块 Git 标签 `go/v2.0.0` 与 `go/mcp/v2.0.0` 分发；正式发布构建需在干净工作树上去掉 `--allow-dirty`，详见 [发布流程](release.md)）：

```sh
mkdir -p dist/sdk
PATH=/opt/homebrew/bin:$PATH npm pack ./typescript --pack-destination dist/sdk
python/.venv/bin/python -m build python --outdir dist/sdk
cargo package --manifest-path rust/Cargo.toml --locked --allow-dirty
cp rust/target/package/solaris-agent-*.crate dist/sdk/
```

[GitHub Actions CI](../.github/workflows/sdk.yml) 在每次推送或 PR 时执行四语言测试、OpenSpec 校验、`check-release.py`、源码外包消费及参考 HTTP 交付层对照，并上传构建产物 artifact（不自动向外部 registry 发布）。

## 参考 HTTP 交付层跨语言对照

SDK 本体不内置 HTTP 服务器；各语言 `examples/` 提供了将原生 SDK 包装为 HTTP/SSE 服务的参考实现。[scripts/check-http-contract.py](../scripts/check-http-contract.py) 启动 Python、TypeScript、Rust 三语言的参考 HTTP 示例服务与本地受控模型协议，验证相同 HTTP 请求下的可观察响应一致；Go 的最小标准库 HTTP/SSE 参考服务端位于 [go/examples/http_server/](../go/examples/http_server/README.md)，随核心套件由 `go test -race -count=1 ./examples/http_server/...` 独立验证：

```sh
cd typescript && PATH=/opt/homebrew/bin:$PATH npm run build
cd ../rust && cargo build --locked --example http_server
cd .. && PATH=/opt/homebrew/bin:$PATH python3 scripts/check-http-contract.py python typescript rust
```

该检查覆盖 15 项可观察结果：公开状态码与错误结构、输入接纳回执、同 `requestId` 幂等重提、generation 不暴露未校验流式正文、观察流断开不取消业务、取消与完成的提交竞争，以及进程 `SIGKILL` 后重开时的已完成结果保留与在途请求冻结恢复。

## 修改流程与验证要求

1. **共同语义变更**：修改公开接口、错误码、持久语义或执行边界时，先更新根 `openspec/` 规格与对应设计文档，再同步实现并验证 TypeScript、Rust、Python、Go 四套 SDK。四种语言全部通过后才可宣称跨语言完成。
2. **单语言内部变更**：仅调整某一语言的内部结构、并发原语或性能优化且不改变公开行为时，在该语言的 `openspec/` 与模块 `README.md` 记录并运行该语言全量验证。
3. **对抗性边界验证**：新增或修改核心流程时，测试需覆盖持久接纳幂等、POSIX / Windows 排他锁与过期 inode / 大小写别名隔离、停止决定优先于迟到成功、冻结请求与三维配额、工具配对与 `result-unknown` 恢复、HITL 超时默认降级、跨进程只读安全点分叉以及有界观察流 `503 slow-observer` 隔离。
4. **证据边界说明**：本地受控模型协议、临时数据卷与子进程 `SIGKILL` 测试不得表述为外部真实大模型 provider、生产 IAM、远端业务 MCP 或物理主机断电验收。

## 历史共同对照脚本说明

仓库 `scripts/` 目录下除 `check-release.py` 与 `check-http-contract.py` 外的 15 个 `check-*-contract.py` 脚本（如 `check-workflow-contract.py`、`check-timeline-contract.py`、`check-journal-contract.py` 等），是 2026-11-02 原生重写之前用于驱动旧实现夹具服务的跨语言检查器。对应夹具已随旧实现归档至 `archive/`，这些脚本对应的边界与反例现已全部内化到各语言原生测试套件（`typescript/test/`、`rust/tests/`、`python/tests/`、`go/`）中。具体脚本状态分类见 [scripts/README.md](../scripts/README.md)，各阶段历史运行记录见 [跨语言实施与验收矩阵](implementation-matrix.md)。
