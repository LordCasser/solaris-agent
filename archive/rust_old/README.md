# Solaris Agent for Rust

Rust SDK 是供应用集成的 `solaris-agent` crate，使用 Rust 2024 和 Tokio。应用提供 channel handler、授权器和凭据解析器，SDK 负责 session 生命周期、持久化与模型调用。HTTP 交付（路由、SSE、鉴权暴露）不进入 SDK 分发面，由 `examples/http_server/` 的参考交付层示范，使用方可复制修改。

阅读入口：

- [根共享 OpenSpec](../openspec/specs/)：三种语言共同遵守的功能、HTTP 和执行合同。
- [Rust OpenSpec](openspec/README.md)：trait 装配、所有权、任务生命周期与序列化的原生约束。
- [Rust 架构](docs/architecture.md)：当前 crate/module、提交边界和已知债务。
- [Rust 开发与验证](docs/development.md)：构建、受控故障测试、MCP feature 与验收边界。
- [跨语言实施记录](../docs/implementation-matrix.md)：各语言的历史验收范围。

不可变共享快照已实现并[验收归档](openspec/changes/archive/2026-10-26-share-record-snapshots/tasks.md)；[阻塞存储隔离](openspec/changes/archive/2026-10-26-isolate-blocking-storage/tasks.md)与[模型 attempt 类型闭环](openspec/changes/archive/2026-10-26-type-core-records/tasks.md)均已实现、审查并归档；其余核心记录仍使用 JSON，按真实变更需要再评估。

Rust 公开 API 使用 snake_case，例如 `create_session`、`submit_mode` 和 `deadline_at`；写入配置的 JSON 保持共享合同的 camelCase，例如 `maxOutputTokens`、`requestTimeoutMs`、`outputLimitField`。不要把 Rust 字段名直接写入配置 JSON。

SDK 支持入口是 crate root 的显式导出，例如 `use solaris_agent::{AgentServer, Channel, Handler};`。`0.1.0` 开发基线明确了初始公共边界：`journal`、`history`、`attempt` 及其他源码模块不作为下游模块路径公开；应用应依赖 crate root 导出的 API。内部 journal/history 故障与算法验证保留在 crate unit tests。

TypeScript、Rust 和 Python 遵循共同的行为与 HTTP 合同，但不承诺一个语言创建的 JSONL 数据卷可由另一个语言打开。部署时为每个 SDK 选择并持续使用自己的数据卷。

## 构建和测试

默认构建不包含 MCP 客户端依赖。只有启用 `mcp` feature 时才编译可选的 RMCP 适配器：

```sh
cargo check --locked
cargo test --locked
cargo test --locked --features mcp
cargo check --locked --examples
python3 scripts/check-package.py
```

Cargo.lock 固定该 crate 的依赖解析；构建和发布建议使用 `--locked`。

文档改动可在 `rust/` 中执行 `openspec validate --all --strict --no-interactive`；根共享规格须另在仓库根验证。完整命令和清理边界见[开发指南](docs/development.md)。

## 示例

`examples/generation.rs` 使用受控 Protocol，不连接模型服务：

```sh
cargo run --locked --example generation
```

`examples/http_server/` 启动 BYOK Chat Completions HTTP 服务：`router.rs` 是参考交付层（`Authenticator` 与 `create_http_router`，非 SDK 合同，使用方可复制修改），`main.rs` 负责环境变量、监听、recover 与退出信号。设置以下环境变量后运行：

```sh
export SOLARIS_API_TOKEN='use-a-random-token-of-at-least-24-characters'
export SOLARIS_ENDPOINT='https://api.example.com/v1'
export SOLARIS_LLM_KEY='provider-secret'
export SOLARIS_MODEL='your-model-id'
export SOLARIS_CONTEXT_TOKENS='32000'
export SOLARIS_MAX_OUTPUT_TOKENS='2048'
cargo run --locked --example http_server
```

可选变量：`SOLARIS_DATA_DIR`（默认 `data`）、`HOST`（默认 `0.0.0.0`）和 `PORT`（默认 `3000`）。示例固定使用演示主体 `local/demo-user/demo`，API token 只用于验证 HTTP 请求。它不读取 token 内容到日志。

## 作为 crate 使用

在本仓库中的应用可添加 path dependency：

```toml
[dependencies]
solaris-agent = { path = "../rust" }
```

registry 发布后，下游可按发布版本声明 `solaris-agent` 依赖；当前仓库示例使用 path dependency。两种情况下均从 crate root 导入 API，不依赖仓库内部模块路径。

应用创建 `Channel` 并实现 `Handler`，为 `ServerOptions` 提供 `Authorizer` 与 `CredentialResolver`，然后调用 `AgentServer::create`。需要 HTTP 时，复制 `examples/http_server/router.rs` 参考交付层（`Authenticator` + `create_http_router`，非 SDK 合同），与自己的 Axum 服务装配；Axum 是 dev-dependency，不进入 SDK 运行时依赖。应用负责选择数据目录、生成部署实现哈希、配置网络入口和管理环境变量。

`ServerOptions.providers` 装配唯一 provider 目录。channel conversation 或 workflow/loop configuration 的 `model` 使用完整字符串，例如 `primary/org/model`；目录项 `id` 与可选 `wireModelId` 分开，授权和统计保留 selected key，协议只发送锁定 wire 值。旧 endpoints/model 对象入口已移除；初始 0.1.0 不提供旧卷身份迁移。

channel 的 `tools` 声明用户工具上限。interactive `conversation.tools` 省略时继承 channel 上限，显式 `[]` 表示不提供用户工具，显式列表与 channel 上限求交；workflow/loop 的具名 `configurations` 使用同样的继承和求交规则。SDK 不提供 `modelTools`、`load_skill`、`preloadSkills` 或通用 hooks API。技能目录由 `configuration.knowledge.directory` 声明，`Session::configure` 的 `values.knowledge` 选择 ID；新 session 冻结声明目录内容，所选 `SKILL.md` 作为带 `skill:<id>` 来源的参考材料，不授予工具或委派权限；恢复不重读目录，也不自动跟随技能文件链接。见[配置规范](../openspec/specs/session-configuration/spec.md)。

Chat Completions 将 `content` 与 `reasoning_content` 映射为有序 `text`/`reasoning` blocks；每块只保留 `type` 和 `text`，不保存 provider signature 或 opaque reasoning 字段。自定义 `Protocol` 的普通文本结果仍表示为 text block。workflow/loop 的 `progress` 由 handler 的 checkpoint 投影并通过 `find_input` 读取；这不等同于持续生成事件或通用 hook。

`Session::usage(UsageOptions)` 读取 session、输入或所属调查的 token/cache 统计，HTTP 入口为 `/channels/{channel}/sessions/{sessionId}/usage`。UsageOptions 从 crate root 导入；默认统计包含全部实际分支和 loop 轮次。缺失计量返回 null，逐字段 finalFields 不由业务成功推断。读取与配置细节见[模型身份与用量](docs/model-identity-and-usage.md)。

`AgentServer::create_session(channel, session_id, owner, metadata)` 可在首次创建时原子保存可选 JSON object metadata；幂等重试保留初值。`list_sessions` 和 `Session::view` 在当前 read 授权下返回 metadata，`delete_session(channel, session_id, owner)` 只删除静止 session，忙碌时返回 `session-busy`，成功后同 ID 可显式重建。详情见 [Rust 架构说明](docs/architecture.md#一次提交如何穿过运行时)。

MCP 工具按需启用：

```toml
solaris-agent = { path = "../rust", features = ["mcp"] }
```

容器示例可在 `rust/` 目录作为 Docker build context：

```sh
docker build -f Dockerfile -t solaris-agent-rust .
```
