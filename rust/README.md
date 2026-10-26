# Solaris Agent for Rust

Rust SDK 遵循仓库根目录的共享 OpenSpec：[OpenSpec](../openspec/specs/)。它是供应用集成的 crate；应用提供 channel handler、授权器和凭据解析器，SDK 负责 session 生命周期、持久化、模型调用与 HTTP 路由。

Rust 公开 API 使用 snake_case，例如 `create_session`、`submit_mode` 和 `deadline_at`；写入配置的 JSON 保持共享合同的 camelCase，例如 `maxOutputTokens`、`requestTimeoutMs`、`outputLimitField`。不要把 Rust 字段名直接写入配置 JSON。

TypeScript、Rust 和 Python 遵循共同的行为与 HTTP 合同，但不承诺一个语言创建的 JSONL 数据卷可由另一个语言打开。部署时为每个 SDK 选择并持续使用自己的数据卷。

## 构建和测试

默认构建不包含 MCP 客户端依赖。只有启用 `mcp` feature 时才编译可选的 RMCP 适配器：

```sh
cargo check --locked
cargo test --locked
cargo test --locked --features mcp
```

Cargo.lock 固定该 crate 的依赖解析；构建和发布建议使用 `--locked`。

## 示例

`examples/generation.rs` 使用受控 Protocol，不连接模型服务：

```sh
cargo run --locked --example generation
```

`examples/server.rs` 启动 BYOK Chat Completions HTTP 服务。设置以下环境变量后运行：

```sh
export SOLARIS_API_TOKEN='use-a-random-token-of-at-least-24-characters'
export SOLARIS_ENDPOINT='https://api.example.com/v1'
export SOLARIS_LLM_KEY='provider-secret'
export SOLARIS_MODEL='your-model-id'
export SOLARIS_CONTEXT_TOKENS='32000'
export SOLARIS_MAX_OUTPUT_TOKENS='2048'
cargo run --locked --example server
```

可选变量：`SOLARIS_DATA_DIR`（默认 `data`）、`HOST`（默认 `0.0.0.0`）和 `PORT`（默认 `3000`）。示例固定使用演示主体 `local/demo-user/demo`，API token 只用于验证 HTTP 请求。它不读取 token 内容到日志。

## 作为 crate 使用

在本仓库中的应用可添加 path dependency：

```toml
[dependencies]
solaris-agent = { path = "../rust" }
```

应用创建 `Channel` 并实现 `Handler`，为 `ServerOptions` 提供 `Authorizer` 与 `CredentialResolver`，然后调用 `AgentServer::create`。需要 HTTP 时，将 `create_http_router` 提供给 Axum。应用负责选择数据目录、生成部署实现哈希、配置网络入口和管理环境变量。

MCP 工具按需启用：

```toml
solaris-agent = { path = "../rust", features = ["mcp"] }
```

容器示例可在 `rust/` 目录作为 Docker build context：

```sh
docker build -f Dockerfile -t solaris-agent-rust .
```
