# `examples/` — Rust HTTP/SSE 参考交付层

Solaris Agent 核心 crate 只提供进程内原生 API（统一 Profile 装配、会话生命周期、指令投递、HITL 交互结算、观察流与崩溃恢复）。对外 HTTP 路由、SSE 编码、鉴权与端口监听由业务宿主自行包装。

本目录下的 [http_server.rs](http_server.rs) 是基于标准库 `std::net::TcpListener`、`tokio` 与 `solaris_agent` 公开根导出的**最小参考交付层**（不包含 `crate::` 内部引用，也不随 `cargo package` 打入发布 `.crate`），供接入方复制到自有服务中替换路由框架与鉴权逻辑。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [http_server.rs](http_server.rs) | 基于 `std::net::TcpListener` 与 Tokio 运行时将 `AgentServer`（Layers 1–5）公开 API 映射为最小 HTTP/SSE 服务，并在启动监听前扫描并显式恢复已有持久化会话 |
| `README.md` | 参考交付层的编译运行方式、环境变量与路由映射说明 |

## 编译与运行

```sh
cd rust && cargo build --example http_server
SOLARIS_LLM_KEY=sk-... \
SOLARIS_ENDPOINT=https://api.openai.com/v1 \
SOLARIS_MODEL=gpt-4o-mini \
SOLARIS_DATA_DIR=./.solaris-data \
./target/debug/examples/http_server
```

## 路由与 SDK 原生接口映射

| HTTP 方法 | 路径 | 响应状态与行为 | 对应 SDK 原生调用 |
|---|---|---|---|
| `GET` | `/sessions` | `200`：列举已持久化会话 ID | `AgentServer::list_sessions` |
| `POST` | `/sessions` | `201`：按 `profileId`/`sessionId`/`metadata` 创建会话 | `AgentServer::create_session` |
| `GET` | `/sessions/:id` | `200`：读取会话视图（含分支与对话状态） | `Session::view` |
| `DELETE` | `/sessions/:id` | `204`：删除空闲会话（忙碌返回 `409 session-busy`） | `AgentServer::delete_session` |
| `POST` | `/sessions/:id/directives` | `202`：投递 `followUp`/`steer`/`interrupt`/`cancel` 指令 | `Session::directive` |
| `GET` | `/sessions/:id/interactions` | `200`：读取当前待决 HITL 交互列表 | `InteractionChannel::list_pending` |
| `POST` | `/sessions/:id/interactions/:interactionId` | `200`：结算 `ask_user` 或 `tool_approval` | `InteractionChannel::resolve` |
| `GET` | `/sessions/:id/usage` | `200`：查询会话级与按目的分组的 Token 用量 | `Session::usage` |
| `GET` | `/sessions/:id/events` | `200 text/event-stream`：SSE 实时流（含 15 秒心跳） | `Session::watch` |
