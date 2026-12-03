# `llm/` — 模型流式协议适配、可选代理传输、诊断与单次尝试看门狗（L2）

本目录位于 L2 协议层（父模块 [../llm.rs](../llm.rs)，`pub mod llm`），向下仅依赖 L0 `errors` / `util` 与 L1 `definitions`，绝不反向依赖 `surface/`、`runtime/`、`session/` 或 `server/`；**全目录零 `unsafe` 代码、零新增外部依赖**。

## 职责边界

- **可注入 `Protocol` trait 与可选代理 `DefaultProtocol`**：接收 `{provider, payload, secret}`（及通过默认实现的 `Protocol::stream_with_entry` 接收已选定目录项以消解共享 `wireModelId` 歧义）并产出 `ModelStream`（`delta`/`usage`/`result` 事件流）；`DefaultProtocol` 为 `Clone + Send + Sync` 结构，默认 `DefaultProtocol::new()` / `Default::default()` 走共享懒加载直连池（`ProxyConfig::None`，忽略环境与系统代理），并支持 `DefaultProtocol::from_env_proxy()`（逐请求 env 代理，非法/不支持协议如 `socks5://` fail-closed）与 `DefaultProtocol::with_proxy(ProxyConfig)`（`400 invalid-proxy` 急校验与凭证脱敏 `Debug`）。
- **单次流式尝试、零重试与零持久化**：`attempt.rs` 负责单次流的连接/读取 `streamIdleTimeoutMs` 看门狗、有界诊断附着与重试辅助原语（`PartialUsage`、`compute_retry_delay_ms`、`build_attempt_retry_event`），不读会话历史、不写 `Journal`；重试循环与多 attempt 持久化归 L4 [../runtime/execution/](../runtime/execution/README.md) 与 [../runtime/sideband.rs](../runtime/sideband.rs)。
- **有界无散文错误诊断与零默认 `stderr` 输出**：`transport_diagnostics.rs` 默认 sink 为纯 no-op（绝不向 `stderr` / `fd 2` 输出），将有界 `details.transport` 直接附着至 `Error.details`，并提供零依赖 HTTP `Retry-After` 解析（增量秒饱和 + 严格 RFC 7231 IMF-fixdate）与按错误码分发的 `public_diagnostics(code, details)` 白名单清洗器。
- **静态 Token 估算唯一入口**：`estimate_input_tokens` 与 `estimate_image_part_tokens` 供请求冻结、压缩水位和观测视图共享。

## 子目录说明

- [chat_completions/](chat_completions/README.md)：Chat Completions 适配器 `#[cfg(test)]` 单元测试模块（`tests.rs`）

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../llm.rs](../llm.rs) | 父模块声明，公开 `Protocol` trait（含默认实现的 `stream_with_entry`）、`DefaultProtocol`（`new`/`default`/`from_env_proxy`/`with_proxy`/`proxy_config` 及凭证脱敏 `Debug`）、`ProxyConfig`、`CustomProxyConfig`、`ModelStream`、内部 `stream_selected` / `stream_selected_with_transport`（先经 `resolve_effective_provider` 物化有效 Provider 与剥离覆写键的条目，再按有效 `/provider/type` 路由）及 L2 同来源模型校验助手（`active_model_key`/`is_same_origin_model`） |
| [proxy.rs](proxy.rs) | 可选 HTTP(S) 代理配置 `ProxyConfig` / `CustomProxyConfig`（凭证脱敏 `Debug`）、严格代理 URL 与 `no_proxy` 校验（`400 invalid-proxy`）、跨语言统一 `no_proxy` 匹配器（`*` 含 IP 字面量、大小写无关主机/IP、`[::1]` 与裸 `::1`、`:port`、域后缀、IPv4/IPv6 CIDR）、逐请求 env 代理 fail-closed 解析及基于 `reqwest::Proxy::custom` 的连接池 `TransportClient` |
| [attempt.rs](attempt.rs) | 单次模型流尝试 `run_model_attempt` 与 `AttemptOutcome`：在调用内置 `DefaultProtocol` 或自定义 `Protocol` 装饰器前物化有效 Provider（含剥离覆写键的 `models[]`）与能力条目，实施连接与帧间 `streamIdleTimeoutMs` 看门狗（附 `{limit, elapsedMs}`）与空流 `incomplete-stream`（附 `{elapsedMs}`）、聚合五维 `usage` 与 `final_fields`，并提供 `PartialUsage`、`is_retryable_model_error`、零依赖均分抖动退避 `compute_retry_delay_ms` 与 `build_attempt_retry_event` |
| [chat_completions.rs](chat_completions.rs) | 共享 `open_sse_response`（`env` 代理预检、HTTP `407` 零详情 `invalid-request`、HTTP 429/503 `Retry-After`、严格 `;` 前 `text/event-stream` 媒体类型、有界 `details.transport`）与 OpenAI 兼容 Chat Completions 流式适配器（含 `#[cfg(test)] ChatCompletions::stream` 有效 Provider 物化、多模态用户消息、SSE 分片组装、双字节上限、五维用量归一、错误分类）与静态 Token 估算（`DEFAULT_VISION_FALLBACK_TOKENS = 1_600`） |
| [openai_responses.rs](openai_responses.rs) | 无状态 OpenAI Responses（`store: false`）流式适配器：复用共享 `open_sse_response` 与 `TransportClient`，含 UTF-8 非法帧 `stream-read-exception` 归因、双轨 `reasoning_text`/`summary_text` 无损往返、L2 同来源隔离与 Layer 7 / `synthetic: true` 线级投影 |
| [anthropic_messages.rs](anthropic_messages.rs) | Anthropic Messages 流式适配器（零 `unsafe`）：复用共享 `open_sse_response` 与 `TransportClient`，含 UTF-8 非法帧 `stream-read-exception` 归因、`tool_use.input` 健壮解码（空/空白 `-> {}`、对象原样、非对象合法 JSON `-> {"_value": ...}`、非法或历史截断 JSON `-> {"_raw": utf8_prefix(8192)}` 绝不静默 `{}`）、`while` 循环剥离末尾 `LAYER7_NOTICE_NAMES` 折叠回末尾 `user` 消息与 L2 同来源模型 `thinking`/`redacted_thinking` 隔离 |
| [transport_diagnostics.rs](transport_diagnostics.rs) | 零 `unsafe` 传输归因与诊断白名单模块：纯 no-op 默认 sink（测试可显式安装捕获 sink）、4 码可重试模型错误表 `RETRYABLE_MODEL_CODES`、零依赖 `parse_retry_after_ms`（delta-seconds + 严格 RFC 7231 IMF-fixdate）及按 `code` 严格清洗的 `public_diagnostics(code, details)` |
