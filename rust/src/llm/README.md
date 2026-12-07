# `llm/` — 模型流式协议适配、解耦式 SSE/线层、代理传输、诊断与单次尝试看门狗（L2）

本目录位于 L2 协议层（父模块 [../llm.rs](../llm.rs)，`pub mod llm`），向下仅依赖 L0 `errors` / `util` 与 L1 `definitions`，绝不反向依赖 `surface/`、`runtime/`、`session/` 或 `server/`；**全目录零 `unsafe` 代码、零新增外部依赖**。

## 内部无环拓扑与职责边界

```text
  transport_diagnostics   sse (纯字节分帧)   usage (五维用量)   proxy (HTTP/S 代理)   projection (共享线投影)
           │                     │                  │                  │                        │
           └─────────────────────┴────────┬─────────┴──────────────────┘                        │
                                          ▼                                                     │
                                         wire (HTTP SSE、错误信封、SSE 驱动、工具合并)           │
                                          │                                                     │
                     ┌────────────────────┼────────────────────┐◄───────────────────────────────┘
                     ▼                    ▼                    ▼
              chat_completions     openai_responses     anthropic_messages  (彼此零横向依赖，零反向导入 estimate)
                     └────────────────────┼────────────────────┘
                                          ▼
                                      estimate.rs (协议感知静态 Token 估算，统一剥离活图片再调用目标线编码器)
                                          ▼
                                       ../llm.rs (DefaultProtocol & 路由)
                                          ▼
                                       attempt.rs (单次尝试看门狗与结果校验)
```

- **可注入 `Protocol` trait 与可选代理 `DefaultProtocol`**：接收 `{provider, payload, secret}`（及通过默认实现的 `Protocol::stream_with_entry` 接收已选定目录项以消解共享 `wireModelId` 歧义）并产出 `ModelStream`（`delta`/`usage`/`result` 事件流）；`DefaultProtocol` 为 `Clone + Send + Sync` 结构，默认 `DefaultProtocol::new()` / `Default::default()` 走共享懒加载直连池（`ProxyConfig::None`，忽略环境与系统代理），并支持 `DefaultProtocol::from_env_proxy()` 与 `DefaultProtocol::with_proxy(ProxyConfig)`。
- **纯增量 SSE 分帧与统一线层**：`sse.rs` 100% 纯增量实现 HTML SSE §9.2.6（零时钟、零 sink、零 JSON/HTTP 感知）；`usage.rs` 提供统一宽容安全非负整数计数与三协议五维用量归一化；`wire.rs` 统一管理 `open_sse_response`（含 HTTP `407` 快速拦截、HTTP `429`/`503`/`529` `Retry-After`、严格 `;` 前 `text/event-stream` 与 64 KiB 2xx 非 SSE 诊断上限）、统一错误信封提取（不含 Gemini 数组体与 Google gRPC 词表）、`merge_tool_identity` 与通用 `run_sse_stream` 驱动，彻底解除三协议横向依赖。
- **单次流式尝试与有界上游诊断**：`transport_diagnostics.rs` 定义封闭 16 枚举 `INVALID_STREAM_REASONS`、`invalid_stream_error`、纯 no-op 默认 sink、零依赖 `parse_retry_after_ms`、`MAX_UPSTREAM_MESSAGE_BYTES = 4096` 与 `truncate_utf8_bytes`（按 UTF-8 码点边界截断、不做 SDK 侧脱敏改写），以及按错误码分发的 `public_diagnostics(code, details)`（放行有界 `upstream.{type?, code?, message?}`、状态码白名单与互斥 `invalid-stream` `{status, code?, upstream?}` vs `{reason}`）；`attempt.rs` 负责单次流的 `streamIdleTimeoutMs` 看门狗、结果校验（附 `empty-tool-stop`/`invalid-result-shape`）与重试辅助原语。
- **协议感知静态 Token 估算唯一入口**：[estimate.rs](estimate.rs) 提供 `estimate_input_tokens`、`estimate_image_part_tokens` 与 `DEFAULT_VISION_FALLBACK_TOKENS`，严格按 `projection -> {chat_completions, openai_responses, anthropic_messages} -> estimate` 有向无环图复用目标协议线编码器，供请求冻结、压缩水位、旁路与观测视图共享（`chat_completions.rs` 不再保留反向重导出）。

## 子目录说明

- [chat_completions/](chat_completions/README.md)：Chat Completions 适配器 `#[cfg(test)]` 单元测试模块（`tests.rs`）

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../llm.rs](../llm.rs) | 父模块声明，注册 `projection`/`sse`/`usage`/`wire` 与三协议子模块，公开 `Protocol` trait、`DefaultProtocol`、`ProxyConfig`、`CustomProxyConfig`、`ModelStream`，经 `wire::unique_wire_model` 与 `stream_selected_with_transport` 路由至三内置协议，并提供 L2 同来源模型与绑定哈希校验助手（`active_model_key`/`active_model_binding_hash`/`is_same_origin_model`） |
| [projection.rs](projection.rs) | 精简共享 L2 线级投影纯函数模块（仅依赖 `definitions::LAYER7_NOTICE_NAMES` + std/`serde_json`/`sha2`，零循环依赖、零 `unsafe`，已彻底移除 `SyntheticCallsMap`/`SyntheticToolProjection`）：固定 4 步管线组件——直接匹配尾部 `role == "event"` Layer 7 通知的 `strip_trailing_layer7_notices`、仅扫描真实工具调用的跨协议 ID 规范映射 `build_protocol_tool_id_map`（`WireProtocol`、合规快路径零改写、不合规 `tc_<sha256_24>` 成对映射）、入参安全规范化 `sanitize_wire_tool_arguments` 与 UTF-8 截断 `utf8_codepoint_prefix`、统一原生事件文本渲染 `project_runtime_event_text`（`compacted_context_anchor` 原文透传，其余 `<runtime_event name="...">{content}</runtime_event>`，绝不序列化 `meta`）、三协议及 `estimate_input_tokens` 共享的非空图片块校验 `live_image_part`/`has_live_image_part`，以及带空文本块回退守卫的 `extract_assistant_text` |
| [transport_diagnostics.rs](transport_diagnostics.rs) | 零 `unsafe` 传输归因与诊断白名单模块：封闭 16 枚举 `INVALID_STREAM_REASONS` 与 `invalid_stream_error`、纯 no-op 默认 sink、4 码可重试模型错误表 `RETRYABLE_MODEL_CODES`、零依赖 `parse_retry_after_ms`、`MAX_UPSTREAM_MESSAGE_BYTES = 4096` 与 UTF-8 码点边界截断 `truncate_utf8_bytes`/`bound_upstream_message`（零 SDK 侧脱敏改写），以及按错误码清洗 `status`/`retryAfterMs`/`transport`/有界 `upstream.{type?, code?, message?}` 与互斥 `invalid-stream`（`{status, code?, upstream?}` vs `{reason}`）的 `public_diagnostics(code, details)` |
| [sse.rs](sse.rs) | 100% 纯增量 HTML SSE §9.2.6 解析器（零 `unsafe`、零时钟/sink/JSON/HTTP 依赖）：支持跨分片字节 0 UTF-8 BOM 剥离（绝不剥离流中 `\u{FEFF}`）、无 `unsafe` 严格增量 UTF-8 解码、总流与单帧 `1 MiB` 双字节上限（含帧内 EOL 且独立注释行不耗尽帧预算）、完整 `\r\n`/`\n`/`\r` 跨分片状态机、裸 `data` 行与 EOF 整行冲刷/半行截断精准区分 |
| [usage.rs](usage.rs) | 宽容统一五维用量归一化：`optional_safe_count`（`as_u64()` 先行早返回防 `2^53+1` 舍入、接受 `null` 与 `12.0` 整值浮点）、`UsageTally`、`normalize_chat_usage`（含 `x_groq.usage` 与 DeepSeek/Anthropic 缓存别名）、`normalize_responses_usage`（保留 `cacheWrite` 与可空子字段）及 `AnthropicUsageAccumulator`（存在性单调、`output_tokens_details.thinking_tokens` 归入 `reasoning`、拒绝总输入溢出 `> 2^53 - 1`） |
| [proxy.rs](proxy.rs) | 可选 HTTP(S) 代理配置 `ProxyConfig` / `CustomProxyConfig`（凭证脱敏 `Debug`）、严格代理 URL 与 `no_proxy` 校验（`400 invalid-proxy`）、跨语言统一 `no_proxy` 匹配器、逐请求 env 代理 fail-closed 解析及基于 `reqwest::Proxy::custom` 的连接池 `TransportClient`（配合 `Cargo.toml` 可选 TLS 特性门控，在 `--no-default-features` 下零 TLS 依赖且零 rustls provider panic） |
| [wire.rs](wire.rs) | 共享线层：`STREAM_CHUNK`/`MAX_TOOL_CALLS`/`TOKEN_CLASSES`（含 `model_context_window_exceeded`）、上下文溢出分类器 `is_context_overflow_message`/`is_overflow_eligible_error_object`（`GENERIC_OVERFLOW_ERROR_TYPES` 含 `invalid_request` 且按 ASCII 小写无关匹配，数值型 `code` 接受整值有限数 `400`/`400.0`/`4e2`/`413`/`413.0` 并严格拒绝 `400.5`/`404`/`422` 等；Step 1 前置 `OVERFLOW_EXCLUSION_GUARDS` 排除限流/`max_tokens` 等非溢出信号、Step 2 高置信短语匹配、Step 3 将 `"request exceeds the maximum size"` / `"request size exceeds"` 要求显式 `token`/`context`/`prompt` 证据词；覆盖 HTTP 400/413 JSON 与纯文本回退、2xx 非 SSE 错误信封与 SSE 错误帧）、`unique_wire_model`、`stream_limits`、`add_semantic`、`open_sse_response`（HTTP `407` 零读体零详情快速拦截、HTTP `429`/`503`/`529` `Retry-After`、严格 `;` 前 `text/event-stream`、64 KiB 2xx 非 SSE 与 64 KiB 非 2xx 错误体上限；对截断超 `64 KiB` 或畸形 JSON-like［`application/json`/`*+json` 或去空白首字节 `{`/`[`］响应严禁退化纯文本匹配或填充 `upstream.message`，仅真正非 JSON 非 HTML 纯文本走回退提取有界 `upstream.{type?, code?, message?}`）、统一错误信封提取 `extract_error_object`（支持 `error: {}`/`error: [{}]`/`errors: [{}]`/扁平 `type: "error"`，全三条线层路径统一附着 `status` 与有界原样 `upstream`，不含 Gemini 数组体与 gRPC 词表）、`parse_json_object_frame`、`merge_tool_identity`、`SseStreamDecoder`/`DecoderError` 及将 `result` 延迟至 EOF 的通用 `run_sse_stream` 驱动 |
| [chat_completions.rs](chat_completions.rs) | OpenAI 兼容 Chat Completions 适配器（请求编码［按 4 步管线复用 `projection.rs`、`build_protocol_tool_id_map` 与 `sanitize_wire_tool_arguments`、3 参数 `is_same_origin_model` 门控剥离异源 `reasoning_content`、跳过无 `tool_calls`/无待发推理/空文本的空助手步、`push_chat_assistant` 合并连续无 `tool_calls` 助手并规范化空 `content`、`role: "event"` 仅基于 `content`+有效 `parts` 投影至 `user` 块、`push_chat_user_text`/`push_chat_user_blocks` 保持原地工具图片降级］+ 纯同步 `ChatStreamDecoder` + 薄异步包装，零反向导入 `estimate`） |
| [openai_responses.rs](openai_responses.rs) | 无状态 OpenAI Responses（`store: false`）适配器（零 `chat_completions` 依赖；请求编码［按 4 步管线复用 `projection.rs`、`build_protocol_tool_id_map` 与 `sanitize_wire_tool_arguments`、3 参数 `is_same_origin_model` 门控、真实工具图片非空校验、双轨 `content`/`summary` 孤立 `encrypted_content` 守卫、`role: "event"` 直接经 `project_runtime_event_text` + 有效 `input_image` 合并至 `user` 输入项、`push_user_parts` 相邻 `user` 合并］+ 纯同步 `ResponsesStreamDecoder` + 薄异步包装） |
| [anthropic_messages.rs](anthropic_messages.rs) | Anthropic Messages 适配器（生产代码零 `chat_completions` 依赖；请求编码［按 4 步管线复用 `projection.rs`、`build_protocol_tool_id_map` 与 `sanitize_wire_tool_arguments`、3 参数 `is_same_origin_model` 门控、无条件先剥离尾 Layer 7 再计算 BP3 与 Extended Thinking、`role: "event"` 仅独立投影为纯 `user` 消息时刷新 `last_pure_user_idx`、紧随 `role: "tool"` 合并入含 `tool_result` 消息的 `role: "event"`（如 `route_handoff`）绝不刷新 `last_pure_user_idx`、`[Conversation context]` 垫片同步 `emitted_asst_signed`、`push_assistant_blocks` 维持签名数组 1-to-1 对齐］+ 纯同步 `AnthropicStreamDecoder` + 薄异步包装） |
| [estimate.rs](estimate.rs) | 协议感知 L2 静态输入 Token 估算器（零 `unsafe`，严守 `projection -> {chat_completions, openai_responses, anthropic_messages} -> estimate` 有向无环图）：公开 `DEFAULT_VISION_FALLBACK_TOKENS`、`estimate_image_part_tokens` 与 `estimate_input_tokens(payload, provider_type)`；先统一剥离有效活图片 `parts` 并累计图像预算，再按有效协议路由至 `chat_completions::wire_input`（默认）、`openai_responses::wire_body`（纳入 `reasoningSummary` / `encrypted_content` 线负荷）或 `anthropic_messages::wire_body` 估算精确 UTF-8 字节 Token 负荷 |
| [attempt.rs](attempt.rs) | 单次模型流尝试 `run_model_attempt` 与 `AttemptOutcome`：物化有效 Provider 与能力条目，实施连接与帧间 `streamIdleTimeoutMs` 看门狗（`{limit, elapsedMs}`）、空流 `incomplete-stream`（`{elapsedMs}`）与带封闭 `reason`（`empty-tool-stop`/`invalid-result-shape`）的 `invalid-stream` 校验，聚合五维 `usage` 与 `final_fields`，并提供 `PartialUsage`、`is_retryable_model_error`、`compute_retry_delay_ms` 与 `build_attempt_retry_event` |
