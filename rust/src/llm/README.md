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
              chat_completions     openai_responses     anthropic_messages  (彼此零横向依赖)
                     └────────────────────┼────────────────────┘
                                          ▼
                                       ../llm.rs (DefaultProtocol & 路由)
                                          ▼
                                       attempt.rs (单次尝试看门狗与结果校验)
```

- **可注入 `Protocol` trait 与可选代理 `DefaultProtocol`**：接收 `{provider, payload, secret}`（及通过默认实现的 `Protocol::stream_with_entry` 接收已选定目录项以消解共享 `wireModelId` 歧义）并产出 `ModelStream`（`delta`/`usage`/`result` 事件流）；`DefaultProtocol` 为 `Clone + Send + Sync` 结构，默认 `DefaultProtocol::new()` / `Default::default()` 走共享懒加载直连池（`ProxyConfig::None`，忽略环境与系统代理），并支持 `DefaultProtocol::from_env_proxy()` 与 `DefaultProtocol::with_proxy(ProxyConfig)`。
- **纯增量 SSE 分帧与统一线层**：`sse.rs` 100% 纯增量实现 HTML SSE §9.2.6（零时钟、零 sink、零 JSON/HTTP 感知）；`usage.rs` 提供统一宽容安全非负整数计数与三协议五维用量归一化；`wire.rs` 统一管理 `open_sse_response`（含 HTTP `407` 快速拦截、HTTP `429`/`503`/`529` `Retry-After`、严格 `;` 前 `text/event-stream` 与 64 KiB 2xx 非 SSE 诊断上限）、统一错误信封提取（不含 Gemini 数组体与 Google gRPC 词表）、`merge_tool_identity` 与通用 `run_sse_stream` 驱动，彻底解除三协议横向依赖。
- **单次流式尝试与无散文有界诊断**：`transport_diagnostics.rs` 定义封闭 16 枚举 `INVALID_STREAM_REASONS`、`invalid_stream_error`、纯 no-op 默认 sink、零依赖 `parse_retry_after_ms` 及按错误码分发的 `public_diagnostics(code, details)`（互斥支持 `invalid-stream` 的 `{status, code?}` 与 `{reason}`）；`attempt.rs` 负责单次流的 `streamIdleTimeoutMs` 看门狗、结果校验（附 `empty-tool-stop`/`invalid-result-shape`）与重试辅助原语。
- **静态 Token 估算唯一入口**：`estimate_input_tokens` 与 `estimate_image_part_tokens` 供请求冻结、压缩水位和观测视图共享。

## 子目录说明

- [chat_completions/](chat_completions/README.md)：Chat Completions 适配器 `#[cfg(test)]` 单元测试模块（`tests.rs`）

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../llm.rs](../llm.rs) | 父模块声明，注册 `projection`/`sse`/`usage`/`wire` 与三协议子模块，公开 `Protocol` trait、`DefaultProtocol`、`ProxyConfig`、`CustomProxyConfig`、`ModelStream`，经 `wire::unique_wire_model` 与 `stream_selected_with_transport` 路由至三内置协议，并提供 L2 同来源模型与绑定哈希校验助手（`active_model_key`/`active_model_binding_hash`/`is_same_origin_model`） |
| [projection.rs](projection.rs) | 共享 L2 线级投影纯函数模块（仅依赖 `definitions::LAYER7_NOTICE_NAMES` + std/`serde_json`/`sha2`，零循环依赖、零 `unsafe`）：固定 4 步管线组件——无条件末尾 Layer 7 剥离 `strip_trailing_layer7_notices`、跨协议工具调用 ID 规范映射 `build_protocol_tool_id_map`（`WireProtocol`、合规快路径零改写、不合规 `tc_<sha256_24>` 成对映射）、入参安全规范化 `sanitize_wire_tool_arguments` 与 UTF-8 截断 `utf8_codepoint_prefix`、合成调用追踪与真实工具 ID 复写清除（`record_synthetic_calls`/`clear_real_tool_calls`/`resolve_synthetic_tool_projection` 消费即 `.remove` 且名称回退 `msg.name ?? "runtime_event"`）、三协议及 `estimate_input_tokens` 共享的非空图片块校验 `live_image_part`/`has_live_image_part`，以及带空文本块回退守卫的 `extract_assistant_text` |
| [transport_diagnostics.rs](transport_diagnostics.rs) | 零 `unsafe` 传输归因与诊断白名单模块：封闭 16 枚举 `INVALID_STREAM_REASONS` 与 `invalid_stream_error`、纯 no-op 默认 sink、4 码可重试模型错误表 `RETRYABLE_MODEL_CODES`、零依赖 `parse_retry_after_ms` 及互斥清洗 `invalid-stream`（`{status, code?}` vs `{reason}`）的 `public_diagnostics(code, details)` |
| [sse.rs](sse.rs) | 100% 纯增量 HTML SSE §9.2.6 解析器（零 `unsafe`、零时钟/sink/JSON/HTTP 依赖）：支持跨分片字节 0 UTF-8 BOM 剥离（绝不剥离流中 `\u{FEFF}`）、无 `unsafe` 严格增量 UTF-8 解码、总流与单帧 `1 MiB` 双字节上限（含帧内 EOL 且独立注释行不耗尽帧预算）、完整 `\r\n`/`\n`/`\r` 跨分片状态机、裸 `data` 行与 EOF 整行冲刷/半行截断精准区分 |
| [usage.rs](usage.rs) | 宽容统一五维用量归一化：`optional_safe_count`（`as_u64()` 先行早返回防 `2^53+1` 舍入、接受 `null` 与 `12.0` 整值浮点）、`UsageTally`、`normalize_chat_usage`（含 `x_groq.usage` 与 DeepSeek/Anthropic 缓存别名）、`normalize_responses_usage`（保留 `cacheWrite` 与可空子字段）及 `AnthropicUsageAccumulator`（存在性单调、`output_tokens_details.thinking_tokens` 归入 `reasoning`、拒绝总输入溢出 `> 2^53 - 1`） |
| [proxy.rs](proxy.rs) | 可选 HTTP(S) 代理配置 `ProxyConfig` / `CustomProxyConfig`（凭证脱敏 `Debug`）、严格代理 URL 与 `no_proxy` 校验（`400 invalid-proxy`）、跨语言统一 `no_proxy` 匹配器、逐请求 env 代理 fail-closed 解析及基于 `reqwest::Proxy::custom` 的连接池 `TransportClient`（配合 `Cargo.toml` 可选 TLS 特性门控，在 `--no-default-features` 下零 TLS 依赖且零 rustls provider panic） |
| [wire.rs](wire.rs) | 共享线层：`STREAM_CHUNK`/`MAX_TOOL_CALLS`/`TOKEN_CLASSES`（含 `model_context_window_exceeded`）、零散文精确上下文溢出判定 `is_context_overflow_message`/`is_overflow_eligible_error_object`（覆盖 HTTP 400/413 JSON 与纯文本回退、2xx 非 SSE 错误信封与 SSE 错误帧，内置限流/`max_tokens` 排斥守卫）、`unique_wire_model`、`stream_limits`、`add_semantic`、`open_sse_response`（HTTP `407` 快速拦截、HTTP `429`/`503`/`529` `Retry-After`、严格 `;` 前 `text/event-stream`、64 KiB 2xx 非 SSE）、统一错误信封提取 `extract_error_object`（支持 `error: {}`/`error: [{}]`/`errors: [{}]`/扁平 `type: "error"`，分离 `token_class` 与 `upstream.type` 读序，不含 Gemini 数组体与 gRPC 词表）、`parse_json_object_frame`、`merge_tool_identity`、`SseStreamDecoder`/`DecoderError` 及将 `result` 延迟至 EOF 的通用 `run_sse_stream` 驱动 |
| [chat_completions.rs](chat_completions.rs) | OpenAI 兼容 Chat Completions 适配器（请求编码［按 4 步管线复用 `projection.rs`、`build_protocol_tool_id_map` 与 `sanitize_wire_tool_arguments`、3 参数 `is_same_origin_model` 门控剥离异源 `reasoning_content`、跳过无 `tool_calls`/无待发推理/空文本的空助手步、`push_chat_assistant` 合并连续无 `tool_calls` 助手并规范化空 `content` 且抑制合成 `reasoning_content`、`push_chat_user_text`/`push_chat_user_blocks` 保持原地工具图片降级］与静态 Token 估算 + 纯同步 `ChatStreamDecoder` + 薄异步包装）：兼容可空字段、`type: ""`、浮点/缺省 `index` 确定性槽位、`choice.message` 回退、数组 `delta.content`、`delta.reasoning` 仅回退检查、推理先于正文、`finish_reason` 别名与 `"refusal"`、无 `[DONE]` 整行 EOF、`choices` 先于 `usage` 校验及 `toolChoice == "none"` / 64 上限 / 幂等工具身份合并 |
| [openai_responses.rs](openai_responses.rs) | 无状态 OpenAI Responses（`store: false`）适配器（零 `chat_completions` 依赖；请求编码［按 4 步管线复用 `projection.rs`、`build_protocol_tool_id_map` 与 `sanitize_wire_tool_arguments`、3 参数 `is_same_origin_model` 门控、真实工具图片非空校验、双轨 `content`/`summary` 孤立 `encrypted_content` 守卫、`push_user_parts` 相邻 `user` 合并］+ 纯同步 `ResponsesStreamDecoder` + 薄异步包装）：独立追踪 `item_id`/`call_id`、两级 `(output_index, content_index)` 与 `output_index` 文本去重、`reasoning_summary_part.added` 延迟 `"\n\n"` 分隔、非空 `arguments.delta` 切换、`response.completed` `status == "failed"` 与稀疏 `response.failed`、`incomplete` 缺省 `incomplete_details`、64 上限、终态后重复输出拦截、双轨推理往返及 Layer 7 / `synthetic: true` 线级投影 |
| [anthropic_messages.rs](anthropic_messages.rs) | Anthropic Messages 适配器（生产代码零 `chat_completions` 依赖；请求编码［按 4 步管线复用 `projection.rs`、`build_protocol_tool_id_map` 与 `sanitize_wire_tool_arguments`、3 参数 `is_same_origin_model` 门控、无条件先剥离尾 Layer 7 再计算 BP3 与 Extended Thinking、`[Conversation context]` 垫片同步 `emitted_asst_signed`、`push_assistant_blocks` 维持签名数组 1-to-1 对齐］+ 纯同步 `AnthropicStreamDecoder` + 薄异步包装）：跳过 `data: [DONE]`/`ping`、忽略 `"error": null` 与未知 `content_block.type`/`delta.type`、未启动/已闭合块增量报 `invalid-content-block`、仅计 `tool_use` 的 64 上限、非空 `input_json_delta` 切换、空 `redacted_thinking.data` 守卫、`message_stop` 升序冲刷未闭合块与空文本清理、`model_context_window_exceeded`/`refusal`/`length` 终态清工具与重复 ID 校验、`tool_use.input` 非破坏解码与 4 断点缓存控制 |
| [attempt.rs](attempt.rs) | 单次模型流尝试 `run_model_attempt` 与 `AttemptOutcome`：物化有效 Provider 与能力条目，实施连接与帧间 `streamIdleTimeoutMs` 看门狗（`{limit, elapsedMs}`）、空流 `incomplete-stream`（`{elapsedMs}`）与带封闭 `reason`（`empty-tool-stop`/`invalid-result-shape`）的 `invalid-stream` 校验，聚合五维 `usage` 与 `final_fields`，并提供 `PartialUsage`、`is_retryable_model_error`、`compute_retry_delay_ms` 与 `build_attempt_retry_event` |
