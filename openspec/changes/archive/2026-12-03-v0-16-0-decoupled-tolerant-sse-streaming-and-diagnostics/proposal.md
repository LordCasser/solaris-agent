# Change: v0.16.0 解耦式 L2 流式线协议架构与中转兼容 SSE 解码诊断

## Why

1. **生产级中转/聚合网关兼容性缺口与盲诊断（直接动因）**：
   - 在实际接驳第三方 OpenAI/Anthropic/Responses 中转网关（OneAPI/NewAPI、OpenRouter、LiteLLM、Groq、DeepSeek、Mistral、Cloudflare AI Gateway 等）时，上游高频返回符合“必要字段完备、附加/可选字段显式 `null` 或按厂商方言表达”的合法流式帧（如 `delta.tool_calls: null`、`delta.function_call: null`、`tool_calls[i].{id,type,function}: null`、省略 `choices` 的尾帧、无 `[DONE]` 直接在 `finish_reason` 后闭合、裸 `\r` 或 `\r\n\n` 行尾、带 UTF-8 BOM 首字节、Mistral 数组式 `delta.content`、OpenRouter/vLLM `delta.reasoning`、Anthropic 携带 `data: [DONE]` 或未知 `content_block.type` 等）。
   - 当前三语言适配器校验过严且存在多处跨语言漂移与真实缺陷：
     - `chat-completions` 遇到 `delta.tool_calls: null` / `delta.function_call: null` 即拒为裸 `{"code": "invalid-stream"}` 且 `details` 为空，宿主无法区分是 JSON 破损、delta 形态错还是工具增量字段为 `null`；
     - 三语言 `chat-completions` 对重复下发的相同 `tool_calls[i].id` / `function.name` 执行字符串拼接，静默污染为 `"call_1call_1"` / `"read_fileread_file"`；
     - TypeScript `openaiResponses.ts` 与 `anthropicMessages.ts` 将 `"error": null` 误判为 `model-error`、`anthropicMessages.ts` 在跳过未知 `content_block.type` 后于其 `content_block_delta` 崩溃、`protocol.ts` 在 `data: null` 或 `choices: [null]` 抛出裸 `TypeError` 误落可重试 `transport`；
     - Python `anthropic_messages.py` 将 64 限制错套在全部内容块索引而非仅 `tool_use` 计数，且 TS/Python 在 `input_json_delta` 收到空串 `partial_json: ""` 时会清空 `content_block_start.tool_use.input` 初始对象；
     - Rust `anthropic_messages.rs` 拒收 `data: [DONE]`、`message_stop` 前丢弃未收到 `content_block_stop` 的 `tool_use` 与 `thinking.signature`、截断终态 `length` 保留未闭合 `toolCalls` 且缺失重复工具 ID 校验与 64 上限；Rust/Python `openai_responses` 漏判 `response.completed` 内 `status: "failed"`，TS/Rust `response.incomplete` 在缺失 `incomplete_details` 时报 `unsupported-finish-reason`。
2. **L2 `llm/` 内部高耦合与 9 倍重复样板**：
   - SSE 分帧循环在三语言 × 三协议间被复制 9 份，导致边界修复（BOM、`\r` 行尾、EOF 整行冲刷、帧上限、注释保活）彼此漂移；
   - `openai_responses` 与 `anthropic_messages` 横向强依赖 `chat_completions`（`protocol.ts` / `chat_completions.py` / `chat_completions.rs`）内部的 HTTP 建连、错误分类与上限逻辑；
   - 协议状态机与异步 HTTP 传输循环纠缠在同一函数内，难以独立测试与演进。

## What Changes

本次变更为跨语言共同功能与诊断架构升级（整体版本与三语言包统一升至 **`0.16.0`**，升版 **`model-catalog@0.8.0`** 与 **`session-service@0.14.0`**，保持 `SESSION_SCHEMA_VERSION = 6`、`INDEX_VERSION`、`implementationHash` v6 零漂移、零新增第三方依赖、Rust `llm/` 零 `unsafe`）：

1. **L2 `llm/` 清洁解耦分层架构（三语言按本语言惯例统一重构，消除横向协议耦合）**：
   - 新增单一职责 **`sse`** 模块（`sse.ts` / `sse.py` / `sse.rs`）：纯增量 HTML SSE 9.2.6 分帧状态机（零 JSON/HTTP/协议感知），统一处理分片安全字节 0 UTF-8 BOM 剥离、严格增量 UTF-8 解码、总流字节与单帧 `1 MiB` 双上限（独立注释行不耗尽帧预算）、完整 `\r\n`/`\n`/`\r` 行尾状态机、裸 `data` 与标准字段抽取，以及 EOF 整行冲刷与半行截断精准区分；
   - 独立/强化 **`usage`** 模块（`usage.ts` / `usage.py` / `usage.rs`）：单一宽容安全非负整数计数原语（接受 `null`/缺省与 `12.0` 等整值浮点，拒绝非法类型与负值/非有限值）与三协议专用归一化器（支持 `x_groq.usage`、DeepSeek/Anthropic 缓存别名、`output_tokens_details.thinking_tokens` 与可空子字段）；
   - 新增共享 **`wire`** 模块（`wire.ts` / `wire.py` / `wire.rs`）：承接 `openSseResponse`（含 HTTP `429`/`503`/`529` `Retry-After`、严格 SSE 检查与 64 KiB 2xx 非 SSE 诊断上限）、统一错误信封分类（新增 Cloudflare `{"errors":[{...}]}`、`{"error":[{...}]}` 与扁平 `{"type":"error",...}` 及 `error_type` 别名）、严格 JSON 对象帧解析、幂等工具身份合并 `mergeToolIdentity` 与通用 SSE 驱动，彻底解除 `openai_responses` / `anthropic_messages` 对 `chat_completions` 的横向依赖；
   - 三大协议（`chat_completions`、`openai_responses`、`anthropic_messages`）各自清晰拆分为「出站请求编码」「纯同步流式协议状态机解码器（`ChatStreamDecoder` / `ResponsesStreamDecoder` / `AnthropicStreamDecoder`）」「薄异步传输包装」。
2. **原则性宽容解析（核心字段齐备即放行、附加字段忽略）与三语言协议缺陷齐平修复**：
   - 修复上述全部三协议跨语言漂移与崩溃缺陷（详见 `design.md` 与 `specs/model-catalog/spec.md`），统一强制 `toolChoice: "none"` 禁工具调用、64 工具调用上限、重复工具 ID 拒收、空参数归一 `"{}"` 与终态后重复输出保护。
3. **无散文封闭枚举 `invalid-stream` 诊断原因（`session-service@0.14.0`）**：
   - `transport_diagnostics` 新增封闭 16 枚举 `INVALID_STREAM_REASONS` 与 `invalidStreamError(reason)` 工厂；
   - 扩展 `publicDiagnostics('invalid-stream', details)` 白名单，互斥支持 2xx 非 SSE 的 `{ status: 200..=299, code? }` 或 SSE/L2 校验失败的 `{ reason }`（严禁混入上游正文、散文或凭据，且保持 `ModelError.message === 'invalid-stream'`）。

## Non-Goals (Explicitly Excluded)

- **不引入 OAuth 认证流程**：继续坚持纯 BYOK（`bearer` / `x-api-key`）。
- **不引入 Gemini 厂商特例**：不引入 `extra_content.google.thought_signature` 透传/占位符、不解析 Gemini 数组包裹体 `[{"error":...}]`、不引入 Google gRPC 错误状态词表（`RESOURCE_EXHAUSTED` / `UNAVAILABLE` / `DEADLINE_EXCEEDED` / `UNAUTHENTICATED` / `PERMISSION_DENIED`）。
- **不支持非流式 JSON 响应回退**：HTTP 2xx 非 SSE（如 `application/json`）继续按 `invalid-stream`（或显式错误信封映射）拒绝，保留字节 0 `{` 校验、64 KiB 读取上限与零响应体泄露语义。
- **不修改持久化格式与公开包入口签名**：不新增持久化字段，不改动 `SESSION_SCHEMA_VERSION = 6` 与 `implementationHash` v6。

## Impact

- Affected root specs:
  - `openspec/specs/model-catalog/spec.md` (`0.7.0` -> `0.8.0`)
  - `openspec/specs/session-service/spec.md` (`0.13.0` -> `0.14.0`)
- Affected code (3 languages):
  - TypeScript: `typescript/src/errors/modelError.ts`（定义 L1 `INVALID_STREAM_REASONS`/`InvalidStreamReason` 与 `ModelErrorDetails.reason`）、`typescript/src/llm/{sse.ts,usage.ts,wire.ts,transportDiagnostics.ts,protocol.ts,openaiResponses.ts,anthropicMessages.ts,attempt.ts,README.md}`、`typescript/src/runtime/execution/turnDriver.ts`（`empty-tool-stop` 原因对齐）、`typescript/package.json`、`typescript/test/{stream-delta-shape.test.ts,v0-13-0-model-retry-and-transport-diagnostics.test.ts,v0-16-0-tolerant-sse-streaming-and-diagnostics.test.ts,README.md}`
  - Python: `python/src/solaris_agent/llm/{sse.py,usage.py,wire.py,transport_diagnostics.py,chat_completions.py,openai_responses.py,anthropic_messages.py,attempt.py,README.md}`、`python/pyproject.toml`、`python/tests/{test_v0_13_0_model_retry_and_transport_diagnostics.py,test_v0_16_0_tolerant_sse_streaming_and_diagnostics.py,README.md}`
  - Rust: `rust/src/errors.rs`（文档注释更新）、`rust/src/llm.rs`、`rust/src/llm/{sse.rs,usage.rs,wire.rs,transport_diagnostics.rs,chat_completions.rs,chat_completions/tests.rs,openai_responses.rs,anthropic_messages.rs,attempt.rs,README.md}`、`rust/Cargo.toml`、`rust/tests/{v0_16_0_tolerant_sse_streaming_and_diagnostics.rs,README.md}`
- Affected root docs: `README.md`, `CHANGELOG.md`, `docs/implementation-matrix.md`, `docs/release.md`
