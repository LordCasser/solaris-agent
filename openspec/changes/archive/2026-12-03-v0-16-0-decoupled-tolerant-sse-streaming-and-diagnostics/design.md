# Design: v0.16.0 解耦式 L2 流式线协议架构与中转兼容 SSE 解码诊断

## 1. 架构目标与设计原则

1. **关注点彻底分离（Clean Separation of Concerns）**：
   - 将当前耦合在 `chat_completions`（`protocol.ts` / `chat_completions.py` / `chat_completions.rs`）并被 9 处复制粘贴的横切职责，按数据流自然边界拆分为正交的单职责 L2 子模块：
     1. **`transport_diagnostics`**：错误归因词表（TS 类型源位于 L1 `errors/modelError.ts` 防倒挂）、无散文白名单 `publicDiagnostics`、`Retry-After` 解析、默认静默 sink。
     2. **`sse`**：100% 纯字节流到 HTML SSE 9.2.6 事件帧的增量解析器（**零时钟、零 sink、零 `transport_diagnostics`、零 JSON、零 HTTP、零协议语义**）。
     3. **`usage`**：宽容安全非负整数计数原语、`UsageTally`/折叠器与三协议用量归一化器。
     4. **`wire`**：共享 HTTP SSE 打开器、非 2xx / 2xx 非 SSE / 流内错误信封分类器、严格 JSON 对象帧解析、幂等工具身份合并、双字节上限工具与通用 SSE 驱动循环（在驱动层将纯解析/解码错误翻译为携带 `{ elapsedMs, bytes }` 与 diagnostic sink 的 `ModelError`）。
     5. **`chat_completions` / `openai_responses` / `anthropic_messages`**：彼此**零横向导入**，各自清晰拆分为「请求编码器」「纯同步协议状态机解码器」「薄异步传输包装」，所有解码器统一在 EOF `finish()` 时才产出最终 `result`（杜绝终态后尾帧/截断错误前提前泄露 `result`）。
2. **必要字段优先、附加字段忽略（Postel 原则的有界落地）**：
   - 对已知中转/聚合网关常见的无害形态变异宽容放行；
   - 对会破坏安全边界、会计真实性或工具调用确定性的错误保持强硬快速失败，并产出机器可读、零散文的封闭 16 枚举 `details.reason`。
3. **三语言惯例一致且零破坏性迁移**：
   - 保持现有全部公开包导出与历史内部测试入口兼容（必要时通过薄重导出衔接）；
   - 不新增第三方依赖，Rust `llm/` 全目录保持零 `unsafe`；
   - 严格保持 `L0 -> L1 -> L2 -> L3/L4 -> L5` 无环分层。

## 2. L2 `llm/` 内部无环模块拓扑与符号归属

```text
  [L1 errors/modelError.ts (TS): INVALID_STREAM_REASONS, InvalidStreamReason, ModelErrorDetails.reason]
                                         │
  ┌─────────────────────────┬────────────┴──┬──────────────────┬──────────────────┐
  ▼                         ▼               ▼                  ▼                  │
┌─────────────────────┐  ┌─────┐         ┌───────┐          ┌───────┐             │
│transport_diagnostics│  │ sse │         │ usage │          │ proxy │  (正交基础层：零彼此依赖)
└──────────┬──────────┘  └──┬──┘         └───┬───┘          └───┬───┘
           │                │                │     (TS: httpTransport.ts 仅依赖 proxy.ts)
           └────────┬───────┘                │                  │
                    └────────────────────────┼──────────┬───────┘
                                             │          ▼
                                             │       ┌──────┐
                                             │       │ wire │  (HTTP SSE、错误信封、SSE 驱动、工具合并)
                                             │       └──┬───┘
                                             │          │
                      ┌──────────────────────┼──────────┼──────────────────────┐
                      ▼                      ▼          ▼                      ▼
               ┌──────────────┐      ┌──────────────┐   │              ┌──────────────┐
               │chat_complet. │      │openai_resps. │   │              │anthropic_msg.│
               └──────┬───────┘      └──────┬───────┘   │              └──────┬───────┘
                      └─────────────────────┼───────────┼─────────────────────┘
                                            ▼           ▼
                                     ┌─────────────────────┐
                                     │   default_protocol  │  (Rust: llm.rs)
                                     └──────────┬──────────┘
                                                ▼
                                     ┌─────────────────────┐
                                     │       attempt       │  (单次尝试看门狗、结果校验、重试辅助)
                                     └─────────────────────┘
```

### 2.1 三语言文件与符号归属表

| 逻辑模块 | TypeScript (`typescript/src/`) | Python (`python/src/solaris_agent/llm/`) | Rust (`rust/src/llm/`) | 核心归属符号 |
|---|---|---|---|---|
| L1 诊断类型 | `errors/modelError.ts`（扩展） | `transport_diagnostics.py` | `transport_diagnostics.rs` | `INVALID_STREAM_REASONS`、`InvalidStreamReason`、`ModelErrorDetails.reason` |
| 诊断白名单 | `llm/transportDiagnostics.ts`（扩展） | `transport_diagnostics.py`（扩展） | `transport_diagnostics.rs`（扩展） | `invalidStreamError`、`publicDiagnostics`（TS 从 `attempt.ts` 迁入并重导出）、`parseRetryAfterMs`/`MAX_RETRY_AFTER_MS`（TS 从 `protocol.ts` 迁入并重导出）、`transportError`、`incompleteStreamDetails`、`streamIdleTimeoutDetails` |
| 纯 SSE 分帧 | `llm/sse.ts`（新增） | `sse.py`（新增） | `sse.rs`（新增） | `FRAME_LIMIT`、`SseEvent`、`SseError`（`InvalidUtf8`/`StreamTooLarge`/`FrameTooLarge`）、`SseFinish`、`SseParser`（零时钟/零 sink） |
| 用量归一化 | `llm/usage.ts`（扩展） | `usage.py`（新增） | `usage.rs`（新增） | `optionalSafeCount`、`UsageTally`/`foldUsage`（保留 TS `usage`/`usageFields`）、`normalizeChatUsage`、`normalizeResponsesUsage`、`AnthropicUsageAccumulator` |
| 共享线层 | `llm/wire.ts`（新增） | `wire.py`（新增） | `wire.rs`（新增） | `STREAM_CHUNK`、`MAX_TOOL_CALLS`、`TOKEN_CLASSES`、`uniqueWireEntry`/`unique_wire_model`、`streamLimits`/`ceilings`、`countSemantic`/`add_semantic`、`openSseResponse`、`responseError`、`nonSseError`、`streamError`、`extractErrorObject`、`incompleteStreamError`、`parseJsonObjectFrame`、`mergeToolIdentity`、`runSseStream` |
| Chat Completions | `llm/protocol.ts`（瘦身 + 兼容重导出） | `chat_completions.py`（瘦身 + 兼容重导出） | `chat_completions.rs`（瘦身 + `#[cfg(test)] pub(crate) use super::wire::test_*`） | `wireInput`、`estimateImagePartTokens`、`estimateInputTokens`、`ChatStreamDecoder`、`chatCompletions`/`ChatCompletions` |
| OpenAI Responses | `llm/openaiResponses.ts`（零 `protocol.ts` 依赖） | `openai_responses.py`（零 `chat_completions.py` 依赖） | `openai_responses.rs`（零 `chat_completions.rs` 依赖） | `ResponsesStreamDecoder`、`openaiResponses`/`OpenAIResponses` |
| Anthropic Messages | `llm/anthropicMessages.ts`（零 `protocol.ts` 依赖） | `anthropic_messages.py`（零 `chat_completions.py` 依赖） | `anthropic_messages.rs`（零 `chat_completions.rs` 依赖） | `AnthropicStreamDecoder`、`anthropicMessages`/`AnthropicMessages` |
| 单次尝试 | `llm/attempt.ts`（+ `runtime/execution/turnDriver.ts`） | `attempt.py` | `attempt.rs` | 全路径补齐 `invalid-stream` `reason`（`empty-tool-stop`、`invalid-content-block`、`invalid-result-shape`），TS `attempt.ts` 保留 `publicDiagnostics`/`PublicDiagnostics` 薄重导出 |

> **兼容重导出守卫**：
> - TS：`protocol.ts` 重导出 `parseRetryAfterMs`、`MAX_RETRY_AFTER_MS`、`uniqueWireEntry`、`incompleteStreamError`、`httpResponseError` 等被既有测试引用的符号；`attempt.ts` 重导出 `publicDiagnostics`、`PublicDiagnostics`（扩展 `| { readonly reason: InvalidStreamReason }`）；`protocol.ts` 保持 `estimateInputTokens` 与 `chatCompletions` 原出口。
> - Python：`chat_completions.py` 重导出 `_TOKEN_CLASSES`、`_from_error_object`、`_response_error`、`_stream_error`、`_unique_wire_entry`、`_UNBOUND`；保持 `estimate_input_tokens`、`_wire_input`、`ChatCompletions`。
> - Rust：`chat_completions.rs` 保留 `ChatCompletions`、`estimate_input_tokens`、`estimate_image_part_tokens`、`DEFAULT_VISION_FALLBACK_TOKENS`、`wire_input`、`unique_wire_model`，并在 `#[cfg(test)]` 下重导出 `super::wire::{test_add_semantic, test_error_object, test_incomplete_stream_error, test_non_sse_error, test_response_error, test_stream_error, test_token_classes, test_transport_error}` 以保持 `observation/indexed.rs` 与 `chat_completions/tests.rs` 零破坏。

## 3. 核心组件规格

### 3.1 封闭 16 枚举 `INVALID_STREAM_REASONS` 与 `publicDiagnostics`

单一封闭只读集合 `INVALID_STREAM_REASONS`：

| `reason` | 触发场景 |
|---|---|
| `malformed-json` | SSE 事件 `data` 无法解析为合法有限 RFC 8259 JSON（含 Python 拒收 `NaN`/`Infinity`） |
| `non-object-frame` | SSE 事件 JSON 根节点非对象（`null`/数组/标量） |
| `invalid-choices` | `chat-completions` 非空 `choices` 非数组、元素非对象、或非空 `choice.index` 非非负安全整数 |
| `invalid-delta` | `choice.delta`/`choice.message` 非对象、`delta.content`/`delta.reasoning_content`/`delta.reasoning` 形态非法、Responses 文本/推理 `delta` 非字符串、或 Anthropic `message_delta.delta` 非对象 |
| `invalid-tool-call` | `tool_calls` 非数组/元素非对象、非法 `type`、`function` 非对象、非字符串 `id`/`name`/`arguments`、非法 `index`、Responses `function_call_arguments.{delta,done}` 非字符串或 `function_call` 项字段类型非法、或 Anthropic `tool_use` 初始字段/`input_json_delta` 类型非法 |
| `conflicting-tool-identity` | 同一工具槽位收到互相冲突的非空 `id`（Responses 分别对 `itemId` 与 `callId` 独立校验）或 `name` |
| `incomplete-tool-call` | 终态工具调用缺失非空 `id` 或 `name` |
| `duplicate-tool-id` | 同一次模型回复内出现重复工具调用 `id` |
| `tool-call-limit` | 单次模型回复工具调用数超过 `MAX_TOOL_CALLS = 64`（仅计工具调用，不计非工具内容块） |
| `disallowed-tool-call` | `payload.toolChoice === "none"` 时上游仍返回工具调用（全三协议、含截断 `length` 终态均拒收） |
| `legacy-function-call` | `chat-completions` 出现非 `null` 的废弃 `delta.function_call`（非对象立拒，对象在非 `length` 终态拒收） |
| `invalid-content-block` | Anthropic `message_start.message` 非对象、`content_block_start`/`content_block_delta` 块结构非法或命中未登记/已关闭槽位，或 L2 `AttemptObservation`/`blocks` 校验不通过 |
| `unexpected-post-terminal-output` | 终态已确立后出现冲突 `finish_reason`、新增非空文本/推理/工具输出、或重复终态帧 |
| `empty-tool-stop` | 终态 `stop === "tools"` 但最终有效 `toolCalls` 为空 |
| `invalid-result-shape` | L2 `attempt` 收到非对象事件、非法 `result`（`text`/`stop`）、非法 `delta` 事件形态或 `observed.start()` 失败 |
| `missing-response-body` | HTTP 2xx SSE 响应缺失可读响应体流 |

`invalidStreamError(reason)` 统一构造不可重试 `ModelError("invalid-stream", retryable=false, retryAfterMs=0, details={ reason })`，**严格保持 `error.message === "invalid-stream"`**。

`publicDiagnostics("invalid-stream", details)` 按互斥双分支净化：
1. 若 `details.status` 为 `200..=299` 的安全整数：返回 `{ status, code? }`（与 `v0.13.0` 完全一致，剥离 `reason` 及未知键）；
2. 否则若 `details.reason` 严格属于 `INVALID_STREAM_REASONS`：返回 `{ reason }`（剥离全部其他键）；
3. 否则返回 `undefined` / `None`。

### 3.2 `sse` — 100% 纯增量 HTML SSE 9.2.6 解析器

**纯度约束**：零依赖 `transport_diagnostics`、零依赖时钟、零依赖 diagnostic sink；只操作字节分片并返回纯类型化结果/错误（`InvalidUtf8`、`StreamTooLarge`、`FrameTooLarge`），由 `wire` 驱动层附着 `{ elapsedMs, bytes }` 并触发 diagnostic sink。

状态字段与规则：
- `bom_state`: `Initial | SeenEf | SeenEfBb | Done`（仅在流起始字节偏移 0 剥离可选 UTF-8 BOM `0xEF 0xBB 0xBF`，支持跨任意分片拆分；绝不剥离流中间的 `\u{FEFF}`；不匹配前缀或 EOF 时冲刷缓存字节进严格 UTF-8 解码器）。
- `utf8_decoder`: 严格增量 UTF-8 解码器（TS `TextDecoder('utf-8', { fatal: true, ignoreBOM: true })`；Python `codecs.getincrementaldecoder('utf-8')(errors='strict')`；Rust 无 `unsafe` 最多 3 字节尾缓冲 + `std::str::from_utf8`）。非法 UTF-8 或 EOF 残缺多字节返回 `SseError::InvalidUtf8`。
- `total_bytes`: 累计原始传输字节数；超过 `stream_limit` 返回 `SseError::StreamTooLarge`。
- `frame_bytes`: **严格按 UTF-8 字节计数**（TS/Python 不可按 UTF-16 code units 或 Unicode codepoints 估算），且包含未闭合帧内的行尾字节（防止 500k 个 `data:\n` 绕过 `FRAME_LIMIT = 1_048_576` B）；超过 `frame_limit` 立即返回 `SseError::FrameTooLarge`。
- 完整 HTML SSE §9.2.6 行尾状态机（`\r\n`、`\n`、`\r` 及跨块 `pending_cr` 合并）：
  - 空行 `""`：复位 `frame_bytes = 0`；若 `has_data`，产出 `SseEvent { event: take(event_type), data: data_lines.join("\n") }` 并清空 `data_lines`/`has_data`；否则仅清空 `event_type`。
  - 以 `:` 开头：注释行，忽略；若 `!has_data && event_type.is_none()`，复位 `frame_bytes = 0`（独立保活注释行不耗尽 1 MiB 帧上限，但单行超 1 MiB 仍触发 `FrameTooLarge`）。
  - 其余行：按首个 `:` 切分（无 `:` 则 `field = line, value = ""`；有 `:` 则剥离 `value` 最多一个前导 ASCII 空格 `0x20`）：
    - `field == "data"`：推入 `value` 至 `data_lines`，置 `has_data = true`；
    - `field == "event"`：置 `event_type = Some(value)`（协议解码器按需 `.trim()` 兼容带尾空白的 `event:` 代理）；
    - 其他字段（`id`、`retry`、自定义字段）：忽略。
- `finish()`：
  1. 冲刷残余 BOM 前缀与严格 UTF-8 解码器（`final=true`）；
  2. 若 `line_buf` 为空：若 `has_data` 返回 `{ trailing_event: Some(...), truncated_tail: false }`，否则 `{ trailing_event: None, truncated_tail: false }`；
  3. 若 `line_buf` 非空：若以 `:` 开头且 `!has_data` 返回 `{ trailing_event: None, truncated_tail: false }`；否则返回 `{ trailing_event: None, truncated_tail: true }`（由 `wire` 驱动层映射为可重试 `incomplete-stream` `{ elapsedMs, bytes }`）。
- `wire` 驱动层保留 `STREAM_CHUNK = 8192` 有界子分片喂入 `SseParser`，确保大 TCP 读包前部的有效事件（如 `usage`）先于尾部越界字节被消费。

### 3.3 `usage` — 宽容统一五维用量归一化

- 单一计数原语 `optionalSafeCount(value)`：
  - `undefined` / `None` / `null` -> 缺失（不写入、不降级已有已确认计数）；
  - 有限非负安全整数 `0..=2^53 - 1`（接受 `12.0` 等整值浮点；拒绝 `bool`、字符串、负数、`NaN`/`Infinity`、小数、`> 2^53 - 1`；Rust 须先检查 `as_u64()` 早返回再检查 `as_f64()` 避免 `2^53+1` 精度舍入歧义）；
  - 其他非法值 -> 不可重试 `ModelError("invalid-usage")`。
- **`UsageTally` / `foldUsage`**：三语言统一累计折叠每次非空 usage 块（较晚的缺省或 `null` 字段绝不覆盖/抹除较早的已确认计数；若本帧归一化后为空对象 `{}` 则跳过不发射 `usage` 事件）。
- **`normalizeChatUsage(rawFrame)`**：
  - 取 `raw.usage`；若缺省或 `null` 且 `raw.x_groq` 为对象，回退 `raw.x_groq.usage`；选中值非 `null` 非对象报 `invalid-usage`；
  - `input`: `prompt_tokens`、`output`: `completion_tokens`；
  - `cacheRead`: `prompt_tokens_details.cached_tokens` -> `prompt_cache_hit_tokens` -> `cache_read_input_tokens`；
  - `cacheWrite`: `prompt_tokens_details.cache_write_tokens` -> `prompt_tokens_details.cache_creation_tokens` -> `cache_creation_input_tokens`；
  - `reasoning`: `completion_tokens_details.reasoning_tokens`；非对象 `*_details` 与未知字段忽略。
- **`normalizeResponsesUsage(rawUsage)`**：
  - 缺省/`null` 返回空；非对象报 `invalid-usage`；
  - `input`: `input_tokens`、`output`: `output_tokens`；
  - `cacheRead`: `input_tokens_details.cached_tokens`；
  - `cacheWrite`: `input_tokens_details.cache_write_tokens` -> `input_tokens_details.cache_creation_tokens`（保留三语言既有 `cacheWrite` 能力！）；
  - `reasoning`: `output_tokens_details.reasoning_tokens`；非对象 `*_details` 与未知字段忽略。
- **`AnthropicUsageAccumulator`**：
  - 按「存在性单调」（较新非 `null` 数值更新原维度，缺省或 `null` 保持原值，**不取 `max()`**）追踪 `rawInput`（`input_tokens`）、`cacheRead`（`cache_read_input_tokens`）、`cacheWrite`（`cache_creation_input_tokens`）、`output`（`output_tokens`）、`reasoning`（`output_tokens_details.thinking_tokens`）；
  - 只要 `rawInput`/`cacheRead`/`cacheWrite` 任一存在，计算总输入 `input = (rawInput ?? 0) + (cacheRead ?? 0) + (cacheWrite ?? 0)`；**若 `totalInput > 2^53 - 1` 必须以 `invalid-usage` 拒绝**（修复 Rust `.saturating_add` 静默钳位）。

### 3.4 `wire` — 错误信封分类、`Retry-After`、统一表项与幂等工具身份

1. **HTTP `Retry-After` 与非 2xx 齐平**：
   - 真实 HTTP `429`（`rate-limit`）、`503`（`transport`）与 `529`（Anthropic overloaded -> `transport`）在读取错误体前均调用 `parseRetryAfterMs`（`context-overflow` 覆盖时剥离 `retryAfterMs` 与 `transport`）；
   - 三语言统一在 `TOKEN_CLASSES` / `_CONTEXT_OVERFLOW_CODES` 包含 `"model_context_window_exceeded"`；
   - 三语言统一在 `responseError` 最前快速拦截 HTTP `407` -> `invalid-request`（零 `details`），TS 非 2xx 错误体读取改为循环累计至多 `8192 + 1` 字节（消除单次 `reader.read()` 跨 TCP 分片漏判）。
2. **统一错误信封提取与双序分离（不含 Gemini 数组体与 Google gRPC 词表）**：
   - `extractErrorObject(body, allowFlatFallback)`（仅 `body` 为 JSON 对象时生效），返回 `{ obj, isFlatEnvelope }`：
     1. `body.error` 为 JSON 对象 -> `{ obj: body.error, isFlatEnvelope: false }`；
     2. `body.error` 为非空数组且 `body.error[0]` 为 JSON 对象 -> `{ obj: body.error[0], isFlatEnvelope: false }`；
     3. `body.errors` 为非空数组且 `body.errors[0]` 为 JSON 对象（Cloudflare/聚合网关）-> `{ obj: body.errors[0], isFlatEnvelope: false }`；
     4. `body.type === "error"` -> `{ obj: body, isFlatEnvelope: true }`；
     5. 仅 `allowFlatFallback === true`（非 2xx HTTP 状态）时 -> `{ obj: body, isFlatEnvelope: false }`。
   - **2xx 非 SSE 严格契约不变**：要求字节 0 为 `{`（不剥离前导空白）、最多读取 64 KiB、仅接受 `allowFlatFallback = false` 的显式错误信封；`{"error": "str"}`、`{"error": []}`、`{"errors": []}`、`{"code": "..."}`、`{"choices": [...]}` 一律维持 `invalid-stream`（`{ status, code? }`）。
   - **SSE 流内错误帧触发规则（兼容 `stream-error-frame.test.ts`）**：
     - 命中 `extractErrorObject(raw, false)` -> 走对象错误分类；
     - 否则若 `raw.error` 存在且为 truthy 非 `null`（排除 `undefined | null | false | 0 | ""`，涵盖 `'text'`、`[]`、`42`、`true`）-> 映射为 `ModelError("model-error", false)` 且 `details = undefined`；
     - `raw.error` 为 `null`/`false`/`0`/`""` 或 `raw.errors` 为 `null`/`[]` -> 忽略继续正常解码。
   - **两条严格分离的字段读取序**：
     - **分桶分类（`tokenClass`）**：依次检查 `[code, error_type, type]`（当 `isFlatEnvelope` 为真时跳过字面量 `type === "error"`）；
     - **未归类 `details.upstream.type`**（校验正则 `TOKEN_SHAPE = /^[A-Za-z0-9_.:-]{1,64}$/`，不含 `/`）：
       - `!isFlatEnvelope`：依次检查 `type` -> `error_type`（不把数字/状态 `code` 写入 `upstream.type`，保留 `{ error: { code: 400 } } => details === undefined` 与 `{ error: { type: "api_error", code: "other" } } => upstream.type === "api_error"`）；
       - `isFlatEnvelope`（`{"type":"error", ...}`）：跳过外壳 `"error"`，依次检查 `error_type` -> 非纯数字字符串 `code`。
3. **幂等工具身份合并 `mergeToolIdentity(existing, incoming)`**：
   - `incoming` 为空/`null`/缺省 -> 保持 `existing`；
   - `existing` 为空 -> 设为 `incoming`；
   - `existing === incoming` -> 幂等无操作；
   - `existing !== incoming` -> `invalidStreamError("conflicting-tool-identity")`。
4. **共享解码器结果协定（无时钟纯解码 + EOF 统一发射 `result`）**：
   - 三协议纯解码器均实现统一语义：`push(sseEvent)` 返回当帧产生的 `delta` / `usage` 事件（**绝不在 EOF 前提前产出 `result`**），遇到流内错误信封时返回类型化 `DecoderError::StreamError(raw)`，遇到结构违规返回 `invalidStreamError(reason)`；
   - `wire` 的 `runSseStream` 读至 EOF 并调用 `SseParser.finish()`：若 `truncated_tail` 为真则报可重试 `incomplete-stream`（`{ elapsedMs, bytes }`）；若有 `trailing_event` 先喂入 `decoder.push()`；最后调用 `decoder.finish()` 产出唯一最终 `result`（若解码器返回 `DecoderError::IncompleteStream`，由 `wire` 驱动层附着 `{ elapsedMs, bytes }` 包装为可重试 `incomplete-stream`）。

### 3.5 三协议纯同步解码器状态机规格

> 跨三协议公共细节：
> - 安全整数槽位/索引解析统一接受整值浮点（如 `0.0`、`1.0`）；
> - 所有终态工具调用参数统一执行空/纯空白归一 `arguments.trim() === "" ? "{}" : arguments`；
> - 保持 TypeScript `stream-delta-shape.test.ts` 对 `chatCompletions` 事件形状的既有断言（`delta` 不强写多余 `blockIndex`、空文本/空推理结果省略 `blocks`）。

#### A. `ChatStreamDecoder` (`chat-completions`)
- 跳过空白 `data`；遇 `data === "[DONE]"`：若已 `done` 报 `unexpected-post-terminal-output`；若未见 `finish` 立即返回 `DecoderError::IncompleteStream`；否则置 `done = true`（不提前产出 `result`，留待 EOF `finish()` 校验无非法尾帧/半行截断后统一产出）。若已 `done` 后又收到任何非空帧 -> `unexpected-post-terminal-output`。
- 严格解析 JSON 对象（`malformed-json` / `non-object-frame`）；检测 SSE 错误帧（§3.4）。
- **先校验 `raw.choices` 再提取 `usage`**（防止非法 `choices` 帧泄漏误导性 `usage` 事件）：
  - `raw.choices` 缺省或 `null` -> `[]`；非数组 -> `invalid-choices`；
  - 调用 `normalizeChatUsage(raw)`，若非空则经 `UsageTally` 折叠并按 `confirming = choices.length === 0` 发射 `usage` 事件。
- 遍历 `choices`：
  - 元素非对象（含 `null`）-> `invalid-choices`；
  - `choice.index` 缺省或 `null` 默认 `0`；非非负安全整数（兼容 `0.0`）-> `invalid-choices`；`index !== 0` 忽略；
  - 增量对象解析：`choice.delta` 非空须为对象（否则 `invalid-delta`）；若 `choice.delta` 缺省或 `null` 且 `choice.message` 非空则取 `choice.message`（须为对象，否则 `invalid-delta`）；否则 `{}`；
  - 终态已确立后（`finish != None`）：若增量无任何非空文本/推理/工具增量/非空 `function_call`，且 `finish_reason` 缺省/`null`/`""` 或映射结果等于已有 `finish`，则安全放行；否则报 `unexpected-post-terminal-output`；
  - `delta.function_call`：`null`/缺省忽略；非对象报 `legacy-function-call`；对象置 `saw_legacy = true`；
  - **字段处理顺序（推理先于正文，兼容 `choice.message` 同时含两者时的 `[reasoning, text]` 块序）**：
    1. `delta.reasoning_content` / `delta.reasoning`：若 `reasoning_content` 非 `null` 非字符串报 `invalid-delta`；若为非空字符串取之；**仅当 `reasoning_content` 缺省/`null`/`""` 时才检查并回退 `delta.reasoning`**（此时 `delta.reasoning` 非 `null` 非字符串报 `invalid-delta`，避免同时含 `reasoning_content: "ok"` 与结构化 `reasoning: {...}` 的代理误报）；
    2. `delta.content`：`null`/缺省忽略；字符串按文本增量发射；数组逐项（须为对象，否则 `invalid-delta`）：
       - `type === "thinking" | "reasoning"`：优先 `part.thinking`（字符串或 `[{ text }]` 对象数组），若 `part.thinking` 缺省/`null` 回退 `part.text`（字符串），非空按 `reasoning` 增量发射，非 `null` 非法类型报 `invalid-delta`；
       - `type === "text"`：`part.text` 缺省/`null` 忽略，字符串非空按 `text` 增量发射，非字符串报 `invalid-delta`；
       - 其他未知 `part.type` 忽略；
       - 非字符串非数组报 `invalid-delta`；
    3. `delta.tool_calls`：`null`/缺省忽略；非数组报 `invalid-tool-call`；元素非对象报 `invalid-tool-call`：
       - `type` 允许缺省、`null`、`""`、`"function"`，其余报 `invalid-tool-call`；
       - `id` 允许缺省、`null`、字符串；`function` 允许缺省、`null`、对象，内含可选可空字符串 `name` 与 `arguments`；
       - **确定性槽位分配（维护 `lastSlot: Option<u64>` 与 `nextSlot: u64 = max(nextSlot, resolved + 1)`）**：
         - 若显式 `call.index` 非空：须为非负安全整数（兼容 `0.0`）；
         - 若 `call.index` 缺省或 `null`：（a）非空 `id` 命中已有槽位则复用；（b）非空 `id` 或（非空 `name` 且尚无 `lastSlot` 或 `lastSlot` 已有不同非空 `name`）则分配 `nextSlot`；（c）否则若存在 `lastSlot` 复用 `lastSlot`；（d）否则槽位 `0`；
         - 每次命中槽位均更新 `lastSlot = Some(resolved)` 与 `nextSlot = max(nextSlot, resolved + 1)`；
       - 槽位数 `> 64` 报 `tool-call-limit`；`id`/`name` 经 `mergeToolIdentity` 合并；`arguments` 追加并计入 `output_limit`；
  - `choice.finish_reason`：缺省/`null`/`""` 忽略；非字符串报 `unsupported-finish-reason`；映射：`"stop"|"end_turn"|"stop_sequence"` -> `"stop"`、`"tool_calls"|"function_call"|"tool_use"` -> `"tools"`、`"length"|"max_tokens"` -> `"length"`、`"refusal"` -> `model-error`（`{ upstream: { type: "refusal" } }`）、其余（含 `"content_filter"`）-> `unsupported-finish-reason`。
- EOF `finish()`：若未见 `finish` 返回 `DecoderError::IncompleteStream`；否则执行终态校验与 `result` 构建（使用累计 `tally.usage` 与 `[...tally.final]`）：
  1. 先于 `length` 检查 `toolChoice === "none"`（有工具或 `saw_legacy` -> `disallowed-tool-call`）；
  2. `finish === "length"` -> 清空工具调用，输出 `stop: "length"`；
  3. 否则 `saw_legacy` -> `legacy-function-call`；按升序槽位校验 `incomplete-tool-call` / `duplicate-tool-id` / 空参数归一 `"{}"`；`finish === "stop"` 且存在工具调用提升为 `"tools"`；`stop === "tools"` 无工具调用报 `empty-tool-stop`。

#### B. `ResponsesStreamDecoder` (`openai-responses`)
- 跳过空白 `data` 与 `data: [DONE]`；`completed` 后收到任何 JSON 帧报 `unexpected-post-terminal-output`；按需 `.trim()` 回退 `sseEvent`。
- 统一错误检查：`ev_type === "error"` 或 SSE 错误帧规则（§3.4，`"error": null` 忽略）。
- `response.failed`：先提取可选 `resp.usage`（若有），再按 `extractErrorObject(resp, false) ?? extractErrorObject(raw, false)` 分类（稀疏/无 error 对象回退 `ModelError("model-error", false, 0, { upstream: { type: "response_failed" } })`）。
- **精确多段去重文本追踪**：
  - 维护 `capturedContentParts: Set<(outputIndex, contentIndex)>`（默认 `contentIndex = 0`）与 `messageTextCaptured: Set<outputIndex>` + `sawUnindexedTextDelta: bool`，**仅在实际发射非空文本时写入**；
  - `response.output_text.delta`：`delta` 缺省/`null` 忽略，非字符串报 `invalid-delta`；非空时发射 `text` 增量并标记 `(outputIndex, contentIndex)` 及 `outputIndex`（或 `sawUnindexedTextDelta`）；
  - `response.content_part.added`：若 `part.type === "output_text"` 且 `part.text` 为非空字符串且 `(outputIndex, contentIndex)` 未捕获 -> 发射 `text` 增量并标记；
  - `response.output_text.done` / `response.content_part.done`：若 `(outputIndex, contentIndex)` 尚未捕获且携带非空字符串文本（`raw.text` 或 `part.text`）-> 作为兜底发射 `text` 增量并标记；
  - `response.output_item.done` / `response.completed.output`：仅当对应 `outputIndex` 未在 `messageTextCaptured` 且 `!sawUnindexedTextDelta` 时提取兜底文本。
- **延迟段落分隔的推理摘要追踪**：
  - 推理项累加器维护 `pendingSummarySeparator: bool`；
  - `response.reasoning_summary_part.added`：仅当该推理项已有非空 `summary` 文本时置 `pendingSummarySeparator = true`（不立即追加 `"\n\n"`，杜绝悬挂尾换行）；
  - 下一条非空 `response.reasoning_summary_text.delta`（或兜底 `response.reasoning_summary_text.done`）到达时，若 `pendingSummarySeparator` 为真，先清除标志并将 `"\n\n"` 与该段合并计入 `semanticLimit` 且同步发射 `reasoning` `delta`（保证 `AttemptObservation` 预览与终态 `blocks` 字节一致）；
  - `response.reasoning_summary_text.delta` / `response.reasoning_text.delta`：`delta` 缺省/`null` 忽略，非字符串报 `invalid-delta`。
- **独立 `itemId` / `callId` 与非空增量切换的函数调用追踪**：
  - 每个 `function_call` 槽位**分别存储 `itemId: string`（`item.id`）与 `callId: string`（`item.call_id`）**及 `name: string`、`arguments: string`、`sawDelta: bool`；
  - `response.output_item.added` / `response.output_item.done`：`item` 缺省/`null` 忽略；若为 `function_call`，强制 `MAX_TOOL_CALLS = 64`（`tool-call-limit`），**分别对 `itemId`、`callId`、`name` 调用 `mergeToolIdentity`**（绝不把 `item.id` 和 `item.call_id` 混并引发误冲突！）；`output_item.added` 若携带非空字符串 `item.arguments` 且尚无 `arguments` 则捕获并计入 `semanticLimit`（非字符串非空报 `invalid-tool-call`）；
  - `response.function_call_arguments.delta`：`delta` 缺省/`null` 忽略，非字符串报 `invalid-tool-call`；**仅当 `delta.length > 0` 时**若 `!sawDelta` 则置 `sawDelta = true` 并清空初始 `arguments` 后追加 `delta`（空串 `delta: ""` 绝不擦除 `output_item.added` 捕获的初始参数！）；
  - `response.function_call_arguments.done`（及 `output_item.done`）：`arguments` 非字符串非空报 `invalid-tool-call`；仅当 `!sawDelta && arguments === ""` 且 incoming `arguments` 非空时回填并计入 `semanticLimit`。
- 终态（`response.completed` / `response.incomplete`）：
  - `resp = raw.response` 若为对象 else `raw`；先提取可选 `resp.usage`（含 `cacheWrite`，并发射确认 `usage` 事件）；
  - 若 `resp.status === "failed"` -> 同 `response.failed` 分类（先于 `response.output` 回退提取！）；
  - `response.incomplete`：`incomplete_details` 缺省/非对象或 `reason` 缺省/`null`/`""`/`"max_output_tokens"` -> `"length"`；其他显式值（如 `"content_filter"`）-> `unsupported-finish-reason`；
  - 提取 `resp.output` 兜底项后执行 `finalize` 计算并暂存 `pendingResult`，置 `completed = true`（留待 EOF `finish()` 发射）：终态 ID 统一解析为 `callId || itemId`，先于 `length` 校验 `toolChoice === "none"`（`disallowed-tool-call`），再按 `length` 清空或校验 `incomplete-tool-call`/`duplicate-tool-id`/`empty-tool-stop`/空参数归一 `"{}"`。

#### C. `AnthropicStreamDecoder` (`anthropic-messages`)
- 跳过空白 `data` 与 `data: [DONE]`；忽略 `ping`（含 `message_stop` 之后）；`stopped` 后收到非 `ping` JSON 帧报 `unexpected-post-terminal-output`；按需 `.trim()` 回退 `sseEvent`。
- 统一错误检查：`ev_type === "error"` 或 SSE 错误帧规则（§3.4，`"error": null` 忽略）。
- `message_start`：`raw.message` 缺省/`null` 忽略，非对象报 `invalid-content-block`；提取 `message.usage` 经 `AnthropicUsageAccumulator` 更新并发射非空 `usage`。
- 内容块按非负安全整数 `index`（兼容 `0.0`）追踪，**仅对 `tool_use` 块计数实施 `MAX_TOOL_CALLS = 64`（`tool-call-limit`）**，并按块 `index` 升序维护已完成与未闭合的 `toolCalls`（避免乱序/省略 `content_block_stop` 导致顺序漂移）：
  - `content_block_start`：`content_block` 非对象报 `invalid-content-block`：
    - `"text"`：允许可空字符串 `text`（非字符串非空报 `invalid-content-block`），仅在存在非空文本时写入块列表或于闭合/冲刷时剔除空文本块；
    - `"thinking"`：允许可空字符串 `thinking` 与 `signature`（均计入 `semanticLimit`）；
    - `"redacted_thinking"`：允许可空字符串 `data`（非字符串非空报 `invalid-content-block`）；若 `data` 缺省/`null`/`""` 则**不发射**空 `redactedData` 块（防止 L2 `attempt` 拒绝空串），非空时计入 `semanticLimit` 并发射；
    - `"tool_use"`：校验 `tool_use_count < 64`（`tool-call-limit`）；非字符串非空 `id`/`name` 或非对象非空 `input` 报 `invalid-tool-call`（空字符串 `id`/`name` 延迟至 `finalize` 校验，与 Chat/Responses 一致）；保留非空 `initial_input` 序列化文本，置 `sawNonEmptyJsonDelta = false`；
    - 任何未知 `content_block.type`（如 `server_tool_use`、`web_search_tool_result`）：登记该 `index` 为 `Ignored` 槽位；
  - `content_block_delta`：
    - 若 `index` 为已登记的 `Ignored` 槽位 -> 静默忽略；
    - 若 `index` 未通过 `content_block_start` 开启或已闭合 -> 三语言统一报 `invalid-content-block`；
    - `raw.delta` 缺省/`null` 忽略，非对象报 `invalid-content-block`；
    - `"text_delta"` / `"thinking_delta"` / `"signature_delta"`：字段缺省/`null` 忽略，非字符串报 `invalid-content-block`，非空计入 `semanticLimit`（`text`/`thinking` 同步发射 `delta`）；
    - `"input_json_delta"`：`partial_json` 缺省/`null` 忽略，非字符串报 `invalid-tool-call`；**仅当 `partial_json.length > 0` 时**置 `sawNonEmptyJsonDelta = true` 并追加参数缓冲（计入 `semanticLimit`），空串 `""` 绝不擦除 `content_block_start.tool_use.input`；
    - 任何未知 `delta.type`（如 `citations_delta`）-> 静默忽略；
  - `content_block_stop`：闭合对应槽位并清理空文本块（未知/已闭合槽位安全忽略）。
- `message_delta`：先提取 `raw.usage` 经 `AnthropicUsageAccumulator` 更新并发射非空 `usage`；`raw.delta` 缺省/`null` 忽略，非对象报 `invalid-delta`；`stop_reason` 缺省/`null`/`""` 忽略，非字符串报 `unsupported-finish-reason`；映射：
  - `"end_turn" | "stop_sequence" | "pause_turn" | "stop"` -> `"stop"`
  - `"tool_use" | "tool_calls"` -> `"tools"`
  - `"max_tokens" | "length"` -> `"length"`
  - `"model_context_window_exceeded"` -> `ModelError("context-overflow", false)`（**保留既有映射！**）
  - `"refusal"` -> `ModelError("model-error", false, 0, { upstream: { type: "refusal" } })`
  - 其余 -> `ModelError("unsupported-finish-reason", false)`。
- `message_stop`：按 `index` 升序冲刷全部未闭合块（含 `tool_use`、`thinking.signature`、`redacted_thinking` 并清理空文本块），计算并暂存 `pendingResult`、置 `stopped = true`（留待 EOF `finish()` 发射）：
  1. 先于 `length` 校验 `toolChoice === "none"`（存在任意 `tool_use` -> `disallowed-tool-call`）；
  2. 缺省 `stop_reason` 默认按是否存在工具调用取 `"tools"` 或 `"stop"`；
  3. `stop === "length"` 统一清空 `toolCalls`；
  4. 否则按块 `index` 升序校验 `incomplete-tool-call`、`duplicate-tool-id`、空参数归一 `"{}"`；若 `stop === "stop"` 且存在有效工具调用则提升为 `"tools"`；若 `stop === "tools"` 且无有效工具调用报 `empty-tool-stop`。

## 4. 风险、迁移与兼容性验证

- **既有严格性测试兼容**：
  - 全部 `non-sse-response`、`stream-error-frame`（含非对象 `error` 帧与 `bad/token`）、`content_filter`、`model_context_window_exceeded`、`usage: "bad"`、`delta: "x"|42|true|[]`、`toolChoice: "none"`、64 上限与 `stop: "tools"` 空调用均保持严格一致；
  - 仅 2 处既有测试断言了无 `details` 的裸 `{"code": "invalid-stream"}`（`typescript/test/stream-delta-shape.test.ts:117` 与 `rust/src/llm/chat_completions/tests.rs:864`）与 3 处 `publicDiagnostics` 白名单测试需同步升级；
  - `typescript/test/v0-13-0-model-retry-and-transport-diagnostics.test.ts:1791` 静态扫描 `src/llm/*.ts` 校验 `new ModelError('<literal>', ...)` 覆盖率（`>= 20` 处），实现期将核实扫描覆盖 `invalidStreamError` / `wire.ts` 后继续通过且不漏检。
- **零持久化漂移**：旧版已落盘的裸 `{"code": "invalid-stream"}` 与新版 `{"code": "invalid-stream", "details": {"reason": "..."}}` 均可被 `turns()` 无缝读取，不改变 `SESSION_SCHEMA_VERSION = 6` 或 `implementationHash` v6。
