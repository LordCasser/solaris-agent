# `llm/` — 解耦式 L2 流式线协议、纯增量 SSE 分帧、宽容用量归一与结构化诊断

`llm/` 负责单次模型网络调用的解耦式 L2 协议栈：正交基础层（`transportDiagnostics.ts`、`sse.ts`、`usage.ts`、`proxy.ts`、`projection.ts`）、共享线层（`wire.ts` + `httpTransport.ts`）、零横向耦合的三内置流式协议适配器（`chat-completions`、无状态 `openai-responses`、四断点前缀缓存 `anthropic-messages`）、统一默认协议路由器（`defaultProtocol.ts`）与单次流式尝试执行原语（`attempt.ts`）。

## 架构位置与职责边界

本模块处于 **L2** 网络出向边界，仅依赖 L0（[errors/](../errors/README.md)、[util/](../util/README.md)）、L1（[definitions/](../definitions/README.md)）与 Node 标准库（`node:http`/`node:https`/`node:tls`/`node:net`），被 L4 [runtime/](../runtime/README.md) 与 L5 [observation/](../observation/README.md) / [session/](../session/README.md) 调用。模块内部保持严格无环分层：

- **正交基础层（零彼此依赖）**：
  - `transportDiagnostics.ts`：重导出 L1 封闭 16 枚举 `INVALID_STREAM_REASONS` 与 `TRANSPORT_SOURCES`，提供 `invalidStreamError(reason)`（严格保持 `error.message === 'invalid-stream'`）、`transportError`、`incompleteStreamDetails`、`streamIdleTimeoutDetails`、零依赖 `parseRetryAfterMs`（`<= 300_000 ms`）、按错误码键控的无散文白名单 `publicDiagnostics(code, details)`（`invalid-stream` 互斥支持 2xx `{ status, code? }` 或 `{ reason }`），以及默认零 `stderr` / `fd 2` 输出的静默测试 sink；
  - `sse.ts`：100% 纯增量 HTML SSE §9.2.6 分帧状态机（零 `transportDiagnostics`/时钟/sink/JSON/HTTP/协议感知），处理跨分片字节 0 UTF-8 BOM 剥离（绝不剥离流中间 `\uFEFF`）、严格增量 UTF-8 解码、总流与单帧 `1 MiB` 双 UTF-8 字节上限（计入未闭合帧 EOL 字节，独立保活注释行复位帧预算而单行仍受 1 MiB 约束）、完整 `\r\n`/`\n`/`\r` 跨块行尾、裸 `data` 行以及 EOF 整行冲刷与半行截断精准区分；
  - `usage.ts`：单一宽容安全非负整数原语 `optionalSafeCount`（接受 `null`/缺省与 `12.0`，拒绝非法类型/负数/小数/非有限值）、累计折叠 `UsageTally` / `foldUsage`，以及三协议归一化器 `normalizeChatUsage`（`x_groq.usage` 回退、DeepSeek/Anthropic 缓存别名、忽略非对象 `*_details`）、`normalizeResponsesUsage`（保留 `cacheWrite`）与 `AnthropicUsageAccumulator`（存在性单调更新、`output_tokens_details.thinking_tokens` -> `reasoning` 及总输入溢出拒收）；
  - `proxy.ts` / `httpTransport.ts`：零依赖正向/HTTPS `CONNECT` 代理传输，默认 `'none'` 直连，`'env'` 每请求解析且非法/`socks5://` 时 fail-closed，`'custom'` 构造期 `400 invalid-proxy` 校验，严格 `redirect: 'manual'`，HTTPS `CONNECT` 严禁携带上游认证头，支持 TLS-in-TLS、`socket.unshift(head)`、IP 字面量省略 SNI 与全阶段 `AbortSignal` 清理；
  - `projection.ts`：零循环依赖的共享三协议出站投影原语（仅依赖 `definitions/tool.ts` 与 `./types.ts`），提供无条件尾部 Layer 7 通知剥离（`stripTrailingLayer7Notices`）、合成工具调用登记/清除/单次消费投影（`recordSyntheticCalls`/`clearRealToolCalls`/`resolveSyntheticToolProjection`）、活图判定（`liveImagePart`/`hasLiveImagePart`，要求非空 `mediaType` 与非空 `data`）及非空文本判定回退（`extractAssistantText`）。
- **共享线层（`wire.ts`）**：
  - `openSseResponse`：统一 HTTP `407` 快速拒绝（`invalid-request` 零 `details`）、真实 HTTP `429`/`503`/`529` `Retry-After` 解析、循环读取 `<= 8192` B 非 2xx 错误体、严格 `;` `text/event-stream` 校验及 64 KiB 字节 0 `{` 2xx 非 SSE 诊断上限（无非流式回退）；
  - `extractErrorObject` / `detectStreamErrorFrame` / `streamError` / `nonSseError`：统一支持 `error: {...}`、`error: [{...}]`、`errors: [{...}]`（Cloudflare/聚合网关）及扁平 `type === 'error'`（不含 Gemini 数组包裹体或 Google gRPC 词表），严格分离分桶序 `[code, error_type, type]`（含 `model_context_window_exceeded`）与未归类 `upstream.type` 序；
  - `mergeToolIdentity`（幂等合并 `id`/`itemId`/`callId`/`name`，冲突非空报 `conflicting-tool-identity`）、`parseJsonObjectFrame`（严格有限 RFC 8259 JSON 对象）、`ceilings` / `countSemantic` 与 `runSseStream`（`STREAM_CHUNK = 8192` 子分片喂入 `SseParser`，在驱动层翻译纯解析/解码错误并延后唯一终态 `result` 至 EOF `decoder.finish()`）。
- **零横向耦合的三内置协议（`protocol.ts`、`openaiResponses.ts`、`anthropicMessages.ts`）**：
  - `openaiResponses.ts` 与 `anthropicMessages.ts` 零导入 `protocol.ts`；三协议共用 `projection.ts` 并各自清晰拆分为「请求编码器」「纯同步流式状态机解码器（`ChatStreamDecoder` / `ResponsesStreamDecoder` / `AnthropicStreamDecoder`）」「薄异步传输包装」；
  - 三协议统一强制 `toolChoice === 'none'` 禁工具（先于 `length` 清空）、64 工具调用上限（仅计工具调用）、重复工具 ID 拒收、非空 `id`/`name` 校验、空参数归一 `"{}"`、`stop === 'tools'` 非空调用校验及终态后防重复输出保护；
  - `protocol.ts` 出站将全部 `synthetic: true` 工具对投影为 `role: 'user'`（零未声明合成 `tool_calls`、零合成 `reasoning_content: ""`）、通过 `pushChatAssistant` 合并连续无工具助手并保留真实 `role: 'tool'` 原位图降级、基于投影后 `wireInput` 与 `hasLiveImagePart` 估算 `estimateInputTokens`；入站宽容放行 `delta.tool_calls: null`、`delta.function_call: null`、可空工具字段、`type: ""`、`choice.message` 回退、数组式 `delta.content`、`delta.reasoning` 仅回退检查、确定性无 `index` 工具槽位、`finish_reason` 别名与 `"refusal"`、以及见 `finish_reason` 后无 `[DONE]` 闭合，同时保留既有内部符号薄重导出；
  - `openaiResponses.ts` 出站复用 `projection.ts` 并通过 `pushUserParts` 统一合并所有连续 `user` 项，在 `reasoningFormat === 'content'` 与官方 `summary` 双分支实施孤立 `encrypted_content` 推理保护（要求 `finalText.length > 0 || hasToolCalls`）；入站独立追踪 `itemId`/`callId`、两级 `(outputIndex, contentIndex)` 与 `outputIndex` 文本精确去重、延迟 `"\n\n"` 推理摘要分隔（同步计入语义字节与 `delta`）、非空 `arguments.delta` 切换、`response.completed` 内 `status === 'failed'` 识别、稀疏 `response.failed` 与缺省 `incomplete_details` 归一为 `'length'`；
  - `anthropicMessages.ts` 出站先无条件剥离尾部 Layer 7 通知再计算 BP3 与 `lastPureUserIdx` Extended Thinking 签名守卫（随后折回尾 `user`），以 `[Conversation context]` 垫片与 `pushAssistantBlocks` 保持 `emittedAsstSigned` 1-to-1 对齐；入站跳过 `data: [DONE]` 与 `ping`（含 `message_stop` 后）、忽略 `"error": null`、登记并忽略未知 `content_block.type` 与未知 `delta.type`、对未开启/已闭合槽位 `content_block_delta` 报 `invalid-content-block`、仅对 `tool_use` 实施 64 上限、非空 `input_json_delta` 切换、空 `redacted_thinking` 保护、`message_stop` 升序冲刷未闭合块并保留 `model_context_window_exceeded -> context-overflow` 与 `refusal -> model-error`。
- **L2 尝试原语（`attempt.ts`）**：遵守 `external cancel > interrupt > turnDurationMs > stream-idle-timeout` 严格抢占序，所有 `invalid-stream` 校验路径统一附着封闭 `reason`（`empty-tool-stop`、`invalid-content-block`、`invalid-result-shape`），并保留 `publicDiagnostics`/`PublicDiagnostics` 薄重导出。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [types.ts](types.ts) | 定义 `ProviderProtocol`、`ModelRequest`、`ModelPayload`、`ModelMessage`（`role: 'tool'` 支持可选 `name?: string`）、`ModelTool`、`ModelEvent` 与 `ModelResult`，并向下重导出 [definitions/content.ts](../definitions/content.ts) 的共享内容/用量类型 |
| [transportDiagnostics.ts](transportDiagnostics.ts) | 封闭诊断归因、默认静默 sink、`invalidStreamError`/`transportError`、零依赖 `parseRetryAfterMs` 与按错误码键控的无散文白名单 `publicDiagnostics` |
| [sse.ts](sse.ts) | 100% 纯增量 HTML SSE §9.2.6 分帧状态机（`SseParser`、`SseEvent`、`SseError`、`SseFinish`、`FRAME_LIMIT`），零时钟、零 sink、零 JSON/HTTP/协议耦合 |
| [usage.ts](usage.ts) | 宽容安全非负整数计数原语 `optionalSafeCount`、累计折叠 `UsageTally`/`foldUsage`、严格 `usage()` 与三协议用量归一化器（`normalizeChatUsage`、`normalizeResponsesUsage`、`AnthropicUsageAccumulator`） |
| [projection.ts](projection.ts) | 零循环依赖的三协议共享出站投影辅助：无条件 `stripTrailingLayer7Notices`、合成工具对状态管理与 `<runtime_event>` 投影（`recordSyntheticCalls`/`clearRealToolCalls`/`resolveSyntheticToolProjection`）、活图守卫（`liveImagePart`/`hasLiveImagePart`）与非空文本提取（`extractAssistantText`） |
| [proxy.ts](proxy.ts) | 定义公开代理类型（`ProxyConfig`、`CustomProxyConfig`、`DefaultProtocolOptions`），实现构造期 `400 invalid-proxy` 严格校验、UTF-8 Basic 认证头构造、统一 `noProxy` 匹配器与每请求 `env` 模式解析及 fail-closed 保护 |
| [httpTransport.ts](httpTransport.ts) | 零新增依赖流式 POST 传输层（`postSseRequest`）：直连 `fetch(..., { redirect: 'manual' })`，代理走 Node `http`/`https`/`tls` 正向转发或 HTTPS `CONNECT` 隧道 |
| [wire.ts](wire.ts) | 共享 L2 线层：`openSseResponse`、`extractErrorObject`、`detectStreamErrorFrame`、`TOKEN_CLASSES`、`responseError`/`httpResponseError`/`nonSseError`/`streamError`、`incompleteStreamError`、`parseJsonObjectFrame`、`mergeToolIdentity`、`ceilings`/`countSemantic`、`uniqueWireEntry` 与通用 `runSseStream` 驱动 |
| [protocol.ts](protocol.ts) | Chat Completions 适配器：基于 `projection.ts` 的出站编码 `wireInput`（合成工具对转 `user`、`pushChatAssistant` 合并连续无工具助手、真实 `role: 'tool'` 原位图降级）、投影对齐的 `estimateInputTokens`、纯同步 `ChatStreamDecoder`、薄流式包装 `streamChatCompletions`/`chatCompletions` 及历史内部符号兼容重导出 |
| [openaiResponses.ts](openaiResponses.ts) | 无状态 OpenAI Responses 适配器（零 `protocol.ts` 依赖）：基于 `projection.ts` 的出站编码 `wireOpenaiResponsesInput`（统一 `pushUserParts` 合并连续 `user`、双分支孤立 `encrypted_content` 推理保护）、纯同步 `ResponsesStreamDecoder` 与薄流式包装 `streamOpenaiResponses`/`openaiResponses` |
| [anthropicMessages.ts](anthropicMessages.ts) | Anthropic Messages 适配器（零 `protocol.ts` 依赖）：硬化 `parseToolUseInput`、基于 `projection.ts` 的四断点 `cache_control` 出站编码 `wireAnthropicMessagesInput`（先剥离 Layer 7 再判定 BP3 与 `lastPureUserIdx` Extended Thinking、`[Conversation context]` 垫片与 `pushAssistantBlocks` 维护 `emittedAsstSigned` 1-to-1）、纯同步 `AnthropicStreamDecoder` 与薄流式包装 `streamAnthropicMessages`/`anthropicMessages` |
| [defaultProtocol.ts](defaultProtocol.ts) | 统一默认协议路由器（`defaultProtocol`、`createDefaultProtocol(options?)`、`defaultProtocolProxyOf`、`streamDefaultProtocol`），按有效协议类型分发至三内置流式适配器 |
| [attempt.ts](attempt.ts) | L2 单次模型尝试执行原语（`runAttempt`、`AttemptObservation`、`createStreamIdleWatchdog`、`isAdoptableSchedulingReply`、多尝试构建器、全路径封闭 `invalid-stream` `reason` 与 `publicDiagnostics` 薄重导出） |
