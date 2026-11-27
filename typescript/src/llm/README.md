# `llm/` — 出向模型协议适配与流式解码

`llm/` 负责单次模型网络调用的协议编码、HTTP 发送、SSE 流式帧解析、输出与传输双字节上限控制、五项 Token 用量归一以及上游错误分类。

## 架构位置与职责边界

本模块处于最底层的网络出向边界，被 [core/model/](../core/model/README.md) 调用：

- **单次请求、零重试与零持久化**：`chatCompletions.stream(request, signal)` 每次调用仅发起一次 `fetch` 请求并将响应流解析为有序的 `delta`、`usage`、`result` 事件流。本层不读会话历史、不写 Journal 日志，也不在内部隐式重发失败请求（重试裁决归 `core/model` 与 `core/execution`）。宿主协议仍是这个二元调用；未监听传输确认时请求值不变，`payload.model` 仍是 wire 名。
- **传输确认不是流事件**：可选的 `ModelRequest.onTransportConfirmed` 只在 HTTP 成功、`Content-Type` 的 media type 本体（分号前的 type/subtype，去空白、忽略大小写）恰好是 `text/event-stream`、且响应体存在时调用一次，然后才读取首个 token。参数如 `charset` 不影响本体。`text/event-stream-bad` 或 `application/json; note=text/event-stream` 不是 SSE，按非 SSE 失败，不确认，也不产出可被后续兜底当成响应的事件。非 2xx、无响应体和发送失败同样不调用。回调抛错时取消响应体。未提供回调时事件序列与原来相同。
- **静态 Token 估算唯一入口**：导出 `estimateInputTokens(request)`，按协议层实际待发送的 wire JSON UTF-8 字节数除以 3 向上取整（`ceil(bytes / 3)`），供请求冻结、阻塞压缩与 `ask` 预算检查共同调用。

## 核心能力

1. **Chat Completions 请求装配、流式解码与工具调用组装（`protocol.ts`）**：
   - 从已校验的 [Provider 声明](../definitions/README.md) 读取接入配置。`endpoint.url` 直接用作 POST 目标，或在 `baseUrl` 路径末尾附加 `chat/completions`。通过 `URL.searchParams` 编码 `endpoint.query`，将 `endpoint.headers` 和协议头合并。每次发送按 `auth.scheme` 写入 `Authorization: Bearer` 或 `auth.header` 指定的原始密钥头（缺省 `x-api-key`）。请求使用调用方的取消信号，重定向响应直接进入错误分类。
   - 将冻结的逻辑消息（含多轮历史助手消息的 `reasoning_content` 与工具配对）和工具 JSON Schema 编码为 OpenAI Chat Completions 流式请求（自动附加 `stream: true` 与 `stream_options: { include_usage: true }`）。
   - 按序解析 SSE 数据帧，产出文本与推理增量事件（`delta`），按 `index` 拼装分片 `tool_calls`，并在流结束时产出完整 `result`（若 `finish_reason` 为 `stop` 但响应携带了结构完整的非空工具调用，则将停止原因归一化为 `tools` 交由工具批次处理）。
2. **语义输出与传输流双上限保护**：
   - **所选目录项**：SDK 管理的派发在协议对象就是内置 `chatCompletions` 时，必须按冻结请求的完整 `provider/model` 键取到同一次 `provider.models` 的唯一 id，再经 `streamChatCompletions(request, signal, entry)` 使用该项的窗口与 `streamByteLimit`。取不到（键不完整、provider 不一致、id 不存在或重复）时不发请求，报 `invalid-model`，不退回 wire 名。wire 名只写入请求体。没有冻结目录身份的直接调用只接受唯一 wire 匹配；没有命中时退回请求自身的 `maxOutputTokens` 与公式传输上限；同一 wire 名对应多项时同样是 `invalid-model`，不取第一项。
   - **语义字节上限**：解码后的正文、推理文本与工具参数 UTF-8 字节总和受 `min(maxOutputTokens, contextTokens) × 4`（夹取在 1 MiB 至 8 MiB 之间）限制，超限立即抛出不可重试的 `ModelError("model-output-too-large")`。
   - **传输流字节上限**：底层 `fetch` 读取的原始网络流总字节数受 `max(4 MiB, 语义上限 × 8)`（夹取在 4 MiB 至 64 MiB，或由模型目录项 `streamByteLimit` 显式覆盖）限制，且单个 SSE 帧不得超过 1 MiB；超限立即抛出不可重试的 `ModelError("model-stream-too-large")`。
3. **五项 Token 用量解析与折叠（`usage.ts`）**：
   - 将 `prompt_tokens`、`completion_tokens`、`cached_tokens`、`cache_write_tokens`、`reasoning_tokens` 归一化为 `input`、`output`、`cacheRead`、`cacheWrite`、`reasoning` 五项非负安全整数，并维护已确认字段集合 `finalFields`（遇到负数、非整数、超出安全整数或未知字段时抛出 `invalid-usage`）。
4. **跨语言一致的错误分类与诊断脱敏**：
   - 根据 HTTP 状态码、2xx 非 SSE 响应体前 64 KiB JSON 错误对象以及 SSE 流内 `error` 帧，将失败统一归类为 `context-overflow`、`model-auth`、`rate-limit`（可重试）、`transport`（可重试）、`invalid-request`、`invalid-stream`、`model-error` 等稳定码。
   - 仅当流内 `error` 帧命中 `model-error` 时，在 `ModelError.details.upstream` 中保留合规错误类型 token（匹配 `^[A-Za-z0-9_.:-]{1,64}$`）与截断至 512 UTF-8 字节的描述；持久化到日志前由 `core/model` 进一步剥离自由文本，确保零业务正文外泄。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [types.ts](types.ts) | 定义 `ProviderProtocol` 接口、`ModelRequest`（含可选的传输确认回调，不是新的流事件）、`ModelMessage`、`ContentBlock`、`ToolCallRequest`、`ModelEvent`（`delta` / `usage` / `result`）与 `CredentialResolver` 类型 |
| [protocol.ts](protocol.ts) | 实现默认的 `chatCompletions` 协议适配器、供内置派发传入精确目录项的 `streamChatCompletions`、SSE 帧解析器、双字节上限检查、错误分类器以及 `estimateInputTokens` 静态估算函数 |
| [usage.ts](usage.ts) | 定义 `TokenUsage`、`ConfirmedUsageField` 与 `AttemptUsage`，实现协议 `usage` 对象的严格校验归一（`usage`）与流式多次上报的累计折叠（`foldUsage`） |
| [transportDiagnostics.ts](transportDiagnostics.ts) | 模块内部传输归因诊断钩子：在发生 `transport` 归并错误时向 `stderr`（或测试注入收集器）输出单行只含封闭 `source`、`elapsedMs`、`bytes` 与 5xx `status` 的脱敏诊断记录 |
