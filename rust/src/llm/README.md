# `llm/` — 出向模型协议适配与流式解码

`llm/` 负责单次模型网络调用的协议编码、HTTP 发送、SSE 流式帧解析、语义与传输双字节上限控制、五项 Token 用量归一以及上游错误分类。

## 架构位置与职责边界

本目录的父模块声明位于 [../llm.rs](../llm.rs)。本模块处于最底层的网络出向边界，被 [core/model/](../core/model/README.md) 调用：

- **可注入 `Protocol` trait 与公开 `DefaultProtocol`**：`Protocol` trait（`async fn stream(&self, request: Value) -> Result<ModelStream>`）接收 `{provider, payload, secret}` 并产出 `delta`、`usage`、`result` 事件流，支持在测试中注入可控替身或用装饰器包装公开导出的 `DefaultProtocol`（按 `provider.type` 路由至内置三协议适配器）。未注入自定义 `Protocol` 时 SDK 直接调用私有 `stream_selected`。
- **单次请求、零重试与零持久化**：默认实现 `ChatCompletions` 每次调用仅发起一次 HTTP 请求（不跟随重定向、不使用环境代理），不读会话历史、不写 Journal 日志，也不在协议层内部隐式重试。
- **静态 Token 估算唯一入口**：`estimate_input_tokens` 按协议层实际待发送的 wire JSON UTF-8 字节数除以 3 向上取整（`ceil(bytes / 3)`），供请求冻结、阻塞压缩与 `ask` 预算检查共同调用。

## 核心能力

1. **Chat Completions 流式解码与工具调用组装（`chat_completions.rs`）**：
   - 将冻结的逻辑消息（含多轮历史助手消息的 `reasoning_content` 与工具配对）和工具 JSON Schema 编码为 OpenAI 兼容 Chat Completions 流式请求（附加 `stream: true` 与 `stream_options: { include_usage: true }`）。
   - 依据已校验的 Provider 声明，POST 到 `endpoint.url` 或在 `baseUrl` 后附加 `chat/completions`。通过 URL 查询参数 API 编码 `endpoint.query`，附加已通过冲突校验的 `endpoint.headers`。本次解析出的密钥使用 Bearer 认证，或原样写入 `auth.header` 指定的头（缺省 `x-api-key`）。见[共同网关合同](../../../openspec/specs/model-catalog/spec.md#requirement-chat-completions-网关配置)。
   - 按序解析 SSE 数据帧，产出文本与推理增量（`delta`），按 `index` 拼装分片 `tool_calls`，并在流结束时归一化 `finish_reason`（若 `stop` 与至少一个结构完整的工具调用同时出现，自动将停止原因归一化为 `tools`；若为 `length` 则丢弃半截工具调用片段）。
2. **语义输出与传输流双字节上限**：
   - **语义字节上限**：解码后的 `content`、`reasoning_content` 与工具 `arguments` UTF-8 字节总和受所选目录项的 `min(maxOutputTokens, contextTokens) × 4`（夹取在 1 MiB 至 8 MiB）限制，超限立即返回不可重试的 `model-output-too-large`。
   - **传输流字节上限**：底层读取的原始网络字节总数受 `max(4 MiB, 语义上限 × 8)`（封顶 64 MiB，或由该目录项的 `streamByteLimit` 覆盖）限制，且单个 SSE 帧不得超过 1 MiB；超限立即返回不可重试的 `model-stream-too-large`。SDK 路径使用调用方传入的目录项，不按 wire 名取第一条。crate 内直调 `ChatCompletions::stream` 仍按 wire 名匹配：恰好一条时用该项，多条以 `invalid-model` 拒绝，没有命中时退回 payload 的输出上限。请求体里的 `model` 始终是 `payload.model` 原值。
3. **五项 Token 用量归一与跨语言一致的错误分类**：
   - 将 `usage` 事件归一化为 `input`、`output`、`cacheRead`、`cacheWrite`、`reasoning` 与 `finalFields`（遇到负数、非整数、超精度或未知字段报 `invalid-usage`）。
   - 依据 HTTP 状态码、2xx 非 SSE 响应体前 64 KiB JSON 错误对象以及 SSE 流内 `error` 帧，将失败统一归类为 `context-overflow`、`model-auth`、`rate-limit`（可重试）、`transport`（可重试）、`invalid-request`、`invalid-stream`、`model-error` 等稳定码；持久落盘前由 `core/model` 的 `public_diagnostics` 仅保留合规 `upstream.type` token，剥离自由文本。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../llm.rs](../llm.rs) | 父模块声明，定义并导出 `Protocol` trait、`DefaultProtocol`（支持三协议自动路由的可组合默认协议实现）、`ModelStream` 及按 `provider.type` 分发的内部 `stream_selected` |
| [chat_completions.rs](chat_completions.rs) | 按 Provider 网关配置组装并发送 Chat Completions 流式请求（用户消息使用 `image_url`，工具回执图片原位文本占位降级而严禁伪造 `role: "user"` 消息），处理 SSE 帧、双字节上限、五项 Token 用量归一和错误分类，并提供含视觉瓦片核算的 `estimate_input_tokens` |
| [openai_responses.rs](openai_responses.rs) | 无状态 OpenAI Responses（`POST .../responses`，`store: false`，禁用 `previous_response_id`）流式适配器，支持多模态图文、同来源模型 `encrypted_content` 推理回传/跨模型剥离、`sideband` 锁定 `tools` + `tool_choice: "none"` 及五维 `Usage` 归一化 |
| [anthropic_messages.rs](anthropic_messages.rs) | Anthropic Messages（`POST .../messages`）流式适配器，保证 `messages[0].role === "user"`，在构造持久消息前以 `while` 循环剥离末尾全部 `LAYER7_NOTICE_NAMES`（`task_board_notice` + `tool_changes_notice`）合成对并在 Breakpoint 3 之后按原序折叠回末尾 `user` 消息以 100% 保持 Extended Thinking（`thinking.type = "enabled"`）与第 3 个 `cache_control: {"type": "ephemeral"}` 断点，支持同来源模型 `signature`/`redactedData` 透传/跨模型剥离及总量语义 `Usage` 归一化 |
| [transport_diagnostics.rs](transport_diagnostics.rs) | 模块内部传输归因诊断钩子：在发生 `transport` 归并错误时向文件描述符 2（`stderr`）或测试替换 sink 输出单行只含封闭 `source`、`elapsedMs`、`bytes` 与 5xx `status` 的脱敏 JSON 记录 |
