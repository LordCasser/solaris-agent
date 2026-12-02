# `llm/` — 内置三模型线协议适配、流式解码与 L2 单次尝试原语

`llm/` 负责单次模型网络调用的三内置协议适配（`chat-completions`、无状态 `openai-responses`、四断点前缀缓存 `anthropic-messages`）、统一默认协议路由（`defaultProtocol`）、SSE 流式帧解析、输出与传输双字节上限控制、五项总量 Token 用量归一、多模态图文线层编码、来源 `<providerId>/<modelId>` 推理签名隔离，以及单次流式尝试执行原语（`attempt.ts`）。

## 架构位置与职责边界

本模块处于 **L2** 网络出向边界，仅依赖 L0（[errors/](../errors/README.md)、[util/](../util/README.md)）与 L1（[definitions/](../definitions/README.md)），被 L4 [runtime/](../runtime/README.md) 与 L5 [observation/](../observation/README.md) / [session/](../session/README.md) 调用：

- **单次请求、零重试与零持久化**：三内置协议及 `runAttempt` 每次调用仅执行单次 `fetch` 流并产出 `delta` / `usage` / `result` 事件与不可变 `AttemptRecord`；通过 TypeScript 结构类型接口 `AttemptRequest` 与可选 `outbound` 投影回调与 L4 解耦，不读日志、不写 Journal、不隐式重试。
- **三内置协议与 Prefix KV Cache / 跨模型安全**：
  - `chat-completions`（`protocol.ts`）：支持 `toolChoice: 'none'`（保留 `tools`）、`responseFormat`、`reasoning_effort`、合成工具调用自动填充 `reasoning_content: ""`，以及对含图 `role: 'tool'` 回执按 `formatChatToolOmittedImages` 生成 `[Image omitted in chat-completions tool result: ...]` 文本占位符。
  - `openai-responses`（`openaiResponses.ts`）：无状态全量输入编码（固定 `store: false`，禁用 `previous_response_id`），提取 `system` 为顶层 `instructions`；无损双向解码/回放 `reasoning_text`（`content`，含无 `encrypted_content` 的 DeepSeek 风格推理流与混合 `summary`+`content`）及官方 `summary_text`（`summary` + `encrypted_content`，绝不泄露 `content`），支持 `response.completed` / `response.incomplete` 中 `response.output` 回退提取；对非 `'none'` 的 `effort` 附带 `reasoning: { effort, summary: 'auto' }` 与 `include: ['reasoning.encrypted_content']`，对 `effort === 'none'` 仅发送 `reasoning: { effort: 'none' }`；在出站层剥离尾部全部 `LAYER7_NOTICE_NAMES` 合成对并折叠至尾 `user` 消息，将其余 `synthetic: true` 工具对投影为结构化 `user` 项（`compacted_context_anchor` 原样透传、其余封装为 `<runtime_event>` 并保留 `input_image`），零未声明 `function_call`、零伪造推理项、不修改持久日志；仅在 `tools` 非空时发送 `tool_choice`，并在 `toolChoice === 'none'` 收到 `function_call` 时以 `ModelError('invalid-stream')` 拒绝；原生支持用户与工具输出图片块及五维 `Usage` 归一化。
  - `anthropic-messages`（`anthropicMessages.ts`）：默认注入 `anthropic-version: 2023-06-01`，管理 `<= 4` 个 `cache_control: { type: 'ephemeral' }` 断点；编码前以 `while` 循环剥离尾部全部属于 `LAYER7_NOTICE_NAMES` 的成对瞬态通知再执行 BP3 定位与 `hasUnsignedTailAssistant` 判定，安放 BP3 后再按原序折叠回尾 `user` 消息；将 `responseFormat` 作为独立未缓存 `system` 块追加以保护 `system[0]` 缓存命中，并归一化总量 `Usage.input`。
  - **来源模型签名绑定**：仅当历史 `assistant` 消息保存的 `model` 与当前目标 `<providerId>/<modelId>` 完全一致时才透传 `signature` / `redactedData` / `encryptedContent` / `reasoningId` / `reasoningFormat` / `reasoningSummary`；跨模型或跨网关切换时由 L4 上下文投影与 L2 适配器自动剥离并安全省略。
- **静态 Token 估算唯一入口**：`estimateInputTokens(request)` 对文本/工具结构按 wire JSON UTF-8 字节计算 `ceil(bytes / 3)`，对多模态 `image` 块按瓦片公式计入预算，绝不将 Base64 字节膨胀为文本 Token。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [types.ts](types.ts) | 定义 `ProviderProtocol`、`ModelRequest`、`ModelPayload`、`ModelMessage`、`ModelTool`、`ModelEvent` 与 `ModelResult`，并向下重导出 [definitions/content.ts](../definitions/content.ts) 的共享内容/用量类型 |
| [defaultProtocol.ts](defaultProtocol.ts) | 实现 `defaultProtocol` 与 `streamDefaultProtocol`：按 `provider.type ?? 'chat-completions'` 路由至三内置流式协议适配器 |
| [protocol.ts](protocol.ts) | 实现 `chatCompletions`、`streamChatCompletions`、`estimateInputTokens`（含图片瓦片估值）、共享双上限/SSE 错误分类辅助函数及 Chat Completions 多模态编码（含工具回执图片占位降级） |
| [openaiResponses.ts](openaiResponses.ts) | 实现无状态 `openaiResponses`（`POST /responses`、`store: false`）：全量 `input` 组装、Layer 7 与 `synthetic: true` 合成对的 `user` 项投影、来源模型绑定的 `reasoning_text` (`content`) 与 `summary_text` (`encrypted_content`) 双向无损编解码、`effort`/`include`/`tool_choice` 规范与 `response.output` 回退提取、SSE 事件解码及五维 `Usage` 确认 |
| [anthropicMessages.ts](anthropicMessages.ts) | 实现 `anthropicMessages`（`POST /messages`）：`<= 4` 断点 `cache_control`、尾部多条 Layer 7 通知剥离/折叠、来源模型绑定的 `thinking` 签名透传/剥离及总量 `Usage` 归一化 |
| [attempt.ts](attempt.ts) | 实现 L2 单次模型尝试执行原语（`runAttempt`、`AttemptRequest`、`AttemptBounds`、`AttemptAborted`、`AttemptObservation`、`createStreamIdleWatchdog`、`isAdoptableSchedulingReply`、`reasoning` 块含 `reasoningFormat`/`reasoningSummary` 白名单校验与 `pendingAttempt`/`succeededAttempt`/`failedAttempt`/`stoppedUnknownAttempt`） |
| [usage.ts](usage.ts) | 定义五项用量的严格非负安全整数校验归一（`usage`）与累计折叠 |
| [transportDiagnostics.ts](transportDiagnostics.ts) | 传输归因脱敏诊断钩子：在 `transport` 错误时向 `stderr`（或测试收集器）输出仅含受控字段的单行 JSON 诊断 |
