# `llm/` — 内置三模型协议适配、流式解码与推理签名来源隔离

`llm/` 负责单次模型网络调用的三内置协议适配（`chat-completions`、无状态 `openai-responses`、四断点前缀缓存 `anthropic-messages`）、统一默认协议路由（`defaultProtocol`）、SSE 流式帧解析、输出与传输双字节上限控制、五项总量 Token 用量归一、多模态图文线层编码以及基于来源 `<providerId>/<modelId>` 的不透明推理签名隔离。

## 架构位置与职责边界

本模块处于最底层网络出向边界，被 [core/model/](../core/model/README.md) 调用：

- **单次请求、零重试与零持久化**：`chatCompletions`、`openaiResponses`、`anthropicMessages` 及 `defaultProtocol` 每次调用仅发起一次 `fetch` 并解析有序的 `delta`、`usage`、`result` 事件流；不读日志、不写 Journal、不隐式重试。
- **三内置协议与 Prefix KV Cache / 跨模型安全**：
  - `chat-completions`（`protocol.ts`）：支持 `toolChoice: 'none'`（保留 `tools`）、`responseFormat`、`reasoning_effort`、合成工具调用自动填充 `reasoning_content: ""`，以及对含图 `role: 'tool'` 回执在工具批次闭合后紧跟注入瞬态多模态 `user` 附件消息（零日志污染）。
  - `openai-responses`（`openaiResponses.ts`）：无状态全量输入编码（固定 `store: false`，禁用 `previous_response_id`），提取 `system` 为顶层 `instructions`，原生支持用户与工具输出图片块、`sideband` 锁定 `tools` + `tool_choice: 'none'`、结构化 `text.format` 以及五维 `Usage` 归一化。
  - `anthropic-messages`（`anthropicMessages.ts`）：默认注入 `anthropic-version: 2023-06-01`，自动管理不超过 4 个 `cache_control: { type: 'ephemeral' }` 断点（最末 `tools`、主静态 `system[0]`、最新持久闭合历史边界）；编码前先以 `while` 循环剥离尾部全部属于 `LAYER7_NOTICE_NAMES`（`task_board_notice`、`tool_changes_notice`）的成对瞬态通知再执行 BP3 定位与 `hasUnsignedTailAssistant` 判定，安放第 3 断点后再按原序折叠回末尾 `user` 消息以同时保护持久消息缓存与 Extended Thinking（`thinking.type = 'enabled'`），将 `responseFormat` 作为第 2 个未缓存 `system` 块追加以 100% 保护 `system[0]` 缓存命中，按 `thinkingBudgets` 或默认档位夹取 `thinking.budget_tokens`，并将 `input_tokens + cache_read_input_tokens + cache_creation_input_tokens` 归一化为总量 `Usage.input`。
  - **来源模型签名严格绑定**：仅当历史 `assistant` 消息保存的 `model`（`<providerId>/<modelId>`）与当前请求目标 `<providerId>/<modelId>` 完全一致时，才回传 `signature` / `redactedData` / `encryptedContent`；跨模型或跨网关切换时自动剥离不透明签名并安全省略该推理块。
- **静态 Token 估算唯一入口**：`estimateInputTokens(request)` 对文本/工具结构按 wire JSON UTF-8 字节计算 `ceil(bytes / 3)`，对多模态 `image` 块按瓦片公式（已知尺寸 `clamp(ceil(w/512)*ceil(h/512)*170 + 85, 255, 2560)`，未知尺寸 `1600`）计入预算，绝不将 Base64 字节膨胀为文本 Token。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [types.ts](types.ts) | 定义 `ProviderProtocol`、`ModelRequest`、`ModelPayload`、`ModelMessage`（含来源 `model`、多模态 `parts` 与 `synthetic?: true`）、`InputContentPart`、`StoredMessagePart`、`ModelMessagePart`、`ContentBlock`（含推理签名/加密字段）、`ModelEvent` 与 `Usage` |
| [defaultProtocol.ts](defaultProtocol.ts) | 实现 `defaultProtocol` 与 `streamDefaultProtocol`：按 `provider.type ?? 'chat-completions'` 路由至三内置流式协议适配器 |
| [protocol.ts](protocol.ts) | 实现 `chatCompletions`、`streamChatCompletions`、`estimateInputTokens`（含图片瓦片估值）、共享双上限/SSE 错误分类辅助函数及 Chat Completions 多模态编码 |
| [openaiResponses.ts](openaiResponses.ts) | 实现无状态 `openaiResponses`（`POST /responses`、`store: false`）：全量 `input` 组装、来源模型绑定的 `encrypted_content` 推理回传、SSE 事件解码与五维 `Usage` 确认 |
| [anthropicMessages.ts](anthropicMessages.ts) | 实现 `anthropicMessages`（`POST /messages`）：`<= 4` 断点 `cache_control`、严格 `user`/`assistant` 交替与 `tool_result` 前置合并、来源模型绑定的 `thinking` 签名透传/剥离及总量 `Usage` 归一化 |
| [usage.ts](usage.ts) | 定义五项用量的严格非负安全整数校验归一（`usage`）与累计折叠 |
| [transportDiagnostics.ts](transportDiagnostics.ts) | 传输归因脱敏诊断钩子：在 `transport` 错误时向 `stderr`（或测试收集器）输出仅含受控字段的单行诊断 |
