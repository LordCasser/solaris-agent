# `llm/` 模块

位于 L2（出向模型协议适配层），默认零第三方依赖，仅在真实网络流式调用时按需导入可选 `aiohttp`；向上层执行引擎与旁路采样提供三协议流式适配器与单次模型尝试驱动。

## 文件说明

- `__init__.py`：导出 `ChatCompletions`、`OpenAIResponses`、`AnthropicMessages`、`DefaultProtocol`、`estimate_input_tokens` 与 `run_model_attempt`。
- `attempt.py`：单次模型尝试流式执行器 `run_model_attempt`（实施 `streamIdleTimeoutMs` 看门狗、`usage` 与协议确认 `finalFields` 累积透传、`stop == "tools"` 非空调用校验及流终结资源清理）。
- `default_protocol.py`：按 `provider.get("type", "chat-completions")` 统一分发至三种内置流式协议适配器的默认路由器 `DefaultProtocol`。
- `chat_completions.py`：OpenAI 兼容 Chat Completions 流式协议实现 `ChatCompletions`；支持多模态 `image_url` 用户消息与 `role: "tool"` 含图回执原位确定性文本占位说明（绝不伪造 `role: "user"`）、视觉瓦片公式 `estimate_input_tokens`、`synthetic: True` 工具调用助手 `reasoning_content: ""` 补全、`tool_choice`、`response_format` 与 `reasoning_effort`。
- `openai_responses.py`：无状态 OpenAI `/responses` 流式协议适配器 `OpenAIResponses`（`store: False`、顶层 `instructions`、`input` 数组多模态输入与工具回执、按 `output_index` 无损解码全部推理 SSE 事件与 `response.output_item.done`/`response.completed`/`response.incomplete` 回退并规范落盘 `reasoningId`/`reasoningFormat`/`reasoningSummary`/`encryptedContent`、严格同源 `model` 校验的 `reasoningFormat == "content"` 与官方 OpenAI `encrypted_content` + `id` 分支回放、仅在线路层剥离并折叠尾部 `LAYER7_NOTICE_NAMES` 通知及投影全部 `synthetic: True` 工具对为 `<runtime_event>`/`compacted_context_anchor` 原始多模态用户块而不修改持久化日志、`reasoningEffort == "none"` 省略 `summary`/`include`、`sideband` 锁定 `tools` + `tool_choice: "none"` 及五维 `Usage` 归一化）。
- `anthropic_messages.py`：Anthropic `/messages` 流式协议适配器 `AnthropicMessages`（默认 `anthropic-version: 2023-06-01`、`messages[0].role == "user"` 兜底、在构建消息前用循环剥离全部连续尾部瞬态 `LAYER7_NOTICE_NAMES`（`task_board_notice`、`tool_changes_notice`）合成对，确保不禁用有签名 Extended Thinking 且 Breakpoint #3 恒定锚定在耐久性前缀后再按序折叠回尾部 `user` 文本块、含 `max: 32768` 的统一 `thinking.budget_tokens` 钳位、尾部存在真实无签名 `assistant` 步时自动降级省略 `thinking`、自动管理最多 4 个 `cache_control: {"type": "ephemeral"}` 断点、严格同源 `signature`/`redactedData` 保留、连续 `tool_result` 合并及总量 `Usage.input` 归一化）。
- `transport_diagnostics.py`：无敏感材料泄漏的受限传输诊断辅助（`install_transport_diagnostics`、`emit_transport_diagnostic`）。
