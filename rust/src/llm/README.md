# `llm/` — 模型流式协议适配与单次尝试看门狗（L2）

本目录位于 L2 协议层（父模块 [../llm.rs](../llm.rs)，`pub mod llm`），向下仅依赖 L0 `errors` 与 L1 `definitions`，绝不反向依赖 `surface/`、`runtime/`、`session/` 或 `server/`。

## 职责边界

- **可注入 `Protocol` trait 与公开 `DefaultProtocol`**：接收 `{provider, payload, secret}` 并产出 `ModelStream`（`delta`/`usage`/`result` 事件流）；无状态 `DefaultProtocol` 按 `provider.type` 分发到内置三协议适配器，支持宿主以自定义 `Protocol` 装饰器包装。
- **单次流式尝试，零重试与零持久化**：`attempt.rs` 负责单次流的连接/读取 `streamIdleTimeoutMs` 看门狗与严格终态校验，不读会话历史、不写 `Journal`；重试策略与 attempt 持久化归 L4 [../runtime/execution/](../runtime/execution/README.md) 与 [../runtime/sideband.rs](../runtime/sideband.rs)。
- **静态 Token 估算唯一入口**：`estimate_input_tokens` 与 `estimate_image_part_tokens` 供请求冻结、压缩水位和观测视图共享。

## 子目录说明

- [chat_completions/](chat_completions/README.md)：Chat Completions 适配器 `#[cfg(test)]` 单元测试模块（`tests.rs`）

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../llm.rs](../llm.rs) | 父模块声明，公开 `Protocol` trait、`DefaultProtocol`、`ModelStream`、内部 `stream_selected` 路由及 L2 同来源模型校验助手（`active_model_key`/`is_same_origin_model`） |
| [attempt.rs](attempt.rs) | 单次模型流尝试 `run_model_attempt` 与 `AttemptOutcome`：驱动 `Protocol::stream` 或 `stream_selected`，实施连接与帧间 `streamIdleTimeoutMs` 看门狗、聚合五维 `usage` 与协议已确认用量字段列表 `final_fields` 并校验终态 `stop`/`toolCalls` 完整性 |
| [chat_completions.rs](chat_completions.rs) | OpenAI 兼容 Chat Completions 流式适配器（多模态用户消息、SSE 分片组装、双字节上限、五维用量归一、错误分类）与静态 Token 估算（`DEFAULT_VISION_FALLBACK_TOKENS = 1_600`） |
| [openai_responses.rs](openai_responses.rs) | 无状态 OpenAI Responses（`store: false`）流式适配器：支持 `reasoning_text`（`content`）与 `summary_text`（`summary` + `encrypted_content`）双轨无损往返、按 `output_index` 独立追踪多推理项与 `.done`/`response.completed` 回退、`include: ["reasoning.encrypted_content"]`（`effort == "none"` 省略 `summary`/`include`）、L2 同来源隔离与非空助手 `output_text`、Layer 7 尾通知及全部 `synthetic: true` 合成工具对（含多模态 `tool_scheduling_results` 与 `compacted_context_anchor`）线级投影至 `user` 输入项（不改写持久化日志）、多模态图文与 `sideband` 双模式 |
| [anthropic_messages.rs](anthropic_messages.rs) | Anthropic Messages 流式适配器，在构造持久消息与 Breakpoint 3 前 `while` 循环剥离末尾全部 `LAYER7_NOTICE_NAMES` 并折叠回末尾 `user` 消息，按 L2 同来源模型隔离 `thinking`/`redacted_thinking` 回传（含空 `redactedData` 守卫）保持 Extended Thinking 与前缀缓存稳定 |
| [transport_diagnostics.rs](transport_diagnostics.rs) | 内部传输归因诊断钩子：在 `transport` 归并错误时输出脱敏单行 JSON 诊断记录 |
