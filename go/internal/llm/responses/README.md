# `internal/llm/responses` — 无状态 OpenAI Responses 流式协议适配器（Layer 2, subRank 2）

本目录实现无状态 OpenAI Responses（`POST .../responses`，`store: false`）流式协议适配器，与 `internal/llm/chat` 和 `internal/llm/anthropic` 严格互斥并行，仅依赖标准库、L0 `internal/errors`/`internal/util`、L1 `internal/definitions`、`internal/llm/projection` 与 `internal/llm/wire`。

## 职责边界

- **出站编码（`BuildWireBody`）**：强制 `"store": false`；`outputLimitField` 默认 `max_output_tokens`；全部 `type: "function"` 工具对象显式声明 `"strict": false`（避免 OpenAI Responses API 省略 `strict` 时默认启用强约束解码导致可选参数工具与 `search_tools` 互斥 Schema 死锁）；`reasoning.effort != "none"` 自动携带 `summary: "auto"` 与 `include: ["reasoning.encrypted_content"]`，`effort == "none"` 仅发 `{"effort":"none"}`；`ResponseFormat` 支持 `json_object`/`text`（输出 `text.format.type`）并尊重 `json_schema` 显式 `strict` 布尔值（缺省 `true`）；按 4 步管线剥离尾部 Layer 7 通知并将 `role == "event"`（`compacted_context_anchor` 原文透传，其余 `<runtime_event>` + 活 `input_image`，绝不发 `meta`）合并入相邻 `user` 输入项；按三参 `IsSameOriginModel` 门控双轨 `reasoningFormat == "content"`（`content: [{"type":"reasoning_text", ...}]`，仅在存在 `encryptedContent` 时携带 `id`）与官方 `summary`（仅带 `encrypted_content`，绝不发 `content`）；阻断无后续 `message`/`function_call` 的孤立 `encrypted_content` 推理项并跳过空 `output_text`。
- **纯同步流解码（`ResponsesStreamDecoder`）**：按 `output_index` 有序聚合 `ReasoningAccum` 与 `CallAccum`，解码 `response.output_item.{added,done}`、`response.reasoning_summary_text.{delta,done}`、`response.reasoning_text.{delta,done}`、`response.output_text.{delta,done}`、`response.content_part.{added,done}`、`response.function_call_arguments.{delta,done}` 与 `response.{completed,incomplete,failed}`（`response.completed` 的 `function_call` 按 `itemIDToIdx -> callID/itemID 扫描 -> 索引槽位兼容匹配` 精确对齐），完整落实封闭 `InvalidStreamReasons` 与五维 `finalFields`。
- **薄 HTTP 入口（`Stream`）**：复用 `wire.OpenSSEResponse` 与 `wire.RunSSEStream`。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [responses.go](responses.go) | `BuildWireBody`、纯同步 `ResponsesStreamDecoder` 与 `Stream` 入口 |
