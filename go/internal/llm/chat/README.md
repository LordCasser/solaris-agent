# `internal/llm/chat` — Chat Completions 流式协议适配器（Layer 2, subRank 2）

本目录实现 OpenAI 兼容 Chat Completions（`POST .../chat/completions`）流式协议适配器，与 `internal/llm/responses` 和 `internal/llm/anthropic` 严格互斥并行，仅依赖标准库、L0 `internal/errors`/`internal/util`、L1 `internal/definitions`、`internal/llm/projection` 与 `internal/llm/wire`。

## 职责边界

- **出站编码（`BuildWireInput`、`BuildWireBody`）**：严格执行 4 步 L2 管线（`StripTrailingLayer7Notices -> BuildProtocolToolIDMap -> 消息编码 -> 折叠回尾 Layer 7 通知`）；`user` 与 `compacted_context_anchor` 在 `content == ""` 且无活图片时从 `parts` 提取并拼接 `text` 块；`ResponseFormat` 原样透传 `json_object`/`text` 并尊重 `json_schema` 的显式 `strict` 布尔值（缺省 `true`）；`pushChatAssistant` 合并相邻无 `tool_calls` 助手并将 nil `content` 规范化为 `""`、跳过空助手步、按三参 `IsSameOriginModel` 剥离异源 `reasoning_content`；`role == "tool"` 活图片原地文本降级（绝不伪造 `user` 消息）；`outputLimitField` 默认 `max_completion_tokens`。
- **纯同步流解码（`ChatStreamDecoder`）**：逐帧校验 `choices`/`delta`/`reasoning_content`/`reasoning`/结构化 `content` 块与流式 `tool_calls` 组装，完整执行封闭 16 项 `InvalidStreamReasons` 守卫（`tool-call-limit`、`conflicting-tool-identity`、`incomplete-tool-call`、`duplicate-tool-id`、`disallowed-tool-call`、`legacy-function-call`、`empty-tool-stop`、`unexpected-post-terminal-output`），并在干净 EOF 统一发射 `tool_call` 与 `done` 事件。
- **薄 HTTP 入口（`Stream`）**：复用 `wire.OpenSSEResponse` 与 `wire.RunSSEStream`。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [chat.go](chat.go) | `BuildWireInput`、`BuildWireBody`、纯同步 `ChatStreamDecoder` 与 `Stream` 入口 |
