# `internal/llm/anthropic` — Anthropic Messages 流式协议适配器（Layer 2, subRank 2）

本目录实现 Anthropic Messages（`POST .../messages`）流式协议适配器，与 `internal/llm/chat` 和 `internal/llm/responses` 严格互斥并行，仅依赖标准库、L0 `internal/errors`/`internal/util`、L1 `internal/definitions`、`internal/llm/projection` 与 `internal/llm/wire`。

## 职责边界

- **出站编码（`BuildWireBody`）**：`outputLimitField` 默认 `max_tokens`，默认注入 `anthropic-version: 2023-06-01` 头；无条件先剥离全部尾部 Layer 7 通知再计算 Breakpoint 3 与 `last_pure_user_idx`（再按原顺序折叠回尾 `user` 消息）；跳过空助手步（不伪造 `" "` 占位块）；维护 `cache_control: {"type": "ephemeral"}` 确定性断点（工具尾、主 `system[0]`、倒数第二条持久消息最后一个非 thinking 块，`<= 4` 断点，且 `responseFormat` 置于未缓存的次级 `system` 块）；严格维持 `last_pure_user_idx` 规则（独立 `role == "event"` 刷新 `last_pure_user_idx`，紧随 `role == "tool"` 合并进含 `tool_result` 消息的 `route_handoff` 等绝不刷新）；`[Conversation context]` 垫片与 `emittedAsstSigned` 保持严格 1-to-1 对齐；按三参 `IsSameOriginModel` 剥离异源 thinking 签名；`tool_use.input` 经 `SanitizeWireToolArgumentsAny` 保证为合法 JSON 对象（绝不将非法非空参数静默折叠为 `{}`）；支持 Extended Thinking（`thinking: {"type": "enabled", "budget_tokens": ...}`）。
- **纯同步流解码（`AnthropicStreamDecoder`）**：解码 `message_start`、`content_block_{start,delta,stop}`（`text`、`thinking` 在 `start` 立即占位保序避免重排至 `text` 之后、`signature_delta`、`redacted_thinking`、`tool_use`）、`message_delta`、`message_stop`（先发射已确认的 `EventUsage`/`FinalFields` 再执行 `disallowTools` 拦截）、`ping` 与 `error`，落实总输入语义五维用量（`input = input_tokens + cache_read + cache_creation`）与封闭 `InvalidStreamReasons`。
- **薄 HTTP 入口（`Stream`）**：复用 `wire.OpenSSEResponse` 与 `wire.RunSSEStream`。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [anthropic.go](anthropic.go) | `BuildWireBody`、纯同步 `AnthropicStreamDecoder` 与 `Stream` 入口 |
