# llm：单次模型协议调用

`llm/` 负责一次模型 wire 编码、发送与流解码：核心先冻结逻辑内容，这一层只发一次并解码事件。

## 架构位置与职责边界

职责参照 [arch_example/llm](../../../arch_example/llm/README.md)。协议层不重读 timeline、不选择其他模型、不提交业务成功；重试裁决与 attempt 计量归 [core/model](../core/model/README.md)，provider 与模型目录归 [definitions](../definitions/README.md)。

父模块声明在 crate 根相邻的 [../llm.rs](../llm.rs)，本目录不含 `mod.rs`。

## 当前功能

F1 已落地：

- `Protocol` trait（`async fn stream(&self, request: Value) -> Result<ModelStream>`）是可注入的发送面：入参 `{provider, payload, secret}`，产出 delta/usage/result 事件流，失败以 [`Error`](../errors.rs) 结束。测试用它注入替身。
- `ChatCompletions` 是默认实现：OpenAI 兼容 SSE 流式协议，含请求翻译、文本/reasoning 有序 blocks、usage 归一、工具调用解码与错误分类。解析器保留既有帧格式；输出上限已换成语义正文与传输流两套独立计量（见下）。

未实现：其他协议。`estimate_input_tokens` 是唯一估算入口，F10-1 起由 [context/compaction](../core/context/compaction.rs) 的保留尾部预算检查调用；本目录不保存估算结果。

## 文件

| 文件 | 当前功能 |
|---|---|
| [`chat_completions.rs`](chat_completions.rs) | `ChatCompletions` wire 实现、`estimate_input_tokens` 输入估算（wire 输入 UTF-8 字节数除以 3）、SSE 帧解析、usage/工具调用归一、语义/传输双上限，以及 `non_sse_error` 对 2xx 非 SSE 响应体的有界分类。 |

语义正文（`content`、`reasoning_content`、工具 `arguments` 的 UTF-8 字节）与传输层读到的原始字节分开计量。语义上限是匹配模型的 `min(maxOutputTokens, contextTokens) × 4`，夹在 1–8 MiB；传输上限是 `max(4 MiB, 语义 × 8)`，封顶 64 MiB。模型条目的 `streamByteLimit`（正整数，≤ 64 MiB）只替换传输上限。超限分别是不可重试的 `model-output-too-large` 与 `model-stream-too-large`。单个 SSE 帧和未收齐残留超过 1 MiB 也是 `model-stream-too-large`。已解析的 usage 在失败前已经交给 attempt 观测，不因随后超限丢掉。匹配模型用请求里的 wire 名（`wireModelId`，否则 `id`）。

## 2xx 非 SSE 响应体

成功 SSE 与非 2xx 路径不经过这里的分类。非 2xx 仍只抽样首块 8 KiB 的 `error.code` 再交给 `response_error`（401/403 `model-auth`、429 `rate-limit` 可重试、≥500 `transport` 可重试、`context_length_exceeded`/`context_overflow` 优先于状态、其余 `invalid-request`；都不附 `details`）。

2xx 且 `content-type` 不含 `text/event-stream` 时，只读前 64 KiB（多读 1 字节判断截断，该字节不解码也不保留）。有界文本开头能解析出一个完整 JSON 值且它是 `{"error":{...}}` 时，按 `error.code`、`error.type`（同类内先 code 后 type）归类，类顺序与 `response_error` 相同；值之后的字节丢弃，不复制正文或 `message`。值必须从第一字节开始（JSON 前的空白也拒绝），与 Python `raw_decode` 同口径。没有全局宽松解析开关；`tool_calls` 缺 `type` 仍视为 function，缺 `index` 仍拒绝。

| `error.code` 或 `error.type` | 稳定码 | retryable |
| --- | --- | --- |
| `context_length_exceeded`、`context_overflow` | `context-overflow` | false |
| `authentication_error`、`permission_error`、`invalid_api_key`、`invalid_authentication`、`permission_denied`、`access_denied` | `model-auth` | false |
| `rate_limit_exceeded`、`rate_limit_error`、`rate_limit`、`too_many_requests`、`insufficient_quota`；并发冲突 `concurrency_limit`、`concurrency_limit_exceeded`、`concurrency_exceeded`、`too_many_concurrent_requests`、`concurrent_requests`、`request_concurrency_exceeded` | `rate-limit` | true |
| `server_error`、`api_error`、`internal_error`、`internal_server_error`、`bad_gateway`、`service_unavailable`、`gateway_timeout`、`upstream_error`、`overloaded`、`overloaded_error`、`engine_overloaded` | `transport` | true |
| `error.code` 为整数或纯数字串且是 401/403/429/≥500（上面的词未命中时） | 同 `response_error` | 同左 |
| 其余 `{"error":{...}}`（形状/参数类，含空对象） | `invalid-request` | false |
| 不是该形状（非 JSON、截断后无法解析、`error` 不是对象） | `invalid-stream` | false |

最后一行在协议错误上附 `details={status, code?}`：HTTP 状态，以及已读到且匹配 `^[A-Za-z0-9_.:-]{1,64}$` 的短 wire code（字符串形式的 `error`，或对象上的 `code`）。不含正文、`message` 或原始字节。可分类的错误不设 `details`。该诊断只存在于协议 [`Error`](../errors.rs) 上：attempt 记录与结果只记 `code`。

## 共同合同

- [根 openspec](../../../openspec/) · [输出正文与传输流各自有界](../../../openspec/specs/session-service/spec.md) · [generation-channel](../../../openspec/specs/generation-channel/spec.md)（Chat Completions typed reasoning 内容）

[上一级](../README.md)