# llm：单次模型协议调用

`llm/` 负责一次模型 wire 编码、发送与流解码：核心先冻结逻辑内容，这一层只发一次并解码事件。

## 架构位置与职责边界

- 职责参照 [arch_example/llm](../../../arch_example/llm/README.md)。
- 协议层不重读 timeline、不选择其他模型、不提交业务成功；重试裁决与 attempt 计量归 [core/model](../core/model/README.md)，provider 与模型目录归 [definitions](../definitions/README.md)。

父模块声明在 crate 根相邻的 [../llm.rs](../llm.rs)，本目录不含 `mod.rs`。

## 当前功能

F1 已落地：

- `Protocol` trait（`async fn stream(&self, request: Value) -> Result<ModelStream>`）是可注入的发送面：入参 `{provider, payload, secret}`，产出 delta/usage/result 事件流，失败以 [`Error`](../errors.rs) 结束。测试用它注入替身。
- `ChatCompletions` 是默认实现：`OpenAI` 兼容 SSE 流式协议，含请求翻译、文本/reasoning 有序 blocks、usage 归一、工具调用解码、流内 `error` 帧分类与错误诊断。解析器保留既有帧格式；输出上限已换成语义正文与传输流两套独立计量（见下）。

未实现：其他协议。`estimate_input_tokens` 是唯一估算入口，F10-1 起由 [context/compaction](../core/context/compaction.rs) 的保留尾部预算检查调用；本目录不保存估算结果。

## 文件

文件 | 当前功能

- [`chat_completions.rs`](chat_completions.rs)
  - `ChatCompletions` wire 实现、`estimate_input_tokens` 输入估算（wire 输入 UTF-8 字节数除以 3）、SSE 帧解析、usage/工具调用归一、语义/传输双上限、流内 `error` 帧分类与 `token-only` `upstream` 诊断，以及 `non_sse_error` 对 2xx 非 SSE 响应体的有界分类。
  - 客户端不跟随重定向，也不使用环境代理：归因描述到上游的这一跳。
  - 每条 `transport` 归并各发一条归因。
- [`transport_diagnostics.rs`](transport_diagnostics.rs)
  - 模块内 seam。
  - 默认把一行有界 JSON 写到 stderr（文件描述符 2）；`install_transport_diagnostics` 替换该写入，`None` 恢复。
  - 不从 crate 根导出。
  - 事件只有 `source`（七类之一）、`elapsedMs`，以及可得的 `bytes` 和仅 5xx 来源的 `status`。

- 语义正文（`content`、`reasoning_content`、工具 `arguments` 的 UTF-8 字节）与传输层读到的原始字节分开计量。
- 语义上限是匹配模型的 `min(maxOutputTokens, contextTokens) × 4`，夹在 1–8 MiB；传输上限是 `max(4 MiB, 语义 × 8)`，封顶 64 MiB。
- 模型条目的 `streamByteLimit`（正整数，≤ 64 MiB）只替换传输上限。
- 超限分别是不可重试的 `model-output-too-large` 与 `model-stream-too-large`。
- 单个 SSE 帧和未收齐残留超过 1 MiB 也是 `model-stream-too-large`。
- 已解析的 usage 在失败前已经交给 attempt 观测，不因随后超限丢掉。
- 匹配模型用请求里的 wire 名（`wireModelId`，否则 `id`）。

`finish_reason` 在流结束时归一：`stop` → `stop`，`tool_calls` / `function_call` → `tools`，`length` → `length`。完整工具调用只在归一结果不是 `length` 时收集（id、name 均非空且 id 不重复）。`length` 丢弃已见到的调用片段，不把截断当普通成功，也不据此派发。

- 每个 choice 的 `delta` 只接受缺省、`null` 或对象；其余形状（字符串、数字、布尔、数组）是不可重试的 `invalid-stream`，不交出正文或调用。
- 缺省与 `null` 是空增量。
- 判据与 Python `chat_completions.py`、`TypeScript` `protocol.ts` 同一句：非 null 且非对象即拒绝——否则畸形帧会被当成「没有增量」而让这一轮**成功结束**。

- `stop` 与至少一个通过上述结构校验的完整调用同时出现时，协议层把该轮次收成 `tools`，随后与 `finish_reason: tool_calls` 走同一条结果路径：结果的 `stop` 是 `tools`，并交出原顺序的 `toolCalls`。
- 结构不完整（调用 id 或 name 为空、id 重复）仍是不可重试的 `invalid-stream`，不交出调用。
- 旧式 `function_call` 在非 `length` 时仍按原规则拒绝。

## 流内 `error` 帧

SSE 帧里 `error` 为真时整帧失败，不再读该帧的 `choices`：该帧的 delta 不进入正文、blocks 或语义字节预算，之前已交出的 usage 保留。只有对象形状的 `error` 参与分类；为真但不是对象（字符串、数组、数字、布尔等）时是不可重试的 `model-error`，不附诊断。空对象同样是 `model-error`。

- 对象按 `error.code`、`error.type` 查 [`TOKEN_CLASSES`](chat_completions.rs)（同类内先 code 后 type，类顺序同 `response_error`：context → 401/403 → 429 → ≥500；`api_error` 单独落在最后的 `model-error` 桶）。
- 词未命中时，`error.code` 为整数或纯数字串且是 401/403/429/≥500 则走 `response_error(embedded, None)`。
- 其余未命中 token 是不可重试的 `model-error`，不是非 SSE 的 `invalid-request`。

`api_error` 单独成不可重试桶：上游既用它表示瞬时故障，也用它表示确定性失败（例如 reasoning 吃光输出预算），标成可重试会让宿主退避重试稳定复现，因此它不在 `transport` 桶。落到 `model-error` 的帧只保留受控 token：

```json
{"upstream": {"type": "api_error"}}
```

- `type` 只取 `error.type`，且仅当匹配 `^[A-Za-z0-9_.:-]{1,64}$` 才写；非法或缺失时整块省略，不写 `{"upstream":{}}`。
- `upstream` 只有 `type` 一个键：不复制 `error.message`、正文、嵌套字段、`status` 或原始字节。上游散文可能回显请求正文片段，512 字节截断不是脱敏，分类也从不读它，因此它不进入持久事实（根合同「上游错误类型是有界的唯一例外」）。
- 受控 ASCII token 结构上不携带会话材料，所以持久化这条诊断的记录不触发材料 `read` 授权；`details` 出现任何其它键或形状仍按受限材料处理。

- 已归入 context/auth/429/≥500 桶的帧不附 `details`。
- 自然语言不参与分类，也不改变 `retryable`。
- 诊断随协议 [`Error`](../errors.rs) 到执行链：同一 `details` 经 `core::model::attempt::public_diagnostics` 写入失败 attempt 与终态（见 [core/model/README](../core/model/README.md)），公开面的 `retryable` 另行按 `code` 派生。

## 2xx 非 SSE 响应体

- 成功 SSE 与非 2xx 路径不经过这里的分类。
- 非 2xx 仍只抽样首块 8 KiB 的 `error.code` 再交给 `response_error`（401/403 `model-auth`、429 `rate-limit` 可重试、≥500 `transport` 可重试、`context_length_exceeded`/`context_overflow` 优先于状态、其余 `invalid-request`；都不附 `details`）。

- 2xx 且 `content-type` 不含 `text/event-stream` 时，只读前 64 KiB（多读 1 字节判断截断，该字节不解码也不保留）。
- 有界文本开头能解析出一个完整 JSON 值且它是 `{"error":{...}}` 时，按 `error.code`、`error.type`（同类内先 code 后 type）归类，类顺序与 `response_error` 相同；值之后的字节丢弃，不复制正文或 `message`。
- 值必须从第一字节开始（JSON 前的空白也拒绝），与 Python `raw_decode` 同口径。
- 没有全局宽松解析开关；`tool_calls` 缺 `type` 仍视为 function，缺 `index` 仍拒绝。

下表同时用于 2xx 非 SSE 的 `{"error":{...}}` 与流内 `error` 帧；最后两行的落点只在非 SSE 路径成立，流内未命中 token 与非对象 `error` 都是 `model-error`。

| `error.code` 或 `error.type` | 稳定码 | retryable |
| --- | --- | --- |
| `context_length_exceeded`、`context_overflow` | `context-overflow` | false |
| `authentication_error`、`permission_error`、`invalid_api_key`、`invalid_authentication`、`permission_denied`、`access_denied` | `model-auth` | false |
| `rate_limit_exceeded`、`rate_limit_error`、`rate_limit`、`too_many_requests`、`insufficient_quota`；并发冲突 `concurrency_limit`、`concurrency_limit_exceeded`、`concurrency_exceeded`、`too_many_concurrent_requests`、`concurrent_requests`、`request_concurrency_exceeded` | `rate-limit` | true |
| `server_error`、`internal_error`、`internal_server_error`、`bad_gateway`、`service_unavailable`、`gateway_timeout`、`upstream_error`、`overloaded`、`overloaded_error`、`engine_overloaded` | `transport` | true |
| `api_error` | `model-error` | false |
| `error.code` 为整数或纯数字串且是 401/403/429/≥500（上面的词未命中时） | 同 `response_error` | 同左 |
| 其余 `{"error":{...}}`（形状/参数类，含空对象；非 SSE） | `invalid-request` | false |
| 不是该形状（非 JSON、截断后无法解析、`error` 不是对象；非 SSE） | `invalid-stream` | false |

- 2xx 非 SSE 的最后一行在协议错误上附私有 `details={status, code?}`：
  - HTTP 状态，以及已读到且匹配 `^[A-Za-z0-9_.:-]{1,64}$` 的短 wire code（字符串形式的 `error`，或对象上的 `code`）。
  - 不含正文、`message` 或原始字节。
  - 非 SSE 可分类的错误不设 `details`；流内 `model-error` 的诊断只按上一节的 `token-only` `upstream` 形状。
  - 这个 `{status, code?}` 描述的是本 SDK 如何读到一个响应体，不是上游诊断，因此 `public_diagnostics` 不把它写进 attempt 或终态记录。

## 传输失败归因

- 语言内，不改上表，不进 crate 根，不进共同合同。
- `{code:"transport"}` 仍是同一公开码。
- 每条实际归并恰好打一行进程日志，供容器采集。
- 默认写 stderr（文件描述符 2，不经过测试框架的捕获缓冲）；模块内 `install_transport_diagnostics` 可替换该写入，传入 `None` 恢复 stderr。
- 该 seam 不从 crate 根导出。
- 写入失败和 sink panic 被吞掉，不改 attempt、usage、终态或是否重发。

| 归并 | `source` | `status` |
| --- | --- | --- |
| 发送期异常，含客户端构建失败（取消与 deadline 丢掉在途 future，不记） | `send-exception` | 无 |
| 真实 HTTP 响应 ≥500，且未被错误体 `error.code` 先归成 `context-overflow` | `http-response-5xx` | 仅 500–599 |
| SSE `error` 帧命中 transport 词表（该帧仍无 `details`；原 token 不写出） | `sse-error-token` | 无 |
| SSE `error` 对象内嵌数值 5xx（不是传输层 HTTP 状态） | `sse-embedded-status` | 仅 500–599 |
| HTTP 200 非 SSE 正文命中 transport 词表 | `non-sse-error-token` | 无 |
| HTTP 200 非 SSE 正文内嵌数值 5xx | `non-sse-embedded-status` | 仅 500–599 |
| 读流失败：块读取错误、SSE 帧不是 UTF-8、流末残留不是 UTF-8（不带异常类名或 `error.to_string()`） | `stream-read-exception` | 无 |

- 单行 JSON 只有 `source`、`elapsedMs`（自本次发送起）、`bytes`（仅协议层已有计数可得时）和 `status`（仅上表三行，且只为 500–599 的整数）。
- 只有 `http-response-5xx` 表示真实传输层 5xx。
- 不含响应体、帧原文、`error.message`、异常栈、URL/query、header、凭证、token 原文或异常类名。
- 非 transport、主动取消与 deadline 不打。
- 2xx 非 SSE 取样时的读失败仍按已读到的字节分类，不算读流异常。
- 并发请求只能看见阶段，事件没有请求身份。

流内帧未命中词表时仍只写既有 `details.upstream`（含 `type`），诊断层不另造词表，也不把 `message` 抄进事件；这种帧不是 `transport`，因此不发归因。事件不进 `Error`、attempt 或 Journal，`retryable` 仍按公开表派生。

## 共同合同

- [根 openspec](../../../openspec/) ·
  - [输出正文与传输流各自有界](../../../openspec/specs/session-service/spec.md) ·
  - [generation-channel](../../../openspec/specs/generation-channel/spec.md)（Chat Completions typed reasoning 内容） ·
  - [tool-conversations](../../../openspec/specs/tool-conversations/spec.md)（工具派发以协议适配层接纳并归一化的轮次为依据）

[上一级](../README.md)