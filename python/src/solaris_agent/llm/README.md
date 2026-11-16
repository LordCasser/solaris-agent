# llm:单次模型协议调用

## 用途:

单次模型 wire 编码、发送与流解码,以及输入 token 估算。

## 架构位置与职责边界:

核心先冻结逻辑内容,协议层只负责一次发送与解码——不重读 timeline、不选择其他模型、不提交业务成功;重试由 core/model 裁决;provider 与模型目录属于 definitions。职责详情见 [arch_example/llm](../../../../arch_example/llm/README.md)。

## 当前功能:

- `ChatCompletions`(OpenAI 兼容 SSE 流式协议)与 `estimate_input_tokens` 已从 python_old `llm.py` 搬入(仅改 ModelError 导入路径),流解析保留原风格;文本/reasoning 有序 blocks、usage 解析、工具调用解码均在。
  - `estimate_input_tokens` 现由 [core/model](../core/model/README.md) 的最小预算检查调用(wire 输入 UTF-8 字节 / 3 向上取整)。
  - 真实发送需另行安装 `aiohttp`(`pip install "solaris-agent[aiohttp]"`,运行时函数内导入,包依赖为零)。
  - 导入失败是 `unsupported-capability` 且不可重试,`details` 为固定的 `{capability: "chat-completions", install}`;不会冒成 `internal-error`。

- 流结束生成 `result` 之前,普通停止(`finish_reason` `stop`)若同时带通过既有结构校验的非空工具调用,把该结束标记归一化为 `tools`,之后与 `finish_reason` 为 `tool_calls` 的轮次走同一路径:结果 `stop` 为 `tools` 并携带 `toolCalls`,因此照常派发。
  - id 或 name 为空、id 重复等结构失败仍是 `invalid-stream` 且不可重试,不派发。
  - `length` 仍丢弃调用(含未完成片段)且不据此派发;`tool_calls` / `function_call` 仍映射为 `tools` 并完成调用。
  - 旧式 `function_call` 字段在非 `length` 时仍是 `invalid-stream`。

- 语义输出与传输流分开计量,公式见根 [输出正文与传输流各自有界](../../../../openspec/specs/session-service/spec.md)。
  - 语义字节是解码后的正文、推理与工具参数文本的 UTF-8 长度,上限 `min(maxOutputTokens, contextTokens) × 4` 并夹在 1–8 MiB;超限 `model-output-too-large`。
  - 传输字节是 `iter_chunked(8192)` 读到的原始块,上限 `max(4 MiB, 语义上限 × 8)` 并夹在 64 MiB,模型条目的 `streamByteLimit` 只替换这一上限;超限 `model-stream-too-large`。
  - 单个 SSE 帧(含尚未收齐的残留)超过 1 MiB 同样是 `model-stream-too-large`。
  - 两种超限都不可重试;已经产出的 usage 事件仍由 attempt 保留。
  - 模型条目按请求的 wire 名匹配(`wireModelId`,否则 `id`)。

- usage 事件在本层形状归一(`_usage`:五字段映射、非负安全整数、非整数/负/超精度/`bool`/非数一律 `invalid-usage`)并累计折叠(`_fold_usage`:`usage` 按字段覆盖、省略保留,`finalFields` 取本块实际报告且被协议确认为最终的字段,仅 `choices == []` 的用量块确认;临时块字段只进 observed),
  - 原样产出为 usage 事件;
  - 不做跨事件跨字段拒绝。
  - 未实现:其他协议、credential resolver 模块、估算校正（输入仍是 UTF-8 字节/3，headroom 固定 0）。
  - 压缩路径不在本层，已由 [core/execution/compaction.py](../core/execution/compaction.py) 落地。

## 2xx 非 SSE:

- 成功 SSE 与非 2xx 路径不经过这里。
  - 非 2xx 仍只抽样 8KiB 的 `error.code`,
  - 再交给 `_response_error`(401/403 `model-auth`、429 `rate-limit` 可重试、≥500 `transport` 可重试、`context_length_exceeded`/`context_overflow` 优先于状态、其余 `invalid-request`;均不附 `details`)。
  - 2xx 且 `content-type` 不含 `text/event-stream` 时,`_read_non_sse_body` 累计读取直到够 64KiB+1 字节或 EOF——aiohttp 的 `read(n)` 只返回当前已到达的前缀,分片到达的正文因此仍拼成一份完整正文再分类;
  - 只保留前 64KiB,多读的 1 字节只判断截断、不解码也不保留,超过上限后不再读取、也不等尾部。
  - 有界文本开头能解析出一个完整 JSON 值且为 `{"error":{...}}` 时,按 `error.code`、`error.type`(各类内先 code 后 type)归类,类的顺序与 `_response_error` 相同;值之后的字节丢弃,不复制正文或 `message`。
  - 没有全局宽松解析开关。
  - `tool_calls` 缺 `type` 仍视为 function,缺 `index` 仍拒绝。

| `error.code` 或 `error.type` | 稳定码 | retryable |
| --- | --- | --- |
| `context_length_exceeded`、`context_overflow` | `context-overflow` | false |
| `authentication_error`、`permission_error`、`invalid_api_key`、`invalid_authentication`、`permission_denied`、`access_denied` | `model-auth` | false |
| `rate_limit_exceeded`、`rate_limit_error`、`rate_limit`、`too_many_requests`、`insufficient_quota`;并发冲突 `concurrency_limit`、`concurrency_limit_exceeded`、`concurrency_exceeded`、`too_many_concurrent_requests`、`concurrent_requests`、`request_concurrency_exceeded` | `rate-limit` | true |
| `server_error`、`internal_error`、`internal_server_error`、`bad_gateway`、`service_unavailable`、`gateway_timeout`、`upstream_error`、`overloaded`、`overloaded_error`、`engine_overloaded` | `transport` | true |
| `api_error`(上游兼指服务端瞬态与确定性的内容性失败,单独看 token 不能决定重试) | `model-error` | false |
| `error.code` 为整数或纯数字字符串且是 401/403/429/≥500(上面的词未命中时) | 同 `_response_error` | 同左 |
| 其余 `{"error":{...}}`(形状/参数类) | `invalid-request` | false |
| 不是该形状(非 JSON、截断后无法解析、`error` 不是对象) | `invalid-stream` | false |

- 这张表同时服务 2xx 非 SSE 的有界错误体与流内 `error` 帧,同一个 token 在两处的码和 `retryable` 一致;`api_error` 因此也**不**进入传输桶,按 `retryable` 退避的宿主不会稳定复现同一失败。
  - 最后两行是**非 SSE** 的回退:`error.code` 的数值命中 401/403/429/≥500 时按 `_response_error`,其余 `{"error":{...}}` 落 `invalid-request`。
  - 最后一行在异常上附 `details={status, code?}`。
  - `code` 只在已读到且匹配 `^[A-Za-z0-9_.:-]{1,64}$` 时保留(字符串形式的 `error`,或对象上的 `error.code`/`error.type`/`code`);没有正文、`message` 或原始字节。
  - 可分类的非 SSE 错误不设 `details`。

## 流内 `error` 帧:

- SSE 帧带非空 `error` 时整帧失败——该帧的 `choices` 不进入正文、也不计入语义字节,此前已交出的 usage 事件仍由 attempt 保留。
  - 分类走同一张词表:`error.code` 先于 `error.type`,类顺序与 `_response_error` 相同(context → auth → 429 → ≥5xx);`error.code` 为整数或纯数字串且是 401/403/429/≥500 时按 `_response_error` 处理。
  - **未命中一律 `model-error`(不可重试)**,不落到非 SSE 的 `invalid-request`;`error` 不是对象(字符串/数组/数字/bool)或 `{}` 也是 `model-error`。
  - `message` 里的自然语言("try again"/"do not retry")不参与分类。
  - 落到 `model-error` 的帧只在 `ModelError.details` 上带受控 token:`{"upstream": {"type": …}}`,`type` 仅在匹配 `^[A-Za-z0-9_.:-]{1,64}$` 时写;
  - 不匹配(空串、含空白或换行、超 64 字符)时整体不写 `details`,也不写 `{"upstream": {}}`。
  - **上游散文不保留**:provider 常把违规请求体抄进 `error.message`,这种文本无法可靠脱敏,且从不参与分类,因此 `message`/`truncated` 不再进入诊断;受控 token 在结构上不可能携带会话材料。
  - 同样不复制原始对象、不解析嵌套、不写 `status`(该路径 status 恒 200)。
  - 已归入其他桶的帧不带 `details`。

- **传输失败归因**(语言内,不改上表,不进包根,不进共同合同)。
  - `{code:"transport"}` 仍是同一公开码。
  - 每条实际归并恰好打一行进程日志,供容器采集。
  - 默认写 stderr;模块内 `install_transport_diagnostics` 可替换该写入,传入 `None` 恢复 stderr。
  - 该 seam 不从包根导出,也不进入 `llm` 的 `__all__`。
  - 写入失败被吞掉,不改 attempt、usage、终态或是否重发。

| 归并 | `source` | `status` |
| --- | --- | --- |
| 发送期异常(取消与 deadline 仍是 `CancelledError`,不记) | `send-exception` | 无 |
| 真实 HTTP 响应 ≥500,且未被错误体 `error.code` 先归成 `context-overflow` | `http-response-5xx` | 仅 500–599 |
| SSE `error` 帧命中 transport 词表(该帧仍无 `details`;原 token 不写出) | `sse-error-token` | 无 |
| SSE `error` 对象内嵌数值 5xx(不是传输层 HTTP 状态) | `sse-embedded-status` | 仅 500–599 |
| HTTP 200 非 SSE 正文命中 transport 词表 | `non-sse-error-token` | 无 |
| HTTP 200 非 SSE 正文内嵌数值 5xx | `non-sse-embedded-status` | 仅 500–599 |
| 读流期间非 `ModelError`(含 UTF-8 解码失败;不带异常类名) | `stream-read-exception` | 无 |

- 单行 JSON 只有 `source`、`elapsedMs`(自本次发送起)、`bytes`(仅协议层已有计数可得时)和 `status`(仅上表三行,且只为 500–599 的整数)。
  - 只有 `http-response-5xx` 表示真实传输层 5xx。
  - 不含响应体、帧原文、`error.message`、异常栈、URL/query、header、凭证、token 原文或异常类名。
  - 非 transport、主动取消与 deadline 不打。
  - 并发请求只能看见阶段,事件没有请求身份。

流内帧未命中词表时仍只写既有 `details.upstream`(含 `type`),诊断层不另造词表,也不把 `message` 抄进事件;这种帧不是 `transport`,因此不发归因。sink 抛错被吞掉。事件不进 `ModelError`、attempt 或 Journal,`retryable` 仍按公开表派生。

## 文件

- `__init__.py`:包入口,再导出 `ChatCompletions` 与 `estimate_input_tokens`。不导出传输归因 seam。
- `transport_diagnostics.py`:模块内 seam。默认把一行有界 JSON 写到 stderr;`install_transport_diagnostics` 替换该写入,`None` 恢复。不从包根导出。事件只有 `source`(七类之一)、`elapsedMs`,以及可得的 `bytes` 和仅 5xx 来源的 `status`。
- `chat_completions.py`:协议实现;
  - `stream(request)` 在导入 `aiohttp` 失败时以 `unsupported-capability` 与固定安装提示拒绝,否则接受 `{provider, payload, secret}` 并产出 delta/usage/result 事件;
  - `_usage` 形状归一 + `_fold_usage` 累计折叠(按字段覆盖、finalFields 确认集合);
  - `_stream_limits` 按模型声明计算语义与传输上限,流内分别累计;
  - `_read_non_sse_body` 累计读到 64KiB 界或 EOF,`_non_sse_error` 只对 2xx 非 SSE 做 64KiB 有界分类;
  - `_token_class`/`_embedded_status` 是两处共用的 token 与数值状态查表,`_stream_error` 分类流内 `error` 帧,`_upstream_details` 只从 `error.type` 生成 `{"upstream":{"type":…}}`(token 不合法则无诊断);
  - 七类 `transport` 归并各发一条归因(发送异常、真实 HTTP 5xx、SSE/非 SSE 词表、SSE/非 SSE 内嵌 5xx、读流非 `ModelError`);
  - 流结束时 `_complete_tool_calls` 完成调用,普通停止夹带通过结构校验的完整调用则把结束标记归一化为 `tools`(与 `tool_calls` 同路径),结构不完整仍 `invalid-stream`(不可重试),`length` 丢弃调用。

## 共同合同:

- [根 openspec](../../../../openspec/) ·
  - [multilanguage-sdk](../../../../openspec/specs/multilanguage-sdk/spec.md) ·
  - [generation-channel](../../../../openspec/specs/generation-channel/spec.md)(Chat Completions typed reasoning 内容)
