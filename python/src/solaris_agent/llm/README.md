# llm:单次模型协议调用

**用途**:单次模型 wire 编码、发送与流解码,以及输入 token 估算。

**架构位置与职责边界**:核心先冻结逻辑内容,协议层只负责一次发送与解码——不重读 timeline、不选择其他模型、不提交业务成功;重试由 core/model 裁决;provider 与模型目录属于 definitions。职责详情见 [arch_example/llm](../../../../arch_example/llm/README.md)。

**当前功能**:`ChatCompletions`(OpenAI 兼容 SSE 流式协议)与 `estimate_input_tokens` 已从 python_old `llm.py` 搬入(仅改 ModelError 导入路径),流解析保留原风格;文本/reasoning 有序 blocks、usage 解析、工具调用解码均在。`estimate_input_tokens` 现由 [core/model](../core/model/README.md) 的最小预算检查调用(wire 输入 UTF-8 字节 / 3 向上取整)。真实发送需另行安装 `aiohttp`(运行时函数内导入,包依赖为零)。

语义输出与传输流分开计量,公式见根 [输出正文与传输流各自有界](../../../../openspec/specs/session-service/spec.md)。语义字节是解码后的正文、推理与工具参数文本的 UTF-8 长度,上限 `min(maxOutputTokens, contextTokens) × 4` 并夹在 1–8 MiB;超限 `model-output-too-large`。传输字节是 `iter_chunked(8192)` 读到的原始块,上限 `max(4 MiB, 语义上限 × 8)` 并夹在 64 MiB,模型条目的 `streamByteLimit` 只替换这一上限;超限 `model-stream-too-large`。单个 SSE 帧(含尚未收齐的残留)超过 1 MiB 同样是 `model-stream-too-large`。两种超限都不可重试;已经产出的 usage 事件仍由 attempt 保留。模型条目按请求的 wire 名匹配(`wireModelId`,否则 `id`)。

usage 事件在本层形状归一(`_usage`:五字段映射、非负安全整数、非整数/负/超精度/`bool`/非数一律 `invalid-usage`)并累计折叠(`_fold_usage`:`usage` 按字段覆盖、省略保留,`finalFields` 取本块实际报告且被协议确认为最终的字段,仅 `choices == []` 的用量块确认;临时块字段只进 observed),原样产出为 usage 事件;不做跨事件跨字段拒绝。未实现:其他协议、credential resolver 模块、估算校正（输入仍是 UTF-8 字节/3，headroom 固定 0）。压缩路径不在本层，已由 [core/execution/compaction.py](../core/execution/compaction.py) 落地。

**2xx 非 SSE**:成功 SSE 与非 2xx 路径不经过这里。非 2xx 仍只抽样 8KiB 的 `error.code`,再交给 `_response_error`(401/403 `model-auth`、429 `rate-limit` 可重试、≥500 `transport` 可重试、`context_length_exceeded`/`context_overflow` 优先于状态、其余 `invalid-request`;均不附 `details`)。2xx 且 `content-type` 不含 `text/event-stream` 时,`_read_non_sse_body` 累计读取直到够 64KiB+1 字节或 EOF——aiohttp 的 `read(n)` 只返回当前已到达的前缀,分片到达的正文因此仍拼成一份完整正文再分类;只保留前 64KiB,多读的 1 字节只判断截断、不解码也不保留,超过上限后不再读取、也不等尾部。有界文本开头能解析出一个完整 JSON 值且为 `{"error":{...}}` 时,按 `error.code`、`error.type`(各类内先 code 后 type)归类,类的顺序与 `_response_error` 相同;值之后的字节丢弃,不复制正文或 `message`。没有全局宽松解析开关。`tool_calls` 缺 `type` 仍视为 function,缺 `index` 仍拒绝。

| `error.code` 或 `error.type` | 稳定码 | retryable |
| --- | --- | --- |
| `context_length_exceeded`、`context_overflow` | `context-overflow` | false |
| `authentication_error`、`permission_error`、`invalid_api_key`、`invalid_authentication`、`permission_denied`、`access_denied` | `model-auth` | false |
| `rate_limit_exceeded`、`rate_limit_error`、`rate_limit`、`too_many_requests`、`insufficient_quota`;并发冲突 `concurrency_limit`、`concurrency_limit_exceeded`、`concurrency_exceeded`、`too_many_concurrent_requests`、`concurrent_requests`、`request_concurrency_exceeded` | `rate-limit` | true |
| `server_error`、`api_error`、`internal_error`、`internal_server_error`、`bad_gateway`、`service_unavailable`、`gateway_timeout`、`upstream_error`、`overloaded`、`overloaded_error`、`engine_overloaded` | `transport` | true |
| `error.code` 为整数或纯数字字符串且是 401/403/429/≥500(上面的词未命中时) | 同 `_response_error` | 同左 |
| 其余 `{"error":{...}}`(形状/参数类) | `invalid-request` | false |
| 不是该形状(非 JSON、截断后无法解析、`error` 不是对象) | `invalid-stream` | false |

最后一行在异常上附 `details={status, code?}`。`code` 只在已读到且匹配 `^[A-Za-z0-9_.:-]{1,64}$` 时保留(字符串形式的 `error`,或对象上的 `error.code`/`error.type`/`code`);没有正文、`message` 或原始字节。可分类的错误不设 `details`。

**文件**

- `__init__.py`:包入口,再导出 `ChatCompletions` 与 `estimate_input_tokens`。
- `chat_completions.py`:协议实现;`stream(request)` 接受 `{provider, payload, secret}` 并产出 delta/usage/result 事件;`_usage` 形状归一 + `_fold_usage` 累计折叠(按字段覆盖、finalFields 确认集合);`_stream_limits` 按模型声明计算语义与传输上限,流内分别累计;`_read_non_sse_body` 累计读到 64KiB 界或 EOF,`_non_sse_error` 只对 2xx 非 SSE 做 64KiB 有界分类。

**共同合同**:[根 openspec](../../../../openspec/) · [multilanguage-sdk](../../../../openspec/specs/multilanguage-sdk/spec.md) · [generation-channel](../../../../openspec/specs/generation-channel/spec.md)(Chat Completions typed reasoning 内容)
