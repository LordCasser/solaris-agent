# llm：单次模型协议调用

llm 负责一次出向模型调用的 wire 编码、发送与流解码,以及宿主按主体与非秘密引用取得当次凭证的回调、有限失败分类与重试提示。实际重试与用量采用由 [core/model](../core/model/README.md) 裁决。

## 架构位置与职责边界

核心先冻结逻辑请求内容,协议只负责 wire 编码、发送及解码:它不重新读取 timeline、不选择其他模型、不提交业务成功,也不把流式增量当作持久回答。provider 与模型目录属于 [definitions](../definitions/README.md);凭证只在当次调用内取得,不进入持久记录或公开错误详情。

扩展阅读:[arch_example/llm/README.md](../../../arch_example/llm/README.md);共同合同:[model-catalog](../../../openspec/specs/model-catalog/spec.md)。

## 当前能力

Chat Completions wire 实现已从 `typescript_old/src/llm/protocol.ts` 原样搬入(除 import 路径与下表 3xx 分类修正外未重构):SSE 流解码、文本/reasoning 有序 blocks、usage 解析与校验、工具调用分片合并、超限/非法流/传输失败分类。
- `chatCompletions` 是缺省注入协议,`ProviderProtocol` 是可注入接口(测试用 fake 优先)。
- F1 只消费 result 事件;
- delta/usage 由后续特性投影。
- 真实发送用全局 `fetch`(Node 内置),无第三方运行时依赖。
- `transport` 的每条归并默认向 stderr 打一行封闭来源,不改分类(见下节)。
- 未实现:其他协议、credential resolver 模块。
- `estimateInputTokens` 已由 [execution/compaction](../core/execution/compaction.ts) 的严格预算门与摘要准备消费,本层只估算与发送,不拥有压缩触发或采用。

语义输出与传输流分开计量,公式见根 [输出正文与传输流各自有界](../../../openspec/specs/session-service/spec.md)。
- 语义字节是解码后的正文、推理与工具参数文本的 UTF-8 长度,上限 `min(maxOutputTokens, contextTokens) × 4` 并夹在 1–8 MiB;
- 超限 `model-output-too-large`。
- 传输字节是 `fetch` reader 读到的原始块,上限 `max(4 MiB, 语义上限 × 8)` 并夹在 64 MiB,模型条目的 `streamByteLimit` 只替换这一上限;
- 超限 `model-stream-too-large`。
- 单个 SSE 帧(含尚未收齐的残留)超过 1 MiB 同样是 `model-stream-too-large`。
- 两种超限都不可重试;
- 已经产出的 usage 事件仍由 attempt 保留。
- 模型条目按请求的 wire 名匹配(`wireModelId`,否则 `id`)。

## 错误分类

`ModelError` 的 `code` 与 `retryable` 是三语言可观察合同:同一 provider 行为在 TypeScript、Python、Rust 得到同一分类。一次调用只有一个 HTTP 请求;响应先取错误体 `error.code`(有界读取,正文本身不持久化也不外泄),再按状态码归类:

| 来源 | code | retryable |
| --- | --- | --- |
| 错误体 `code` 为 `context_length_exceeded`/`context_overflow` | `context-overflow` | false |
| 401、403 | `model-auth` | false |
| 429 | `rate-limit` | true |
| ≥500 | `transport` | true |
| 其余非 2xx,含 301/302/307/308 与其他 4xx | `invalid-request` | false |
| 连接失败等发送期异常 | `transport` | true |
| 2xx 非 SSE,且 64KiB 有界正文是 `{"error":{...}}` | 按下表 | 按下表 |
| 2xx 但 content-type 不是 `text/event-stream`,正文不是该形状(非 JSON、截断后无法解析、`error` 不是对象) | `invalid-stream` | false |
| 流内 `error` 帧且值为对象 | 按下表(与上面共用同一张词表) | 按下表 |
| 流内 `error` 帧,值不是对象(字符串、数组、数字等) | `model-error` | false |
| usage 事件形状违例(负数/非整数/超精度/未知字段) | `invalid-usage` | false |
| 流内正文/推理/工具参数文本超过语义上限 | `model-output-too-large` | false |
| 非 `length` 的工具调用 id/name 为空、id 重复,或参数增量不是字符串 | `invalid-stream` | false |
| `delta` 为字符串、数字、布尔或数组;缺省与 `null` 仍是空增量 | `invalid-stream` | false |
| 原始流字节超过传输上限,或单帧/未收齐残留超过 1 MiB | `model-stream-too-large` | false |

### **普通停止夹带完整工具调用**

- 。
- `finish_reason` 为 `stop`、流已完整结束,且合并出的调用通过与 `tool_calls` 相同的结构校验并形成非空列表时,适配器把该轮的 `stop` 归一化为 `tools`,然后与 `finish_reason: tool_calls` / `function_call` 走同一条结果路径:保留原调用身份、顺序与参数文本,交由既有工具批次派发。
- 结果因此不会同时是普通停止和工具调用。
- 参数文本在这一层不解析;
- 无法解析的 JSON 字符串不是协议结构错误,与 `tool_calls` 一样留到工具参数校验。
- id 或 name 为空、id 重复,以及参数增量不是字符串,仍是不可重试的 `invalid-stream`,不产出 result、不派发。
- `length` 仍丢弃调用(含未完成片段)而不因此拒绝。

3xx 是配置错误(`baseUrl` 指向会跳转的服务):三语言都不跟随重定向(TS `redirect:'manual'`、Python `allow_redirects=False`、Rust `Policy::none()`),让状态码进入本表,而不是把跳转当成可重试的传输失败。
- 取消与期限由调用方 signal 表达,原样传播为 `AttemptAborted`,不归入 `transport`。
- 重试与用量裁决在 [core/model](../core/model/README.md)。

### **传输失败归因**

- (语言内,不改上表,不进包根,不进共同合同)。
- `{code:"transport"}` 仍是同一公开码。
- 每条实际归并恰好打一行进程日志,供容器采集。
- 默认写 stderr;
- 模块内 `installTransportDiagnostics` 可替换该写入,传入 `null` 恢复 stderr。
- 该 seam 不从包根导出。
- Python / Rust 镜像另排。
- 写入失败被吞掉,不改 attempt、usage、终态或是否重发。

| 归并 | `source` | `status` |
| --- | --- | --- |
| 发送期异常(取消与 deadline 仍先按 signal 抛出,不记) | `send-exception` | 无 |
| 真实 HTTP 响应 ≥500,且未被错误体 `error.code` 先归成 `context-overflow` | `http-response-5xx` | 仅 500–599 |
| SSE `error` 帧命中 transport 词表(该帧仍无 `details`;原 token 不写出) | `sse-error-token` | 无 |
| SSE `error` 对象内嵌数值 5xx(不是传输层 HTTP 状态) | `sse-embedded-status` | 仅 500–599 |
| HTTP 200 非 SSE 正文命中 transport 词表 | `non-sse-error-token` | 无 |
| HTTP 200 非 SSE 正文内嵌数值 5xx | `non-sse-embedded-status` | 仅 500–599 |
| 读流期间非 `ModelError`(不带 `Error.name`) | `stream-read-exception` | 无 |

单行 JSON 只有 `source`、`elapsedMs`(自本次 `stream()` 起)、`bytes`(仅协议层已有计数可得时)和 `status`(仅上表三行,且只为 500–599 的整数)。
- 只有 `http-response-5xx` 表示真实传输层 5xx。
- 不含响应体、帧原文、`error.message`、异常栈、URL/query、header、凭证、token 原文或 `Error.name`。
- 非 transport、主动取消与 deadline 不打。
- 并发请求只能看见阶段,事件没有请求身份。

流内帧未命中词表时仍只写既有 `details.upstream`(含 `type`),诊断层不另造词表,也不把 `message` 抄进事件;这种帧不是 `transport`,因此不发归因。sink 抛错被吞掉。事件不进 `ModelError`、attempt 或 Journal,`retryable` 仍按公开表派生。

### **2xx 非 SSE**

- 。
- 成功 SSE 与非 2xx 路径不经过这里:非 2xx 仍只抽样 8KiB 的 `error.code`,再交给 `responseError`(不入 2xx 分类)。
- 2xx 且 `content-type` 不含 `text/event-stream` 时,只读前 64KiB(多读 1 字节判断截断,该字节不解码),由 `boundedBody` 与 `nonSseError` 处理:有界文本的第一个字节起能解析出一个完整 JSON 对象且其 `error` 是对象时,按 `error.code`、`error.type`(各类内先 code 后 type)归类,类的顺序与 `responseError` 相同;
- 值之后的字节丢弃,不复制正文或 `message` 到错误文本。
- 前导空白不跳过——与 Python `JSONDecoder().raw_decode(text)`、Rust `first_json_value` 同口径,` {"error":{...}}` 仍是 `invalid-stream`。

| `error.code` 或 `error.type` | 稳定码 | retryable |
| --- | --- | --- |
| `context_length_exceeded`、`context_overflow` | `context-overflow` | false |
| `authentication_error`、`permission_error`、`invalid_api_key`、`invalid_authentication`、`permission_denied`、`access_denied` | `model-auth` | false |
| `rate_limit_exceeded`、`rate_limit_error`、`rate_limit`、`too_many_requests`、`insufficient_quota`;并发冲突 `concurrency_limit`、`concurrency_limit_exceeded`、`concurrency_exceeded`、`too_many_concurrent_requests`、`concurrent_requests`、`request_concurrency_exceeded` | `rate-limit` | true |
| `server_error`、`internal_error`、`internal_server_error`、`bad_gateway`、`service_unavailable`、`gateway_timeout`、`upstream_error`、`overloaded`、`overloaded_error`、`engine_overloaded` | `transport` | true |
| `api_error` | `model-error` | false |
| `error.code` 为整数或纯数字字符串且是 401/403/429/≥500(上面的词未命中时) | 同 `responseError` | 同左 |
| 其余 `{"error":{...}}`(形状/参数类) | `invalid-request` | false |
| 不是该形状 | `invalid-stream` | false |

`api_error` 同时用于上游的瞬时服务故障和确定性内容失败(推理把输出预算吃光、正文为空),词表无法只凭它决定 `retryable`;
- 标成可重试会让宿主退避重试稳定复现同一失败,因此它不进 `transport` 桶,落不可重试的 `model-error` 并保留诊断。
- 这张表由 2xx 非 SSE 正文与流内 `error` 帧共用,所以两处的 `api_error` 都是 `model-error`。

### **流内 `error` 帧**

- 。
- SSE 流已经开始后,一帧的 `error` 为真即整帧失败(`streamError`):该帧的 `choices` 不进入正文、不参与语义字节计量,此前已产出的 usage 事件仍由 attempt 保留。
- 值为对象时按上面的词表读 `error.code`、再读 `error.type`,类顺序与 `responseError` 一致;
- `error.code` 是整数或纯数字串且为 401/403/429/≥500 时回落到 `responseError`。
- 命中 `model-error` 行(`api_error`)或词表未命中(未知 token、`{}`、非语义 status 如 418)→ `model-error`(不可重试),**不落** `invalid-request`(那是 2xx 非 SSE 未知对象的落点);
- 值不是对象 → `model-error` 且不带诊断。
- 自然语言 `message` 从不参与选码或 `retryable`。

未命中的帧把诊断写进 `ModelError` 的可选 `details`:

```json
{"upstream":{"type":"api_error","message":"…","truncated":true}}
```

- `type` 只在匹配 `^[A-Za-z0-9_.:-]{1,64}$`(像 code)时写入,散文或超长 token 丢弃;
- `message` 按 UTF-8 截到 512 **字节**且不拆码点(surrogate pair 保持完整,落单的代理项被替换),只在真的截断时追加 `"truncated":true`;
- 不复制原始 `error` 对象、不解析嵌套、不写 `status`;没有可写字段时不带 `details`。词表命中的帧不带 `details`。

2xx 非 SSE 正文照旧不附任何诊断字段:只改 code/retryable,不复制正文或 `message`;Python 在异常对象上保留的内部 `details={status,code?}` 不是跨语言公开形状,这里不镜像。attempt 记录照旧只落 `{code}`。`tool_calls` 缺 `type` 仍视为 function,缺 `index` 仍拒绝。

**usage 事件处理**(A14 跨字段拒绝已按用户裁定回滚)。`normalized` 归一形状(未知字段、负数、非整数、超精度值→`invalid-usage`),`foldUsage` 做累计折叠(按字段覆盖、确认集合只增);wire 层原样转录协议所报,不做跨事件拒绝。`surface/usage.ts` 的整次拒绝保留为已落盘损坏记录的兜底。

## 文件

- `transportDiagnostics.ts`:模块内 seam。默认把一行有界 JSON 写到 stderr;`installTransportDiagnostics` 替换该写入,`null` 恢复。不从包根导出。事件只有 `source`(七类之一)、`elapsedMs`,以及可得的 `bytes` 和仅 5xx 来源的 `status`。
- `protocol.ts`:
  - 搬入的 Chat Completions 适配器与 `estimateInputTokens`;
  - 每条 `transport` 归并各发一条归因(发送异常、真实 HTTP 5xx、SSE/非 SSE 词表、SSE/非 SSE 内嵌 5xx、读流非 `ModelError`);
  - `stream(request, signal)` 产出 delta/usage/result 事件,普通停止若带通过结构校验的完整工具调用则把 `stop` 归一化为 `tools`,usage 块经 `usage()` 形状归一与 `foldUsage` 累计折叠后以 `usage` 事件产出;
  - choice 的 `delta` 缺省或 `null` 当空增量,其余非对象(字符串、数字、布尔、数组)在读 `tool_calls`/`function_call` 之前拒绝为 `invalid-stream`;
  - `streamLimits` 按模型声明计算语义与传输上限,流内分别累计原始字节、已解码帧字节和正文/推理/工具参数文本字节;
  - `boundedBody` 只对 2xx 非 SSE 读 64KiB 有界样本,`nonSseError` 从 `{"error":{...}}` 归类,其余仍是 `invalid-stream`;
  - `fromErrorObject`(非 SSE 正文)与 `streamError`(流内帧)共用 `TOKEN_CLASSES`,后者经 `upstreamDiagnostic`/`utf8Prefix` 写有界 `details.upstream`。
- `types.ts`:`ModelRequest`/`ModelPayload`/`ModelEvent`/`ModelResult`/`ModelMessage`/`ContentBlock`/`Usage`/`ProviderProtocol` 等 wire 词汇。
- `usage.ts`:`usage()` 归一化 provider 用量,未知字段或非计数拒绝(invalid-usage);`usageFields` 字段序(同时是 `foldUsage` 的确认集合序)。

上一级:[TypeScript README](../../README.md)
