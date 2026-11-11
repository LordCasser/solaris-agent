# llm：单次模型协议调用

llm 负责一次出向模型调用的 wire 编码、发送与流解码,以及宿主按主体与非秘密引用取得当次凭证的回调、有限失败分类与重试提示。实际重试与用量采用由 [core/model](../core/model/README.md) 裁决。

## 架构位置与职责边界

核心先冻结逻辑请求内容,协议只负责 wire 编码、发送及解码:它不重新读取 timeline、不选择其他模型、不提交业务成功,也不把流式增量当作持久回答。provider 与模型目录属于 [definitions](../definitions/README.md);凭证只在当次调用内取得,不进入持久记录或公开错误详情。

扩展阅读:[arch_example/llm/README.md](../../../arch_example/llm/README.md);共同合同:[model-catalog](../../../openspec/specs/model-catalog/spec.md)。

## 当前能力

Chat Completions wire 实现已从 `typescript_old/src/llm/protocol.ts` 原样搬入(除 import 路径与下表 3xx 分类修正外未重构):SSE 流解码、文本/reasoning 有序 blocks、usage 解析与校验、工具调用分片合并、超限/非法流/传输失败分类。`chatCompletions` 是缺省注入协议,`ProviderProtocol` 是可注入接口(测试用 fake 优先)。F1 只消费 result 事件;delta/usage 由后续特性投影。真实发送用全局 `fetch`(Node 内置),无第三方运行时依赖。未实现:其他协议、credential resolver 模块。`estimateInputTokens` 已由 [execution/compaction](../core/execution/compaction.ts) 的严格预算门与摘要准备消费,本层只估算与发送,不拥有压缩触发或采用。

语义输出与传输流分开计量,公式见根 [输出正文与传输流各自有界](../../../openspec/specs/session-service/spec.md)。语义字节是解码后的正文、推理与工具参数文本的 UTF-8 长度,上限 `min(maxOutputTokens, contextTokens) × 4` 并夹在 1–8 MiB;超限 `model-output-too-large`。传输字节是 `fetch` reader 读到的原始块,上限 `max(4 MiB, 语义上限 × 8)` 并夹在 64 MiB,模型条目的 `streamByteLimit` 只替换这一上限;超限 `model-stream-too-large`。单个 SSE 帧(含尚未收齐的残留)超过 1 MiB 同样是 `model-stream-too-large`。两种超限都不可重试;已经产出的 usage 事件仍由 attempt 保留。模型条目按请求的 wire 名匹配(`wireModelId`,否则 `id`)。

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
| 2xx 但 content-type 不是 `text/event-stream` | `invalid-stream` | false |
| usage 事件形状违例(负数/非整数/超精度/未知字段) | `invalid-usage` | false |
| 流内正文/推理/工具参数文本超过语义上限 | `model-output-too-large` | false |
| 原始流字节超过传输上限,或单帧/未收齐残留超过 1 MiB | `model-stream-too-large` | false |

3xx 是配置错误(`baseUrl` 指向会跳转的服务):三语言都不跟随重定向(TS `redirect:'manual'`、Python `allow_redirects=False`、Rust `Policy::none()`),让状态码进入本表,而不是把跳转当成可重试的传输失败。取消与期限由调用方 signal 表达,原样传播为 `AttemptAborted`,不归入 `transport`。重试与用量裁决在 [core/model](../core/model/README.md)。

**usage 事件处理**(A14 跨字段拒绝已按用户裁定回滚)。`normalized` 归一形状(未知字段、负数、非整数、超精度值→`invalid-usage`),`foldUsage` 做累计折叠(按字段覆盖、确认集合只增);wire 层原样转录协议所报,不做跨事件拒绝。`surface/usage.ts` 的整次拒绝保留为已落盘损坏记录的兜底。

## 文件

- `protocol.ts`:搬入的 Chat Completions 适配器与 `estimateInputTokens`;`stream(request, signal)` 产出 delta/usage/result 事件,usage 块经 `usage()` 形状归一与 `foldUsage` 累计折叠后以 `usage` 事件产出;`streamLimits` 按模型声明计算语义与传输上限,流内分别累计原始字节、已解码帧字节和正文/推理/工具参数文本字节。
- `types.ts`:`ModelRequest`/`ModelPayload`/`ModelEvent`/`ModelResult`/`ModelMessage`/`ContentBlock`/`Usage`/`ProviderProtocol` 等 wire 词汇。
- `usage.ts`:`usage()` 归一化 provider 用量,未知字段或非计数拒绝(invalid-usage);`usageFields` 字段序(同时是 `foldUsage` 的确认集合序)。

上一级:[TypeScript README](../../README.md)
