# `internal/llm/wire` — L2 共享流式线层、SSE 解析、用量归一化、代理路由与传输诊断（Layer 2, subRank 1）

本目录位于 L2 模型协议层第二级（`subRank = 1`），向下仅依赖标准库、L0 `internal/errors`/`internal/util`、L1 `internal/definitions` 与 `internal/llm/projection`，零协议特定解码逻辑，彻底解耦 `chat`、`responses`、`anthropic` 三个平行协议适配器。

## 职责边界

- **共享协议契约（`types.go`）**：定义 `ModelRequest`、`ModelTool`、`ModelToolCall`、`Usage`、`EventKind` / `ModelEvent`（`text_delta`、`reasoning_delta`、`tool_call`、`usage`、`done`、`error`）、`ModelStream` 与 `Protocol` 接口。
- **纯增量 HTML SSE §9.2.6 解析（`sse.go`）**：零时钟、零 HTTP 感知，支持跨分片字节 0 UTF-8 BOM 剥离、严格增量 RFC 3629 UTF-8 校验（非法 UTF-8 经驱动映射为 `stream-read-exception`）、`FrameLimit = 1_048_576` 与总流上限双预算、CRLF/LF/CR 归一化、`event:`/`id:`/`data:`/`:` 注释与 EOF 整行/半行截断区分。
- **五维用量归一化（`usage.go`）**：提供 `OptionalSafeCount`（严格校验 `[0, 2^53-1]`）、`UsageTally`、`NormalizeChatUsage`（含 `x_groq.usage` 与 DeepSeek/Anthropic 缓存别名）、`NormalizeResponsesUsage` 与存在性单调的 `AnthropicUsageAccumulator`。
- **有界传输诊断与 `Retry-After`（`diagnostics.go`）**：默认纯 no-op 诊断槽（零 `stderr` 写入）、经 `errors.PublicDiagnostics` 清洗并可附带受控 `upstream` 的 `AttachTransportError` / `IncompleteStreamError` / `StreamIdleTimeoutError`，以及严格 RFC 7231 IMF-fixdate 与十进制秒 `ParseRetryAfterMS`（封顶 `300_000 ms`）。
- **HTTP(S) 代理与统一 `no_proxy` 匹配（`proxy.go`）**：定义 `ProxyMode`（`ProxyNone`/`ProxyEnv`/`ProxyCustom`）、`CustomProxyConfig`、`ProxyConfig`（`String()`/`GoString()` 强制脱敏 userinfo 为 `***`）、严格校验 `[IPv6]`（无 zone）、拒绝空/`@` 重复 userinfo 且支持原始 UTF-8 Basic 认证的 `ValidateProxyURL`、基于 `net/netip` 的跨语言 `MatchNoProxy`、fail-closed 环境变量解析 `ResolveEnvProxy`，以及拒绝非自定义模式下非零 `Custom` 字段且禁用自动重定向的 `BuildHTTPClient` / `DefaultDirectClient`。
- **错误信封分类、SSE `provider_protocol_error` 识别、有界上游诊断提取、原始错误直传与通用 SSE 驱动（`wire.go`、`raw_error.go`、`http_sse.go`）**：维护 `TokenClasses`、`IsContextOverflow`（前置 8 项 `OverflowExclusionTokens`，数字错误码仅允许整数 `400`/`413`，`genericOverflowErrorTypes` 含 `invalid_request_error`/`invalid_request`/`request_too_large`/`bad_request`/`api_error` 且 ASCII 大小写不敏感匹配）；仅在 SSE 错误帧分类（`classifyStreamErrorObject`）的未知 `model-error` 兜底前检查结构化字段 `[code, error_type, typeCandidate]`（平铺信封跳过外壳 `type == "error"`）是否精确等于 `"provider_protocol_error"`，命中时归类为可重试 `transport`（`source: "sse-error-token"`），绝不匹配 `message`/`detail` 且绝不覆盖显式类别或内嵌状态码；三路径（HTTP 非 2xx、2xx 非 SSE、SSE 错误帧）`status` 与受控未脱敏 `upstream.{type, code, message}` 提取（`message` 经 `errors.TruncateUpstreamMessage` 限幅 `<= 4096` UTF-8 字节；非 2xx 读体上限为 `NonOKErrorBodyLimit = 64 KiB`，对声明 `application/json`/`*+json` 或去空白首字节为 `{`/`[` 的截断/畸形类 JSON 体与 `<!doctype`/`<html` HTML 体绝不回退纯文本溢出匹配或写入 `upstream.message`，仅真正非 JSON 非 HTML 纯文本走纯文本回退；`407` 维持零读体零详情快速返回）；并通过 `raw_error.go` 在全线层错误路径（HTTP 非 2xx、2xx 非 SSE、SSE 错误帧/畸形帧与 `send-exception`/`stream-read-exception`）附加正交 `ModelError.Raw`（`*errors.UpstreamRawError`，含原始 `HTTPStatus`、`ContentType`/`RetryAfter`/`RequestID <= 256 B`、安全 UTF-8 截断 `Body <= 64 KiB`、`Truncated`、完整未裁剪 `JSON` 及脱敏 `://***@` 凭据的 `Cause <= 4096 B`；HTTP `407` 仅附 `{HTTPStatus: 407}`）；2xx 非 SSE 诊断上限（64 KiB）、在非 2xx 与 2xx 非 SSE 错误体读取期间保持可重置空闲超时且严格遵守父 `ctx.Err()` 优先于空闲超时的 `OpenSSEResponse`，以及在 `(n > 0, readErr != nil)` 时先排空队列事件再关闭返回错误、并将终态延迟至干净 EOF 的 `RunSSEStream`。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [types.go](types.go) | `ModelRequest`、`ModelTool`、`ModelToolCall`、`Usage`、`EventKind`/`ModelEvent`、`ModelStream` 与 `Protocol` 公共类型 |
| [sse.go](sse.go) | 纯增量 HTML SSE §9.2.6 解析器 `SSEParser`（BOM、严格 UTF-8、CRLF/LF/CR、`FrameLimit`、EOF 截断检测） |
| [usage.go](usage.go) | 五维用量严格过滤 `OptionalSafeCount`、`UsageTally`、三协议用量归一化与 `AnthropicUsageAccumulator` |
| [diagnostics.go](diagnostics.go) | 纯 no-op 默认诊断槽、`AttachTransportError`、`IncompleteStreamError`、`StreamIdleTimeoutError` 与零依赖 `ParseRetryAfterMS` |
| [proxy.go](proxy.go) | `ProxyMode`/`CustomProxyConfig`/`ProxyConfig`（脱敏格式化）、`ValidateProxyURL`（IPv6 校验与 UTF-8 Basic 认证）、统一 `MatchNoProxy`、`ResolveEnvProxy` 与 `BuildHTTPClient` |
| [wire.go](wire.go) | 共享流式上限、`StreamLimits`、`UniqueWireModel`、`TokenClasses`、`IsContextOverflow`、`InspectNon2xxBody`、统一三路径错误信封与有界 `upstream` 提取分类、SSE `provider_protocol_error` 结构化精准分类与 `SSEStreamDecoder` 接口 |
| [raw_error.go](raw_error.go) | `UpstreamRawError` 有界构造器与富化辅助（按优先级提取 `RequestID`、`ContentType`/`RetryAfter <= 256 B`、安全 UTF-8 边界 `Body <= 64 KiB`、完整未裁剪 `JSON` 解析且在截断 `trunc == true` 时显式清空 `Raw.JSON = nil`，以及线性 `://` authority 扫描器 `scrubCauseCredentials` 对 `Cause <= 4096 B` 做末 `@` 凭据脱敏） |
| [http_sse.go](http_sse.go) | `RequestURLWithSuffix`、上下文空闲重置钩子 `WithIdleReset`/`NotifyIdleActivity`、共享 `OpenSSEResponse`（鉴权/头合并/非 2xx 含 `status`+`upstream`+`Raw` 与 407 零详情仅 `Raw.HTTPStatus=407` 快速返回/非 SSE 可重置空闲超时且流读异常透传 `RetryAfter`/抢占优先）与 `RunSSEStream` 通用驱动（队列排空保序、SSE 错误帧与流读异常 `Raw` 富化、有效 SSE 分片/保活注释重置空闲计时、`atomic.Bool` 并发安全关闭状态） |
| [http_sse_test.go](http_sse_test.go) | `sseModelStream` 并发 `Next()`/`Close()` `-race`、`(n > 0, readErr != nil)` 事件排空、`OpenSSEResponse` 慢体超时/取消抢占、三路径有界 `upstream` 诊断与 `invalid_request` 溢出分类、SSE `provider_protocol_error` 精准分类（及排除对照）与全路径 `UpstreamRawError` 单元测试 |
