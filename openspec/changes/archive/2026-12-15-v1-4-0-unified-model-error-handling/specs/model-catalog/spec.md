## ADDED Requirements

### Requirement: 内置 SSE 协议识别上游明确报告的流协议错误

内置协议适配器（`chat-completions`、`openai-responses`、`anthropic-messages`）SHALL 仅在已识别的 SSE 错误对象原本会落入未知错误兜底（未命中既有 `TOKEN_CLASSES` 显式分类［含 `api_error`］、未命中嵌入状态码分类且未命中上下文溢出分类）时，精确匹配结构化字段 `type`（扁平信封跳过外壳 `type === 'error'`）、`error_type` 或字符串 `code` 的值 `provider_protocol_error`，将其归为可重试的 `transport`（`details.transport.source = 'sse-error-token'`），并按 `publicDiagnostics` 保留有界 `details.upstream`。适配器 MUST NOT 根据消息文本推断该类别，MUST NOT 覆盖已有的明确分类或嵌入状态分类，且 MUST NOT 改变非 SSE 响应、畸形 SSE JSON 与缺终止事件 EOF 的既有分类语义。实际重试遵守既有步内策略及可选 `AgentServerOptions.modelErrorPolicy`。

#### Scenario: 在首个增量前收到上游协议错误
- **WHEN** 上游发送 SSE 错误帧 `{"error":{"type":"provider_protocol_error"}}`（以及分别以 `error_type`、字符串 `code` 或扁平信封 `{"type":"error","code":"provider_protocol_error"}` 承载），尚未发出预览，策略允许第二次尝试且第二次成功
- **THEN** 首次尝试记录 `transport`、`details.transport.source = sse-error-token` 与对应的有界 `details.upstream`，第二次使用同一冻结请求，最终仅提交成功结果

#### Scenario: 已有预览时恢复并保留诊断
- **WHEN** 首次尝试发出非空预览后收到该错误，允许流中重试且预算充足，第二次成功
- **THEN** 退避前发出带 `hadDelta: true` 的 `attempt_retry`，保留首次尝试的有界上游详情和已观测用量，分别记录两次尝试，失败草稿不进入最终消息，已执行工具不重复派发

#### Scenario: 禁用重试或耗尽预算
- **WHEN** 已发出预览且关闭流中重试，或最大尝试次数为 1，或连续收到该错误直至耗尽尝试次数，或宿主经 `modelErrorPolicy` 对其返回 `fail`
- **THEN** 不再发起新请求，最终保留最后一次真实的 `transport` 失败与上游详情

#### Scenario: 退避中停止
- **WHEN** 收到该错误后的退避期间发生取消、打断或轮次超时
- **THEN** 按已有停止优先级结束，保留已失败的尝试，不创建下一次尝试

#### Scenario: 排除相似输入及冲突信号
- **WHEN** 分别收到仅消息提及 `provider_protocol_error` 的未知错误、同时含 `type: "api_error"` 与 `code: "provider_protocol_error"` 的错误、同时含 `type: "provider_protocol_error"` 与嵌入状态码 `401` 的错误、畸形 SSE JSON、缺少终止事件的 EOF，或 HTTP 200 非 SSE 响应返回同一错误对象
- **THEN** 前五种分别保持 `model-error`、`model-error`、`model-auth`、`invalid-stream` 和 `incomplete-stream`，非 SSE 响应沿用原 HTTP 分类（`invalid-request`），均不因该标识触发误分类

### Requirement: 线层上游原始错误零屏障直传（UpstreamRawError）

内置协议适配器在产出任意 `ModelError`（覆盖 HTTP 非 2xx、HTTP 2xx 非 SSE、SSE 错误帧［含裸字符串错误］、SSE 畸形/非法帧以及传输发送或流读异常）时，SHALL 在保持既有 `ModelError.details` 与持久化 `publicDiagnostics` 白名单零破坏的前提下，附加正交、有界且零出站凭据泄露的 `raw`（`UpstreamRawError`）快照，直接将上游原始错误交由下游业务与 `modelErrorPolicy` 处理：
- `raw` 按可得性保留 `httpStatus`（真实 HTTP 状态码）、`contentType`（`<= 256 B`）、`retryAfter`（原始头值，`<= 256 B`）、`requestId`（按 `x-request-id` / `request-id` / `openai-request-id` / `anthropic-request-id` / `cf-ray` 提取，`<= 256 B`）、`body`（安全 UTF-8 码点边界截断至 `<= 64 KiB` 且零 SDK 脱敏改写，含 `truncated` 标志）、`json`（上游响应体或 SSE 帧为合法 JSON 时的完整未裁剪解析值，保留厂商私有字段如 `metadata`/`detail` 数组/`sub_code`）与 `cause`（网络发送或流读异常的底层错误描述，`<= 4096 B`，且必须剥离 `://userinfo@` 代理凭据）；
- HTTP `407` 代理认证错误维持零读体快速返回（`details` 为空、`raw` 仅含 `httpStatus: 407`，不泄露代理凭据）。

#### Scenario: 厂商私有 JSON 字段、HTML 502 错误页、畸形 SSE 帧与网络异常通过 ModelError.raw 完整送达下游
- **WHEN** 分别收到：① OpenRouter 风格 SSE 错误帧 `{"error":{"type":"gateway_reset","code":502,"metadata":{"provider_name":"Bedrock","raw":"upstream reset"}}}`（携带 `x-request-id: req-xyz`）；② HTTP 400 FastAPI 风格 `{"detail":[{"loc":["body"],"msg":"bad field"}]}`；③ HTTP 502 HTML 网关页；④ SSE 帧 `data: <html>502</html>`（`invalid-stream`）；⑤ 带 Basic 认证代理的传输连接失败与 HTTP 407 响应
- **THEN** ①–④ 的 `ModelError.raw` 分别完整保留 `httpStatus`、`requestId`、`contentType`、有界原始 `body` 与未裁剪 `json`（如 `metadata.provider_name === 'Bedrock'`、`detail[0].msg === 'bad field'`、`<html>502</html>`），同时既有 `ModelError.details` 与持久化 `publicDiagnostics` 契约保持不变；⑤ 中 `raw.cause` 保留底层连接错误且绝不包含代理用户名/密码，HTTP 407 维持零读体且仅记录 `raw.httpStatus === 407`

