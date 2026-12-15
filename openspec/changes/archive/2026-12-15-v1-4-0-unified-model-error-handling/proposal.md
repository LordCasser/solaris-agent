# Proposal: v1.4.0 统一模型错误处理能力（SSE 协议错误默认识别与可覆盖运行期错误策略）

## Why

1. **生产默认分类缺口（原 `classify-sse-provider-protocol-errors` 诉求）**：
   Grow 使用 Solaris Rust SDK 1.3.0 时，同一会话的三个独立轮次均收到上游在 SSE 流中显式报告的结构化错误帧 `{"error":{"type":"provider_protocol_error","message":"Provider returned an invalid or incomplete event stream."}}`。每次失败的采样请求仅执行了 1 次即因落入不可重试的 `model-error` 而终止整轮，即使 `modelRetry` 仍有尝试预算；而后续发起的新请求均正常成功。该标识位于 SSE 错误帧内且明确指向流协议中断，在默认分类下应进入可重试的 `transport`（`source: 'sse-error-token'`），而非落入未知错误兜底。
2. **SDK 架构层扩展性缺口（可覆盖的默认错误处理策略）**：
   上游网关、多协议路由器与企业代理持续引入私有瞬态错误 token、非标准上下文超限文案，以及需要快速失败而不应白烧重试额度的确定性错误（如 HTTP `429` 携带 `insufficient_quota` / `billing_hard_limit_reached` 或特定网关 `5xx`）。当前运行期重试与压缩分支完全硬编码在 `sampling` / `sideband` / `recall` 内部：
   - 仅硬编码的 4 个 `RETRYABLE_MODEL_CODES` 可执行步内重试；
   - 仅硬编码的 `context-overflow` 可触发单次 `BlockingCompact` + 重试；
   - 宿主若想针对某个代理网关的私有错误开启重试、压制特定 429/5xx 的默认重试、调整退避延迟，或针对未收录的超窗文案触发一次压缩重试，只能等待 SDK 发版，或自行编写沉重的流式 `Protocol` 装饰器去拦截异步流并重写分类（极易破坏 `publicDiagnostics`、`WatchStream` 与 `attempt` 诊断一致性）。

关联 PRD：[M-03、U-02](../../../docs/prd/model-usage.md) 与 [W-01](../../../docs/prd/workflow.md)。前置变更为已归档的[步内重试与传输诊断](../archive/2026-12-03-v0-13-0-model-retry-and-transport-diagnostics/proposal.md)、[上游错误诊断与溢出对齐](../archive/2026-12-07-v1-1-0-upstream-error-diagnostics-and-overflow-parity/proposal.md)及[开放式绑定失效兜底（`bindingFallback`）](../../specs/session-configuration/spec.md)。本提案完整合并并取代未合入草案 `classify-sse-provider-protocol-errors`。

## What Changes

采用“默认线层更准 + 运行期策略可覆盖”的两层统一设计，四语言（TypeScript / Python / Rust / Go）同步落地：

- **Layer 1 — 内置 SSE 流协议错误默认识别与上游原始错误零屏障透传（`model-catalog@1.2.0`）**：
  - 在内置协议适配器（`chat-completions`、`openai-responses`、`anthropic-messages`）共享的 SSE 错误帧分类路径中，**仅当已识别的 SSE 错误对象原本会落入未知 `model-error` 兜底时**，精确匹配结构化字段 `type`、`error_type` 或字符串 `code` 的值 `provider_protocol_error`，将其归类为可重试的 `transport`（`details.transport.source = 'sse-error-token'`），并按 `publicDiagnostics` 保留有界 `details.upstream`。
  - 严禁从消息文本（`message`/`detail`）推断，严禁覆盖已命中的显式错误类别（含 `api_error` 等 `TOKEN_CLASSES` 明确映射）或嵌入状态码分类（如 `code: 401`），且保持非 SSE 响应、畸形 SSE JSON（`invalid-stream`）与缺终止事件 EOF（`incomplete-stream`）的原有语义不变。
  - **上游原始错误直传（`ModelError.raw` / `UpstreamRawError`）**：在保持既有 `ModelError.details` 与持久化 `publicDiagnostics` 契约零破坏的前提下，为 `ModelError` 增设正交、有界（正文上限 `64 KiB`、传输异常 `cause` 上限 `4 KiB` 且剔除 URL 代理凭据、HTTP `407` 保持零读体）的 `raw` 字段，尽量将上游原始错误（`httpStatus`、`contentType`、`retryAfter`、`requestId`、原始 `body`/`truncated`、完整未裁剪的原始 `json` 信封及网络/流读底层 `cause`）直接送达下游业务与 `modelErrorPolicy`，不在 SDK 边界人为制造信息屏障。
- **Layer 2 — 服务端可覆盖的统一模型错误处理策略（`async-execution-engine@1.1.0` + `session-service@1.3.0`）**：
  - 参照既有 `AgentServerOptions.bindingFallback` 与 `AgentServerOptions.watch` 的纯运行态策略模式，在 `AgentServerOptions` 暴露可选 **`modelErrorPolicy`**（默认 `'default'`，支持传入同步纯函数回调），在 `createAgentServer` 触碰磁盘、获取锁、连接 MCP 或绑定 `SkillLoader` 前同步校验（非法报 `400 invalid-server-config { field: 'modelErrorPolicy' }`）；不进入 `SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7，不随 `updateSurface` 热更。
  - 在全部 5 类模型采样用途（`turn`、`sideband`、`probe`、`compaction`、`recall`）的 `ModelError` 失败路径上统一经由单一评估入口裁决（严格位于锁外且位于 `cancel > interrupt > turnDurationMs` 抢占检查之后）：
    - 向回调提供只读、零出站凭据、不可变隔离的 **`ModelErrorContext`**（含会话/对话/轮次/Profile/用途/请求引用/模型/Provider/协议、尝试计数与上限、`hadDelta`、`retryOnMidStream`、`overflowCompacted`、`compactionAvailable`、**未经 `publicDiagnostics` 裁剪的完整 `error` 快照［含 `code`/`message`/`retryable`/`retryAfterMs`/完整 `details` 副本与 `raw: UpstreamRawError`］**，以及 SDK 已预先计算好的 **`defaultDecision`**）；
    - 回调返回封闭决策 **`ModelErrorDecision`**：`default`（沿用 SDK 默认决策且不重掷抖动）、`retry`（可选非负安全整数 `delayMs`，自动钳位至 `[0, retryPolicy.maxDelayMs]`，省略时沿用标准指数退避 + `Retry-After`）、`compact_and_retry`（请求单次阻塞压缩并重建冻结请求）或 `fail`（立即终止失败，支持对默认可重试的 429/5xx/`provider_protocol_error` 快速失败）。
  - **SDK 硬安全不变量不可绕过**：自定义策略永远不得绕过 `cancel > interrupt > turnDurationMs` 停止优先级、`attemptNumber < retryPolicy.maxAttempts`（`maxAttempts: 1` 仍为硬开关）、`hadDelta && !retryPolicy.retryOnMidStream`（Profile 流中重试禁令）、`maxTurnModelCalls` 配额守卫、`turnDurationMs` 剩余时间守卫，以及 `compact_and_retry` 四重资格守卫（仅 `purpose === 'turn'`、`!overflowCompacted`、`profile.context.compaction !== undefined` 且配额/时限充足，否则确定性退化为 `fail`）。
  - **回调隔离与 fail-closed 安全**：仅支持同步调用；回调抛异常/panic/返回 Go `error`、返回 Promise/awaitable 或返回非法决策结构时，均在锁外捕获并 fail-closed 返回 **`400 invalid-model-error-policy`**（`details: { reason: 'callback-threw' | 'async-callback' | 'invalid-decision' }`；`recall` 合成与 `compaction` 内部子调用沿用既有平滑降级），同时确保已落盘的 `attempt:<ref>:<k>` 完好保留原始上游 `ModelError` 与部分 `usage`，零额外重试、零驱动崩溃、零日志损坏。
  - **诊断诚实性与封闭枚举零漂移**：无论默认还是策略触发重试，`attempt.error` 与 `WatchStream` `attempt_retry` 均忠实保留原始 `ModelError.code` 与 `publicDiagnostics(code, details)`，严禁伪造 `transport` 或丢弃 `details.upstream`；`RETRYABLE_MODEL_CODES`（4 项）、`NonRetryableModelCodes`（11 项）、`TRANSPORT_SOURCES`（7 项）、`INVALID_STREAM_REASONS`（16 项）与 `turns()` 的 15 码读时 `retryable` 派生表保持严格不变。
- **版本对齐（`1.4.0`）**：
  - 根规格基线与四语言包（TypeScript、Python、Rust、Go 及 `go/mcp`）同步升至 **`1.4.0`**，对应推进 3 份共同 Schema：`model-catalog@1.2.0`、`async-execution-engine@1.1.0`、`session-service@1.3.0`（其余 9 份共同 Schema 保持不变）。

## Impact

- **持久化与实现指纹零漂移**：`SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7 完全不变；既有 v7 数据卷无需迁移，重启变更 `modelErrorPolicy` 绝不触发 `409 implementation-incompatible`。
- **默认行为兼容性评估（`1.x`）**：
  - 未配置 `modelErrorPolicy`（或 `'default'`）时零额外回调开销，除 SSE `provider_protocol_error` 错误帧由未知兜底 `model-error` 修正为 `transport` 外行为逐字节不变。
  - 针对 `provider_protocol_error` 分类改进：命中该帧时宿主可能观察到按既有 `modelRetry` 策略执行的额外尝试、用量与 `attempt_retry`，耗尽预算时最终失败码为 `transport`（与 `v1.1.0` 将 `invalid_request` 超窗文案修正为 `context-overflow` 同属准确度修正而非协议破坏）；依赖单次调用的宿主可沿用 `maxAttempts: 1`，或通过新暴露的 `modelErrorPolicy` 对 `provider_protocol_error` 精确返回 `fail` 而不关闭其他重试。
- **TypeScript 窄幅类型放宽说明（按 `1.x` 兼容性例外规则显式披露）**：
  - **变更点**：TypeScript 公开类型 `AttemptRetryWatchEvent.code` 由 `RetryableModelCode`（4 字面量联合）放宽为 `string`（与 `turn_failed.code: string` 以及 Python `str` / Rust `String` / Go `string` 完全对齐）；`RetryableModelCode` 类型与 `RETRYABLE_MODEL_CODES` 常量导出保持不变。
  - **无法延期至 `2.0.0` 的原因**：一旦允许宿主经 `modelErrorPolicy` 对 `model-error` / `invalid-stream` 等非内置可重试错误执行重试，`attempt_retry.code` 必须诚实报告失败尝试的真实 `ModelError.code`，以与持久 `attempt.error.code` 及 `publicDiagnostics(code, details)` 白名单严格一致；若强行塞入 `RetryableModelCode` 会导致伪造 `'transport'` 并在 `publicDiagnostics('transport', ...)` 中丢失全部 `details.upstream`。
  - **影响范围与升级路径**：Python / Rust / Go 为 100% 源码与二进制兼容；TypeScript 在未配置自定义 `modelErrorPolicy` 时运行期值域仍严格落于 4 个 `RetryableModelCode` 内，读取/日志/比较 `ev.code` 的代码无影响；仅对直接将 `ev.code` 赋给 `RetryableModelCode` 或对 4 字面量做无 `default:` 穷举 `switch` 的 TypeScript 调用方产生编译提示，升级只需补充 `default:` 分支或以 `RETRYABLE_MODEL_CODES.has(ev.code)` 窄化。
- **明确非目标**：跨模型自动降级/故障切换（破坏冻结请求身份 `M-03`，应由宿主通过 `steer` / `route_handoff` 显式编排）、领域工具自动重试（非幂等外部副作用）、回调内异步 I/O，以及改写底层 `attempt.error.code`。
