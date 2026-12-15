## MODIFIED Requirements

### Requirement: 可重试模型错误的步内受控退避重试与多尝试原子入账
在 `Sampling`（以及 `compaction`、`sideband`、`probe`、`recall` 采样）执行同一冻结请求 `request:<requestRef>` 时，运行时 SHALL 按对话 `Profile.limits.modelRetry` 策略（默认 `maxAttempts: 4`、`initialDelayMs: 500`、`maxDelayMs: 30_000`、`retryOnMidStream: true`；`maxAttempts: 1` 关闭重试）与可选服务端 `AgentServerOptions.modelErrorPolicy`（缺省 `'default'`）对模型错误执行步内受控退避重试：
- **默认封闭可重试集合与抢占优先级**：在默认策略（`'default'`）下，仅当错误为模型协议错误、`retryable === true` 且 `code ∈ { 'transport', 'rate-limit', 'incomplete-stream', 'stream-idle-timeout' }` 时才允许自动重试；`context-overflow`、`invalid-request`、`model-auth`、`invalid-stream`、`model-error`（即使自定义协议误标 `retryable: true`）等在默认策略下均 MUST NOT 触发退避重试；当宿主显式配置自定义 `AgentServerOptions.modelErrorPolicy` 时，可基于受控上下文覆写重试、压制重试或请求单次压缩重试，但仍 MUST 严格服从本节及 `modelErrorPolicy` 的全部硬安全边界；采样收尾严格遵守 `cancel > interrupt > turnDurationMs > stream-idle-timeout` 优先级，并发取消或轮次超时绝不可误判为可重试模型错误或触发错误策略回调；
- **流式中途（mid-stream）重试边界**：因流式 `delta` 严格属未落盘瞬态预览，`hadDelta` 追踪是否已发出至少 1 条非空 `delta` 预览事件（非 `turn` 用途不发射 `delta`，`hadDelta` 恒为 `false`）；当 `retryOnMidStream === true` 时允许在 `hadDelta === true` 后重试，并在退避前向 `WatchStream` 发射携带 `hadDelta: true` 的 `attempt_retry` 事件通知宿主清空旧尝试草稿；当 `retryOnMidStream === false` 且 `hadDelta === true` 时 MUST 立即中止重试（硬 Profile 边界，自定义 `modelErrorPolicy` 亦不得绕过）；
- **退避计算与 `Retry-After` 尊重**：第 `k` 次失败后的默认退避按指数基线 `expBase = min(maxDelayMs, initialDelayMs * 2^(k-1))` 施加 `[0.5, 1.0]` 等幅抖动（`initialDelayMs === 0` 时 `jittered` 确定性为 `0ms`），并取 `delayMs = min(maxDelayMs, max(jittered, error.retryAfterMs))`；若自定义 `modelErrorPolicy` 为 `retry` 显式提供合法非负安全整数 `delayMs`，则取 `min(maxDelayMs, delayMs)`；
- **多尝试持久记录、凭据轮换与部分用量保真**：每次尝试持久化独立记录 `attempt:<requestRef>:<number>`（`number = 1, 2, ...`），不重复覆写冻结 `request:<requestRef>`，每次重发前重新调用 `resolveCredential(ref)`；失败或被取消/超时中止的尝试 MUST 保留原始真实 `error.code`、已观测的部分 `usage`、`finalFields` 与经 `publicDiagnostics(error.code, error.details)` 净化的 `error.details`；在退避睡眠期间若发生取消或未来丢弃，MUST NOT 覆写已提交终态的 `:k` 或写入幽灵 `:(k+1)`；崩溃恢复 `recover()` MUST 结算任意编号（含 `number > 1`）的遗留 `pending` `attempt:*` 记录；
- **配额与截止边界**：单次逻辑步的重试不额外扣减 `maxTurnSteps`；重试决策前先检查本轮已用模型调用计数 `modelCalls < maxTurnModelCalls`（已达上限则停止重试并呈现最后一次真实模型失败而非覆盖为 `turn-model-limit`），且仅在退避睡眠结束并通过取消/打断/超时校验后、提交 `attempt:<ref>:(k+1)` 前递增本轮已用模型调用计数 `modelCalls`；若配置了 `turnDurationMs` 且剩余时间 `<= 0`（含在退避睡眠期间因调度抖动耗尽截止窗口）则以 `turn-duration-exceeded` 失败且不创建 `attempt:<ref>:(k+1)`，若 `0 < remainingMs <= effectiveDelayMs` 则不睡眠越界而是直接呈现原模型失败。

#### Scenario: 长跑中途流断流经自动退避重试在 attempt 2 恢复成功且保留两次用量
- **WHEN** 对话在 `attempt:1` 已流式吐出部分 `delta` 并上报部分输入用量后遭遇 `transport`（`stream-read-exception`），随后在 `attempt:2` 成功返回完整回复
- **THEN** `attempt:<ref>:1` 落盘为 `failed`（保留 `error.details.transport` 与部分 `usage`），`WatchStream` 在退避前发出 `attempt_retry`（`failedAttempt: 1, nextAttempt: 2, hadDelta: true, details.transport.source === 'stream-read-exception'`），`attempt:<ref>:2` 复用同一冻结请求并成功完成整轮，累计 `usage()` 同时涵盖两次尝试的实际消耗

## ADDED Requirements

### Requirement: 可覆盖的统一模型错误处理策略（modelErrorPolicy）
`AgentServerOptions` SHALL 暴露可选的同步、纯运行态模型错误处理策略 `modelErrorPolicy`（各语言按惯例命名，缺省为 `'default'`），允许宿主在不编写自定义流式 `Protocol` 装饰器、不修改冻结请求语义的前提下，统一观察并覆盖全部 5 类模型采样用途（`turn`、`sideband`、`probe`、`compaction`、`recall`）的默认模型错误处理决策：
- **调用时机与无锁隔离**：仅在单次模型尝试产出 `ModelError` 且通过 `cancel > interrupt > turnDurationMs` 抢占检查与会话/对话关闭检查之后、严格在 `commitMutex` 与全部内部互斥锁之外调用；外部取消、打断、轮次超时、对话关闭及非模型 `ServiceError`（如凭据解析失败、模态不支持、工具错误、旁路输出 Schema 校验失败）MUST NOT 触发 `modelErrorPolicy`；默认 `'default'` 模式下零回调分配开销；
- **只读零出站凭据上下文（`ModelErrorContext`）**：向自定义回调传入隔离只读上下文（各语言按惯例使用只读对象/冻结 dataclass/不可变借用结构体与原生快捷访问器），包含会话 ID、对话 ID、可选轮次 ID（仅 `turn` 用途提供）、Profile ID、采样用途（`turn | sideband | probe | compaction | recall`）、冻结请求引用、完整模型键、Provider ID、有效线协议、失败尝试号、最大尝试数、`hadDelta`、`retryOnMidStream`、`overflowCompacted`、`compactionAvailable`、**未经 `publicDiagnostics` 人为裁剪的完整 `error` 快照**（`code`、原始 `message`、`retryable`、`retryAfterMs`、完整只读 `details` 副本［保留自定义 `Protocol` 附加字段与线层诊断］及 `raw`［`UpstreamRawError`，直传原始 HTTP 状态码/响应头/正文/完整 JSON/网络 `cause`］），以及 SDK 按内置规则预先计算好的 `defaultDecision`（`retry(delayMs)` / `compact_and_retry` / `fail`）；绝不暴露出站凭据、网关认证配置或内部可变句柄；
- **封闭决策集（`ModelErrorDecision`）**：各语言按原生惯例类型（可辨识联合 / 冻结 dataclass［兼顾字典互操作］/ 强类型枚举 / 值结构体构造器）表达 4 种明确动作：
  1. **`default`**：采纳 `defaultDecision`（当其为 `retry` 时直接复用 `defaultDecision.delayMs`，不二次重掷随机抖动）；
  2. **`retry`（可选 `delayMs`）**：以同一冻结请求进入下一次尝试；省略 `delayMs` 时复用 `defaultDecision.delayMs`（若 `defaultDecision` 为 `retry`）或按标准公式计算 `computeRetryDelayMs`；显式提供非负安全整数 `delayMs` 时钳位至 `[0, retryPolicy.maxDelayMs]`；
  3. **`compact_and_retry`**：请求在当前步执行单次 `BlockingCompact` 并基于新压缩视图重建冻结请求重试；
  4. **`fail`**：立即停止重试或压缩并呈现原始 `ModelError`；
- **不可绕过的 SDK 硬安全边界**：
  - `retry` 始终受限于 `attemptNumber < retryPolicy.maxAttempts`（`maxAttempts: 1` 恒禁止重试）、`!(hadDelta && !retryPolicy.retryOnMidStream)`、`turn` 的 `maxTurnModelCalls` 与 `turnDurationMs`（剩余 `<= 0` 报 `408 turn-duration-exceeded`，`0 < remainingMs <= effectiveDelayMs` 退化为 `fail`）；任一上限未满足时确定性退化为 `fail` 并呈现原 `ModelError`；
  - `compact_and_retry` 仅在同时满足 `purpose === 'turn'`、`!overflowCompacted`、`profile.context.compaction !== undefined`、`hasModelCallBudget` 与（若配置 `turnDurationMs`）`remainingTurnMs > 0` 时执行（`remainingTurnMs <= 0` 报 `408 turn-duration-exceeded`）；其余不满足结构条件的情形（含非 `turn` 用途、已压缩过一次、未配置 `compaction` 或模型调用配额耗尽）MUST 确定性退化为 `fail` 并呈现原 `ModelError`，严禁引发递归压缩或崩溃；若压缩执行失败或返回 `compacted: false`，在完成停止优先级检查后仍呈现原 `ModelError`；
- **同步回调隔离与 fail-closed 语义**：回调抛异常、panic、返回 Go `error`、返回 Promise/awaitable（Python 须主动关闭未等待协程）或返回非法决策结构（非对象、未知 `action`、多余字段、非 `retry` 附带 `delayMs`、负数/浮点/非有限 `delayMs`）时，运行时 MUST 在锁外安全隔离并以 **`400 invalid-model-error-policy`**（`details: { reason: 'callback-threw' | 'async-callback' | 'invalid-decision' }`）fail-closed 终止当前采样（`recall` 合成与 `compaction` 子调用按既有子调用降级语义收尾，绝不崩溃主轮或掩盖上游 `context-overflow`），且已提交的 `attempt:<ref>:<k>` MUST 完整保留原始 `ModelError` 与部分 `usage`，绝不发起额外重试或损坏日志。

#### Scenario: 自定义策略对网关私有 model-error 执行受控退避重试并完整保留原始诊断
- **WHEN** 宿主配置 `modelErrorPolicy` 识别 `ctx.error.code === 'model-error'` 且 `ctx.error.details.upstream.type === 'gateway_reset'` 返回 `{ action: 'retry', delayMs: 25 }`（另测传入超上限 `delayMs: 999_999` 钳位至 `maxDelayMs`），上游在 `attempt:1` 吐出部分文本预览与部分 `usage` 后发送该 SSE 错误帧，`attempt:2` 成功返回完整回复
- **THEN** `attempt:<ref>:1` 落盘保留原始 `code: 'model-error'`、`details.upstream.type === 'gateway_reset'` 与部分 `usage`；`WatchStream` 在退避前发出 `attempt_retry`（`code: 'model-error'`, `hadDelta: true`, `delayMs: 25`, `details.upstream.type: 'gateway_reset'`，绝不伪造 `'transport'`）；`attempt:<ref>:2` 复用同一冻结请求并成功完成整轮，累计 `usage()` 涵盖两次尝试

#### Scenario: 自定义策略对默认可重试的 429 配额耗尽或 provider_protocol_error 压制重试快速失败
- **WHEN** 宿主配置 `modelErrorPolicy` 对 `ctx.error.code === 'rate-limit'` 且 `ctx.error.details.upstream.type === 'insufficient_quota'`（或对 `provider_protocol_error`）返回 `{ action: 'fail' }`，上游返回对应错误且 `maxAttempts: 4`
- **THEN** 策略收到 `ctx.defaultDecision.action === 'retry'`，返回 `fail` 后仅执行 1 次真实上游请求、发射 `0` 条 `attempt_retry`，并立即以原错误码（`rate-limit` / `transport`）与完整有界 `upstream` 详情失败

#### Scenario: 自定义策略对未收录超窗报错触发单次 compact_and_retry，非 turn 或重复触发安全退化
- **WHEN** 用例 A：`turn` 对话配置了 `profile.context.compaction`，上游返回未被内置短语命中的 HTTP 400 `invalid-request`（`upstream.message: 'gateway token ceiling reached'`），宿主策略在 `ctx.compactionAvailable === true` 时返回 `{ action: 'compact_and_retry' }`，压缩后第二次请求成功；用例 B：同一策略在 `sideband`、`probe`、无 `compaction` 的 Profile 或当步已压缩过一次后再次返回 `{ action: 'compact_and_retry' }`
- **THEN** 用例 A 仅执行 1 次 `BlockingCompact` 并基于新冻结请求成功完成轮次（`attempt:1` 保留原始 `invalid-request` 诊断）；用例 B 不触发压缩也不崩溃，全部确定性退化为 `fail` 并呈现原 `ModelError`

#### Scenario: 自定义策略无法绕过 maxAttempts、retryOnMidStream、maxTurnModelCalls、turnDurationMs 与停止优先级
- **WHEN** 宿主配置始终返回 `{ action: 'retry', delayMs: 10 }` 的 `modelErrorPolicy`，分别在以下 5 种边界下收到失败：① `maxAttempts: 1` 或已达 `maxAttempts`；② `retryOnMidStream: false` 且 `hadDelta === true`；③ `maxTurnModelCalls` 已耗尽；④ `turnDurationMs` 剩余窗口 `<= 10ms`（及 `<= 0ms`）；⑤ 采样期间或退避期间发生 `cancel` / `interrupt`
- **THEN** ①②③ 均确定性退化为 `fail` 并呈现原 `ModelError`（绝不掩盖为 `turn-model-limit`）；④ 在 `0 < remaining <= 10ms` 时退化为原 `ModelError`、在 `remaining <= 0` 时返回 `408 turn-duration-exceeded`；⑤ 严格按 `cancel > interrupt > turnDurationMs` 结算，抢占先于失败时不调用 `modelErrorPolicy`，退避中抢占不写幽灵 `attempt:(k+1)`

#### Scenario: 全五类采样用途统一生效且回调异常、异步或非法决策均 fail-closed 保留原尝试诊断
- **WHEN** 分别在 `turn`、`sideband`、`probe`、`compaction` 与 `recall` 采样遇 `ModelError` 时验证策略调用；另分别注入抛异常/panic、返回 Promise/协程、返回未知 `action` 或负 `delayMs` 的 `modelErrorPolicy` 回调
- **THEN** 五类用途均收到准确 `purpose`、`providerId`、`protocol` 与 `turnId`（非 `turn` 省略）；非法或异常回调在 `turn`/`sideband`/`probe` 中均不崩溃驱动且返回 `400 invalid-model-error-policy`（携带对应 `reason`：`callback-threw` / `async-callback` / `invalid-decision`），`attempt:<ref>:1` 仍完好保存原始上游 `ModelError` 与部分 `usage` 且零额外重试；在 `recall` 与 `compaction` 子调用中分别按 `unavailable` 与 `compaction_settled(failed)` 平滑收尾而不破坏主轮
