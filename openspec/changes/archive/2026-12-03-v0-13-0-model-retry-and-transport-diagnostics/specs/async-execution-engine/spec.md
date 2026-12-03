# async-execution-engine Delta Specification

共同 Schema：`async-execution-engine@0.5.0`（原 `0.4.0`）。

## MODIFIED Requirements

### Requirement: 11 相位 ReActLoop 与 BoundaryCommit 单一状态漏斗
每个活跃 `Conversation` 的推理驱动器（`ReActLoop`）SHALL 按显式定义的 11 个命名相位演进：`Idle`、`BoundaryCommit`、`BlockingCompact`、`Sampling`、`BatchAdmit`、`Coalescing`、`SuspendedWait`、`PairReceipts`、`CompletionGate`、`Paused` 与 `Closed`。

`BoundaryCommit` SHALL 作为跨步状态变更汇入对话历史的唯一串行提交边界：
1. 在 `Sampling`、工具并发执行或挂起等待期间到达的宿主 `steer` 指令与后台已终结工具结果，MUST 先驻留待交付缓冲，SHALL NOT 原地回改或插入已冻结的历史消息前缀；
2. 每次进入 `BoundaryCommit` 时，运行时按固定确定性顺序原子落盘已认领的 `Directive`（含 `activeBinding` 更新与新增用户消息）与已到达的后台工具终态交付块；当本步无新增输入、无迟到结果且无在途任务状态跃迁时，SHALL NOT 注入空动态状态消息（零变动零注入）；
3. 当单次模型尝试在 `Sampling` 相位（以及 `compaction` / `sideband` / `probe` / `recall` 辅助采样）因可重试模型错误失败时，受控退避重试循环 MUST 在同一冻结 `request:<requestRef>` 内原地执行（不引入第 12 相位），依次创建递增编号的 `attempt:<requestRef>:1, 2, ...`，并在采样与退避睡眠期间严格按 `cancel > interrupt > turnDurationMs > stream-idle-timeout` 优先级保持 `0ms` 即时抢占响应。

#### Scenario: 采样期间后台慢工具完成不污染当前在途前缀并在下一步 BoundaryCommit 交付
- **WHEN** 第 2 轮模型正在 `Sampling` 流式输出时，第 1 轮转入后台的慢查询完成并返回结果
- **THEN** 第 2 轮流式采样不受干扰直至当前批次闭合，该慢查询终态在随后进入第 3 轮前的 `BoundaryCommit` 相位一次性原子追加交付

#### Scenario: Sampling 退避等待期间收到 interrupt 或 cancel 立即 0ms 抢占退出
- **WHEN** 模型在 `attempt:1` 遇到 `transport` 失败并进入 `5,000 ms` 退避睡眠，10ms 后宿主提交 `interrupt` 或 `cancel`
- **THEN** 退避睡眠立即中止（不等待剩余退避窗口），不创建幽灵 `attempt:2` 且不泄漏 `maxTurnModelCalls` 额度：`interrupt` 直接重入 `BoundaryCommit`，`cancel` 立即按取消策略收尾

## ADDED Requirements

### Requirement: 可重试模型错误的步内受控退避重试与多尝试原子入账
在 `Sampling`（以及 `compaction`、`sideband`、`probe`、`recall` 采样）执行同一冻结请求 `request:<requestRef>` 时，运行时 SHALL 按对话 `Profile.limits.modelRetry` 策略（默认 `maxAttempts: 4`、`initialDelayMs: 500`、`maxDelayMs: 30_000`、`retryOnMidStream: true`；`maxAttempts: 1` 关闭重试）对可重试模型错误执行步内自动退避重试：
- **封闭可重试集合与抢占优先级**：仅当错误为模型协议错误、`retryable === true` 且 `code ∈ { 'transport', 'rate-limit', 'incomplete-stream', 'stream-idle-timeout' }` 时才允许自动重试；`context-overflow`、`invalid-request`、`model-auth`、`invalid-stream`、`model-error`（即使自定义协议误标 `retryable: true`）等均 MUST NOT 触发退避重试；采样收尾严格遵守 `cancel > interrupt > turnDurationMs > stream-idle-timeout` 优先级，并发取消或轮次超时绝不可误判为可重试 `stream-idle-timeout`；
- **流式中途（mid-stream）重试边界**：因流式 `delta` 严格属未落盘瞬态预览，`hadDelta` 追踪是否已发出至少 1 条非空 `delta` 预览事件（非 `turn` 用途不发射 `delta`，`hadDelta` 恒为 `false`）；当 `retryOnMidStream === true` 时允许在 `hadDelta === true` 后重试，并在退避前向 `WatchStream` 发射携带 `hadDelta: true` 的 `attempt_retry` 事件通知宿主清空旧尝试草稿；当 `retryOnMidStream === false` 且 `hadDelta === true` 时 MUST 立即中止重试；
- **退避计算与 `Retry-After` 尊重**：第 `k` 次失败后的退避按指数基线 `expBase = min(maxDelayMs, initialDelayMs * 2^(k-1))` 施加 `[0.5, 1.0]` 等幅抖动（`initialDelayMs === 0` 时 `jittered` 确定性为 `0ms`），并取 `delayMs = min(maxDelayMs, max(jittered, error.retryAfterMs))`；
- **多尝试持久记录、凭据轮换与部分用量保真**：每次尝试持久化独立记录 `attempt:<requestRef>:<number>`（`number = 1, 2, ...`），不重复覆写冻结 `request:<requestRef>`，每次重发前重新调用 `resolveCredential(ref)`；失败或被取消/超时中止的尝试 MUST 保留已观测的部分 `usage`、`finalFields` 与受控 `error.details`；在退避睡眠期间若发生取消或未来丢弃，MUST NOT 覆写已提交终态的 `:k` 或写入幽灵 `:(k+1)`；崩溃恢复 `recover()` MUST 结算任意编号（含 `number > 1`）的遗留 `pending` `attempt:*` 记录；
- **配额与截止边界**：单次逻辑步的重试不额外扣减 `maxTurnSteps`；重试决策前先检查 `modelCalls < maxTurnModelCalls`（已达上限则停止重试并呈现最后一次真实模型失败而非覆盖为 `turn-model-limit`），且仅在退避睡眠结束并通过取消/打断/超时校验后、提交 `attempt:<ref>:(k+1)` 前递增 `maxTurnModelCalls`；若配置了 `turnDurationMs` 且剩余时间 `<= 0`（含在退避睡眠期间因调度抖动耗尽截止窗口）则以 `turn-duration-exceeded` 失败且不创建 `attempt:<ref>:(k+1)`，若 `0 < remainingMs <= delayMs` 则不睡眠越界而是直接呈现原模型失败。

#### Scenario: 长跑中途流断流经自动退避重试在 attempt 2 恢复成功且保留两次用量
- **WHEN** 对话在 `attempt:1` 已流式吐出部分 `delta` 并上报部分输入用量后遭遇 `transport`（`stream-read-exception`），随后在 `attempt:2` 成功返回完整回复
- **THEN** `attempt:<ref>:1` 落盘为 `failed`（保留 `error.details.transport` 与部分 `usage`），`WatchStream` 在退避前发出 `attempt_retry`（`failedAttempt: 1, nextAttempt: 2, hadDelta: true, details.transport.source === 'stream-read-exception'`），`attempt:<ref>:2` 复用同一冻结请求并成功完成整轮，累计 `usage()` 同时涵盖两次尝试的实际消耗
