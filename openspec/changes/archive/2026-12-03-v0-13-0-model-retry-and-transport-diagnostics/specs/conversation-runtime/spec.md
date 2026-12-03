# conversation-runtime Delta Specification

共同 Schema：`conversation-runtime@0.7.0`（原 `0.6.0`）。

## MODIFIED Requirements

### Requirement: 三维解耦配额与按轮归零预算
SDK SHALL 将执行边界正交解耦为三类独立机制，并支持在 `Profile.limits` 声明步内模型重试策略 `modelRetry`：
1. **单轮软自主预算（Per-Turn Soft Autonomy Budgets）**：包含 `maxTurnSteps`、`maxTurnModelCalls`、`maxTurnToolCalls` 与 `turnDurationMs`，仅统计当前 `Conversation` 单次从 `'idle'` 进入 `'active'` 直至本轮结束期间的前台消耗；每次对话回到 `'idle'` 时，上述单轮计数器 MUST 全部自动归零。达到单轮上限时，对话完成当前配对收口并优雅结束本轮（或进入可恢复暂停），不损毁会话。步内模型重试不重复扣减 `maxTurnSteps`，仅在实际发出下一次尝试时计入 `maxTurnModelCalls` 并严格受剩余 `turnDurationMs` 约束。
2. **单步存活性看门狗与步内重试策略（Step Liveness Watchdogs & `modelRetry`）**：
   - 包含模型流式空闲超时 `streamIdleTimeoutMs`（每收到有效流分片即刷新计时，超时在三语言统一抛出可重试 `ModelError('stream-idle-timeout', retryable: true)` 并附 `{ limit, elapsedMs }` 详情，其中 `elapsedMs` 为自本次尝试启动起钳位至 `0..=86_400_000` 的总耗时毫秒数）与单工具调用执行超时 `toolExecutionTimeoutMs`（超时仅终止该慢工具并生成超时错误回执，不连带杀死同对话其他健康工具）；
   - `Profile.limits.modelRetry` 可选声明 `{ maxAttempts?: 1..=10 (默认 4), initialDelayMs?: 0..=60_000 (默认 500), maxDelayMs?: 0..=300_000 (默认 30_000), retryOnMidStream?: boolean (默认 true) }`；校验按缺省回填后的有效值强制 `effectiveMaxDelayMs >= effectiveInitialDelayMs`（即使 `maxAttempts === 1`），非法字段、同键 camelCase/snake_case 混传、非法类型或越界值在 `defineProfile` / `createAgentServer` / `updateSurface` 装配期均以 `400 invalid-profile` 拒绝；省略 `modelRetry`、空对象 `{}` 与显式全默认值 MUST 在规范表面描述符中归一化为同一 4 字段规范对象；`limits.modelRetry` 属于软运行参数，不进入 `implementationHash` v6（不触发既有 v6 会话 `409`），但纳入规范表面描述符使 `updateSurface` 可感知变更；`session.updateLimits` 仅接纳既有标量限额键，传入未知键或非标量键（含 `modelRetry`）MUST 以 `400 invalid-limits` 拒绝。
3. **可选会话累计安全水位（Session Cumulative Watermark）**：当宿主配置 `maxSessionTokens` 且累计消耗达到阈值时，对话 SHALL 在安全边界转入 `'paused'`（原因标记为 `quota_paused`）；宿主通过 `updateLimits` 提升上限并恢复后，对话从原断点继续推进。

#### Scenario: 长驻对话跨多轮交互不因单轮步数预算累积耗尽
- **WHEN** 对话配置 `maxTurnSteps = 5`，第 1 轮交互消耗 4 步后回到 `'idle'`，宿主随后发起第 2 轮输入并需要执行 4 步
- **THEN** 第 2 轮开始时单轮步数计数从 `0` 重新起算并顺利完成全部 4 步，不会因两轮合计 8 步而报错

#### Scenario: 会话级 Token 水位触发可恢复暂停与提额续跑
- **WHEN** 会话配置 `maxSessionTokens = 50000`，运行中累计消耗达 `50200`
- **THEN** 当前轮次在完成工具回执闭合边界后转入 `'paused'`（`quota_paused`），宿主调用 `updateLimits({ maxSessionTokens: 100000 })` 并唤醒后对话继续正常执行

#### Scenario: 非法 modelRetry 配置被装配期拒绝，合法调整不触发旧会话实现漂移
- **WHEN** 宿主声明 `limits.modelRetry: { maxAttempts: 0 }`、`{ initialDelayMs: 40000 }`（违反默认 `maxDelayMs = 30000`）或向 `updateLimits` 传入 `modelRetry`；另将既有 v6 会话所属 Profile 的 `limits.modelRetry` 由默认值调整为 `{ maxAttempts: 2, initialDelayMs: 100 }`
- **THEN** 非法 Profile 配置在 `defineProfile`/`createAgentServer`/`updateSurface` 立即以 `400 invalid-profile` 拒绝，向 `updateLimits` 传 `modelRetry` 以 `400 invalid-limits` 拒绝；合法调整对既有 v6 会话零 `409 implementation-incompatible` 且经 `updateSurface` 返回 `changed: true`（而将省略项显式补全为等价默认值返回 `changed: false`）
