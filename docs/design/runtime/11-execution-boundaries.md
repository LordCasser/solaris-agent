# 11. 执行边界、分层配额预算与活性看门狗

> **架构演进说明**：本章定义 `v0.20.0`（Schema v7）运行时的执行标识边界、采样器（`Sampler`）信号量短锁契约，以及**三层解耦的配额与期限模型（单轮自治软配额［含 POSIX `SIGTTIN` 传递冻表］ + 单步看门狗与 `modelRetry` + 基于 `confirmedSessionTokensLowerBound` 的会话成本水位）**。

## 11.1 执行实体与持久标识边界

运行时按实际持久化与追踪粒度命名各执行边界，不同实体的生命周期相互独立：

| 实体或标识 | 职责定位与生命周期边界 |
|---|---|
| `Session` | 持久工作区与协作边界；`close()` 仅可逆释放进程句柄与锁，物理销毁须经静止态 `deleteSession()` |
| `Conversation` | 独立上下文与执行载体；`persistent` 跨轮从 `idle` 反复复用，`cancel()` 仅停工不终结，当前分支不可逆终结须经 `terminate()` / `conversation_terminate` |
| `Turn` | 单次活跃推理与行动周期（由 `submit` / 含消息 `followUp` / 正式委派 `delegation` / `wake: 'always'` 收件箱唤醒启动，满足 `CompletionPolicy` 与 `CompletionGate` 收敛结束） |
| `DelegationRecord` | 正式结果型委派持久契约（`delegation:<callRef>`），不可变绑定发起轮 `(delegatorConversationId, delegatorTurnId)` 与目标轮 `(targetConversationId, targetTurnId)` |
| `Directive` | 经持久接纳的外部控制与正交行为事务，按 `requestId` 幂等去重 |
| `interactionId` | 统一 `InteractionChannel` 上的单条 HITL 请求标识（`ask_user` / `tool_approval`），绑定有限截止时间 `expiresAt` |
| `SidebandRun` | 针对闭合上下文快照发起的一次旁路采样实例（`sideband:<runId>`），按 `conversationId` 计入 `whenIdle()` |
| `requestRef` / `attempt` | 单份冻结的模型请求载荷（`requestRef`）及针对该请求发起的第 $n$ 次实际网络尝试（`attempt`，封闭 4 态） |
| `callRef` | 模型声明的单个工具调用身份（附顶层 `callId`），串联参数准备、关联 `interactionId`、宿主执行、原始证据与自适应模型投影 |
| `invocation` | 当前服务进程内某次活跃异步驱动循环持有的内存令牌；`close()` 或存储熔断时立即失效，不写入磁盘 |

## 11.2 `Sampler` 短锁与无阻塞挂起契约

主轮推理采样与 `sideband` / `probe` / `compaction` / `recall` 旁路采样共用同一受控 `Sampler` 通道，严格遵守**信号量仅包围网络流**原则：

1. **先落盘冻结请求，后申请并发许可**：调用方先将 `request:<requestRef>` 与 `attempt:<requestRef>:<n>` 写入日志，再在锁外申请模型并发信号量。
2. **信号量获取后复核有效性**：发出 HTTP 请求前复核 `invocation` 有效且对话未被 `interrupt` / `cancel` / `terminate` 中止，并按有效 Provider 动态解析 BYOK 凭证。
3. **`finally` 边界立即释放许可**：流闭合或异常中止时在 `finally` 立即归还信号量。对话处于工具等待（`Coalescing`）、HITL 或 `observe(wait=true)` 挂起（`SuspendedWait`）、`CompletionGate` 委派等待以及受控暂停（`Paused`）期间，**占用的模型并发许可恒为 `0`**，杜绝并发配额死锁。

## 11.3 三层正交配额、步内重试与活性看门狗架构

资源与时限控制拆解为三个职责正交的层次（在 `Profile.limits`、`Profile.humanInteraction` 与会话限额覆写中声明）：

```mermaid
flowchart TB
    subgraph T1["第一层：单轮自治软配额（Per-Turn Autonomy Budget — 每轮重置）"]
      B_Turn["maxTurnSteps · maxTurnModelCalls · maxTurnToolCalls · turnDurationMs\n仅防单轮无人值守死循环；Turn 回到 idle 即清零\n自身 HITL 等待与全部未结委派 HITL 阻塞 (SIGTTIN) 自动冻结 turnDurationMs 计时"]
    end

    subgraph T2["第二层：单步活性看门狗、modelRetry 与 HITL 有限超时"]
      B_Dog["streamIdleTimeoutMs (SSE 静默超时 -> 可重试 stream-idle-timeout { limit, elapsedMs })\nProfile.limits.modelRetry (4 码可重试退避 · 覆盖全 5 用途 · 发射 attempt_retry)\ntoolExecutionTimeoutMs (单工具超时，支持心跳续期)\naskTimeoutMs / approvalTimeoutMs (HITL 强制有限超时 + 默认回退)"]
    end

    subgraph T3["第三层：会话级可选成本水位（confirmedSessionTokensLowerBound — 确认下界口径）"]
      B_Sess["默认无累计次数硬顶（依托 ContextManager 长周期运行）\n可选 maxSessionTokens：按全物理分支 finalFields 确认的 input+output 下界判定\n触顶转入 Paused(quota_paused)，未提额前 resume()/resumeAll()/唤醒 directive 统一返 429"]
    end

    T1 --> T2 --> T3
```

### 第一层：单轮自治软配额（每轮 `Turn` 独立清零）

- **约束范围**：仅计量当前活跃 `Turn` 的前台推理步数（`maxTurnSteps`）、前台模型请求数（`maxTurnModelCalls`）、实际派发工具调用数（`maxTurnToolCalls`）及单轮纯活跃计算时长（`turnDurationMs`，超期三语言统一报 `408 turn-duration-exceeded`）。
- **完结即清零 & 步内重试计账**：回到 `idle` 时单轮计数器全部归零；步内 `modelRetry` 重试与上游溢出单次阻塞压缩重发**不重复扣减 `maxTurnSteps`**，仅在实际发出下一次尝试时计入 `maxTurnModelCalls` 并受剩余 `turnDurationMs` 约束。
- **原生事件与旁路豁免**：原生 `role: "event"` 运行事件（如 `conversation_consulted`、`conversation_inbox_delivery`、`delegation_settled`、`route_handoff`）以及 `ContextManager` 后台压缩 `sideband` 采样，均**不扣减**当前 `Turn` 的单轮步数与采样配额。
- **自身 HITL 与 POSIX `SIGTTIN` 传递冻表**：对话在 `InteractionChannel` 等待自身 `ask_user` / `tool_approval` 期间，或处于 `CompletionGate` Step ② 且本轮全部未结案委派均满足严格非空传递 HITL 阻塞谓词 `isDelegationHitlBlocked` 时，自动冻结 `turnDurationMs` 活跃计时时钟（双向 `stateChange` 通知保障即时冻结/解冻）。

### 第二层：单步活性看门狗、步内 `modelRetry` 与 HITL 有限超时

- **模型流式空闲超时（`streamIdleTimeoutMs`）**：监控单次 SSE 流相邻有效分片静默间隔，超时在三语言统一抛出可重试 `ModelError('stream-idle-timeout', retryable: true)` 并附 `{ limit, elapsedMs }`（`elapsedMs` 钳位至 `0..=86_400_000`）。
- **声明式步内重试策略（`Profile.limits.modelRetry`）**：可选 `{ maxAttempts?: 1..=10 (默认 4), initialDelayMs?: 0..=60_000 (默认 500), maxDelayMs?: 0..=300_000 (默认 30_000), retryOnMidStream?: boolean (默认 true) }`，强制 `effectiveMaxDelayMs >= effectiveInitialDelayMs`（非法报 `400 invalid-profile`）；属软运行参数，不进入 `implementationHash` v7 但纳入规范表面描述符使 `updateSurface` 可感知；`session.updateLimits` 拒绝非标量键（传 `modelRetry` 报 `400 invalid-limits`）。
- **单工具执行看门狗（`toolExecutionTimeoutMs`）**：超时仅失败该慢工具并返回错误回执，不连带杀死同对话其他健康工具。
- **HITL 强制有限超时（`askTimeoutMs` / `approvalTimeoutMs`）**：到期未获 `resolve` 时，`ask_user` 默认返回用户超时未回复提示，`tool_approval` 默认拒绝并失败（详见 [第 20.4 节](20-human-interaction-channel.md#204-防永久阻塞强制有限超时sigttin-联动与崩溃恢复)）。

### 第三层：会话级可选成本水位（独立确认下界核算与恢复门控）

- **有效上限解析统一规则**：三语言全路径（`BoundaryCommit`、`directive`、`resume`、`resumeAll`）统一按 `session:meta.maxSessionTokens` 覆写优先解析有效上限——`createSession` 省略时**不写入该键**，运行时自动回落目标对话所属 `profile.limits.maxSessionTokens`；调用 `session.updateLimits({ maxSessionTokens: null })` 显式落盘 `null` 以明确清除 Profile 默认限额。
- **独立确认下界（`confirmedSessionTokensLowerBound`）**：遍历整会话全部物理分支唯一 `(requestRef, number)` 尝试，**仅累加每条尝试经 `finalFields` 最终确认的 `input` 与 `output` 之和**（未确认临时流式快照按 `0` 计入，安全整数求和超 `2^53 - 1` 报 `503 usage-overflow`）。**严禁直接读取 `totals.tokens.total`**（因为任一不完整尝试都会将 `total` 置 `null`）。
- **暂停与 `429` 统一门控**：确认下界 `>= effectiveMaxSessionTokens` 时，对话在 `BoundaryCommit` 转入 `Paused(quota_paused)`（同步按 `WUNTRACED` 结案其承接的正式委派）。在宿主经 `session.updateLimits` 提升或清除限额前，调用 **`session.resume(id?)`**、**`session.resumeAll()`**（整批原子预检，任一超限整批拒绝绝不半数唤醒）或任何唤醒性 **`directive()`**（除 `cancel` 与空 `interrupt([])`）均在三语言统一零副作用返回 **`429 session-token-quota-reached { limit, actual }`**；静默调参仍可通过 `conversations.configure()` 执行。

## 11.4 并发、停止裁决与 `whenIdle()` 范围不变量

1. **步前汇合原子性**：中途到达的 `steer`、收件箱来信与旁路 `stagedEvents` 绝不篡改已冻结的在途 `requestRef`，统一在 `BoundaryCommit` 单批落盘生效。
2. **停止决定优先锁定**：一旦 `cancel` 或 `terminate` 决定先于模型响应、工具结果或 `interactions.resolve` 落盘，该轮锁定停止收尾方向，关联未决 HITL 单同批标为 `'cancelled'`。
3. **零轮询精确 `whenIdle()` 范围**：`session.whenIdle()` 与单对话 `conv.whenIdle()` 共用完全一致的工作范围定义（仅按整会话 vs 指定 `conversationId` 过滤）：等待目标范围的活跃主循环 `TurnDriver`、在途压缩 `compactor`、待排空 `followUp` 队列或可唤醒 `wake: 'always'` 收件箱、内存关闭屏障 `closingConversations`，**以及归属目标范围的在途 `sideband` / `probe`**；已进入 `'paused'` 或仅存崩溃未恢复的持久 `subtree-close:*` 意图不无限阻塞 `whenIdle()`，且单对话 `conv.whenIdle()` 绝不被无关忙碌兄弟对话阻塞。
