# `runtime/execution/` — 统一 11 相位 ReActLoop 执行引擎、单飞压缩与恢复收敛（L4 顶层）

`runtime/execution/` 实现单对话的完整 11 相位 ReActLoop 异步执行内核，将边界提交、单飞压缩协调、采样相位、内置车道、领域工具派发与配对回执、结算门控、显式恢复以及主循环编排解耦为十个严格无环的子模块。

## 架构位置与职责边界

本模块处于 [runtime/](../README.md) 顶层，向下协调 [tools/](../tools/README.md)、[taskboard.ts](../taskboard.ts)、[interaction.ts](../interaction.ts)、[scheduler/](../scheduler/README.md)、[context/](../context/README.md)、[sideband.ts](../sideband.ts)、[collaboration/](../collaboration/README.md) 以及 L0–L3（含 L2 [llm/attempt.ts](../../llm/attempt.ts)）；对外由 [session/session.ts](../../session/session.ts) 实例化 `ConversationTurnDriver` 与调用 `recoverSessionState`。

- **严格单向内部偏序**：`{ quotas, compaction } -> types -> { boundary, sampling, builtins } -> { dispatch, settle } -> recovery -> turnDriver`，零内部环路。
- **轮次核心表面固定 + 实时动态工具**：轮次开启及 `resumeRecoveredPendingInteractions` 时锁定不可变 `pinnedCoreSurface`（含内存 `HostSurfaceSnapshot.skills`）贯穿全轮，保护 Layer 3 技能正文与核心工具 KV Cache 稳定；每步 `BoundaryCommit` 与三点原子派发前重检读取最新动态 `toolGroups` 与三层覆盖。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [quotas.ts](quotas.ts) | 实现 Tier 1 单轮软预算跟踪器 `TurnQuotaTracker`（含 `hasModelCallBudget` 预检、暂停不计时、回 `idle` 清零）与 Tier 3 会话累计 Token 水位判定，并重导出 L2 `createStreamIdleWatchdog` 与 `tools/watchdog.ts` 的 `createToolWatchdog` |
| [compaction.ts](compaction.ts) | 实现单飞双水位 `CompactionCoordinator`（75% 后台异步单飞 + 95% 阻塞单飞复用、手动 `focus` 抢占与故障隔离，基于 [sideband.ts](../sideband.ts) 与 [compactionPlan.ts](../context/compactionPlan.ts)） |
| [types.ts](types.ts) | 定义 `DirectiveControl`、`ReducedBehaviorSet`、`TurnDriverHost`（含 `isCompatible` 漂移守卫、`modelRetry` 与 `onAttemptRetry` 回调）、`DriverExecutionContext`、`PendingDirectiveItem`、批次条目类型与 `raceWithAbort` |
| [boundary.ts](boundary.ts) | 实现 `BoundaryCommit` 漏斗：有效 surface 合成（锁定 `pinnedCoreSurface` 的核心工具、配置与内存 `skills`）、无覆盖顺序增量投影 `applyBindingDelta`（跨模型清理 `effort` 与夹紧 `maxOutputTokens`）、三点重检原子谓词 `recheckDomainToolBeforeDispatch`、经 `loadActiveWindowMessages` 与 `BranchMetaView` 零全历史 `pread` 装配活跃窗口上下文/TaskBoard 通知与预算计算、持久化指令队列排空、`inbox`/迟到调度结果/`stagedBackfills` 合并与 `FrozenRequest` 构造 |
| [sampling.ts](sampling.ts) | 基于 L2 [llm/attempt.ts](../../llm/attempt.ts) 与 [modelRetry.ts](../modelRetry.ts) 实现 `Sampling` 相位编排与步内有界退避重试循环（同 `requestRef` 下顺序写入 `attempt:<ref>:1, 2, ...` 而不重写 `request:<ref>`、逐次创建独立 `AttemptObservation` 并重解析凭证、失败提交前捕获 `hadDelta` 供 `retryOnMidStream` 裁决、退避休眠 0ms 响应取消/中断/超期、休眠后推进 `maxTurnModelCalls` 且绝不掩盖模型错误、发射第 17 类 `attempt_retry` 事件、保留 `context-overflow -> BlockingCompact` 多尝试序号提交；启用调度且 `stop === 'stop' | 'tools'` 时在同一原子提交批次持久标记源调用 `schedule.delivered = true`，当批次预估超 `768 KiB` 时安全按 `<= 512 KiB` 分块先行落盘 `deliveredChanges` 避免 `413 record-too-large`） |
| [builtins.ts](builtins.ts) | 实现全部内置系统工具的批次准入（持久化顶层 `callId` 与 `outcome.continuation`，透传 `batchSize`）与执行：`submit_turn_output`、`ask_user`、`task_board`、`background_task`、`search_tools`、`search_skills`、保 KV Cache 严格交集 `load_skill`（按模型上下文动态计算 `effectiveLimit` 与 `batchSize`，仅允许 `pinnedSurface.skills ∩ effectiveAllowedSkillIds`，不与历史 `loadedSkills` 求并集）、终态动态限幅 `read_artifact`（默认并夹紧至 `effectiveLimit`）、`recall_context`（辅助合成接入 `streamIdleTimeoutMs` 与 `modelRetry` 步内重试，发射省略 `turnId` 且 `hadDelta: false` 的 `attempt_retry`，失败时原子落盘 `failedAttempt` 杜绝 `pending` 泄漏）及五大 `conversation_*` 协作工具 |
| [dispatch.ts](dispatch.ts) | 实现领域工具批次准入（`BatchAdmit`：按实际物理固定提交开销调用 `selectMessageToolArguments` 保真写入 `conv:<cid>:msg:<idx>.toolCalls[].arguments` 且保持 `call:<ref>.rawArguments` 64 KiB 外置边界不变、持久化顶层 `callId`）、五车道并发调度、Point 1/2 派发前原子复核、`ApprovalGate` 并发槽位释放、全 3 处领域工具投影（前台、后台终态、后台服务就绪）接入上下文感知 `effectiveOutputLimit`、新提交停止冗余写入 `schedule.content` 及 `PairReceipts` 超 `768 KiB` 时先按 `<= 512 KiB` 分块落盘兄弟 ACK 更新 |
| [settle.ts](settle.ts) | 实现 `CompletionGate`（排空后台工具与活跃子对话、`strict` 契约、TaskBoard 防悬空守卫、`onBeforeSettle`/`settlePresets` 结算策略与 `Paused(host_pause)`）以及轮次取消/失败终态收口（`finalizeFailedTurn` 对 `ModelError` 经 `publicDiagnostics` 脱敏保留结构化 `details` 并保持非模型 `ServiceError.details` 原样透传） |
| [recovery.ts](recovery.ts) | 实现经 `BranchMetaView` 零历史 `pread`（洁净恢复）的两阶段显式 `Session.recover()` 收敛（已派发中断非幂等调用标记 `effectUncertain: true`；仅当实际同步配对终态 `role: 'tool'` 回执且调用已带 `schedule.ack` 时同步落盘 `schedule.delivered = true` 杜绝重投，而 Pass 4b 中先前步骤已配对运行中 ACK 的在途调用保持 `schedule.delivered` 未置位以确保恢复后经 `tool_scheduling_results` 交付其中断失败；兼容态下独立排空处于 `idle` 且存在持久化排队指令或可唤醒 `wake: 'always'` 收件箱［无待决 `ask_user`］的对话）与兼容会话存活待决 HITL 续跑（`resumeDriverRecoveredPendingInteractions` 在 Point 3 复核后锁定 `pinnedCoreSurface` 并按当前模型与 `Profile.context` 解析第 4 处领域输出上限 `effectiveOutputLimit`） |
| [turnDriver.ts](turnDriver.ts) | 精简 `ConversationTurnDriver` 编排器：持有单对话运行态、轮次级 `pinnedCoreSurface` 与同步排空句柄 `drainPromise`（由 `driver.whenIdle()`/`session.whenIdle()` 共同等待）；支持 `idle` 纯绑定变更原位落盘零幽灵轮次（`{ safePoint: true }`、省略 `turnId`）、`idle` 既有队列 FIFO 守卫、连续前导纯绑定指令单批吸收与无待决 `ask_user` 时的 `wake: 'always'` 收件箱续跑，串联 11 相位 ReActLoop |
