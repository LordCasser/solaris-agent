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
| [compaction.ts](compaction.ts) | 实现单飞双水位 `CompactionCoordinator`（75% 后台异步单飞 + 95% 阻塞单飞复用；`runBlocking` 汇合在途后台压缩时竞态 `options.signal` 实现 0ms 中止退出而不杀死独立后台任务；手动 `compactNow` 在中止在途后台压缩与发射 `compaction_started` 前严格预检全部显式参数，任意差异覆盖项［`focus`/`prompt`/`model`/`toolsMode`/`maxOutputTokens`/`effort`］均抢占在途默认后台压缩；统一 `units.length === 0` 返 `no-units`、`compaction_settled` 封闭 `status`/`reason`［含 `stop-length`］与 `stopReason`；全路径复核 `isClosing`/`isClosed` 报 `409 conversation-closed`） |
| [types.ts](types.ts) | 定义 `DirectiveControl`、`ReducedBehaviorSet`（兼容三态 `effort?: ReasoningEffort | null` 与 `maxOutputTokens?: number | null`）、`TurnDriverHost`（含 `configureDescendant`、`isCompatible` 漂移守卫、`hasAnyDescendants`、`isClosing`、`closeSubtree`、原子 `cancelSubtree`、`modelRetry` 与 `onAttemptRetry` 回调）、`DriverExecutionContext`、`PendingDirectiveItem`、批次条目类型与 `raceWithAbort` |
| [boundary.ts](boundary.ts) | 实现 `BoundaryCommit` 漏斗：有效 surface 合成（锁定 `pinnedCoreSurface` 的核心工具、配置与内存 `skills`）、无覆盖顺序增量投影 `applyBindingDelta`（跨模型清理不兼容 `effort` 为 `null` 与夹紧 `maxOutputTokens`）、三点重检原子谓词 `recheckDomainToolBeforeDispatch`、经 `loadActiveWindowMessages` 与 `BranchMetaView` 零全历史 `pread` 装配活跃窗口上下文/TaskBoard 通知与 O(1) 向上动态校准预算计算（发前硬超窗统一报 `400 context-overflow`）、持久化指令队列排空、`inbox`/迟到调度结果/`stagedBackfills` 合并、暂停/配额检查后同轮换路由单次原子追加非授权 `route_handoff` 边界、`closed`/`isClosing` 中途写守卫与持久化未校准 `estimatedInputTokens` 及 `modelBindingHash` 的 `FrozenRequest` 构造 |
| [sampling.ts](sampling.ts) | 基于 L2 [llm/attempt.ts](../../llm/attempt.ts) 与 [modelRetry.ts](../modelRetry.ts) 实现 `Sampling` 相位编排与步内有界退避重试循环（同 `requestRef` 下顺序写入 `attempt:<ref>:1, 2, ...`、全部提交点实施 `closed`/`isClosing` 写守卫、失败提交前捕获 `hadDelta` 供 `retryOnMidStream` 裁决、退避休眠 0ms 响应取消/中断/超期、发射 `attempt_retry` 事件；仅在 `samplingProfile.context?.compaction !== undefined` 且满足 `maxTurnModelCalls`/`turnDurationMs` 预检时对上游 `context-overflow` 触发至多一次 `BlockingCompact`［`try/catch` 不掩盖原错、修复 `stillNeedsCompaction`、返回后先按 `cancel > interrupt > turnDurationMs` 判抢占］，净缩减后在同逻辑步创建新冻结 `request:<newRef>` 重发一次且不重复扣减 `maxTurnSteps`；启用调度且 `stop === 'stop' | 'tools'` 时标记 `schedule.delivered = true` 并对超 `768 KiB` 批次按 `<= 512 KiB` 分块落盘） |
| [builtins.ts](builtins.ts) | 实现全部内置系统工具的批次准入与执行：`submit_turn_output`、`ask_user`、`task_board`、`background_task`、`search_tools`、`search_skills`、保 KV Cache 严格交集 `load_skill`、终态动态限幅 `read_artifact`、`recall_context` 及七大 `conversation_*` 协作工具（含第 7 工具 `conversation_configure` 在 Lane 1 `control` 执行并走能力感知有界 `collaborationErrorReceiptAndRecord`） |
| [dispatch.ts](dispatch.ts) | 实现领域工具批次准入（持久化 `assistant.modelBindingHash`、`selectMessageToolArguments` 保真写入与顶层 `callId`）、五车道并发调度、Point 1/2 派发前原子复核、`ApprovalGate` 并发槽位释放、全 3 处领域工具投影上下文感知 `effectiveOutputLimit` 及超 `768 KiB` 分块落盘 |
| [settle.ts](settle.ts) | 实现 `CompletionGate`（排空后台工具与活跃子对话、`strict` 契约、TaskBoard 防悬空守卫、`onBeforeSettle`/`settlePresets` 结算策略与 `Paused(host_pause)`）以及轮次取消/失败终态收口（持久化全部非合成回复的 `modelBindingHash`，统一守卫 `closed`/`isClosing` 与 `turn.status === 'running'`，`ephemeral` 自动关闭回收排队状态并回退前台至 `rootConversationId`） |
| [recovery.ts](recovery.ts) | 实现经 `BranchMetaView` 零历史 `pread`（洁净恢复）的两阶段显式 `Session.recover()` 收敛（已派发中断非幂等调用标记 `effectUncertain: true`、`ephemeral` 恢复收口同步清理排队指令/收件箱/`stagedBackfills` 并重置前台至 `rootConversationId`、兼容态下独立排空处于 `idle` 且存在持久化排队指令或可唤醒 `wake: 'always'` 收件箱的对话）与兼容会话存活待决 HITL 续跑 |
| [turnDriver.ts](turnDriver.ts) | 精简 `ConversationTurnDriver` 编排器：持有单对话运行态、轮次级 `pinnedCoreSurface` 与同步排空句柄 `drainPromise`；`waitForRound` 收紧为 `hasInterruptiveBoundary() || wakeableInbox`（纯配置 `steer`/`configure()` 不打断工具合并窗口）；新增 `enqueueConfigSteer` / `enqueueConfigFollowUp` / `pruneSettledQueues`、`compactNow` 透传显式标志与 `Profile.context.compaction.{maxOutputTokens, effort}`、以及上游溢出 `retry-overflow` 跳过 `recordStep` 重复扣减；串联 11 相位 ReActLoop |
