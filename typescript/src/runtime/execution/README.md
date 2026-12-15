# `runtime/execution/` — 统一 11 相位 ReActLoop 执行引擎、单飞压缩与恢复收敛（L4 顶层）

`runtime/execution/` 实现单对话的完整 11 相位 ReActLoop 异步执行内核，将边界提交、单飞压缩协调、采样相位、内置车道、领域工具派发与配对回执、结算门控、恢复与 HITL 续跑、指令接纳与纯 FIFO 排空以及主循环编排解耦为十三个严格无环的子模块。

## 架构位置与职责边界

本模块处于 [runtime/](../README.md) 顶层，向下协调 [tools/](../tools/README.md)、[taskboard.ts](../taskboard.ts)、[interaction.ts](../interaction.ts)、[scheduler/](../scheduler/README.md)、[context/](../context/README.md)、[sideband.ts](../sideband.ts)、[collaboration/](../collaboration/README.md) 以及 L0–L3（含 L0 [util/async.ts](../../util/async.ts)、L2 [llm/attempt.ts](../../llm/attempt.ts) 与 L3 [surface/concurrency.ts](../../surface/concurrency.ts)）；对外由 [session/session.ts](../../session/session.ts) 与 [session/commitCoordinator.ts](../../session/commitCoordinator.ts) 实例化 `ConversationTurnDriver` 与调用 `recoverSessionState`。

- **严格单向内部偏序（0 环路，含类型导入）**：`{ quotas, compaction } -> types -> { boundary, sampling, builtins } -> { dispatch, settle } -> { recoveryHitl, driverDrain } -> { recovery, driverControl } -> turnDriver`。
- **轮次核心表面固定 + 实时动态工具**：轮次开启及 `resumeRecoveredPendingInteractions` 时锁定不可变 `pinnedCoreSurface`（含内存 `HostSurfaceSnapshot.skills`）贯穿全轮；每步 `BoundaryCommit` 与三点原子派发前重检读取最新动态 `toolGroups` 与三层覆盖。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [quotas.ts](quotas.ts) | 实现 Tier 1 单轮软预算跟踪器 `TurnQuotaTracker` 与 Tier 3 会话累计 Token 水位判定，重导出 `createStreamIdleWatchdog` 与 `createToolWatchdog` |
| [compaction.ts](compaction.ts) | 实现单飞双水位 `CompactionCoordinator`（75% 后台异步单飞 + 95% 阻塞单飞复用；使用 L0 `raceWithAbort` 消除与 `types.ts` 的类型环；禁用工具时预算拟合与实际请求均省略延迟目录；前缀拟合经 `buildSidebandResponseFormat('compaction', COMPACTION_PLAN_SCHEMA)` 与目标协议 `ProviderType` 完整计入结构化输出 schema 估算预算；所有 `finally` 结案分支调用 `onSettled` 回调支撑零轮询 `whenIdle()`） |
| [types.ts](types.ts) | 定义 `DirectiveControl`、`ReducedBehaviorSet`、`TurnDriverHost`（`terminateSubtree` 取代 `closeSubtree`，新增 `onIdleChange?: () => void` 与可选运行态 `modelErrorPolicy?: ModelErrorPolicy`）、`DriverExecutionContext`、`PendingDirectiveItem`、`PendingCancelState`（移除 `closeConversation`）与批次条目类型 |
| [boundary.ts](boundary.ts) | 实现 `BoundaryCommit` 漏斗：有效 surface 合成、顺序绑定投影 `applyBindingDelta`、实时 `bindingFallback`、三点重检谓词、经 `resolveEffectiveMaxSessionTokens` 统一解析 Profile 默认 vs 显式 `null` 会话配额、透传有效 `protocol` 经 `llm/estimate.ts` 计算协议感知上下文预算、持久化指令/收件箱/委派/调度结果排空与 `FrozenRequest` 构造 |
| [sampling.ts](sampling.ts) | 实现 `Sampling` 相位编排与步内有界退避重试循环、HITL 可重武装截止定时器，以及在 `commitMutex` 锁外且抢占判定之后统一经 `modelErrorPolicy` 裁决 `retry` / `compact_and_retry`（至多一次 `BlockingCompact`） / `fail` / fail-closed `400 invalid-model-error-policy` |
| [builtins.ts](builtins.ts) | 实现全部内置系统工具的批次准入与执行：`submit_turn_output`、`ask_user`（持久化 `replay: 'safe'`）、`task_board`、`background_task`、`search_tools`（仅持久化 `admitted` 确定的接纳候选）、`search_skills`、`load_skill`、`read_artifact`、`recall_context`（透传有效 `protocol`，合成重试循环在 `commitMutex` 锁外接入 `modelErrorPolicy` 并在 `fail` 或 `invalid-model-error-policy` 时保留原始 `attempt` 失败记录且平滑降级不中断主轮）及八大 `conversation_*` 协作工具（含 `conversation_terminate`）；系统内置工具失败统一经 `boundedErrorReceiptAndRecord` 保留 `ServiceError.details`（对 `ModelError` 经 `publicDiagnostics` 脱敏） |
| [dispatch.ts](dispatch.ts) | 实现领域工具批次准入、五车道并发调度、Point 1/2 派发前原子复核、在 `call:<callRef>` 持久化 `replay: 'safe' \| 'unsafe'`（并在状态更新与活态取消中严格保真）、`ApprovalGate` 并发槽位释放与上下文感知回执投影 |
| [settle.ts](settle.ts) | 实现 `CompletionGate`（Step ① 后台工具；Step ② 基于 `BranchMetaView.delegationsForTurn` 的 O(本轮委派数) 委派门控；Step ③ 结算策略与 `Paused(host_pause)`）以及轮次完成/取消/失败终态收口（`cancel` 不再关闭 `persistent` 对话） |
| [recoveryHitl.ts](recoveryHitl.ts) | 从 `recovery.ts` 拆出的 HITL 恢复子模块：收集未配对 `running` HITL 调用（`collectUnpairedHitlCallsForConversation`）、构造 `PausedUnpairedHitlPlan`（`preparePausedUnpairedHitlForResume`）及兼容态存活待决 HITL 异步续跑（`resumeDriverRecoveredPendingInteractions`，派发线性化点持久化 `replay` 并在取消时同步保留 `effectUncertain`） |
| [recovery.ts](recovery.ts) | 实现经 `BranchMetaView` 零历史 `pread` 的两阶段显式 `Session.recover()` 收敛（收敛未完成 `subtree-close:<targetId>` 与 `subtree-reparent:<targetId>`［幂等 BFS 深度/剩余深度/天花板收紧 + `<= 512 KiB` 分批落盘与终批墓碑］意图、严格依据持久 `call.replay` 判定重放安全且区分已批准 `tool_approval` 的 `!dispatchStarted -> not-executed` / `safe -> interrupted-by-crash` / `unsafe -> interrupted-unknown + effectUncertain`、4 类崩溃委派、已关闭节点残留记录、孤儿尝试与 `idle` 排空）并重导出 `recoveryHitl.ts` 类型与辅助 |
| [driverDrain.ts](driverDrain.ts) | 从 `turnDriver.ts` 拆出的排空子模块：定义 `DriverDrainContext`/`DriverLoopStartOptions`，实现严格持久化 FIFO（不再对 `idle` 队列做控制类型二次重排）的 `drainDriverFollowUpsLocked`、同步追踪 `drainPromise` 的 `scheduleDriverDrain` 与 `wakeDriverForPendingWork` |
| [driverControl.ts](driverControl.ts) | 从 `turnDriver.ts` 拆出的指令接纳子模块：实现 `enqueueDriverConfigSteer`、`enqueueDriverConfigFollowUp`、`applyDriverIdleBindingOnly`、`resumeDriverPausedWithHitlDirective`、`submitDriverFollowUp`、`submitDriverSteer`、`submitDriverInterrupt`、`trySchedulePreservedDrain` 及 `submitDriverCancel`（严格依据持久 `call.replay` 判定已派发未归调用 `result-unknown + effectUncertain`；在 `reclaimQueuedInputs === false` 取消回到 `idle` 并清零 `pendingCancel` 后自动触发保留 `followUp` 排空，支持级联取消延迟排空） |
| [turnDriver.ts](turnDriver.ts) | 精简 `ConversationTurnDriver` 编排器：委托 `driverControl.ts`/`driverDrain.ts` 处理指令接纳、取消后保留队列排空（`schedulePreservedDrainAfterCancel`）与纯 FIFO 排空，新增 `commitPausedResumeLocked` 支撑单锁原子 `session.resume()`/`session.resumeAll()`，串联 `CompactionCoordinator` `onSettled` 与 `wakeIdleWaiters -> host.onIdleChange()` 零轮询通知以及 11 相位 ReActLoop |
