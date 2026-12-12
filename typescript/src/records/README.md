# `records/` — Schema v7 正交键空间持久记录语义层（L1）

`records/` 定义会话 JSONL 日志中全部核心持久化记录的数据模型、正交键构造/解析器、冷重放完整性校验与纯函数派生视图。

## 架构位置与职责边界

本模块位于 **L1**，位于 L0（[errors/](../errors/README.md)、[util/](../util/README.md)）与同层 [definitions/](../definitions/README.md) 之上、严格位于 L2 [storage/](../storage/README.md) 与 [llm/](../llm/README.md) **之下**（零上行导入，内部同样严格无环），供 L2–L5 统一消费：

- **纯语义与零 I/O**：本模块只解释已提交记录字典（`ReadonlyMap<string, unknown>`）并构造 `{ id, value }` 变更项（[change.ts](change.ts)），在冷重放与提交边界执行严格结构校验（违规抛 `503 corrupt-session`）。
- **正交键空间（`SESSION_SCHEMA_VERSION = 7`）**：统一使用 `session:meta`、`session:overrides`、`conversation:<cid>`（含 `stagedEvents`、规范化 `ActiveBinding.{loadedSkills,instructionPreset}` 与 `PauseReason: 'implementation-drift'`）、`delegation:<callRef>`、`subtree-close:<targetId>`（超宽子树分批关闭持久意图）、`subtree-reparent:<targetId>`（超宽开放子树分批重挂载持久意图）、`conv:<cid>:msg:<seq>`（原生 `role: 'event'` 一等公民）、`conv:<cid>:turn:<turnId>`、`conv:<cid>:board`、`conv:<cid>:inbox:<messageId>`、`conv:<cid>:pending-directive:<requestId>`、`conv:<cid>:compaction:<viewId>`、`sideband:<cid>:<runId>`、`interaction:<interactionId>`、`node:<seq>` / `branch:<id>` / `point:<id>` / `current`。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [change.ts](change.ts) | 零依赖变更项叶类型 `Change = { id: string; value: unknown }`，供 `records/` 向下产出变更并由 [storage/journalCodec.ts](../storage/journalCodec.ts) 重导出 |
| [message.ts](message.ts) | 持久消息叶类型 `StoredToolCallEntry` 与 `StoredMessage`（支持原生 `role: 'event'` 含 `event`/`meta?`/`parts?`，真实 `assistant` 消息支持可选 `modelBindingHash?: string`，彻底移除 `synthetic` 与历史死字段 `kind`），供 `conversation.ts` 与 `runtimeEvent.ts` 单向共享 |
| [runtimeEvent.ts](runtimeEvent.ts) | 定义封闭 12 类 `RUNTIME_EVENT_KINDS`（9 类持久化 + 3 类瞬态专属）、`ROUTE_HANDOFF_CONTENT`、`StagedRuntimeEventRecord`、9 类事件构造器（`buildConsultedEvent`/`buildInboxDeliveryEvent`/`buildDelegationAssignedEvent`/`buildDelegationSettledEvent`/`buildStrictModeNudgeEvent`/`buildTaskBoardSettleReminderEvent`/`buildCompletionSettleFeedbackEvent`/`buildRouteHandoffEvent`/`buildToolSchedulingResultsEvent`）、重放校验 `parseStagedRuntimeEvent` 与 `materializeRuntimeEvents`（严格禁止写入 `synthetic`/`toolCalls`/`callId`/`callRef`/`name`/`isError`） |
| [delegation.ts](delegation.ts) | 定义持久 `delegation:<callRef>` 记录（`DelegationRecord`、`DelegationKind`、`DelegationStatus`、`DelegationOutcome`）、有界 `buildDelegationOutcome`（文本 `<= 4096 B` `summary`、契约 `<= 8192 B` `output`）、`parseDelegationRecord` 与基于 `BranchMetaView.delegationsForTurn` 的 O(本轮委派数) 零历史 `pread` `loadDelegationsForTurn`（支持元数据前置过滤 `metaFilter`）及 `loadDelegations`/`loadDelegationsForTarget`/`loadDelegationByRef` |
| [branchMetaView.ts](branchMetaView.ts) | 零同级 `records/*` 依赖的 L1 二级元数据 DTO（`MessageMeta`、`AttemptMeta`、`CallMeta`、`RequestMeta`、`LifecycleMeta`［`kind: 'delegation' \| 'subtree-close' \| 'subtree-reparent'`］、`CalibrationSampleSlot`、`TimelineRowMeta`、`RowMeta`、`JournalManifestSummary`、`ShallowRequestResponse`、`BranchMetaView`［含 O(1) `latestCalibrationSample?(cid)` 与 O(本轮委派数) `delegationsForTurn?(delegatorCid, delegatorTurnId)`］）与 `WeakMap` 绑定器 |
| [metaIndex.ts](metaIndex.ts) | 共享中性键前缀、Unicode 标量码点安全截断（`truncateCodePoints`）与 `preview`/`contentBytes` 提取器（提取 `MessageMeta.event`、`search_tools` 显式 `admitted` 准入列表［兼容旧 `1.0.0`–`1.2.0` 日志回退 `discovery.candidates`］、`delegation:` 委派元数据及 `subtree-close:`/`subtree-reparent:` 生命周期元数据）、预水合 `extractPhysicalResultBodyRefs`、逻辑响应还原后的 `extractRowMeta`、零拷贝增量叠层 `OverlayRecords`（同步实现 `latestCalibrationSample` 与 `delegationsForTurn`）及 `computeBranchSummary` 摘要构造器 |
| [conversation.ts](conversation.ts) | 定义 `SESSION_SCHEMA_VERSION = 7`、`assertSupportedSessionSchema`、严格 Merge-Patch 校验 `assertStrictMetadataPatch`、正交键构造/解析器与 `SessionMetaRecord`（省略 `maxSessionTokens` 表示继承 Profile 默认值、显式 `null` 表示清除）、`maybeResetForegroundOnClose`、`SessionOverridesRecord`、`ConversationToolPool`、`ActiveBinding`、`PauseReason`、`ConversationRecord`、`TurnRecord`、`PostToInboxWakeMode`、`InboxMessageRecord` / `compactCancelledInboxRecord`、`PendingDirectiveRecord`（移除已废弃 `closeConversation` 字段，读取时仍宽容兼容旧 v7 日志）/ `QueuedPendingDirectiveRecord` / `compactReclaimedPendingDirective`、分批提交工具、超宽子树持久关闭意图（`SUBTREE_CLOSE_PREFIX`、`SubtreeCloseIntentRecord`）与持久重挂载意图（`SUBTREE_REPARENT_PREFIX`、`SubtreeReparentIntentRecord`、`subtreeReparentTombstoneChange`、`hasActiveSubtreeReparentIntent`、`loadActiveSubtreeReparentIntents`）、`CompactionViewRecord`、`SidebandRunRecord` 及加载校验函数 |
| [taskBoard.ts](taskBoard.ts) | 重导出 `definitions/taskBoard.ts` 类型，提供 `conv:<cid>:board` 键构造、初始化/更新校验（`applyTaskBoardUpdate`）与冷重放解析（Layer 7 XML 提醒与结算守卫位于 [runtime/taskboard.ts](../runtime/taskboard.ts)） |
| [interaction.ts](interaction.ts) | 定义 `InteractionRecord`、`InteractionKind`、`InteractionStatus`、`InteractionTimeoutBehavior`，实现 `interaction:<id>` 键解析、构造、冷重放校验及基于 `BranchMetaView` 的零全表 `loadPendingInteractions` |
| [timeline.ts](timeline.ts) | 定义 `TimelineNode`、`TimelineBranch`、`TimelinePoint`、`CurrentMarker` 与 `TimelineIndex`，实现基于键集的 `checkedTimeline`、前驱链推导 `chain`/`visible`、基于 `BranchMetaView` 的零全表静止安全点判据 `pointReady`（核验 `stagedEvents.length === 0`、无开放 `delegation` 且无活跃 `subtree-close:*` / `subtree-reparent:*` 意图）、`OpenWork`（含可选 `reparenting`）与 `CompactionView` 分支继承 |
| [closure.ts](closure.ts) | 定义 `ClosureMessage`，优先经 `BranchMetaView` 零全表计算已完全闭合的工具与对话步边界（将原生 `role: 'event'` 纳入合法闭合边界） |
| [attempt.ts](attempt.ts) | 定义 `AttemptKey` 与 `IdentifiedAttempt`，提供 `attemptKey`、`parseAttemptKey`、`uniqueAttemptForms` 与 `requestAttempts`（具体尝试载荷结构位于 [llm/attempt.ts](../llm/attempt.ts)） |
| [binding.ts](binding.ts) | 定义 `BindingRecord` 与 `BINDING_KEY`，提供 `bindingRecord` 构造器与 `checkedBinding` 重放校验 |
