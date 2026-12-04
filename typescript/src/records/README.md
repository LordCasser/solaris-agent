# `records/` — Schema v6 正交键空间持久记录语义层（L1）

`records/` 定义会话 JSONL 日志中全部核心持久化记录的数据模型、正交键构造/解析器、冷重放完整性校验与纯函数派生视图。

## 架构位置与职责边界

本模块位于 **L1**，位于 L0（[errors/](../errors/README.md)、[util/](../util/README.md)）与同层 [definitions/](../definitions/README.md) 之上、严格位于 L2 [storage/](../storage/README.md) 与 [llm/](../llm/README.md) **之下**（零上行导入，内部同样严格无环），供 L2–L5 统一消费：

- **纯语义与零 I/O**：本模块只解释已提交记录字典（`ReadonlyMap<string, unknown>`）并构造 `{ id, value }` 变更项（[change.ts](change.ts)），在冷重放与提交边界执行严格结构校验（违规抛 `503 corrupt-session`）。
- **正交键空间（`SESSION_SCHEMA_VERSION = 6`）**：统一使用 `session:meta`、`session:overrides`、`conversation:<cid>`（规范化 `ActiveBinding.{loadedSkills,instructionPreset}`）、`conv:<cid>:msg:<seq>`、`conv:<cid>:turn:<turnId>`、`conv:<cid>:board`、`conv:<cid>:inbox:<messageId>`、`conv:<cid>:pending-directive:<requestId>`、`conv:<cid>:compaction:<viewId>`、`sideband:<cid>:<runId>`、`interaction:<interactionId>`、`node:<seq>` / `branch:<id>` / `point:<id>` / `current`。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [change.ts](change.ts) | 零依赖变更项叶类型 `Change = { id: string; value: unknown }`，供 `records/` 向下产出变更并由 [storage/journalCodec.ts](../storage/journalCodec.ts) 重导出 |
| [message.ts](message.ts) | 持久消息叶类型 `StoredToolCallEntry` 与 `StoredMessage`（真实非合成 `assistant` 消息支持可选 `modelBindingHash?: string`，仅依赖 `definitions/content.ts`），供 `conversation.ts` 与 `synthetic.ts` 单向共享 |
| [branchMetaView.ts](branchMetaView.ts) | 零同级 `records/*` 依赖的 L1 二级元数据 DTO（`MessageMeta`、`AttemptMeta`、`CallMeta`［独立 `argsArtifactRef` 与 `preparedArtifactRef`］、`RequestMeta`［含 `resultBodyArtifactRef`、未校准 `estimatedInputTokens?` 与 `modelBindingHash?`］、`LifecycleMeta`、`TimelineRowMeta`、`RowMeta`、`JournalManifestSummary`、`ShallowRequestResponse`、`BranchMetaView`［含 `allPhysicalRequests`、O(1) `attemptByKey` 与 `firstCallChangeIndex` 支撑 `artifactSource` 跨语言 CAS 确定性破平及零 I/O `usage` 终态去重］）与 `WeakMap` 绑定器（`attachBranchMetaView`、`getBranchMetaView`），供 L1–L5 按分支执行 O(working_set) 零全表 `pread` 查询 |
| [metaIndex.ts](metaIndex.ts) | 共享中性键前缀、Unicode 标量码点安全截断（`truncateCodePoints`）与 `preview`/`contentBytes` 提取器（纯图片消息 `contentBytes = 0` 且回退 `"[image]"`，且仅采集显式外置 `artifactRef` 绝不混入 `<= 8 KiB` 内联图片 `sha256`）、预水合 `extractPhysicalResultBodyRefs`、逻辑响应还原后的 `extractRowMeta`（提取 `RequestMeta.{estimatedInputTokens, modelBindingHash}` 兼容旧 v6 `budget.estimatedInputTokens` 回退；`CallMeta.isResultProducer` 同时识别 `receiptContent` 与历史 `schedule.content`）、零拷贝增量叠层 `OverlayRecords`（透传 `attemptByKey`/`firstCallChangeIndex`）及 `computeBranchSummary`（折入 `session:meta.updatedAt`）摘要构造器 |
| [conversation.ts](conversation.ts) | 定义 `SESSION_SCHEMA_VERSION = 6`、`assertSupportedSessionSchema`、严格 Merge-Patch 校验 `assertStrictMetadataPatch`、正交键构造/解析器与 `SessionMetaRecord`（含可选 `updatedAt` 及遗留 v6 缺省 `rootConversationId ?? 'main'` 回退）、`maybeResetForegroundOnClose`（关闭任意包含当前前台的子树后统一回退至 `rootConversationId`）、`SessionOverridesRecord`、`ConversationToolPool`、`ActiveBinding`（支持三态 `effort?: ReasoningEffort | null`、`maxOutputTokens?: number | null`、`loadedSkills`、`instructionPreset`）、`ConversationRecord`、`TurnRecord`、`InboxMessageRecord`（`status: 'queued' | 'delivered' | 'cancelled'` 及可选 `cancelledAt`）、`PendingDirectiveRecord`、`CompactionViewRecord`、`SidebandRunRecord` 及按 `BranchMetaView`/活跃窗口加载校验函数（`loadActiveWindowMessages`、`loadQueuedPendingDirectives` 等，并重导出 `StoredMessage` / `StoredToolCallEntry`） |
| [taskBoard.ts](taskBoard.ts) | 重导出 `definitions/taskBoard.ts` 类型，提供 `conv:<cid>:board` 键构造、初始化/更新校验（`applyTaskBoardUpdate`）与冷重放解析（Layer 7 XML 提醒与结算守卫位于 [runtime/taskboard.ts](../runtime/taskboard.ts)） |
| [synthetic.ts](synthetic.ts) | 定义 `SyntheticExchangeRecord` 与 `SyntheticExchangeKind`（含 `route_handoff` 及 `buildRouteHandoffExchange`），实现严格成对 `synthetic: true` 工具交换构造与物化为连续 `StoredMessage` 序列（零伪造 `role: 'user'`） |
| [interaction.ts](interaction.ts) | 定义 `InteractionRecord`、`InteractionKind`、`InteractionStatus`、`InteractionTimeoutBehavior`，实现 `interaction:<id>` 键解析、构造、冷重放校验及基于 `BranchMetaView` 的零全表 `loadPendingInteractions` |
| [timeline.ts](timeline.ts) | 定义 `TimelineNode`、`TimelineBranch`、`TimelinePoint`、`CurrentMarker` 与 `TimelineIndex`，实现基于键集的 `checkedTimeline`、前驱链推导 `chain`/`visible`、基于 `BranchMetaView` 的零全表静止安全点判据 `pointReady` 与 `CompactionView` 分支继承 |
| [closure.ts](closure.ts) | 定义 `ClosureMessage`，优先经 `BranchMetaView` 零全表计算已完全闭合的工具与对话步边界 |
| [attempt.ts](attempt.ts) | 定义 `AttemptKey` 与 `IdentifiedAttempt`，提供 `attemptKey`、`parseAttemptKey`、`uniqueAttemptForms` 与 `requestAttempts`（具体尝试载荷结构位于 [llm/attempt.ts](../llm/attempt.ts)） |
| [binding.ts](binding.ts) | 定义 `BindingRecord` 与 `BINDING_KEY`，提供 `bindingRecord` 构造器与 `checkedBinding` 重放校验 |
