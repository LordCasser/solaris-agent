# `internal/records` — Schema v8 正交持久记录与用量投影层（L1）

本包位于 Solaris Go SDK 6 层 DAG 的 **L1**，仅依赖 L0（`internal/errors`、`internal/util`）与同层 `internal/definitions`（严禁导入 `os`、`net`、`net/http`、`os/exec`、`syscall` 或 `golang.org/x/sys`），定义 Schema v8 全部持久记录契约、键空间构造/解析、冷重放校验与 `usage-statistics@1.0.0` 纯聚合投影。

## 职责边界

- 定义 Schema v8（`SessionSchemaVersion = 8`）正交键空间：`session:meta`、`session:overrides`、`binding`、`conversation:<cid>`、`conv:<cid>:{msg,turn,compaction,inbox,pending-directive,board}`、`delegation:<callRef>`、`subtree-close:<targetId>`、`subtree-reparent:<targetId>`、`interaction:<id>`、`request:<ref>`、`attempt:<ref>:<num>`、`call:<ref>`、`sideband:<cid>:<runId>` 及时间线 `node:`/`branch:`/`point:`/`current`/`rewind:`/`rewind-op:`。
- 实现封闭 12 类运行事件（9 持久 + 3 瞬态）白名单校验、委派有界结果裁剪（`summary <= 4096 B`、`output <= 8192 B`）、64 KiB 外置参数存根判别器 `ParseOffloadStub`、取消轮次受限流式部分输出缓冲器（`PartialOutputBuffer`、`TurnPartialOutput`：`text <= 65,536 B`、`reasoning <= 32,768 B`、`<= 64` 块、独立配额与严格前缀单调性）、二级索引元数据 DTO 与工作集分类规则（含 `subtree-close:*` 与 `subtree-reparent:*` 活跃屏障保留规则）。
- 实现 `UniqueAttemptForms`、`ProjectUsageFromAttempts`（`usage-statistics@1.0.0`，含 5 维 `UsageMetric`、7 字段 `UsageCache`、`503 corrupt-session` 与 `503 usage-overflow`）以及独立的 `ConfirmedSessionTokensLowerBound`。
- 实现冷重放时间线 DAG 校验 `CheckedTimeline`、O(1) 活跃分支头校验 `LoadCurrentTimelineHead`、`Chain`、`Visible` 及子树关闭与宽子树重挂载屏障判定。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [conversation.go](conversation.go) | `SessionSchemaVersion = 8`、`ConversationLifecycle`、`ReActPhase`、`PauseReason`、`ActiveBinding`、`ConversationRecord`、`SessionMetaRecord`、`ConversationToolPool`、`PendingDirectiveRecord`、`InboxRecord` 及正交键编解码 |
| [runtime_event.go](runtime_event.go) | 12 类 `RuntimeEventKinds`（9 持久 + 3 瞬态）、`RuntimeEventSpec`/`RuntimeEventRecord`、`ValidatePersistentRuntimeEvent` 与 `IsValidMessageRole` |
| [delegation.go](delegation.go) | `DelegationKind`/`DelegationStatus`/`DelegationOutcome`/`DelegationRecord`、`DelegationKey` 与有界结果构造器 |
| [attempt.go](attempt.go) | `RequestRecord`、`UsageSnapshot`（5 维可选指针 + `FinalFields`）、`AttemptRecord` 与 `RequestKey`/`AttemptKey`/`ParseAttemptKey` |
| [usage.go](usage.go) | `UsageQuery`/`UsageReport`（`usage-statistics@1.0.0`）、`UniqueAttemptForms`、`ProjectUsageFromAttempts`（真 Unicode 码点排序）与 `ConfirmedSessionTokensLowerBound` |
| [interaction.go](interaction.go) | `InteractionKind`/`InteractionStatus`/`InteractionTimeoutBehavior`/`InteractionRecord`/`InteractionResolution` 与 `InteractionKey` |
| [task_board.go](task_board.go) | `TaskBoardStatus`/`TaskBoardItem`/`TaskBoardSummary`/`TaskBoardRecord`、`TaskBoardKey` 与 `ComputeTaskBoardSummary` |
| [timeline.go](timeline.go) | `TimelineNodeRecord`/`BranchRecord`/`SafePointRecord`/`RewindRecord`/`RewindOpRecord`/统一 Schema v8 `CompactionViewRecord`（`CompactionViewEntry{Kind, SummaryID, StartUnitID, EndUnitID, StartMsgIndex, EndMsgIndex, Summary, PreservedRefs, UnitRanges, SummaryRanges}`）/`SidebandRunRecord`/`CurrentTimelineHead` 与 `CheckedTimeline`/`LoadCurrentTimelineHead`（O(1) 3 次直接查找）/`Chain`/`Visible` |
| [summary.go](summary.go) | `InlineArgumentBytes`、`ParseOffloadStub`、`CallRecord`（含持久化 `Replay: "safe" \| "unsafe"`，已移除 `RecallRequestRef`）/`CallSchedule`/`TurnRecord`（含可选展示级 `PartialOutput`）/`MessageSummary`、二级元数据 DTO（`CallMeta` 含 `ContinuationBytes`/`ArgumentsBytes`/`HasArgumentsBytes`/`ArgumentsOversized`）与工作集分类函数 |
| [partial_output.go](partial_output.go) | 取消轮次展示级流式部分输出受限契约（`MaxPartialOutputTextBytes = 65_536`、`MaxPartialOutputReasoningBytes = 32_768`、`MaxPartialOutputBlocks = 64`、`PartialOutputBlock`/`TurnPartialOutput`/`TurnPartialOutputDraft`）、并发安全流式有界缓冲 `PartialOutputBuffer`（UTF-8 净化、`serializedInnerJsonBytes` 独立配额、严格前缀单调截断）与 `MaterializeTurnPartialOutput`/`TurnPartialOutputToMap` |
| [partial_output_test.go](partial_output_test.go) | `PartialOutputBuffer` 单元测试：文本/思考块合并、纯思考、64 KiB / 32 KiB 独立配额、emoji/CJK 严格前缀单调性、非法 UTF-8 替换、`\x00` 最坏序列化体积、64 块上限、空返回 `nil`、`afterMessageIndex: null` 序列化与 `-race` 并发推送 |
| [media.go](media.go) | `StoredMessage`/`StoredMessagePart`/`StoredToolCallEntry` 与 `ContentBlock`（严格 `reasoningFormat: "content" \| "summary"` 校验） |
| [closure.go](closure.go) | `SubtreeCloseRecord`（`subtree-close:<targetId>`）、`ActiveSubtreeCloseRoots`、`IsDescendantInRecords`、`IsUnderActiveSubtreeClose` 及宽子树分块重挂载屏障 `SubtreeReparentRecord`（`subtree-reparent:<targetId>`，含可选 `MaxDepthCeiling`）、`HasActiveSubtreeReparent`/`ActiveSubtreeReparents` |
| [records_test.go](records_test.go) | 运行事件、委派裁剪、外置存根、用量聚合/溢出/冲突、时间线可见性与子树关闭/宽子树重挂载屏障单元测试 |
