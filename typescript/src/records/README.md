# `records/` — 正交键空间持久记录语义层

`records/` 定义会话 JSONL 日志中全部核心持久化记录的数据模型、正交键构造/解析器、重放完整性校验与纯函数派生索引。

## 架构位置与职责边界

本模块处于物理字节存储（[storage/](../storage/README.md)）与上层协调/执行模块（[session/](../session/README.md)、[core/](../core/README.md)）之间：

- **纯语义与零 I/O**：本模块只解释已提交记录字典（`ReadonlyMap<string, unknown>`）的语义并在冷重放和提交边界执行严格结构校验（结构违规抛出 `503 corrupt-session`）。
- **正交键空间（Layer 1–5，`SESSION_SCHEMA_VERSION = 5`）**：所有记录按统一键前缀分域落盘：`session:meta`、`session:overrides`、`conversation:<cid>`、`conv:<cid>:msg:<seq>`、`conv:<cid>:turn:<turnId>`、`conv:<cid>:board`、`conv:<cid>:inbox:<messageId>`、`conv:<cid>:pending-directive:<requestId>`、`conv:<cid>:compaction:<viewId>`、`sideband:<cid>:<runId>`、`interaction:<interactionId>`、`node:<seq>` / `branch:<id>` / `point:<id>` / `current`。

## 核心能力

1. **正交会话与对话记录（`conversation.ts`）**：定义 `SESSION_SCHEMA_VERSION = 5`、`assertSupportedSessionSchema`（严格早于 `conversation:*` 解析校验 `schemaVersion === 5`，不匹配报 `409 session-schema-unsupported`）、`SessionMetaRecord`、`SessionOverridesRecord`（`session:overrides`，分支持久化三态覆盖层）、`ConversationToolPool`（`locked` / `dynamic` 判别联合）、`ConversationRecord`（含四态 `lifecycle`、`pauseReason: 'user_interrupt' | 'quota_paused' | 'host_pause'`、`retention`、`parentId`、`depth`/`maxDepthCeiling`/`remainingDepth`、`toolPool`、`activeBinding`［含可选显式收窄 `tools` 与 `settlePreset`］、`stagedBackfills`、可选自定义隔离 `metadata`、`messageCount`）、`StoredMessage`（含来源 `model`、多模态 `parts` 与可选 `synthetic: true`）、`TurnRecord`、`InboxMessageRecord`、`PendingDirectiveRecord`、`CompactionViewRecord`、`SidebandRunRecord` 及校验函数。
2. **对话级结构化任务黑板记录（`taskBoard.ts`）**：定义 `TaskBoardRecord`（`conv:<cid>:board`、`rev`、`activeHeadline`、`summary`、`items`）、初始化与增量校验及保护远端 Prefix KV Cache 的第 7 层 `computeTaskBoardNotice`（跨压缩快照恢复与过期步数轻推）。
3. **成对合成工具记录（`synthetic.ts`）**：定义 `SyntheticExchangeRecord`、`SyntheticExchangeKind` 与 `buildCompletionReminderExchange` / `buildTaskBoardCleanReminderExchange` / `buildSettleFeedbackExchange` / `materializeSyntheticMessages`，构造严格成对的 `assistant(toolCalls, synthetic: true)` + `tool(synthetic: true)` 消息，用于 `conversation_consulted`（Layer 3 `ask` 留痕）、`conversation_inbox_delivery`（Layer 3 `send` 收件排空）、`completion_gate_reminder`（`strict` 与 `TaskBoard` 防悬空收口提醒）以及 `completion_settle_feedback`（`onBeforeSettle` 同轮续跑反馈），确保永不向历史注入伪造的 `role: 'user'`。
4. **持久化 HITL 交互记录（`interaction.ts`）**：定义 `InteractionRecord`（`interaction:<interactionId>`、`kind: 'ask_user' | 'tool_approval'`、四态 `status: 'pending' | 'resolved' | 'expired' | 'cancelled'`、`expiresAt`、`timeoutBehavior`、`resolution`），提供严格重放校验与按条件过滤。
5. **Timeline 分支与 `CompactionView` 范围继承（`timeline.ts`）**：维护同文件多分支节点（`node:<seq>`）、分支头（`branch:<id>`）、安全点（`point:<id>`）与当前分支指针（`current`），并支持 `rewind` 时按目标切点安全继承或回退 `CompactionView`。
6. **闭合步、Attempt 与实现绑定（`closure.ts`、`attempt.ts`、`binding.ts`）**：`closure.ts` 接入 `ConversationTurnDriver.captureSidebandSnapshot()` 提供已闭合步边界计算；`attempt.ts` 提供 `(requestRef, number)` 尝试记录键解析定序；`binding.ts` 提供会话级 `binding` 实现指纹记录校验。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [conversation.ts](conversation.ts) | 定义 `SESSION_SCHEMA_VERSION = 5`、`assertSupportedSessionSchema`、正交键构造/解析器与 `SessionMetaRecord`、`SessionOverridesRecord`、`ConversationToolPool`、`ConversationRecord`、`StoredMessage`、`TurnRecord`、`InboxMessageRecord`、`PendingDirectiveRecord`、`CompactionViewRecord`、`SidebandRunRecord` 及其加载校验函数 |
| [taskBoard.ts](taskBoard.ts) | 定义 `TaskBoardRecord`（`conv:<cid>:board`）、`TaskBoardItem`、`TaskBoardSummary`、`TaskBoardNoticeProjection`，提供初始化/更新校验、重放解析与第 7 层增量提示计算 |
| [synthetic.ts](synthetic.ts) | 定义 `SyntheticExchangeRecord` 与 `SyntheticExchangeKind`，实现成对合成工具交换构造与物化为连续 `StoredMessage` 序列 |
| [interaction.ts](interaction.ts) | 定义 `InteractionRecord`、`InteractionKind`、`InteractionStatus`、`InteractionTimeoutBehavior`，实现键解析、构造器与冷重放校验 |
| [timeline.ts](timeline.ts) | 定义 `TimelineNode`、`TimelineBranch`、`TimelinePoint`、`CurrentMarker` 与 `TimelineIndex`，实现 `checkedTimeline`、前驱链推导 `chain`/`visible` 及空闲安全点判据 |
| [closure.ts](closure.ts) | 定义 `ClosureMessage`，计算已完全闭合的工具与对话步边界 |
| [attempt.ts](attempt.ts) | 定义 `AttemptKey` 与 `IdentifiedAttempt`，提供 `attemptKey`、`parseAttemptKey`、`uniqueAttemptForms` 与 `requestAttempts` |
| [binding.ts](binding.ts) | 定义 `BindingRecord` 与 `BINDING_KEY`，提供 `bindingRecord` 构造器与 `checkedBinding` 重放校验 |
