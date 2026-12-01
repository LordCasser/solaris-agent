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
| [message.ts](message.ts) | 持久消息叶类型 `StoredToolCallEntry` 与 `StoredMessage`（仅依赖 `definitions/content.ts`），供 `conversation.ts` 与 `synthetic.ts` 单向共享 |
| [conversation.ts](conversation.ts) | 定义 `SESSION_SCHEMA_VERSION = 6`、`assertSupportedSessionSchema`、正交键构造/解析器与 `SessionMetaRecord`、`SessionOverridesRecord`、`ConversationToolPool`、`ActiveBinding`（`loadedSkills`、`instructionPreset`）、`ConversationRecord`、`TurnRecord`、`InboxMessageRecord`、`PendingDirectiveRecord`、`CompactionViewRecord`、`SidebandRunRecord` 及加载校验函数（并重导出 `StoredMessage` / `StoredToolCallEntry`） |
| [taskBoard.ts](taskBoard.ts) | 重导出 `definitions/taskBoard.ts` 类型，提供 `conv:<cid>:board` 键构造、初始化/更新校验（`applyTaskBoardUpdate`）与冷重放解析（Layer 7 XML 提醒与结算守卫位于 [runtime/taskboard.ts](../runtime/taskboard.ts)） |
| [synthetic.ts](synthetic.ts) | 定义 `SyntheticExchangeRecord` 与 `SyntheticExchangeKind`，实现严格成对 `synthetic: true` 工具交换构造与物化为连续 `StoredMessage` 序列（零伪造 `role: 'user'`） |
| [interaction.ts](interaction.ts) | 定义 `InteractionRecord`、`InteractionKind`、`InteractionStatus`、`InteractionTimeoutBehavior`，实现 `interaction:<id>` 键解析、构造与冷重放校验 |
| [timeline.ts](timeline.ts) | 定义 `TimelineNode`、`TimelineBranch`、`TimelinePoint`、`CurrentMarker` 与 `TimelineIndex`，实现 `checkedTimeline`、前驱链推导 `chain`/`visible`、静止安全点判据 `pointReady` 与 `CompactionView` 分支继承 |
| [closure.ts](closure.ts) | 定义 `ClosureMessage`，计算已完全闭合的工具与对话步边界 |
| [attempt.ts](attempt.ts) | 定义 `AttemptKey` 与 `IdentifiedAttempt`，提供 `attemptKey`、`parseAttemptKey`、`uniqueAttemptForms` 与 `requestAttempts`（具体尝试载荷结构位于 [llm/attempt.ts](../llm/attempt.ts)） |
| [binding.ts](binding.ts) | 定义 `BindingRecord` 与 `BINDING_KEY`，提供 `bindingRecord` 构造器与 `checkedBinding` 重放校验 |
