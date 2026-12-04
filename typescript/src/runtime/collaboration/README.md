# `runtime/collaboration/` — 跨对话协作工具、事件收件箱与有向等待图（L4）

`runtime/collaboration/` 落地 Layer 3 的多对话树协作原语与事件驱动同步机制：包含持久收件箱（承载 `conversation_send` 与宿主 `postEvent`）、同步死锁检环图 `DependencyWaitGraph` 以及七个正交协作工具（`conversation_spawn`、`conversation_configure`、`conversation_cancel`、`conversation_close`、`conversation_observe`、`conversation_ask`、`conversation_send`）。

## 架构位置与职责边界

本模块处于 [runtime/](../README.md) 中高层，向下依赖 L0/L1、[records/synthetic.ts](../../records/synthetic.ts)（严格成对 `synthetic: true` 投递，零伪造 `role: 'user'`）、[tools/](../tools/README.md) 与 [sideband.ts](../sideband.ts)；被 [execution/](../execution/README.md) 与 [session/](../../session/README.md)（`ConversationRegistry`、`events.ts`、`conversation.ts`）调用。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [inbox.ts](inbox.ts) | 定义 `PostEventOptions`/`PostEventResult`/`PostEventDelivery`，通过 `BranchMetaView` 零历史 `pread` 实现 `postEvent` 校验、同 `coalesceKey` 原地合并、分支产物可达性（冷热路径统一仅认外置 `artifactRef`，不混入 `<= 8 KiB` 内联图片 `sha256`）与 `hasConversationInboxArtifacts`/`hasConversationPersistedArtifacts` 判定、未交付统计、`BoundaryCommit` 收件排空及关闭/取消时清理排队收件箱（`cancelQueuedInboxChanges`） |
| [waitGraph.ts](waitGraph.ts) | 实现 `DependencyWaitGraph`：结合显式等待边与隐式父->活跃子边在同步帧完成环路检测（`deadlock-detected`）与 `reparent` 成环预检，并驱动事件唤醒 |
| [spawn.ts](spawn.ts) | 解析并执行 `conversation_spawn`：校验委派参数（含可选 `model?`［严禁 `.trim()`］、`effort?`［不开放 `maxOutputTokens`］与 `skills?: string[]` 上限 64 项、严禁 `metadata`）、调用两阶段 `resolveSpawn` 槽位与模型预留、返回含 `{ model, effort?, acceptsSend: true }` 的回执并拉起子对话首轮 |
| [configure.ts](configure.ts) | 解析并执行 `conversation_configure`：严格校验 `{ targetId, model?, effort? }`（至少含 `model` 或 `effort`，`model` 严禁 `.trim()`，`effort` 支持 `null` 清空，严禁 `maxOutputTokens`），在会话单写锁内校验后代归属（`403 not-descendant`）与关闭态（`409 target-closed`），返回 `{ conversationId, lifecycle, applied: 'immediate' | 'queued', model, effort? }`（`queued` 时返回投影后的预期绑定） |
| [observe.ts](observe.ts) | 解析并执行 `conversation_observe`：支持零采样即时快照（含 `model`、`effort?`、`acceptsSend: boolean`、可选 `closedAt?: string` 与可见 `TaskBoard` 摘要）与事件驱动 `wait: true` 阻塞等待（零槽位挂起，4 类唤醒源中源 3 仅限含消息中断性 `steer`） |
| [ask.ts](ask.ts) | 解析并执行 `conversation_ask`：基于目标 `sideband` 发起双端留痕的同步咨询（调用方回执 + 目标 `conversation_consulted` 合成记录，对已关闭对话仅保留只读咨询不写目标历史） |
| [send.ts](send.ts) | 解析并执行 `conversation_send`：按四态目标状态无损持久化入箱并在满足条件时自动唤醒目标持久对话；当目标已关闭或位于 `isClosing` 屏障内时拒绝并抛出纯结构化 `409 target-closed`（`{ conversationId, retention, canAsk: true, closedAt? }`，不含 `details.hint`） |
| [cancel.ts](cancel.ts) | 解析并执行 `conversation_cancel`：委托会话层在持锁临界区原子完成存在性与穿透已关闭中间节点的 `isDescendant` 校验（`not-descendant`），级联中止运行中轮次而不永久关闭 `persistent` 目标或后代 |
| [close.ts](close.ts) | 解析并执行 `conversation_close`：严格校验 `{ targetId }`（`additionalProperties: false`、`minLength: 1`、严禁 `.trim()`，非法报 `400 invalid-arguments`），经会话层执行穿透已关闭中间节点的原子后代校验与收敛式子树关闭，返回 `alreadyClosed === (closedSubtreeCount === 0)` 的结构化回执 |
