# `runtime/collaboration/` — 跨对话协作工具、事件收件箱与有向等待图（L4）

`runtime/collaboration/` 落地 Layer 3 的多对话树协作原语与事件驱动同步机制：包含持久收件箱（承载 `conversation_send` 与宿主 `postEvent`）、同步死锁检环图 `DependencyWaitGraph` 以及五个正交协作工具（`conversation_spawn`、`conversation_observe`、`conversation_ask`、`conversation_send`、`conversation_cancel`）。

## 架构位置与职责边界

本模块处于 [runtime/](../README.md) 中高层，向下依赖 L0/L1、[records/synthetic.ts](../../records/synthetic.ts)（严格成对 `synthetic: true` 投递，零伪造 `role: 'user'`）、[tools/](../tools/README.md) 与 [sideband.ts](../sideband.ts)；被 [execution/](../execution/README.md) 与 [session/](../../session/README.md)（`ConversationRegistry`、`events.ts`、`conversation.ts`）调用。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [inbox.ts](inbox.ts) | 定义 `PostEventOptions`/`PostEventResult`/`PostEventDelivery`，通过 `BranchMetaView` 零历史 `pread` 实现 `postEvent` 校验、同 `coalesceKey` 原地合并、分支产物可达性（冷热路径统一仅认外置 `artifactRef`，不混入 `<= 8 KiB` 内联图片 `sha256`）与 `hasConversationInboxArtifacts`/`hasConversationPersistedArtifacts` 判定、未交付统计与 `BoundaryCommit` 收件排空 |
| [waitGraph.ts](waitGraph.ts) | 实现 `DependencyWaitGraph`：结合显式等待边与隐式父->活跃子边在同步帧完成环路检测（`deadlock-detected`）与 `reparent` 成环预检，并驱动事件唤醒 |
| [spawn.ts](spawn.ts) | 解析并执行 `conversation_spawn`：校验委派参数（含可选 `skills?: string[]` 上限 64 项、元素合法 `SKILL_ID` 校验且严禁 `metadata`）、调用两阶段 `resolveSpawn` 槽位预留并拉起子对话首轮 |
| [observe.ts](observe.ts) | 解析并执行 `conversation_observe`：支持零采样即时快照（含可见 `TaskBoard` 摘要）与事件驱动 `wait: true` 阻塞等待（零槽位挂起，支持 4 类唤醒源） |
| [ask.ts](ask.ts) | 解析并执行 `conversation_ask`：基于目标 `sideband` 发起双端留痕的同步咨询（调用方回执 + 目标 `conversation_consulted` 合成记录） |
| [send.ts](send.ts) | 解析并执行 `conversation_send`：按四态目标状态无损持久化入箱并在满足条件时自动唤醒目标持久对话 |
| [cancel.ts](cancel.ts) | 解析并执行 `conversation_cancel`：执行严格后代校验（`not-descendant`）并自底向上级联取消/关闭目标子树 |
