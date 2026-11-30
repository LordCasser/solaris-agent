# `core/conversation/` — 合成收件箱排空与跨对话协作

`core/conversation/` 管理单个 `Conversation` 的持久收件箱排空逻辑（严禁注入伪造 `role: 'user'`）并通过子模块 [delegation/](delegation/README.md) 实现完整的跨对话协作工具集与有向等待图。

## 架构位置与职责边界

本模块位于 [core/execution/turnDriver.ts](../execution/turnDriver.ts) 与 [records/](../../records/README.md) 之间：

- **合成工具对投递纪律**：跨对话 `conversation_send` 与宿主侧异步事件 `postEvent`（支持同 `coalesceKey` 未交付记录原地合并及三态 `wake`）统一写入 `conv:<cid>:inbox:<messageId>`，目标对话在 `BoundaryCommit` 调用 `drainInboxToSynthetic` 将待投递条目封装为 `conversation_inbox_delivery` 成对合成工具记录（`synthetic: true`），绝不伪造 `role: 'user'` 混淆外部用户输入边界。

## 文件与子模块说明

| 文件或子目录 | 功能说明 |
|---|---|
| [inbox.ts](inbox.ts) | 实现 `loadQueuedInbox`、`hasIdleWakeableInbox`、`hasActiveWakeableInbox`、`prepareHostPostEvent`（`coalesceKey` 合并与三态 `wake`）与 `drainInboxToSynthetic` |
| [delegation/](delegation/README.md) | 跨对话协作子模块：实现 `conversation_spawn`、`conversation_ask`、`conversation_send`、`conversation_observe`、`conversation_cancel` 与同步检环的 `DependencyWaitGraph` |
