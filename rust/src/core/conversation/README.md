# `core/conversation/` — 对话收件箱与多对话委派协作（Layer 3）

本目录管理单个 Session 内多条 Conversation 之间的收件箱消息排空与委派协作语义。对应模块入口为 [../conversation.rs](../conversation.rs)。

## 子目录说明

- [delegation/](delegation/README.md)：多对话委派工具实现（`spawn`、`observe`、`ask`、`send`、`cancel` 与死锁图检测）

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [inbox.rs](inbox.rs) | 实现收件箱消息队列的持久化读写，并将待投递收件箱项转换为合规的合成工具消息配对（`conversation_inbox_delivery`）在 `BoundaryCommit` 边界排空 |
| [delegation.rs](delegation.rs) | 汇聚并导出 `delegation/` 下的委派协作能力与等待边死锁检查 |
