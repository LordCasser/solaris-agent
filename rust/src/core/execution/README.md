# `core/execution/` — Turn 驱动状态机、三层配额与压缩协调器

本目录实现单条 Conversation 的异步执行循环（`ConversationTurnDriver`）、三层配额与工具看门狗，以及前/后台选择性上下文压缩协调。对应模块入口为 [../execution.rs](../execution.rs)。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [turn_driver.rs](turn_driver.rs) | 实现 `ConversationTurnDriver`：状态机循环覆盖 `BoundaryCommit`（排空 `stagedBackfills`/收件箱/迟到调度结果/`interrupt`/`steer`/Tier 3 水位）→ 压缩水位检查 → `Sampling` → `BatchAdmit`/`Coalescing`/`PairReceipts` → `CompletionGate`（含 `strict` 合成提醒、未送达迟到结果重入与冷恢复 HITL 续接） |
| [quotas.rs](quotas.rs) | 实现 `TurnQuotaTracker`（Tier 1 步数/模型调用/工具调用/排除 HITL 悬停时间的活跃 `turnDurationMs`，暂停恢复保留计数）与 `ToolWatchdog`（Tier 2 孤立工具超时与 `heartbeat()` 重置） |
| [compaction.rs](compaction.rs) | 实现 `CompactionCoordinator`：单对话单飞（single-flight）前/后台选择性压缩触发、阻断合并等待（含 0.95 水位二次补压）与失败降级保护 |
