# `core/execution/` — Turn 驱动状态机、三层配额与压缩协调器

本目录实现单条 Conversation 的异步执行循环（`ConversationTurnDriver`）、三层配额与工具看门狗，以及前/后台选择性上下文压缩协调。对应模块入口为 [../execution.rs](../execution.rs)。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [turn_driver.rs](turn_driver.rs) | 实现 `ConversationTurnDriver`：状态机循环覆盖 `BoundaryCommit` → 压缩水位检查与尾部 `task_board_notice` 注入 → `Sampling` → `BatchAdmit`/`Coalescing`/`PairReceipts`（含内置 `task_board` 与两阶段 `conversation_spawn`）→ `CompletionGate`（含 `strict` 提醒、`require_clean_on_settle` 单每版本提醒、通用 `on_before_settle`/`settle_presets`、`TurnSettleContext::probe`、`Paused(host_pause)` 恢复直连重评估与冷恢复 HITL 续接） |
| [quotas.rs](quotas.rs) | 实现 `TurnQuotaTracker`（Tier 1 步数/模型调用/工具调用/排除 HITL 悬停时间的活跃 `turnDurationMs`，暂停恢复保留计数）与 `ToolWatchdog`（Tier 2 孤立工具超时与 `heartbeat()` 重置） |
| [compaction.rs](compaction.rs) | 实现 `ConversationCompactor`：单对话单飞（single-flight）前/后台选择性压缩触发、在途忙碌查询 `has_in_flight`、阻断合并等待（含 0.95 水位二次补压）与失败降级保护 |
