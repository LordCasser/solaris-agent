# `core/execution/` — Turn 驱动状态机、三层配额与压缩协调器

本目录实现单条 Conversation 的异步执行循环（`ConversationTurnDriver`）、三层配额与工具看门狗，以及前/后台选择性上下文压缩协调。对应模块入口为 [../execution.rs](../execution.rs)。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [turn_driver.rs](turn_driver.rs) | 实现 `ConversationTurnDriver`：状态机循环覆盖 Turn Start 锁定核心表面快照、`BoundaryCommit`（含实时动态 `tool_groups` 与三层覆盖解析）→ 压缩水位检查与 Layer 7 尾部 `[task_board_notice, tool_changes_notice]` 注入 → `Sampling`（落盘 `purpose: "turn"`、`announcedToolPool`、`toolFingerprints`、`layer7Notices`）→ `BatchAdmit`（复制 `toolFingerprint`）/派发前 3 处原子复核 `check_tool_dispatch_allowed_locked`（审批前、正常/审批后写 `dispatchStarted` 锁内、崩溃恢复续接锁内，拦截返回 `tool-disabled`/`tool-changed` 并登记 `InFlightCallGuard`）/`Coalescing`/`PairReceipts` → `CompletionGate`（含 `strict` 提醒、`require_clean_on_settle`、通用 `on_before_settle`/`settle_presets`、`TurnSettleContext::probe`、`Paused(host_pause)` 恢复直连重评估与冷恢复 HITL 续接） |
| [quotas.rs](quotas.rs) | 实现 `TurnQuotaTracker`（Tier 1 步数/模型调用/工具调用/排除 HITL 悬停时间的活跃 `turnDurationMs`，暂停恢复保留计数）与 `ToolWatchdog`（Tier 2 孤立工具超时与 `heartbeat()` 重置） |
| [compaction.rs](compaction.rs) | 实现 `ConversationCompactor` 与 `CompactOptions`（支持 `SidebandToolsMode`）：单对话单飞（single-flight）前/后台选择性压缩触发、在途忙碌查询 `has_in_flight`、阻断合并等待（含 0.95 水位二次补压）与失败降级保护 |
