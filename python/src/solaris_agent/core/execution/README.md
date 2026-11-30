# `core/execution/` 模块

实现统一 11 相位 `ConversationTurnDriver`、三维配额跟踪与单飞选择性压缩编排。

## 文件说明

- `__init__.py`：导出 `ConversationTurnDriver`、`ConversationCompactor`、`TurnQuotaTracker`、`ToolWatchdog`。
- `quotas.py`：Tier 1 单轮软预算（支持 HITL 等待期暂停计时与 `Paused` 恢复保留计数）与 Tier 2 单工具 `ToolWatchdog`（含 `heartbeat()` 续期）。
- `compaction.py`：单飞 `ConversationCompactor`，统一驱动 0.75 后台故障隔离压缩、0.95 阻塞压缩与带可选 `focus`/`model` 的手动压缩（支持抢占在途无焦点后台软水位压缩并发射 `compaction_started`/`compaction_settled` 事件）。
- `turn_driver.py`：11 相位 ReActLoop 驱动器（`BoundaryCommit` 单一写入漏斗、`settlePolicy` 槽位生效、四回调 `conversation_metadata` 统一透传、瞬态 Layer 7 `task_board_notice` 注入与 `task_board` 内置执行、五步通用 `CompletionGate` 含 `requireCleanOnSettle` 与 `onBeforeSettle`/`settlePresets`/`ctx.probe()`/`Paused(host_pause)` + `pauseNote`、`turnDurationMs` 超时联动中止 `ctx.signal`、`strict` `Paused(host_pause)` 无重调恢复与 `SIGKILL` 未过期 HITL 续跑）。
