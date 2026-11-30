# `core/execution/` 模块

实现统一 11 相位 `ConversationTurnDriver`、三维配额跟踪与单飞选择性压缩编排。

## 文件说明

- `__init__.py`：导出 `ConversationTurnDriver`、`ConversationCompactor`、`TurnQuotaTracker`、`ToolWatchdog`。
- `quotas.py`：Tier 1 单轮软预算（支持 HITL 等待期暂停计时与 `Paused` 恢复保留计数）与 Tier 2 单工具 `ToolWatchdog`（含 `heartbeat()` 续期）。
- `compaction.py`：单飞 `ConversationCompactor`，统一驱动 0.75 后台故障隔离压缩、0.95 阻塞压缩与带可选 `focus`/`model`/`tools_mode`（`Profile.context.compaction.toolsMode` 优先回落默认 `"inherit"`）的手动压缩（支持抢占在途无焦点后台软水位压缩并发射 `compaction_started`/`compaction_settled` 事件）。
- `turn_driver.py`：11 相位 ReActLoop 驱动器（Turn Start 锁定核心表面与 Profile、每步 `BoundaryCommit` 组合最新动态 `tool_groups` 与三层覆写、请求 `purpose="turn"`、`BoundaryCommit` 单一写入漏斗、`settlePolicy` 槽位生效、四回调 `conversation_metadata` 统一透传、主循环与 `context_budget` 共享 Layer 7 瞬态通知 `[task_board_notice, tool_changes_notice]`、`CallRecord.toolFingerprint` 冻结与 3 点派发前原子重检 `tool-disabled`/`tool-changed` + 表面工具租约排空、纯 Journal `CallRecord.discovery` 的 `search_tools` 准入、冻结技能快照正文读取、`task_board` 内置执行、五步通用 `CompletionGate` 含 `requireCleanOnSettle` 与 `onBeforeSettle`/`settlePresets`/`ctx.probe(tools_mode=...)`/`Paused(host_pause)` + `pauseNote`、`turnDurationMs` 超时联动中止 `ctx.signal`、`strict` `Paused(host_pause)` 无重调恢复与 `SIGKILL` 未过期 HITL 续跑）。
