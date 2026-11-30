# `core/execution/` — 统一 11 相位 ReActLoop、三维配额与双水位单飞压缩

`core/execution/` 是单个 `Conversation` 的主循环执行编排层：用唯一的 `ConversationTurnDriver` 驱动所有对话（主对话与子对话、持久与瞬态、开放与契约输出），统一协调三维解耦配额、双水位单飞压缩与五车道异步工具调度。

## 架构位置与职责边界

本模块位于 [session/](../../session/README.md) 之下，组合 [core/sideband/](../sideband/README.md)、[core/context/](../context/README.md)、[core/conversation/](../conversation/README.md)、[core/model/](../model/README.md)、[core/tool/](../tool/README.md) 与 [core/recall/](../recall/README.md)：

- **唯一状态收敛漏斗（`BoundaryCommit`）**：每步采样前按固定顺序原子排空 `stagedBackfills` + `inbox` 为成对合成记录，认领挂起的 `interrupt` / `steer` / `followUp` 指令，并检查 Tier 3 `maxSessionTokens` 水位（越线进入可恢复的 `Paused(quota_paused)`）。
- **无锁异步与精确取消**：模型采样（`Sampling`）、工具并发执行（`Coalescing` / `SuspendedWait`）与 75% 后台压缩均脱离提交锁运行；`turnDurationMs` 仅累加纯活跃计算时间，在 HITL 等待（`ask_user` / `tool_approval`）期间自动暂停计时。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [turnDriver.ts](turnDriver.ts) | 实现 `ConversationTurnDriver`：统一 11 相位 ReActLoop、轮次级核心 surface 固定（`pinnedCoreSurface`）叠加每步实时动态 `toolGroups` 与三层覆盖、统一 Layer 7 通知（`task_board_notice` + `<tool_changes>`）、`CallRecord.toolFingerprint` 与三点原子派发前重检（审批前 / 写 `dispatchStarted: true` 前 / `resumeRecoveredPendingInteractions` 重启恢复）+ `ToolRetirementTracker` 租约（含已批待派发与后台任务 `exited` 释放）、脱离提交锁上下文调度（`runDetachedFromCommitLock`）、全领域工具 `reportProgress`（512 字符截断）、四回调一致 `conversationMetadata` 透传、来源 `model` 落盘与出站多模态还原/降级、五车道工具分派及通用 `CompletionGate` |
| [quotas.ts](quotas.ts) | 实现三维解耦配额：`TurnQuotaTracker`（回到 `idle` 自动归零、支持 `enterHitlWait()` 暂停 `turnDurationMs` 计时并豁免合成/旁路调用）、`createStreamIdleWatchdog`、`createToolWatchdog`（支持 `heartbeat()`）与 `isSessionTokenWatermarkReached` |
| [compaction.ts](compaction.ts) | 实现 `CompactionCoordinator`：基于 `runConversationSideband`（透传 `Profile.context.compaction.toolsMode`）的选择性跨度压缩配方、75% 软水位异步单飞触发、95% 硬水位 `runBlocking` 单飞等待复用、手动 `compactNow({ focus })` 抢占无焦点在途后台压缩及 `compaction_started`/`compaction_settled` 观察钩子 |
