# `runtime/scheduler/` — 五车道工具调度、调度投影与后台任务运行时（L4）

`runtime/scheduler/` 落地 Layer 2 单一自动重叠异步工具调度引擎：提供五车道状态机（`ImmediateControl`、`SuspendWait`、`ConcurrentPool`、`ExclusiveSerial`、`ExclusiveTerminal`）、调度静态前缀与 `<tasks>` 差量投影 `scheduleProjection`、跨步事件聚拢器 `SchedulingTurn`、后台常驻/长时任务管理器 `BackgroundTasks` 以及按需挂载的 `background_task` 控制工具。

## 架构位置与职责边界

本模块处于 [runtime/](../README.md) 偏序低层：向下仅依赖 L0/L1/L2（含 [llm/attempt.ts](../../llm/attempt.ts)）与 [tools/](../tools/README.md)，通过结构化类型 `SchedulableRequest` 与 [context/](../context/README.md) 解耦（零 `scheduler -> context` / `scheduler -> execution` 依赖）；被 [context/](../context/README.md)、[execution/](../execution/README.md) 与 [session/](../../session/README.md) 消费。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [turnScheduler.ts](turnScheduler.ts) | 实现五车道 `TurnScheduler`：管理并发槽位上限（`maxConcurrentTools`）、`serialTools` 串行队列、即时释放槽位与原始 `Promise` 驱动的唤醒调度 |
| [scheduleProjection.ts](scheduleProjection.ts) | 渲染 `prompts/scheduling/base.md`（`schedulingGuidance`），定义结构接口 `SchedulableRequest` / `ScheduleProjection`，负责冻结 `<tasks view="active"|"settled"/>` 差量视图、迟到结果预算裁剪（`SCHEDULE_RESULT_BYTES = 393_216`、单条保底前向推进、`boundedResult` 校验 `serializedInnerJsonBytes <= MAX_TOOL_OUTPUT_BYTES`）以及将迟到终态（持久化落盘于 `BoundaryCommit`）与在途任务（瞬态投影）统一构造为原生 `role: 'event'` `tool_scheduling_results`（支持多模态 `parts`，彻底移除旧动态 `role: 'system'`/`role: 'user'` 注入） |
| [schedulingTurn.ts](schedulingTurn.ts) | 实现轮次级异步聚拢器 `SchedulingTurn`：管理并发窗口合并、`running`/`queued` 占位回执、跨步迟到结果投递追踪（统一通过 `resolveScheduledCallContent` 读取 `schedule.content ?? (status !== 'running' ? receiptContent : undefined)`，并在 `scheduleDeliveredAt` 中将已标 `schedule.delivered === true` 的非运行调用纳入已投递集合防止崩溃恢复重投），并导出 `buildScheduleDeliveredChanges` 供 `boundary.ts` 在将迟到终态写入持久化 `role: 'event'` `tool_scheduling_results` 的同一提交批次内原子落盘源 `CallRecord.schedule.delivered = true` |
| [background.ts](background.ts) | 实现会话级后台任务管理器 `BackgroundTasks`：托管前台超时转后台与 `kind: 'service'` 常驻任务、任务上限、输出缓冲、进度汇报、关闭排空及按对话中止全部 `turn` 与脱离 `session` 任务的 `stopConversation(conversationKey)` |
| [backgroundControl.ts](backgroundControl.ts) | 实现 `background_task` 控制面动作（`list`、`status`、`output`、`stop`、`wait`），支持事件驱动 `SuspendWait` 等待与一次性结果消费 |
| [backgroundSpec.ts](backgroundSpec.ts) | 定义 `BACKGROUND_TASK_TOOL` 冻结 Schema 与 `parseBackgroundArguments` 参数校验 |
