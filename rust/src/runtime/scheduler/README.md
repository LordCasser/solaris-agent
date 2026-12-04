# `runtime/scheduler/` — 五泳道异步工具调度与后台任务平面（L4 叶子层）

本目录位于 L4 执行内核叶子层（父模块 [../scheduler.rs](../scheduler.rs)，crate 私有），零依赖其他 `runtime/*` 兄弟模块（内置 `background_task` Schema 位于 [../tools/builtin_catalog.rs](../tools/builtin_catalog.rs)），基于 Tokio 实现单轮内工具并发调度、自适应迟到结果合并窗口以及前台超时转后台任务生命周期。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../scheduler.rs](../scheduler.rs) | 父模块声明 |
| [turn_scheduler.rs](turn_scheduler.rs) | 5 泳道 `TurnScheduler`（`Control` / `Suspend` / `Parallel` / `Serial` / 独占 `submit_turn_output`）并发上限控制、排队取消 `cancel_all_live`、分离审批监视器句柄追踪 `track_approval_monitor`（随 `stop()` 一并中止）与完成通知 |
| [scheduling_turn.rs](scheduling_turn.rs) | 单轮 `SchedulingTurn` 协调器：管理静默/最大/错误自适应合并窗口、`wait_for_round` 与 `drain_for_completion_gate` |
| [background.rs](background.rs) | `BackgroundTaskManager`：管理有界后台/服务任务槽位（未知任务 ID 返回 `404 background-task-not-found`）、前台超时分离（关闭/已取消时立即 `.abort()` 晚到任务句柄防泄漏）、最大生命周期看门狗及取消/取消安全按对话清理 `stop_conversations`（含 detached 任务与 `draining` 排空队列）/关闭排空 |
