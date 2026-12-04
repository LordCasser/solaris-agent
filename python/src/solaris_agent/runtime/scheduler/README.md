# `runtime/scheduler/` 模块

位于 L4（执行内核 / Layer 2 调度子层），实现业务工具零 Schema 污染的五车道自动重叠调度、异步工具调度协议与会话级后台任务生命周期管理。

## 文件说明

- `__init__.py`：聚合导出 `TurnScheduler`、`ScheduledCall`、`SchedulingTurn`、`BackgroundTaskManager` 及后台任务工具构造器。
- `turn_scheduler.py`：五车道分流调度器 `TurnScheduler`（`ImmediateControl`、`SuspendWait`、`ConcurrentPool`、`ExclusiveSerial`、`ExclusiveTerminal`）、并发槽位挂起释放、分离审批监控任务追踪与清理（`track_approval_monitor` / `_approval_monitors`，于 `cancel()` 立即取消并在 `stop()` 取消且等待退出）与有界中断收敛。
- `scheduling_turn.py`：单轮异步调度状态机 `SchedulingTurn`，跟踪同步/异步工具结果、超时与晚到结果汇聚。
- `background.py`：会话级有界后台任务管理器 `BackgroundTaskManager`（任务注册、状态查询、结果收集、未知任务统一报 `404 background-task-not-found`、会话级关闭排空以及单对话级收敛清理 `stop_conversation(conversation_id)`［含取消、等待并移除 `detached=True` 后台任务］）。
