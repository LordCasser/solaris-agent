# `internal/runtime/scheduler` — 五车道异步工具调度、单轮合并窗口与后台任务平面（L4.0 叶包）

本包位于 Solaris Go SDK L4.0 运行时叶子层，仅依赖标准库、`internal/errors`、`internal/util`、`internal/definitions` 与 `internal/records`（零 `storage` / `surface` / `llm` 或同层兄弟依赖）。全部等待原语采用关闭重建广播通道（`Broadcaster`）与可注入 `util.Clock`，确保每一次等待均即时响应 `ctx.Done()`。

## 职责边界

- 负责单轮内五车道并发上限与互斥排队、HITL 审批槽位释放与恢复、执行前 3 点复检钩子、`CancelAllLive` 无锁打断及 panic 安全的 `sync.WaitGroup` 排空。
- 负责单轮异步派发追踪（`running`、`completed`、`deferredResults`、`ackSent`、`delivered`）、自适应合并窗口（`WaitForRound`，仅在 `HasInterruptiveBoundary || HasWakeableInbox` 时提前唤醒，纯配置 `steer` 绝不提前打断慢工具）与 `CompletionGate` Step ① 零采样排空。
- 负责会话级有界后台/常驻服务任务生命周期（`429 background-capacity`、`404 background-task-not-found`、`403 background-detach-not-allowed`）、取消安全的按对话清场与晚到注册竞态拦截、`HasActiveForConversation` 挂载保活及 `Session.Close` 排空（`DrainAll`）。
- 不持有业务提交锁、不直接写持久化日志、不编排 LLM 采样循环。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [turn_scheduler.go](turn_scheduler.go) | `Broadcaster` 关闭重建广播通道、五车道定义与分类（`LaneBuiltin` / `LaneSuspend` / `LaneRead` / `LaneWrite` / `LaneExclusive` / `LaneUnclassified`；`ToolScheduling == nil` 缺省串行 `1` 且领域工具落 `LaneExclusive`，启用但省略上限按根 OpenSpec 缺省 `DefaultMaxConcurrentTools = 1`）、`ToolScheduler`（并发槽位、资源键串行、排空独占、3 点执行前 `RecheckFn`、原子 HITL 审批挂起与监视器派发 `SuspendAndSpawnApprovalMonitor` / `SuspendForApproval` / `SpawnApprovalMonitor` / `IsAwaitingApproval`、`Cancel`/`CancelAllLive`/`Stop` 锁外触发待审批与排队项 `onNotExecuted` 及 `Stop`/`Drain` panic 安全排空） |
| [scheduling_turn.go](scheduling_turn.go) | `SchedulingTurn` 单轮调度协调器：追踪 `running`/`completed`/`deferredResults`/`ackSent`/`delivered` 及动态待审批集合（`MarkAwaitingApproval`/`ClearAwaitingApproval`/`IsAwaitingApproval`/`ClearNonAck`），实现基于 `util.Clock` 的自适应合并窗口 `WaitForRoundWithOptions`（支持实时 `IsNonAck` 谓词并兼容 `NonAckRefs`、错误宽限截止严格封顶于 `min(graceDeadline, maxWindowDeadline)`、按 `BoundaryState.ShouldWake()` 唤醒）与 `DrainForCompletionGate` |
| [background.go](background.go) | `BackgroundTaskManager`：管理有界后台/服务任务槽位、防 `int64` 溢出的毫秒超时钳位（`ForegroundTimeoutMS`/`MaxLifetimeMS`/`timeoutMs`）、上下文取消统一归类为 `cancelled`、`RegisterHandle` 晚到句柄取消竞态保护、`StopTurn` 清理非 `detached` 任务避免跨轮泄漏、取消安全 `StopConversations`（含 `draining` 队列追踪）与 `DrainAll`、`HasActiveForConversation` 及内置 `background_task` 动作分发 `HandleBuiltinAction`（`list`/`status`/基于 `progressSeq` 基线的 `wait`/`stop`/`cancel`/拒绝终态任务的 `detach`） |
| [scheduler_test.go](scheduler_test.go) | 覆盖五车道并发重叠与互斥、`CancelAllLive`（2 并发 + 4 慢调用：2 中止 + 2 排队转 `not-executed` 零执行零死锁）、3 点执行前 `RecheckFn`、HITL 槽位释放与审批监视器取消、`WaitForRound` 忽略纯配置 `steer`、`BackgroundTaskManager` 容量上限 `429`、停止竞态晚到句柄中止、`DrainAll` 零 goroutine 泄漏的 `-race` 单元测试 |
