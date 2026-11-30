# `core/conversation/delegation/` — 跨对话协作工具与无环等待图

`core/conversation/delegation/` 实现 Layer 1 与 Layer 3 的五个内置跨对话协作工具（`conversation_spawn`、`conversation_ask`、`conversation_send`、`conversation_observe`、`conversation_cancel`）以及会话级内存有向等待图 `DependencyWaitGraph`。

## 架构位置与职责边界

本模块被 [core/execution/turnDriver.ts](../../execution/turnDriver.ts) 按五车道规则路由调度，不反向依赖 `session/`：

- **车道划分**：`conversation_spawn`、`conversation_send`、`conversation_cancel` 与 `conversation_observe({ wait: false })` 走 `ImmediateControl`（Lane 1）；`conversation_observe({ wait: true })` 走零槽位 `SuspendWait`（Lane 2）；`conversation_ask` 走 `ConcurrentPool`（Lane 3）异步调用目标 `sideband`。
- **同步防死锁与严格边界**：`DependencyWaitGraph.tryAcquireWaitEdge` 在 `BatchAdmit` 同步执行 DFS 环路检测（成环立即返回 `deadlock-detected`）；`conversation_cancel` 仅允许取消当前对话的严格后代（否则拒绝为 `not-descendant`）。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [spawn.ts](spawn.ts) | `conversation_spawn` 参数解析与执行：委托宿主按 Profile 委派策略创建子对话（仅基于父 `toolPool` 池边界收窄——任一侧 `locked` 或显式 `tools` 收敛为 `locked`，双 `dynamic` 无显式 `tools` 物化 `allowedTools` 与规范 `intersectGroupPatterns` 交集、扣减 `remainingDepth`、占瞬时 `maxActiveChildren` 槽位、透传可选隔离 `metadata`）并启动首轮输入 |
| [ask.ts](ask.ts) | `conversation_ask` 参数解析与执行：经由目标 `conversation.sideband` 非侵入问答，调用方得工具回执、目标侧经 `recordSyntheticExchange` 留痕 `conversation_consulted` |
| [send.ts](send.ts) | `conversation_send` 参数解析与执行：实现四态零丢弃路由（`idle` + `persistent` 自动唤醒、`active`/`paused` 安全入箱、仅 `closed` 返回 `target-closed`）及可选制品交接 |
| [observe.ts](observe.ts) | `conversation_observe` 参数解析与执行：支持即时快照（按目标 `TaskBoard` 可见性自动携带 `activeHeadline` 与进度计数摘要）及接入 `SuspendWait` 车道的四源唤醒等待 |
| [cancel.ts](cancel.ts) | `conversation_cancel` 参数解析与执行：执行严格后代校验（非后代报 `not-descendant`）并级联取消目标子树及关联待回复交互单 |
| [waitGraph.ts](waitGraph.ts) | 实现 `DependencyWaitGraph`：维护 `waiterId → targetIds` 内存有向等待图、同步环路检测（`deadlock-detected`）与跨对话状态变更广播订阅 |
