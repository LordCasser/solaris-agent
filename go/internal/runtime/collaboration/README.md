# `internal/runtime/collaboration` (`package collaboration`) — L4.4 跨对话协作、持久收件箱与正式委派层

本包位于 Solaris Go SDK 6 层无环 DAG 的 **L4.4**（`internal/runtime/collaboration`，`subRank = 4`），严格遵守依赖方向：仅导入标准库、L0（[errors/](../../errors/README.md)、[util/](../../util/README.md)）、L1（[definitions/](../../definitions/README.md)、[records/](../../records/README.md)）、L2（[storage/](../../storage/README.md)）、L3（[surface/](../../surface/README.md)）、L4.0（[scheduler/](../scheduler/README.md)、[taskboard/](../taskboard/README.md)、[tools/](../tools/README.md)）、L4.1（[host/](../host/README.md)）、L4.2（[context/](../context/README.md)、[interaction/](../interaction/README.md)）与 L4.3（[sideband/](../sideband/README.md)）；**严禁导入 `execution`、L5（`observation`/`session`/`server`）、根包或 `unsafe`**（由 [dag_test.go](../../dag_test.go) 自动守卫）。向上调用（启动/唤醒驱动、中断运行中的 turn/compaction、同步驱动队列、停止后台任务）全部通过消费侧回调结构体 `CollaborationHost` 注入，且所有锁外回调均严格在释放 `SessionCore.mu` 后执行。

## 全局锁序与核心不变量

- **严格锁序**：`SessionCore.mu -> DependencyWaitGraph.mu`；持有 `DependencyWaitGraph.mu` 期间严禁反向获取 `SessionCore.mu`，所有 `Notify()` / `onNotify` 广播均在释放 `DependencyWaitGraph.mu` 后触发。
- **统一死锁检测**：`conversation_observe(wait=true)` 与正式委派镜像边（`spawn(prompt)` / `delegate`）在 `explicit ∪ activeDelegation` 并集上执行环路检测（`409 deadlock-detected`）；只读 `conversation_ask` 仅在 `explicit` 显式边上检测环路，允许被委派子对话向委派方执行只读旁路咨询而不触发误报死锁。
- **持久收件箱与零全历史读取**：收件箱基于 `conv:<cid>:inbox:*` 与 `conv:<cid>:event-req:<requestId>` 实现幂等去重、`coalesceKey` 原地合并（单调升级 `wake`、保留多跳 `artifactOrigins`/`producerCallRefs`）、关闭屏障拒绝及受 `paused` / `pending ask_user` 保护的唤醒路由；`DrainInboxToEventChanges` 始终将排空项物化为单条原生 `role: "event"`（`conversation_inbox_delivery`，绝不伪造 `role: "user"`）并保留含制品已投递墓碑供 `read_artifact` 零 `pread` 鉴权。
- **正式委派 5 类结算点与 4 类恢复**：实现 `1 delegation = 1 dedicated Turn`（独立于 `inbox:*`）、目标 turn 终态结算、POSIX `WUNTRACED` 暂停选择性回收（仅回收携带委派的 `pending-directive`，保留宿主普通 `followUp`）、OTP `DOWN` 子树终止结算（保护既有真实终态）、取消回收结算、崩溃恢复 4 类委派处理、O(turn delegations) 零历史读取查询，以及采用 `visited` 回溯（兼容菱形依赖图）的 POSIX `SIGTTIN` 严格非空传递 HITL 阻塞判定。
- **8 个内建协作工具闭环**：完整实现 `conversation_spawn`、`conversation_configure`、`conversation_delegate`、`conversation_observe`、`conversation_ask`、`conversation_send`、`conversation_cancel`、`conversation_terminate` 的严格参数解析（含 `additionalProperties: false` 与不裁剪语义）与核心执行器。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [wait_graph.go](wait_graph.go) | `DependencyWaitGraph`、`WaitLease`（`atomic.Bool` 幂等释放）、`DelegationMirrorEdge`、`AcquireObserve`（`explicit ∪ activeDelegation`）、`AcquireAsk`（仅 `explicit`）、`TryInsertDelegationEdge` / `RemoveDelegationEdge(s)`、`SyncDelegationEdgesFromState`、`EnterDelegationGateWait` / `LeaveDelegationGateWait` 与无锁唤醒广播 |
| [hooks.go](hooks.go) | 消费侧向上回调契约 `CollaborationHost`、`WakeMode`、树遍历辅助（`ChildrenOfInRecords`、`IsDescendantInRecords`、`SubtreeIDsInRecords` 穿透已关闭中间节点）、`LoadQueuedPendingDirectives`、`PendingDirectiveDelegationRef`、`CompactCancelledPendingDirectiveMap`、`EffectiveBindingValues`、`PrepareConversationLocked` 与 `ApplyBindingBehaviors` |
| [inbox.go](inbox.go) | 持久收件箱（`PostToInboxOptions`/`Result`/`Delivery`、`EventReqKey`、`BuildOrCoalesceExternalInboxRecord`、`PostToInboxLocked`、`ExecutePostToInbox`）、多跳制品溯源（`ResolveSessionArtifactProducer`、`AssertSessionArtifactRefsReachable`、`HasTransferredArtifacts`）、单事件排空（`DrainInboxToEventChanges`）、紧凑取消墓碑（`CancelQueuedInboxChanges`）及 `HasWakeableInbox` / `HasAlwaysWakeInbox` / `HasPendingAskUser` 谓词 |
| [settlement.go](settlement.go) | 正式委派 5 类结算点（`SettleTargetRunningDelegationChanges`、`SettleTargetPausedDelegationsChanges`、`SettleClosedSubtreeDelegationsChanges`、`SettleReclaimedDelegationDirectivesChanges`、`RecoverOrphanedDelegationsChanges`）、O(turn delegations) 未见查询、`IsDelegationHitlBlocked`（菱形图 `visited` 回溯 + 严格非空）、原生事件构造（`delegation_assigned`/`delegation_settled`）、`MarkObservedDelegationsChanges`、`MaterializeStagedEventsIntoChanges` 与 `SyncWaitGraphAndNotify` |
| [spawn.go](spawn.go) | `conversation_spawn` 严格参数解析（拒宿主私有字段、不裁剪 `model`、三态 `effort`、`skills <= 64`）、`ValidateSpawnResolution` 与两阶段短锁 `ExecuteSpawn`（`ReserveSpawnLocked`、锁外竞速 `ResolveSpawn`、`inheritSkills`、初始 `TaskBoard` 与有/无 `prompt` 单批原子落盘） |
| [configure.go](configure.go) | `conversation_configure` 严格参数解析（禁 `maxOutputTokens`、不裁剪 `targetId`/`model`/`effort`）、`ExecuteConfigureLocked` / `ExecuteConfigure`（严格后代校验、关闭态拒绝、`active` 双表面校验入队 steer、`paused` 原地更新不唤醒、`idle` 严格 FIFO 折叠与安全点） |
| [delegate.go](delegate.go) | `conversation_delegate` 参数解析与 `PrepareAndCommitDelegationLocked` / `ExecuteDelegate`（严格校验序：`self-target-forbidden` -> `conversation-not-found` -> `target-closed` -> `target-paused` 严格先于 `artifactRefs` 格式/属主校验 -> `deadlock-detected`；空闲立启独立 turn 或忙碌入队 FIFO `pending-directive`） |
| [observe.go](observe.go) | `conversation_observe` 参数解析、`ResolveObserveTargets`、`SnapshotObserveItem`（含 `acceptsSend` 关闭屏障感知、`lastTurnId` 与拓扑隔离 `TaskBoard` 摘要）及 `ExecuteObserve`（4 源零槽 `WaitLease` 挂起与非超时/非取消回执的 `observedByDelegator` 原子落标） |
| [ask.go](ask.go) | `conversation_ask` 参数解析与 `ExecuteAsk`（仅 `explicit` 环路检测、调用 L4.3 `sideband.RunSideband(AllowClosed: true)`、非关闭目标通过 `SidebandCommit.RecordEvent` 写入原生 `conversation_consulted` 轨迹、关闭目标只读零写回） |
| [send.go](send.go) | `conversation_send` 参数解析（拒绝 `wakeMode`、映射 `autoWake: false -> if_active`）、`PrepareSendLocked` 与 `ExecuteSend`（纯结构化 `409 target-closed` 拒绝、多跳 `artifactRefs` 传递及 `paused`/`pending ask_user` 唤醒保护） |
| [cancel.go](cancel.go) | `conversation_cancel` 参数解析、共享单对话停机结算核 `SettleConversationForStopLocked`（HITL 取消、仅限 `turn`/`compaction`/`recall` 的孤立 attempt/sideband 结算、非幂等已派发调用 `result-unknown` 成对回执、`stagedEvents` 回空闲物化）与自底向上穿透关闭中间节点的 `ExecuteCancel` |
| [terminate.go](terminate.go) | `conversation_terminate` 严格参数解析（委托 `tools.ParseTerminateArguments` 不裁剪）、`ExecuteTerminate` 收敛循环（先建内存关闭屏障并停稳所有活态驱动/压缩再判 `alreadyClosed`、根保护 `409 cannot-close-root`、OTP `DOWN` 结算、Batch 1 前台回退与超 512 KiB `subtree-close` 分块屏障） |
| [test_helpers_test.go](test_helpers_test.go) | 测试会话脚手架、可注入伪 `wire.Protocol` 与伪 `util.Clock` 及记录构造辅助 |
| [wait_graph_test.go](wait_graph_test.go) | `DependencyWaitGraph` 并集/显式环路检测、并发幂等 `WaitLease.Release()`、锁外通知与状态同步 `-race` 单元测试 |
| [inbox_test.go](inbox_test.go) | 收件箱幂等重放/冲突、`coalesceKey` 合并与多跳制品溯源、关闭屏障、`paused`/`ask_user` 保护与原生单事件排空测试 |
| [settlement_test.go](settlement_test.go) | 5 类结算点、POSIX `WUNTRACED` 保留宿主 `followUp`、4 类崩溃恢复、POSIX `SIGTTIN` 菱形回溯与严格非空及 `MarkObservedDelegationsChanges` 边界测试 |
| [tools_test.go](tools_test.go) | 8 个协作工具解析器与执行器的完整跨语言一致性、边界条件与 `> 512 KiB` 分块 `subtree-close` 屏障 `-race` 测试 |
