# `internal/session` — L5.1 会话编排、只读巡检、对话树与正交指令控制面

本包位于 Solaris Go SDK 6 层无环 DAG 的 **L5.1**（`internal/session`，`subRank = 1`，单一 `package session`，零子包），仅依赖 Go 1.24 标准库、L0–L4（[errors/](../errors/README.md)、[util/](../util/README.md)、[definitions/](../definitions/README.md)、[records/](../records/README.md)、[storage/](../storage/README.md)、[surface/](../surface/README.md)、[runtime/](../runtime/README.md)）及 L5.0（[observation/](../observation/README.md)），**严格零导入 `internal/server`、根包 `solarisagent` 与 `unsafe`**（由 [dag_test.go](../dag_test.go) 自动守卫）。

## 职责边界与全局不变量

- **严格无环锁序**：`SessionCore.mu -> driversMu -> driver.mu`、`SessionCore.mu -> WatchHub.mu -> ObserverEntry.mu`、`SessionCore.mu -> DependencyWaitGraph.mu`、`SessionCore.mu -> InteractionChannel.mu`；绝不在持有 `driversMu`、`driver.mu`、`WatchHub.mu`、`DependencyWaitGraph.mu` 或 `InteractionChannel.mu` 时回调 `SessionCore`。
- **私有日志隔离**：`*storage.Journal` 为内部私有实现细节，`Session` 与 `SessionInspector` 均不对外暴露 `*storage.Journal`。
- **零旧别名契约**：`ConversationHandle` 暴露统一 5 动词（`Submit`/`Steer`/`Interrupt`/`Directive`/`Cancel`）与 `Terminate()` / `PostToInbox()`（禁止 `Close()`/`FollowUp()`/`PostEvent()`）；`ConversationRegistry` 使用 `Terminate()`（禁止 `Close()`）；`DirectiveOptions` 严格拒绝已移除字段 `closeConversation`（返 `400 invalid-input`）；配额统一使用 `MaxOpenChildren`（禁止 `MaxActiveChildren`）。
- **零轮询空闲等待与单飞停机**：`WhenIdle(ctx)` 与 `WhenConversationIdle(ctx, cid)` 通过 `SessionCore.StateNotifyCh()` 与 `idleBroadcaster` 阻塞等待（零 `time.Sleep`/ticker），超时返 `*errors.ServiceError{Code: "timeout", Status: 408}` 并包装 `context.DeadlineExceeded`（`errors.Is(err, context.DeadlineExceeded) == true`）；`WhenConversationIdle` 严格按对话隔离不被忙碌兄弟对话阻塞，且仅等待内存关闭屏障与每对话在途 `sideband`/`probe`（绝不等待磁盘残留未恢复 `subtree-close:*`）。`Close(ctx)` 单飞幂等，在释放存储锁（`VolumeLock`）前完整排干所有 `ConversationTurnDriver`、后台排干任务、`ConversationCompactor`、在途 `sideband`/`probe`、`BackgroundTaskManager`、`InteractionChannel`、`WatchHub` 与 `Journal`。
- **完整控制面与时间线一致性**：
  - 正交指令三阶段（Stage 1 顺序无关槽位归约 + `400 conflicting-behaviors` + 控制参数校验；Stage 2 单飞 `(cid, requestId)` 去重、持久化 `directive:<cid>:<reqId>` 幂等与可交换指纹、`paused(quota_paused)` 额度门禁、`idle` 严格 FIFO / `active` 优先级投影、双面联合预检与锁外多模态图片持久化；Stage 3 原子提交与锁外启动；`cancel` 永不关闭 `persistent` 对话，在漂移会话上亦放行）；
  - 非唤醒安全边界配置 `ConfigureConversation`（`active` 双面校验排队 config steer、`paused` 静默原地更新、`idle` 严格 FIFO 折叠或排队）；
  - 单锁原子 `Resume`（空 `conversationId` 缺省当前前景对话）与 `ResumeAll`（ASCII 升序，涵盖 `paused` 恢复与存在排队 `pending-directive` 或无待决 `ask_user` 的 `wake=="always"` 收件箱的 `idle` 排空，返回 `Status: "resumed" | "draining"`；全批次零副作用预检仅在 `pauseReason == "quota_paused"` 时校验各自 Profile `effectiveMaxSessionTokens`，同时预检 `bindingFallback(PhaseExecution)` 与未配对 HITL，任一失败整批零变更）；
  - 三层覆盖 `SetOverrides`（`memory` / `session` + 可重入守卫 `409 reentrant-surface-update` + `tools_changed` 差分）与 6 状态 `ListTools`、标量 `UpdateLimits`（仅允许 `maxSessionTokens: null` 持久化并跨冷重启生效）、顶层 Merge-Patch `UpdateMetadata`（`<= 16,384 B`、保留嵌套 `null`、空结果省略、活跃/漂移期放行、零 `WatchStream` 事件）；
  - 时间线 `SafePoints` / `ListSafePoints`、`Rewind`（`operationId` 先于 CAS 幂等校验、`expectedHead` CAS、`forkNode` 分叉、`reintroduces_entity` 漂移守卫、已关闭对话不可变、`delegation:*`/`subtree-close:*`/`subtree-reparent:*` 全分支作用域恢复与墓碑清理）与 `Rebind`（`bindingFallback(PhaseRebind)` 物化推进分支头并清除 `coldOpenDrifted`）；
  - 无锁只读 `SessionInspector`（基于 `storage.OpenPinnedReadOnly` / `OpenPinnedReadOnlyFile`，精确 11 字段 `View()` 省略 `implementation`，幂等 `Close()` 后全部查询返 `503 session-closed`）。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [session.go](session.go) | `Session` 与 `SessionConfig`、`NewSession`、`execution.ExecutionHost` 全 12 方法实现、`BuildCollaborationHost`、`IsInMemoryBusyLocked`（供 `WhenIdle`/在线分叉使用）与涵盖持久未完成日志工作的 `IsBusyLocked`（供 `Rewind`/`Rebind`/在线删除使用）、零轮询 `WhenIdle`/`WhenConversationIdle`、`Recover`/`Compact`/`RunSideband`/`RunProbe`、单飞排干 `Close`/`CloseUnregisteredSync`/`ReserveForDeletion`、全量只读投影面及面向 L5.2 `internal/server` 的表面热更新与 `tools_changed`/`skills_changed` 差分钩子 |
| [inspector.go](inspector.go) | 无锁点时只读 `SessionInspector`（`NewSessionInspector`/`OpenSessionInspector`/`OpenSessionInspectorFile`）、11 字段 `View()`、分支/轮次/消息/工具事实/产物/用量/安全点只读查询与幂等 `Close()`（关闭后全返 `503 session-closed`） |
| [conversation_handle.go](conversation_handle.go) | 面向单对话的 `ConversationHandle`：统一 5 动词（`Submit`/`SubmitParts`/`Steer`/`SteerMessage`/`Interrupt`/`Directive`/`Cancel`）、`Configure`/`Terminate`/`PostToInbox`/`Resume`/`WhenIdle`/`Sideband`/`Probe`/`Compact` 与对话作用域只读观测查询 |
| [registry.go](registry.go) | `ConversationRegistry`（`List`/`Get`/`Foreground`/`ChildrenOf`/`IsDescendant`/`HasAnyDescendants`/`Create`/`Configure`/`SetForeground`/`Reparent` 前置活跃重挂载屏障拦截、整子树关闭与已关闭后代拒检 `409 invalid-reparent`、单调 `remainingDepth` 收紧及 `<= 512 KiB` 单批/分块 `subtree-reparent:<targetId>` 提交/`Terminate`）及跨对话协作入口 `SpawnChildConversation`/`DelegateTaskToConversation`/`WakePeerConversation` |
| [directive.go](directive.go) | `DirectiveBehavior`、`DirectiveOptions`（严格校验与 `UnmarshalJSON` 拒绝 `closeConversation`）、`DirectiveResult`、Stage 1 `ReduceBehaviorSet`/`ValidateDirectiveControl`、可交换指纹、Stage 2 单飞与持久化 `directive:<cid>:<reqId>`（含 `cancel` 回执精确 `commitSeq` 保真）幂等/预检/锁外图片落盘、`PreflightDirectiveBinding` 与 Stage 3 `Session.Directive`/`Submit`/`SubmitParts`/`CancelConversation` |
| [configure.go](configure.go) | `ConfigureConversationPatch`、`ConfigureConversationResult`、`TerminateConversationResult` 与 `Session.ConfigureConversation` 安全边界非唤醒配置入口 |
| [resume.go](resume.go) | `ResumeResult`（含 `Status: "resumed" \| "draining"`）、`Session.Resume`（空 `conversationId` 缺省当前前景对话；支持可排空 `idle` 对话排空，且仅对 `quota_paused` 施加 token 配额门禁）与单锁全批次原子预检的 `Session.ResumeAll`（ASCII 升序，涵盖 `paused` 与可排空 `idle`，预检失败零变更） |
| [overrides.go](overrides.go) | `SetOverrides`（`memory`/`session` + `CheckNotReentrant` + `tools_changed` 差分）、`Overrides`、6 状态 `ListTools`、严格标量 `UpdateLimits`（支持 `maxSessionTokens: null` 持久化）与顶层 Merge-Patch `UpdateMetadata`（`<= 16,384 B`、零观测事件） |
| [timeline.go](timeline.go) | `SafePointEntry`/`SafePointsPage`/`SafePoints`/`ListSafePoints`、`Rewind`（`operationId` 幂等先于 CAS、`reintroduces_entity` 守卫、`forkNode`、全分支作用域记录恢复与墓碑清理）与 `Rebind`（物化回退推进分支头并清除 `coldOpenDrifted`） |
| [events.go](events.go) | `WatchOptions`、`PostToInboxOptions`、原子初始快照订阅 `Session.Watch` 与持久化收件箱写入 `Session.PostToInbox`（`conv:<cid>:event-req:<rid>` 幂等、合并、三态唤醒、暂停/`ask_user` 保护与 `409 target-closed`） |
| [helpers.go](helpers.go) | 包内 JSON/记录映射辅助、纯内存 `ContextBudgetView` 与全量 `ContextView`（`projectContextBudgetLocked`/`projectContextFullLocked`）及分支/对话排序工具 |
| [test_harness_test.go](test_harness_test.go) | 可脚本化 `wire.Protocol` 模拟层与临时 v7 日志/表面/`Session` 测试脚手架 |
| [session_test.go](session_test.go) | 零旧别名与私有 `Journal` 反射校验、`Close` 排干与 `VolumeLock` 释放顺序、零轮询 `WhenIdle`/`WhenConversationIdle`（408 超时包装/兄弟隔离/内存屏障/在途 sideband/忽略持久 `subtree-close:*`）、5 动词与 `Registry` 创建/重挂/终止/`PostToInbox` 并发 `-race` 测试 |
| [directive_resume_test.go](directive_resume_test.go) | `DirectiveOptions` 拒绝 `closeConversation` 与槽位冲突、可交换指纹与单飞并发幂等、`idle` 严格 FIFO 回放、`paused(implementation-drift)` 空打断、锁外 PNG 图片校验持久化、三态 `Configure` 与单锁全批次原子 `ResumeAll` / 前景缺省 `Resume("")` 测试 |
| [timeline_overrides_inspector_test.go](timeline_overrides_inspector_test.go) | 三层 `SetOverrides` + 可重入拦截 + `tools_changed` + 6 状态 `ListTools`、`UpdateLimits` 校验与 `maxSessionTokens: null` 冷重启持久化、`UpdateMetadata` 合并/16 KiB/活跃漂移/零事件、`Rewind`（`operationId`/CAS/墓碑/`reintroduces_entity`）、`Rebind`（回退物化推进分支头与清除 `coldOpenDrifted`）、`Probe`/`Recover`/`skills_changed` 及无锁 11 字段 `SessionInspector` 关闭后 `503` 测试 |
