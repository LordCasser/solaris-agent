# `session/` — 单会话协调门面、只读检视句柄、多对话注册表与 Directive 控制面（L5）

`session/` 是单个 `Session` 的控制面、只读检视句柄（`SessionInspector`）与生命周期协调门面：对外统一暴露 `Session`、`SessionInspector`、`ConversationHandle` 与 `ConversationRegistryHandle`，并将多对话拓扑注册、正交 `Directive` 事务、三层会话覆盖、时间线 `rewind`/`rebind`、外部事件 `postEvent` / `watch` 扇出、对话句柄与旁路/子对话派生清晰解耦至独立同级子模块。

## 架构位置与职责边界

本模块位于 **L5**：处于 [server/](../server/README.md) 之下，向下协调 [observation/](../observation/README.md)、[runtime/](../runtime/README.md)（含 [runtime/interaction.ts](../runtime/interaction.ts)、[runtime/sideband.ts](../runtime/sideband.ts)、[runtime/taskboard.ts](../runtime/taskboard.ts) 与 [runtime/execution/](../runtime/execution/README.md)）、[surface/](../surface/README.md) 与 [storage/](../storage/README.md)。

- **单一提交边界、懒分支视图与零拷贝叠层**：全会话所有 `Journal.append` 变更均经由 `Session` 的 `CommitMutex` 临界区顺序落盘；`Session.branchRecords` 使用基于 `SecondaryMetaIndex` 的 [LazyBranchView](../storage/secondaryIndex.ts)（零全表 `snapshot`），提交前预检与时间线装饰使用零全表拷贝 [OverlayRecords](../records/metaIndex.ts)。
- **索引化分页与 100% 无锁只读检视**：`Session`、`ConversationHandle` 与 `SessionInspector` 统一暴露 `messagesPage`、`messageSummaries` 与 `toolFactsByRefs`（支持活动与任意冻结分支查询）；`SessionInspector` 持有钉死的只读 `Journal` 快照，同步提供 11 字段 `view()`、`conversations()`、`messagesPage()`、`messageSummaries()`、`toolFacts()`、`toolFactsByRefs()`、`toolValue()`、`usage()`、`listSafePoints()` 与幂等 `close()`。
- **高内聚解耦**：持久 HITL 通道位于 [runtime/interaction.ts](../runtime/interaction.ts)，旁路与只读 `probe` 位于 [runtime/sideband.ts](../runtime/sideband.ts)，两阶段恢复逻辑位于 [runtime/execution/recovery.ts](../runtime/execution/recovery.ts)，有界观察流位于 [observation/watch.ts](../observation/watch.ts)，`session/` 仅承担会话级协调与门面编排。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [session.ts](session.ts) | 精简 `Session` 协调类（基于 `LazyBranchView` + `OverlayRecords`，含 `SessionServerControl`［新增 `sessionSummary()`］、索引化 `messagesPage`/`messageSummaries`/`toolFactsByRefs`、会话开关/排空、对称 `skills`/`instructionPreset` 出生与增量 Profile 技能物化、原子 `BINDING_KEY` 对账、`ConversationTurnDriver` 装配以及 `recover`/`resume`/`updateLimits`/`watch` 顶层入口）与公共会话选项类型重导出 |
| [inspector.ts](inspector.ts) | 实现 `SessionInspector`：封装钉死只读 `Journal` 快照的 100% 无锁只读会话检视句柄，同步暴露 11 字段 `InspectorSessionView`、`conversations`、`messagesPage`、`messageSummaries`、`toolFacts`、`toolFactsByRefs`、`toolValue`、`usage`、`listSafePoints` 及幂等 `close()`（关闭后读取报 `503 session-closed`） |
| [conversation.ts](conversation.ts) | 实现 `ConversationHandle` 工厂（`createConversationHandle`，暴露对话作用域 `messagesPage`/`messageSummaries`/`toolFactsByRefs`）、经 `BranchMetaView` 零历史 `pread` 的 `conversation_observe` 快照构建（`buildObserveItem`）、`SidebandPort` 接线（`createSidebandPort`）与统一两阶段短锁 `resolveSpawn` 子对话派生（`spawnChildConversation`） |
| [registry.ts](registry.ts) | 实现 `ConversationRegistry`：根/子对话管理（仅按 `BranchMetaView`/键前缀懒水化 `session:meta` 与 `conversation:*`、含在途并发派生槽位预留、Schema v6 前置校验与规范 `loadedSkills`/`instructionPreset` 绑定）、`setForeground`、`reparent` 四不变量同步预检、`nonClosedChildCount` 槽位约束、中性 `toolPool` 单调收敛与后代拓扑查询 |
| [directive.ts](directive.ts) | 定义 `DirectiveBehavior`/`DirectiveOptions`/`DirectiveResult`/`DirectiveSubmission`，实现无序属性槽归约、控制约束校验、基于 `toolPool` 与实时技能快照的联合预检（统一 `invalid-instruction-preset`/`invalid-settle-preset`/`skill-not-allowed`）与单飞幂等指令执行 |
| [overrides.ts](overrides.ts) | 实现 `setOverrides` 参数校验与层合并、只读三层视图构建（`buildOverridesView`）、6 态 `listSessionTools`、`captureConversationToolWatchStates` 与 `tools_changed` 差量广播（`emitToolsChangedDiff`） |
| [timeline.ts](timeline.ts) | 实现基于 `OverlayRecords` 零拷贝提交装饰（`decorateTimeline`，重导出 `pointReady`）、分页 `listSessionSafePoints`（未知 `branchId` 报 `404 branch-not-found`）、带离线漂移防洗白 `BINDING_KEY` 对账与 CAS/`operationId` 幂等的 `executeSessionRewind`、精确引用校验 `executeSessionRebind` 及基于 `allPhysicalConversationRefs` + `BranchMetaView` 零历史 `pread` 的全分支 Profile/Model/Preset/Skill 引用扫描 |
| [events.ts](events.ts) | 实现非人类外部事件投递 `executeSessionPostEvent`（`coalesceKey` 原地合并与三态唤醒）、变更涉及对话收集及已提交 `WatchEvent` 扇出推送（`publishSessionWatchEvents`） |
| [attempts.ts](attempts.ts) | 跟踪会话内活跃 `AttemptObservation` 句柄集合、追加前合并精确用量并经 `BranchMetaView` 零全表 `pread` 生成恢复期未完成 `pending` 尝试的 `stop-unknown` 结算变更 |
