# `session/` — 单会话协调、多对话注册表、Directive 与 HITL 通道

`session/` 是单个 `Session` 的控制面与生命周期协调层：统一管理多对话注册表（`ConversationRegistry`）、对话句柄（`ConversationHandle`）、正交 `Directive` 事务引擎、非侵入 `probe`、持久化 HITL 通道（`InteractionChannel`）、分支时间线 `rewind`（含 `CompactionView` 继承）、两阶段显式 `recover()` 与有界 `watch` 观察流。

## 架构位置与职责边界

本模块位于 [server/](../server/README.md) 之下、[core/](../core/README.md) 与 [storage/](../storage/README.md) 之上：

- **单一提交边界与串行锁**：全会话所有 `Journal.append` 变更均经由 `Session` 的提交临界区顺序落盘，确保异步模型采样、并发工具、后台压缩、跨对话 `sideband` 与外部 `interactions.resolve` 永不交错撕裂状态。
- **无业务 IAM 的纯控制面**：移除历史 `Principal`/`Authorizer`/`factRead`/`continuation` 与四通道分发，所有对话共享同一套 `ConversationTurnDriver` 与只读投影表面。

## 核心能力

1. **多对话注册表与结构守卫（`registry.ts`）**：管理根对话 `'main'` 与受监督子对话的创建与持久化（含 `<= 16 KiB` 自定义隔离 `metadata`）；维护 `foregroundConversationId` / `setForeground`、非关闭子对话（`lifecycle !== 'closed'`）`maxActiveChildren` 槽位约束、`maxDepth`/`remainingDepth` 单调不扩张（含 `reparent` 单调收紧）、`birthTools` 出生交集冻结、严格后代判定（`isDescendant`）以及具备四不变量同步预检的 `reparent(conversationId, newParentId)`。
2. **正交 `Directive = Control × BehaviorSet` 引擎与宿主 `postEvent`（`directive.ts`、`session.ts`）**：校验并归约面向任意 `conversationId` 的 `followUp | steer | interrupt | cancel` × 无序 `DirectiveBehavior[]`（含多模态图文 `message` 块、`settlePolicy` 运行期预设热切及 `400 modality-not-supported` / `400 invalid-directive` 预检），仅在预检通过后将 `> 8 KiB` 图片原子落盘至会话附件目录 `<artifactsDir>/<sha256>.bin`；同时提供非人类外部事件投递 `postEvent`（支持 `requestId` 幂等、同 `coalesceKey` 未交付记录原地合并、三态 `wake` 及对 `Paused` / 在途 `ask_user` 的严格保护）。
3. **持久化 HITL 待回复通道（`interactions.ts`）**：实现 `session.interactions`（`listPending(filter?)`、`get(id)`、`subscribe({ replayPending })` 含 `pending`/`resolved`/`expired`/`cancelled` 全生命周期广播、`onInteraction`、`resolve(id, resolution)`）；支持与 `call:<ref>.interactionId` 单批原子落盘、托管分段到期定时器（`session.close()` 统一回收）、同载荷幂等重放与异载荷 `409 interaction-already-settled` 冲突拒绝、级联 `cancel` 与 `recover()` 离线过期结算及未过期挂起续跑。
4. **只读探针、显式恢复与实现重绑定（`probe.ts`、`session.ts`）**：基于 `conversation.sideband` 暴露零历史污染的 `conversation.probe`；`openSession()` 保持只读不副作用；`session.recover()` 按序收尾崩溃遗留的 `running` 轮次/未配对调用、结算已过期的离线 `InteractionRecord` 并为未过期 `pending` 交互恢复 `ConversationTurnDriver` 等待续跑；`session.rebind(options?)` 校验静默状态及可选 `expectedCommitSeq`/`expectedHash` CAS 解除实现漂移锁定。
5. **分支时间线、任务黑板查询与 13 事件有界观察（`timelineCommit.ts`、`watch.ts`、`attempts.ts`）**：管理 `safePoints()`、`listSafePoints(options?)` 分页与带 `expectedHead` CAS / `operationId` 幂等键的空闲 `rewind(pointIdOrOptions)`、零副作用只读 `taskBoard(conversationId?)`，以及 `MAX_WATCH_QUEUE = 128` / `1 MiB` 双上限的 `watch` 异步观察流（覆盖 `snapshot`、`activity`、`delta`、`turn_*`、`conversation_state`、`tool`、`tool_progress`、`interaction`、`task_board`、`compaction_*` 共 13 类事件，落后溢出以 `503 slow-observer(lastCommitSeq)` 显式结流，关闭会话时干净结束迭代）。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [session.ts](session.ts) | 导出 `Session` 主类及 `ConversationHandle`、`ConversationRegistryHandle`、`CreateChildConversationInput`、`ResolveSpawnMetadata`、`ResolveSpawnMetadataContext`、`RecoveryReport`、`RebindOptions`、`RewindOptions`、`RewindResult`、`SafePointsPage`、`SessionDirectiveOptions`、`ResolveCredential` 等公开类型 |
| [registry.ts](registry.ts) | 实现 `ConversationRegistry`：根/子对话管理（含在途并发派生槽位预留）、`setForeground`、`reparent` 四不变量同步预检、`nonClosedChildCount` 槽位约束、`birthTools` 交集与后代拓扑查询 |
| [directive.ts](directive.ts) | 定义 `DirectiveControl`、`DirectiveBehavior`、`DirectiveOptions`、`DirectiveResult`、`DirectiveSubmission`，实现无序属性槽归约、控制开关校验与目标绑定联合预检 |
| [interactions.ts](interactions.ts) | 定义公开 `InteractionChannel` 接口，实现 `InteractionChannelImpl`（单批原子挂起创建、全生命周期订阅推送、托管分段定时器、幂等 `resolve`、级联取消与离线恢复） |
| [probe.ts](probe.ts) | 定义 `ProbeOptions` / `ProbeResult`，基于只读 `conversation.sideband` 实现零历史污染探针 |
| [timelineCommit.ts](timelineCommit.ts) | 实现时间线分支节点与安全点装饰提交 |
| [watch.ts](watch.ts) | 实现有界 `watch` 异步观察流（`MAX_WATCH_QUEUE = 128` / `1 MiB` 双上限，推送 `snapshot`、`activity`、`delta`、`turn_*`、`conversation_state`、`tool`、`tool_progress`、`interaction`、`task_board`、`compaction_*` 共 13 类事件，溢出时以 `503 slow-observer` 断开慢观察者） |
| [attempts.ts](attempts.ts) | 跟踪会话内活跃 `AttemptObservation` 句柄集合并生成恢复期未完成 `pending` 尝试的 `stop-unknown` 结算变更 |
