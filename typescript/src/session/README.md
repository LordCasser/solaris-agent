# `session/` — 单会话协调、多对话注册表、Directive 与 HITL 通道

`session/` 是单个 `Session` 的控制面与生命周期协调层：统一管理多对话注册表（`ConversationRegistry`）、对话句柄（`ConversationHandle`）、正交 `Directive` 事务引擎、非侵入 `probe`、持久化 HITL 通道（`InteractionChannel`）、分支时间线 `rewind`（含 `CompactionView` 继承）、两阶段显式 `recover()` 与有界 `watch` 观察流。

## 架构位置与职责边界

本模块位于 [server/](../server/README.md) 之下、[core/](../core/README.md) 与 [storage/](../storage/README.md) 之上：

- **单一提交边界与串行锁**：全会话所有 `Journal.append` 变更均经由 `Session` 的提交临界区顺序落盘，确保异步模型采样、并发工具、后台压缩、跨对话 `sideband` 与外部 `interactions.resolve` 永不交错撕裂状态。
- **无业务 IAM 的纯控制面**：移除历史 `Principal`/`Authorizer`/`factRead`/`continuation` 与四通道分发，所有对话共享同一套 `ConversationTurnDriver` 与只读投影表面。

## 核心能力

1. **多对话注册表与结构守卫（`registry.ts`）**：管理根对话 `'main'` 与受监督子对话的创建与持久化（含 `<= 16 KiB` 自定义隔离 `metadata`）；维护 `foregroundConversationId` / `setForeground`、非关闭子对话（`lifecycle !== 'closed'`）`maxActiveChildren` 槽位约束、`maxDepth`/`remainingDepth` 单调不扩张（含 `reparent` 单调收紧）、中性 `toolPool` 初始化与严格单调委派收敛（`locked` 冻结白名单、`dynamic` 子对话物化 `allowedTools` 与规范前缀交集 `allowedGroups`、`reparent` 永不扩张或解锁）、严格后代判定（`isDescendant`）以及具备四不变量同步预检的 `reparent(conversationId, newParentId)`。
2. **三层会话覆盖栈与六态工具枚举（`session.ts`）**：提供 `setOverrides(patch, { scope?: 'memory' | 'session' })`（默认 `'memory'`，校验 `TOOL_NAME`/`TOOL_GROUP` 并拒绝保留名与 `'default'` 组报 `400 invalid-override`，允许预声明合法未来组/工具名，递增 `overridesRev`；`'session'` 落盘至分支 `session:overrides` 随 `rewind` 回退并被 `forkSession` 继承；`'memory'` 仅驻留实例内存并在 `close()` 清零）、`overrides()` 以及 `listTools(conversationId?, filter?)`（缺省取前台对话，无 driver 时同样从分支记录还原历史 `search_skills` 命中，返回已挂载 `'system'` 与全部 `'registered'` 工具的六态解析结果、决定层 `overrideScope` 与 `admitted`）。宿主 `conversations.create` 同时传入自定义 `toolPool` 与 `tools` 时以 `400 invalid-input` 拒绝。
3. **正交 `Directive = Control × BehaviorSet` 引擎与宿主 `postEvent`（`directive.ts`、`session.ts`）**：校验并归约面向任意 `conversationId` 的 `followUp | steer | interrupt | cancel` × 无序 `DirectiveBehavior[]`（含多模态图文 `message` 块、`tools: string[] | null`［基于工具池边界校验，越界报 `403 tool-outside-pool`，`null` 解除收窄］、`settlePolicy` 运行期预设热切及预检），同时提供非人类外部事件投递 `postEvent`。
4. **持久化 HITL 待回复通道（`interactions.ts`）**：实现 `session.interactions`（`listPending(filter?)`、`get(id)`、`subscribe({ replayPending })`、`onInteraction`、`resolve(id, resolution)`）；托管分段到期定时器（`runDetachedFromCommitLock` 脱离调用方互斥锁上下文，`session.close()` 统一回收）、幂等重放与离线恢复续跑。
5. **只读探针、显式恢复与实现重绑定（`probe.ts`、`session.ts`）**：基于 `conversation.sideband` 暴露支持 `toolsMode?: 'inherit' | 'disabled'` 的只读 `conversation.probe`；`session.recover()` 按实时 `HostSurfaceSnapshot` 收口未决调用与恢复未过期 HITL；`session.rebind(options?)` 校验所有持久化引用的 Profile 存在（缺失报 `404 profile-not-found`）后原子更新绑定指纹。
6. **分支时间线、任务黑板查询与 14 事件有界观察（`timelineCommit.ts`、`watch.ts`、`attempts.ts`）**：管理 `safePoints()`、`listSafePoints(options?)`、`rewind(pointIdOrOptions)`、只读 `taskBoard(conversationId?)`，以及 `MAX_WATCH_QUEUE = 128` / `1 MiB` 双上限的 `watch` 异步观察流（覆盖 14 类事件，新增按对话推送的有界瞬态 `tools_changed` 事件）。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [session.ts](session.ts) | 导出 `Session` 主类（含 `setOverrides`、`overrides`、`listTools` 与内部 `SessionServerControl` 桥接）及 `ConversationHandle`、`ConversationRegistryHandle`、`CreateChildConversationInput`、`SetOverridesOptions`、`ResolveSpawnMetadata`、`RecoveryReport`、`RebindOptions`、`RewindOptions`、`SafePointsPage`、`SessionDirectiveOptions`、`ResolveCredential` 等公开类型 |
| [registry.ts](registry.ts) | 实现 `ConversationRegistry`：根/子对话管理（含在途并发派生槽位预留与 Schema v5 前置校验）、`setForeground`、`reparent` 四不变量同步预检、`nonClosedChildCount` 槽位约束、中性 `toolPool` 单调收敛与后代拓扑查询 |
| [directive.ts](directive.ts) | 定义 `DirectiveControl`、`DirectiveBehavior`（含 `tools: string[] | null`）、`DirectiveOptions`、`DirectiveResult`、`DirectiveSubmission`，实现无序属性槽归约、控制开关校验与基于 `toolPool` 的绑定联合预检（`403 tool-outside-pool`） |
| [interactions.ts](interactions.ts) | 定义公开 `InteractionChannel` 接口，实现 `InteractionChannelImpl`（单批原子挂起创建、全生命周期订阅推送、脱离 `CommitMutex` 上下文的托管分段定时器、幂等 `resolve`、级联取消与离线恢复） |
| [probe.ts](probe.ts) | 定义 `ProbeOptions`（含可选 `toolsMode`）与 `ProbeResult`，基于只读 `conversation.sideband` 实现零历史污染探针 |
| [timelineCommit.ts](timelineCommit.ts) | 实现时间线分支节点与安全点装饰提交 |
| [watch.ts](watch.ts) | 实现有界 `watch` 异步观察流（`MAX_WATCH_QUEUE = 128` / `1 MiB` 双上限，推送含 `tools_changed` 在内的 14 类事件，溢出时以 `503 slow-observer` 断开慢观察者） |
| [attempts.ts](attempts.ts) | 跟踪会话内活跃 `AttemptObservation` 句柄集合并生成恢复期未完成 `pending` 尝试的 `stop-unknown` 结算变更 |
