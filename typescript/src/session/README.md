# `session/` — 单会话协调门面、只读检视句柄、多对话注册表与 Directive 控制面（L5）

`session/` 是单个 `Session` 的控制面、只读检视句柄（`SessionInspector`）与生命周期协调门面：对外统一暴露 `Session`、`SessionInspector`、`ConversationHandle` 与 `ConversationRegistryHandle`，并将多对话拓扑注册、正交 `Directive` 校验与执行、配置补丁、提交与原子 `resume`/`resumeAll` 协调、三层会话覆盖、时间线 `rewind`/`rebind`、外部收件箱 `postToInbox` / `watch` 扇出、对话句柄、旁路端口、子对话派生/委派以及收敛式子树终结清晰解耦至独立同级子模块。

## 架构位置与职责边界

本模块位于 **L5**：处于 [server/](../server/README.md) 之下，向下协调 [observation/](../observation/README.md)、[runtime/](../runtime/README.md)、[surface/](../surface/README.md) 与 [storage/](../storage/README.md)。模块内部保持严格无环编排：`{ attempts, registry, directiveValidation } -> { directive, configure, events, overrides, timeline, conversationHandle, sidebandPort, spawnDelegate, subtreeStop } -> commitCoordinator -> session`。

- **单一提交边界、懒分支视图与零轮询空闲通知**：全会话所有 `Journal.append` 变更经 `CommitMutex` 临界区与 `commitCoordinator.ts` 顺序落盘；`Session` 维护按 `conversationId` 归属的在途 `inFlightSidebands: Map<runId, cid>` 与 `idleWaiters`，`session.whenIdle()` 与 `conv.whenIdle()` 彻底消除 `setTimeout` 轮询，按 `cid` 精确等待驱动、排空、压缩、内存关闭屏障与在途 `sideband`/`probe`。
- **Pre-1.0 冻结公开契约**：`conversations.terminate(id)` / `conv.terminate()` 取代 `close()`；`session.postToInbox` / `conv.postToInbox` 取代 `postEvent`；`conv.submit(content, options?)` 取代 `conv.followUp`；`conversations.configure` / `conv.configure` 返回结构化 `ConfigureConversationResult`；`session.resume(id?)` 省略参数仅作用于当前前台并返回 `ResumeResult`，`session.resumeAll()` 在单锁内全批次原子预检配额与 `bindingFallback` 并按 ASCII 序返回 `ResumeResult[]`。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [session.ts](session.ts) | 精简 `Session` 协调门面（`journal` 私有化；组合 L5.0 `WatchHub` 承载会话与 `ConversationHandle` 观察订阅及服务端默认配置继承；向 `InteractionChannelImpl` 注入已关闭/含持久 `subtree-close:*` 意图判定；`createConversation` 在活跃 `subtree-reparent:*` 恢复屏障未收敛前拒斥 `409 invalid-reparent { reason: 'reparent-recovery-pending' }`；`reparent` 对叶子对话始终直接单批原子提交不写 `subtree-reparent:*` 意图、对含后代 `<= 512 KiB` 保持单批提交、对含后代 `> 512 KiB` 宽开放子树在单 `commitMutex` 临界区内执行分批可恢复 `subtree-reparent:<targetId>` 屏障落盘［当 `[intent, target]` 超单行安全上限时拆为 Batch 0 `[intent]` + Batch 1 `[target]`］；暴露 `conversations.{list,get,foreground,create,configure,setForeground,reparent,terminate}`、`postToInbox`、`resume(id?)`、`resumeAll()`、零轮询 `whenIdle()`/`waitConversationIdle(cid)`、`updateMetadata`、`updateLimits`、完整只读轨迹、`recover`、`rewind`、`rebind`、`watch` 与资源释放 `close()`） |
| [commitCoordinator.ts](commitCoordinator.ts) | 封装会话提交管线 `executeSessionCommit`（含 `BINDING_KEY` 同步、时间线装饰与经 `WatchHub` 位掩码门控的 `WatchStream` 发布）以及单目标前台缺省 `executeSessionResume` 和单锁全批次原子预检（每对话自身 Profile 解析 `effectiveMaxSessionTokens` + `bindingFallback` + HITL 计划）`executeSessionResumeAll` |
| [inspector.ts](inspector.ts) | 实现 `SessionInspector`：封装钉死只读 `Journal` 快照与 `responseArtifactsDir` 的 100% 无锁只读会话检视句柄，同步暴露完整只读轨迹与幂等 `close()` |
| [conversationHandle.ts](conversationHandle.ts) | 定义 `ResumeResult` 与 `ConversationHandle`（统一 5 动词 `submit`/`steer`/`interrupt`/`directive`/`cancel` + `configure` 结构化回执 + `postToInbox` + 绑定自身 `conversationId` 的 `watch(options?: ConversationWatchOptions)` + `resume` + `terminate` + 零轮询 `whenIdle`，`rawMessages()` 与 `activeCompactionView()` 深拷贝隔离活态日志缓存，彻底移除 `close()` 与 `followUp()`），实现 `createConversationHandle` 与 `buildObserveItem` |
| [sidebandPort.ts](sidebandPort.ts) | 实现 `createSidebandPort`：以 `Map<runId, cid>` 按 `conversationId` 追踪在途 `sideband`/`probe`/`compaction`/`ask` 并在 `onSidebandEnd` 触发 `onIdleChange` 零轮询唤醒 |
| [spawnDelegate.ts](spawnDelegate.ts) | 实现两阶段短锁 `spawnChildConversation`（引用 L1 `definitions/profile.ts` 的 `ResolveSpawn`/`SpawnResolveContext` 与 L0 `util/async.ts` 的 `raceWithAbort`，并在 Phase 1/2 校验活跃 `subtree-reparent:*` 恢复屏障以防派生过时深度/天花板）、`delegateTaskToConversation`（`1 delegation = 1 dedicated Turn`）与 `wakePeerConversation` |
| [subtreeStop.ts](subtreeStop.ts) | 实现后代级联取消 `cancelConversationSubtree` 与收敛式可恢复子树终结内核 `terminateConversationSubtree`（支持 `<= 512 KiB` 单批或 3 不变量分批 + 持久 `subtree-close:<targetId>` 意图，严格依据持久 `call.replay` 判定在途调用 `result-unknown + effectUncertain`，并在 `finally` 释放关闭屏障时触发 `onIdleChange`） |
| [registry.ts](registry.ts) | 实现 `ConversationRegistry`：根/子对话管理（省略 `maxSessionTokens` 不落盘以继承 Profile 默认值；`maxOpenChildren` 与全路径 `409 max-open-children { parentId, limit }`；`prepareReparent` 在同父 no-op 之前全子树扫描拒绝含任何 `closed` 后代报 `409 invalid-reparent { reason: 'subtree-contains-closed' }`；中性 `toolPool` 单调收敛与 O(1) `hasAnyDescendants`） |
| [directiveValidation.ts](directiveValidation.ts) | 定义 `DirectiveBehavior`/`DirectiveOptions`（彻底移除 `closeConversation`、`validateDirectiveOptions` 通过 `onlyKeys` 报 `400 invalid-input`）/`DirectiveResult`/`ConfigureConversationPatch`/`ConfigureConversationResult`，实现无序槽归约 `reduceBehaviorSet`、控制约束校验、联合预检 `preflightDirectiveBinding` 与统一回执构造 `formatConfigureConversationResult` |
| [directive.ts](directive.ts) | 实现 Stage 1–3 单飞幂等指令执行 `executeSessionDirective`（级联 `cancel` 透传 `reclaimQueuedInputs` 并在目标取消落盘后统一调度保留 `followUp` 排空；`paused(quota_paused)` 经 `resolveEffectiveMaxSessionTokens` 解析目标 Profile 配额；`idle` 态 `Joint Preflight` 严格按持久化 FIFO 序重放排队指令） |
| [configure.ts](configure.ts) | 实现非唤醒安全边界配置执行 `executeSessionConfigure`（`active` 双面校验排队、`paused` 静默原地更新、`idle` 态严格按持久化 FIFO 序折叠或排队） |
| [overrides.ts](overrides.ts) | 实现 `setOverrides` 参数校验与层合并、只读三层视图构建（`buildOverridesView`）、6 态 `listSessionTools` 及经 `WatchHub` 位掩码门控的 `tools_changed`/`skills_changed` 差量广播 |
| [timeline.ts](timeline.ts) | 实现 `OverlayRecords` 零拷贝提交装饰 `decorateTimeline`、分页 `listSessionSafePoints`、`executeSessionRewind`、`executeSessionRebind`、`computeSessionOpenWork`（纳入活跃 `subtree-reparent:*` 意图阻断不静止操作）与活跃分支绑定扫描（接受 `ReadonlyMap<string, string>` 在途旁路追踪） |
| [events.ts](events.ts) | 实现外部收件箱投递 `executeSessionPostToInbox`（保留 v7 日志幂等键 `post-event:<cid>:<rid>` 兼容既有卷）、基于 `WatchHub` 按类型位掩码短路与按需 `activity` 投影的已提交 `WatchEvent` 扇出推送、零订阅 `delta` 快路径与 `emitAttemptRetryWatchEvent` |
| [attempts.ts](attempts.ts) | 跟踪会话内活跃 `AttemptObservation` 句柄集合、合并精确用量、生成恢复期孤儿尝试 `interrupted-by-crash` 与终结子树专用 `cancelledAttemptChangesForConversations` 结算变更 |
