# `runtime/collaboration/` — 跨对话协作工具、事件收件箱、正式委派结算与有向等待图（L4）

`runtime/collaboration/` 落地 Layer 3 的多对话树协作原语与事件驱动同步机制：包含持久收件箱（承载 `conversation_send` 与宿主 `postEvent`，并与 `delegation:*` 共享产物交接解析）、正式委派结算助手 `delegationLifecycle.ts`、统一死锁检环图 `DependencyWaitGraph`（`explicit ∪ activeDelegation`）以及八个正交协作工具（`conversation_spawn`、`conversation_configure`、`conversation_cancel`、`conversation_close`、`conversation_observe`、`conversation_ask`、`conversation_delegate`、`conversation_send`）。

## 架构位置与职责边界

本模块处于 [runtime/](../README.md) 中高层，向下依赖 L0/L1、[records/runtimeEvent.ts](../../records/runtimeEvent.ts)（原生 `role: 'event'` 投递，零伪造 `role: 'user'`）、[records/delegation.ts](../../records/delegation.ts)、[tools/](../tools/README.md) 与 [sideband.ts](../sideband.ts)；被 [execution/](../execution/README.md) 与 [session/](../../session/README.md)（`ConversationRegistry`、`events.ts`、`conversation.ts`）调用。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [inbox.ts](inbox.ts) | 定义 `PostEventOptions`/`PostEventResult`/`PostEventDelivery`，通过 `BranchMetaView` 零历史 `pread` 实现 `postEvent` 校验、同 `coalesceKey` 原地合并、跨 `inbox:* ∪ delegation:*` 的 `hasTransferredArtifacts` 与 `resolveSessionArtifactProducer` 产物交接与原生产者解析、`BoundaryCommit` 收件排空（物化为单条原生 `role: 'event'` `conversation_inbox_delivery`）及关闭/取消时以精简墓碑（剥离大 `content`）清理排队收件箱（`cancelQueuedInboxChanges`） |
| [delegationLifecycle.ts](delegationLifecycle.ts) | 提供正式委派全生命周期原子结算助手：目标轮终结结算（`settleTargetRunningDelegationChanges`）、POSIX `WUNTRACED` 暂停结算与选择性委派队列回收（`settleTargetPausedDelegationsChanges`，使用精简墓碑剥离排队指令大正文）、OTP `DOWN` 关闭子树结算（`settleClosedSubtreeDelegationsChanges`）、取消/回收排队委派结算（`settleReclaimedDelegationDirectivesChanges`，精简墓碑）、`DependencyWaitGraph` 镜像边提取（`collectActiveDelegationMirrorEdges`）、QNX 迟到过滤（`collectUndeliveredSettledDelegations`）、`observe(wait=true)` 未见已结案检测（`hasUnseenSettledDelegationForTargets`）及 POSIX `SIGTTIN` 严格非空传递 HITL 阻塞谓词（`isDelegationHitlBlocked`） |
| [waitGraph.ts](waitGraph.ts) | 实现统一 `DependencyWaitGraph`（遵循固定锁序 `commitMutex -> waitGraph`）：维护 `explicit` 显式等待边（`observe(wait=true)` / `conversation_ask`）、`activeDelegation` 镜像委派边与 `inDelegationGateWait` 集合；`observe(wait=true)` 与 `conversation_delegate` 在 `explicit ∪ activeDelegation` 上同步检环（`409 deadlock-detected`），`conversation_ask` 仅在 `explicit` 检环，彻底移除隐式父子边与 `wouldCycleOnReparent` |
| [spawn.ts](spawn.ts) | 解析并执行 `conversation_spawn`：校验委派参数（`prompt?` 可选且存在时非空非纯空白、`model?` 严禁 `.trim()`、`effort?` 与 `skills?: string[]` 上限 64 项、严禁 `metadata`）、调用两阶段 `resolveSpawn` 与单批次原子落盘（带 `prompt` 同批落盘 `active` 子对话、`msg:0`、`turn(running)` 与 `delegation:<callRef>` 并返 `turnId`/`delegationRef`；省略 `prompt` 创建 `idle` 子对话零委派） |
| [configure.ts](configure.ts) | 解析并执行 `conversation_configure`：严格校验 `{ targetId, model?, effort? }`（至少含 `model` 或 `effort`，`model` 严禁 `.trim()`，`effort` 支持 `null` 清空，严禁 `maxOutputTokens`），在会话单写锁内校验后代归属（`403 not-descendant`）与关闭态（`409 target-closed`），返回 `{ conversationId, lifecycle, applied: 'immediate' \| 'queued', model, effort? }` |
| [delegate.ts](delegate.ts) | 解析并执行第 8 内置协作工具 `conversation_delegate`：严格校验 `{ targetId, prompt, artifactRefs? }`（`additionalProperties: false`、`targetId` 仅拒绝空/纯空白而保留原值严禁 `.trim()`、`prompt` 拒空/纯空白、`artifactRefs` 校验格式与分支可达性），委托会话层单写锁校验自指（`400 self-target-forbidden`）、不存在（`404`）、关闭（`409 target-closed`）、暂停（`409 target-paused`）与 `waitGraph` 成环（`409 deadlock-detected`），实现 `1 delegation = 1 dedicated Turn` |
| [observe.ts](observe.ts) | 解析并执行 `conversation_observe`：支持零采样即时快照（含 `lastTurnId?`、`model`、`effort?`、`acceptsSend: boolean`、可选 `closedAt?: string` 与可见 `TaskBoard` 摘要）与事件驱动 `wait: true` 阻塞等待（零槽位挂起，新增未见已结案委派即时唤醒条件） |
| [ask.ts](ask.ts) | 解析并执行 `conversation_ask`：基于目标 `sideband` 发起双端留痕的同步咨询（调用方回执 + 目标经 `SidebandCommit.recordEvent` 写入原生 `role: 'event'` `conversation_consulted`，对已关闭对话仅保留只读咨询不写目标历史） |
| [send.ts](send.ts) | 解析并执行 `conversation_send`：统一复数 `artifactRefs?: string[]`（移除单数 `artifactRef`）与非纯空白 `content`，按 `autoWake` 持久化 `wake`（`false -> 'if_active'`，否则 `'always'`）入箱并在满足条件时自动唤醒目标持久对话；当目标已关闭或位于 `isClosing` 屏障内时抛纯结构化 `409 target-closed` |
| [cancel.ts](cancel.ts) | 解析并执行 `conversation_cancel`：委托会话层在持锁临界区原子完成存在性与穿透已关闭中间节点的 `isDescendant` 校验（`not-descendant`），级联中止运行中轮次而不永久关闭 `persistent` 目标或后代 |
| [close.ts](close.ts) | 解析并执行 `conversation_close`：严格校验 `{ targetId }`（`additionalProperties: false`、`minLength: 1`、严禁 `.trim()`，非法报 `400 invalid-arguments`），经会话层执行穿透已关闭中间节点的原子后代校验与收敛式子树关闭，返回 `alreadyClosed === (closedSubtreeCount === 0)` 的结构化回执 |
