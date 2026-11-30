# 架构演进 Layer 3：Conversation 级非侵入 sideband 原语与成对合成跨对话协作

## Why

在 [Layer 1](../2026-11-28-layer-1-conversation-core/proposal.md) 建立统一 `ConversationRegistry` 与 [Layer 2](../2026-11-28-layer-2-scheduler-and-directives/proposal.md) 建立 `BoundaryCommit` 及 `SuspendWait` 车道之后，跨对话通信与旁路上下文推理仍存在四项深层缺陷：

1. **缺少通用的 `Conversation` 级非侵入旁路推理底座**：无论是跨对话只读咨询（`conversation_ask`）、宿主状态探针（`probe`），还是后续的异步上下文压缩（Layer 4），本质上都是“基于当前 `Conversation` 已有闭合上下文快照发起一次不打断主推理流、可选约束 `outputSchema` 并通过可配置 `onComplete` 受控写回的旁路模型请求”。旧代码把每次咨询和压缩写成零散特例，且剥离 `tools` 定义导致远端 Prefix KV Cache 100% 击穿。
2. **`conversation_ask` 被询问方失忆**：旧实现在目标对话中不留任何记录，导致连续两次 `ask` 或主流程后续推进时与刚刚给出的答复前后矛盾。
3. **`conversation_send` 误用 `role: 'user'` 并丢弃空闲轮次消息**：旧实现将跨对话投递伪装成 `role: 'user'`（混淆宿主真实用户指令与内部智能体通信），且在目标轮次结束时直接拒绝或丢弃消息（`target-finished`），无法自然唤醒 `persistent` 协作对话。
4. **`conversation_observe(wait=true)` 唤醒源不完备**：等待子对话期间若父对话自身收到外部宿主 `steer`、`interrupt` 或 `cancel`，缺乏统一的四源唤醒与接纳期死锁环路阻断闭环。

遵循 **Gall 定律**，Layer 3 先行交付通用的 `conversation.sideband` 底层原语，并基于该原语与 Layer 2 的 `BoundaryCommit` / `SuspendWait` 完成无损多智能体协作闭环，为 Layer 4 的结构化单元压缩提供现成验证过的旁路执行底座。

## What Changes

- **引入 `Conversation` 级非侵入原语 `conversation.sideband(spec)`**：
  - 明确定义为 `Conversation` 级（而非 `Session` 级）三阶段机制：
    1. `captureSnapshot`：在目标对话最近的闭合上下文边界 `snapshotSeq` 处无锁截取只读消息快照，并叠加尚未刷入主历史的 `stagedBackfills`；
    2. `isolatedSample`：在独立采样通道追加本次 `directivePrompt`，**原样保留与主流程完全一致的 `lockedTools` 列表并显式设置 `tool_choice: 'none'`**（确保远端 Prefix KV Cache 100% 命中），支持可选 `outputSchema` 结构化校验，且豁免扣减前台单轮步数软配额；
    3. `onComplete(output, commit: SidebandCommit)`：在会话串行提交边界执行可配置回调，提供四类受控原子提交能力（`recordSyntheticExchange`、`commitCompactionView`、`setConversationMeta` 或纯只读透传返回）。
  - 基于 `conversation.sideband` 内置提供零副作用宿主探针 `conversation.probe`。
- **升级 `conversation_ask` 为基于 `sideband` 的双端留痕咨询**：
  - 调用方获得答复回执的同时，通过 `onComplete -> commit.recordSyntheticExchange` 在被询问对话侧登记成对合成记录 `conversation_consulted`（先进入 `stagedBackfills` 供后续连续 `ask` 立即感知，再在目标对话下次 `BoundaryCommit` 无缝刷入持久历史）。
- **重构 `conversation_send` 为四态零丢弃投递与成对合成信箱记录**：
  - 严格保留 `role: 'user'` 专属于外部宿主真实输入；跨对话信箱投递在目标 `BoundaryCommit` 以 `synthetic: true` 的成对 `assistant(tool_calls: conversation_inbox_delivery) + role: 'tool'` 消息注入，并在发往推理模型（如要求历史 `assistant` 必带推理字段的模型）时自动补齐线协议 `reasoning_content: ""`。
  - 废除丢弃已完成轮次消息的逻辑：目标为 `'idle'` 且 `retention: 'persistent'`（默认 `autoWake !== false`）时入箱并自动唤醒开启新一轮；目标为 `'active'` 或 `'paused'` 时安全入箱排队；仅当目标为 `'closed'` 时明确返回 `target-closed`。
- **完善 `conversation_observe(wait=true)` 四源唤醒与 `DependencyWaitGraph` 接纳期防死锁**：
  - 挂载于 `SuspendWait` 车道，在 `BatchAdmit` 阶段经 `DependencyWaitGraph` 执行有向环检测（成环立即返回 `deadlock-detected` 且零挂起），并支持四类确定性唤醒源：目标对话状态收敛/暂停/重挂载、目标反向发来 `conversation_send`、**观察者自身收到宿主 `steer`/`interrupt`/`cancel`**、或 `timeoutMs` 到期。

## Predecessor & Successor Changes

- **前置依赖**：[2026-11-28-layer-1-conversation-core](../2026-11-28-layer-1-conversation-core/proposal.md)、[2026-11-28-layer-2-scheduler-and-directives](../2026-11-28-layer-2-scheduler-and-directives/proposal.md)。
- **后继演进**：[2026-11-28-layer-4-selective-unit-compaction](../2026-11-28-layer-4-selective-unit-compaction/proposal.md) 直接作为 `conversation.sideband`（`outputSchema` + `commitCompactionView`）的内置上层机制落地。

## Impact

- **行为与兼容性**：彻底消除 `ask` 击穿 KV 缓存与目标失忆问题，消除 `send` 伪造 `user` 角色与空闲轮次丢消息问题；`sideband` 的 Token 消耗按独立用途归属计入 `Session` 统计（受可选 `maxSessionTokens` 水位保护），但不侵占前台单轮推理步数。
- **架构设计权威参考**：[05. Conversation 生命周期与注册管理](../../../docs/design/runtime/05-conversations.md)、[10. 便捷交互辅助与上下文探针](../../../docs/design/runtime/10-convenience.md)、[12. 跨 Conversation 通信与协作模型](../../../docs/design/runtime/12-agent-communication.md)。
