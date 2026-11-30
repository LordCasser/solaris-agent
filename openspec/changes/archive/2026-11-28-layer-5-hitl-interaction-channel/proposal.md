# 架构演进 Layer 5：传输无关的持久化待回复 HITL 通道 InteractionChannel 与内置交互工具

## Why

在 [Layer 1](../2026-11-28-layer-1-conversation-core/proposal.md) 完成双层提示词同源装配与 [Layer 2](../2026-11-28-layer-2-scheduler-and-directives/proposal.md) 完成五车道 `ToolScheduler`（含零槽位零采样的 `SuspendWait` 车道）之后，Agent 在真实生产环境中仍需在关键歧义点向人类发起澄清提问，或在高风险领域工具派发前请求人工权限审批（Human-in-the-Loop，HITL）。

作为纯粹的底层运行时 SDK，引入 HITL 必须严守两条架构红线：
1. **传输完全解耦**：SDK 绝不绑定 HTTP、SSE、Webhook、IM 机器人或任何特定工单审批系统，仅负责设计并暴露统一、可配置的通知与等待结果通道，由宿主自行决定如何拉取、推送和提交回复。
2. **绝不采用阅后即焚（DMQ），必须是持久化待回复消息队列**：若宿主从通道读取或收到推送后，因网络闪断、审批端超时或宿主自身进程重启而未能成功完成回复提交，该待回复请求绝不能“发出去就丢了”，必须持久保留在待回复队列中供宿主随时重连拉取与重试回复；同时必须内置有界默认超时降级行为，彻底杜绝因人工未响应导致对话永久死锁阻塞。

遵循 **Gall 定律**，Layer 5 作为独立正交的顶层能力切片，直接复用 Layer 1 的同源装配与 Layer 2 的挂起及槽位调度底座，零侵入交付统一 `InteractionChannel`（`session.interactions`）及内置 `ask_user`、`tool_approval` 机制。

## What Changes

- **引入会话级持久化待回复交互通道 `session.interactions`（`InteractionChannel`）**：
  - 所有来自会话内任意 `Conversation` 的人工交互请求统一写入 `SessionJournal` 持久记录 `interaction:<interactionId>`，状态机为 `'pending' -> 'resolved' | 'expired' | 'cancelled'`。
  - **严格非破坏性读取语义（Non-Destructive Pending-Reply Queue）**：推模式（`onInteraction` 回调、`subscribe({ replayPending: true })` 事件流）与拉模式（`listPending(filter?)`、`get(interactionId)`）均为纯只读投影，**绝不因被读取或被推送而弹出销毁记录**。唯有宿主显式调用 `interactions.resolve(interactionId, resolution)` 并经 `SessionJournal` `fsync` 原子落盘后，状态才迁移为 `'resolved'`。相同载荷重复 `resolve` 严格幂等，冲突载荷返回结构化错误 `interaction-already-settled`。
- **内置可按对话级开关同源装配的 `ask_user` 系统工具**：
  - 在 `Profile.humanInteraction` 上提供布尔配置 `allowAskUser`（根对话可按需开启，子对话默认 `false` 也可显式开启），同源控制是否向该 `Conversation` 挂载内置 `ask_user` 工具 Schema 及 Layer 4a 系统提示词指引。
  - `ask_user` 运行于 `SuspendWait` 车道（零并发池槽位占用、零采样驻留），支持结构化单选/多选选项与自由文本提问。
- **内置基于同一通道的工具权限审批门控 `tool_approval`**：
  - 支持在业务 `ToolDefinition` 或 `Profile` 工具绑定上声明 `approvalPolicy`（`'never' | 'always' | (args, ctx) => boolean | Promise<boolean>`）。
  - 需要审批的调用在派发执行体前向 `session.interactions` 投递 `kind: 'tool_approval'` 请求，并**立即释放 `ConcurrentPool` 执行槽位**，使同对话其他无需审批的并发工具照常推进；获批后重新排队进入宿主执行，拒绝则零外部副作用返回拒绝回执。
- **强制有界超时（`expiresAt`）与防永久阻塞默认降级策略**：
  - 每条挂起交互在创建时持久计算有限截止时间 `expiresAt`：
    - **`ask_user` 超时默认行为**：自动结算为 `'expired'`，向大模型返回结构化“用户超时未回复”提示回执（非崩溃错误），让模型据此采取保守默认方案或优雅收束本轮；
    - **`tool_approval` 超时默认行为**：遵循安全默认拒绝原则，自动结算为 `'expired'` 并将该工具调用标记为审批超时未获准的失败回执（`isError: true`，零宿主调用）。

## Predecessor Changes

- **前置依赖**：[2026-11-28-layer-1-conversation-core](../2026-11-28-layer-1-conversation-core/proposal.md)（同源提示词装配与 `SessionJournal`）、[2026-11-28-layer-2-scheduler-and-directives](../2026-11-28-layer-2-scheduler-and-directives/proposal.md)（`SuspendWait` 车道、`ConcurrentPool` 槽位释放与 `Directive` 级联取消）。

## Impact

- **行为与兼容性**：对未开启 `allowAskUser` 且未声明 `approvalPolicy` 的对话零开销、零提示词增加、零行为变化；为 Web 网关、桌面客户端、企业 IM 审批流与异步工单系统提供统一的可靠持久化桥接面。
- **架构设计权威参考**：[20. 统一人工交互与审批通道（HITL）](../../../docs/design/runtime/20-human-interaction-channel.md)。
