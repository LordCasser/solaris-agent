# human-interaction Specification

共同 Schema：`human-interaction@1.0.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.zh-CN.md#版本与兼容性)。

## Purpose

定义传输无关的持久化非破坏性人机交互通道 `InteractionChannel`（`pending -> resolved | expired | cancelled`）、按对话同源装配的 `ask_user`、释放并发槽位的 `tool_approval` 审批门控以及强制有界超时降级与崩溃恢复语义。

## Requirements

### Requirement: 传输无关的持久化非破坏性待回复通道 InteractionChannel
SDK SHALL 在 `Session` 上提供传输无关的统一人工交互与审批通道 `session.interactions`（SHALL NOT 内置绑定 HTTP、SSE、Webhook 或特定外部通知协议），用于承载会话内任意 `Conversation` 发起的人工交互请求与宿主回传结果。

所有人工交互项 MUST 作为持久记录 `interaction:<interactionId>` 原子写入 `SessionJournal`，并严格遵循**非破坏性待回复队列（Non-Destructive Pending-Reply Queue）**语义，SHALL NOT 采用阅后即焚（Pop-on-Read）机制：
1. 推模式通知（如 `onInteraction` 回调、`subscribe({ replayPending: true })` 订阅流）与拉模式查询（`listPending(filter?)`、`get(interactionId)`）MUST 均为纯只读状态投影，不会改变或移除任何 `'pending'` 记录；
2. 若宿主拉取或收到通知后因网络中断、前端超时或宿主服务重启而未能成功完成回复提交，该记录 MUST 持续保持 `status: 'pending'` 留存在队列中，支持宿主恢复后不限次数重新调用 `listPending` 或 `subscribe({ replayPending: true })` 获取并处理；
3. 唯有宿主显式调用 `session.interactions.resolve(interactionId, resolution)` 通过载荷校验并经 `SessionJournal` 原子落盘后，记录状态才迁移为 `'resolved'` 并唤醒对应等待方；
4. 对已处于 `'resolved'` 的同一 `interactionId` 重复提交语义等价的相同 `resolution` SHALL 幂等返回原已提交记录；提交冲突载荷或对已 `'expired'` / `'cancelled'` 的条目调用 `resolve` SHALL 拒绝修改并返回结构化错误 `interaction-already-settled`。

#### Scenario: 宿主推送前端失败并重启后重新拉取待回复消息完成审批
- **WHEN** 子对话发起人工交互生成 `pending` 记录 `int-1`，宿主首次读取 `listPending()` 后在转发外部网关时发生网络异常且未调用 `resolve`，随后宿主重连再次调用 `listPending()`
- **THEN** `int-1` 仍完整存在于待回复列表中且状态保持 `'pending'`；宿主随后调用 `resolve('int-1', payload)` 成功落盘并唤醒子对话，若网络重传再次调用相同 `resolve` 则幂等返回成功

#### Scenario: 对已超时或已结案的交互单提交冲突回复被明确拒绝
- **WHEN** `int-2` 已被用户拒绝结案，另一过期审批端迟到调用 `resolve('int-2', { approved: true })`
- **THEN** SDK 拒绝覆盖原决议并返回 `interaction-already-settled` 错误，对话历史保持原拒绝结果不变

### Requirement: 按对话可配置的 ask_user 系统工具与提示词同源装配
SDK SHALL 在 `Profile.humanInteraction` 中提供对话级布尔配置 `allowAskUser`（缺省为 `false`，宿主可对根对话或指定子对话显式设为 `true`）：
- 当 `allowAskUser: true` 时，运行时 SHALL 同源向该 `Conversation` 挂载内置工具 `ask_user`（支持问题正文及可选单选/多选结构化候选项）与对应的 Layer 4a 系统提示词使用指引；
- 当 `allowAskUser: false` 时，`ask_user` 工具 Schema 与相关提问提示词 MUST 在模型请求中同时缺席，且模型若伪造同名调用将被直接拒绝；
- 获准执行的 `ask_user` 调用 MUST 运行在零并发槽位占用的 `SuspendWait` 车道，在 `session.interactions` 创建 `kind: 'ask_user'` 待回复记录后使对话进入零模型采样的挂起等待，直至收到宿主 `resolve`、超时或外部打断/取消。

#### Scenario: 仅根对话开启 allowAskUser 时子对话零提问工具与提示词污染
- **WHEN** 根对话配置 `allowAskUser: true`，而其派生的后台检索子对话配置 `allowAskUser: false`
- **THEN** 根对话可调用 `ask_user` 向宿主通道投递澄清问题，而后台子对话的模型请求中既无 `ask_user` 工具定义也无向用户提问的系统提示词

### Requirement: 释放并发槽位的工具权限审批门控 tool_approval
SDK SHALL 支持在业务 `ToolDefinition` 或 `Profile` 工具绑定上配置 `approvalPolicy`（支持 `'never'`、`'always'` 或异步/同步判定函数 `(args, ctx) => boolean | Promise<boolean>`）：
- 当工具调用被判定需要人工审批时，运行时 SHALL 在 `session.interactions` 持久创建 `kind: 'tool_approval'` 待回复记录（包含工具名、脱敏/结构化参数摘要与归属 `conversationId`），并在等待审批期间**立即释放其占用的 `ConcurrentPool` 执行槽位**，确保同一 `Conversation` 内其他无需审批的工具调用继续并发执行而不被阻塞；
- 当宿主通过 `resolve` 返回批准决议（`approved: true`）时，调用重新按并发池配额派发至宿主工具执行体；当宿主返回拒绝决议（`approved: false` 及可选拒绝说明）时，运行时 SHALL NOT 执行宿主工具体，直接写入包含拒绝说明的 `isError: true` 工具回执。

#### Scenario: 高危写工具等待人工审批期间不阻塞同批只读查询工具并发完成
- **WHEN** `maxConcurrentTools = 1` 的对话同批发出需审批的 `delete_production_index` 与无需审批的 `fetch_metrics`
- **THEN** `delete_production_index` 挂起进入 `session.interactions` 等待审批并释放唯一并发槽位，`fetch_metrics` 立即获得槽位执行完成；若宿主拒绝审批，`delete_production_index` 零外部执行并返回拒绝错误回执

### Requirement: 强制有界超时与防永久阻塞默认降级行为
每条进入 `session.interactions` 的 `'pending'` 记录 MUST 在创建时持久绑定有限截止时间戳 `expiresAt`（由调用或 `Profile.humanInteraction` 配置的 `askTimeoutMs` / `approvalTimeoutMs` 决定，未显式指定时采用 SDK 安全有限默认值，严禁无限期无超时挂起）。当到达 `expiresAt`（或在离线重开后执行 `recover()` 发现 `expiresAt <= now`）仍未收到 `resolve` 时，运行时 MUST 原子将其状态结算为 `'expired'` 并执行防阻塞默认降级：
1. **`ask_user` 默认超时降级**：向模型写入明确表示“用户在超时时间内未回复”的结构化工具回执（默认不抛出致命错误），使大模型能够感知无人响应并自主基于安全默认假设继续推进或礼貌收束当前轮次；
2. **`tool_approval` 默认超时降级**：严格遵循安全默认拒绝（Fail-Closed），禁止调用宿主工具执行体，并向模型写入 `isError: true` 的工具权限审批超时失败回执。

此外，当关联 `Conversation` 因宿主 `Directive`（`cancel` / 带 `cancelRunningTools: true` 的 `interrupt`）或祖先 `conversation_cancel` 停止时，其名下所有 `'pending'` 交互单 MUST 在同一原子收口批次内迁移为 `'cancelled'`。

#### Scenario: ask_user 超时未回复时优雅返回超时说明供模型自主收束
- **WHEN** 对话发起 `ask_user` 且直至 `expiresAt` 到期宿主始终未调用 `resolve`
- **THEN** `interaction` 记录原子变更为 `'expired'`，对话收到用户超时未回复的工具回执并唤醒模型优雅输出保守结论回到 `'idle'`，绝不永久死锁

#### Scenario: tool_approval 超时未审批时默认按失败拒绝且零副作用
- **WHEN** 业务工具触发 `tool_approval` 且直至 `expiresAt` 到期无人审批
- **THEN** `interaction` 记录原子变更为 `'expired'`，宿主工具函数调用次数为 `0`，模型收到审批超时导致工具调用失败（`isError: true`）的回执
