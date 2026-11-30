## ADDED Requirements

### Requirement: conversation.sideband、SidebandCommit 与 stagedBackfills 的模块落点
TypeScript 实现 SHALL 在 `src/core/sideband/sideband.ts`、`src/core/sideband/commit.ts` 与 `src/session/probe.ts` 中落地 [sideband-and-collaboration](../../../../../../openspec/changes/2026-11-28-layer-3-sideband-and-collaboration/specs/sideband-and-collaboration/spec.md) 的旁路采样与受控写回契约：
1. `captureSnapshot` MUST 在单事件循环同步帧内读取目标 `Conversation` 最近闭合边界 `snapshotSeq` 的不可变历史切片并拼接内存 `stagedBackfills`，直接复用目标冻结绑定的 `lockedTools` 引用并将 `tool_choice` 置为 `'none'`；
2. `SidebandCommit` 实例仅在 `onComplete` 回调周期内有效，回调结束后立即封口拒绝迟到异步误调用，所有受控写操作组装为单次 `Journal.append` 批次原子提交。

#### Scenario: onComplete 返回后异步延迟调用 commit 方法被封口守卫立即拒绝
- **WHEN** 调用方在 `onComplete` 中未等待便在 `setTimeout` 里逃逸调用 `commit.setConversationMeta`
- **THEN** `commit.ts` 同步抛出封口误用错误，不向 `Journal` 提交悬空变更

### Requirement: 成对 synthetic 工具记录与四态无损协作的模块落点
TypeScript 实现 SHALL 在 `src/records/synthetic.ts` 与 `src/core/conversation/delegation/{ask,send,observe}.ts`（移除旧 `delegation/message.ts`）中落地无损协作机制：
1. `src/core/conversation/inbox.ts` 与 `synthetic.ts` 构造的所有跨对话留痕与信箱投递 MUST 标记 `synthetic: true` 且严禁产生 `role: 'user'` 记录；
2. `send.ts` 在 `Journal.append` 提交入箱后，若目标对话处于 `'idle'` 且 `retention === 'persistent'` 且 `autoWake !== false`，SHALL 在同一微任务链触发目标 `turnDriver` 启动新一轮 `BoundaryCommit`。

#### Scenario: 向 idle 的 persistent 子对话执行 send 后在同一事件循环链自动拉起目标轮次
- **WHEN** 主对话调用 `conversation_send` 投递消息至处于 `'idle'` 的持久子对话
- **THEN** `send.ts` 完成单批入箱落盘后立即唤醒子对话驱动器消费 `conversation_inbox_delivery` 合成记录

## MODIFIED Requirements

### Requirement: 冻结逻辑assistant保原身份而端点仅投影wire字段
存储层（`src/storage/newresponse.ts` 与 `src/records/synthetic.ts`）SHALL 完整保留逻辑 `assistant` 消息的原始身份与 `synthetic: true` 元数据标记，而 `src/llm/protocol.ts` 在向外部 Chat Completions 端点投影 wire 载荷时仅输出协议合法字段，并为所有含 `tool_calls` 的 `synthetic: true` 历史 `assistant` 消息自动注入 `reasoning_content: ""` 以兼容强制校验思维链字段的模型网关。

#### Scenario: 投影包含 synthetic 工具对的上下文至推理模型端点自动补齐空 reasoning_content
- **WHEN** `protocol.ts` 为思维链模型序列化含 `conversation_inbox_delivery` 的历史消息数组
- **THEN** 出站 JSON 中该 `assistant` 元素包含 `"reasoning_content": ""` 且不含内部 `synthetic` 私有字段

### Requirement: 委派以显式载体与持久 ToolCall 推进
五个正交协作工具（`conversation_spawn`、`conversation_observe`、`conversation_ask`、`conversation_send`、`conversation_cancel`）在 `src/core/conversation/delegation/` 中均 SHALL 通过持久 `call:<callRef>` 记录驱动状态演进，确保进程重启与 `recover()` 时不重复派生子对话、不重复投递信箱消息。

#### Scenario: 重放已落盘的 conversation_spawn 与 conversation_send 工具记录零重复副作用
- **WHEN** 包含已完成 `conversation_spawn` 与 `conversation_send` 的会话重开并执行 `recover()`
- **THEN** 注册中心与目标信箱精确保持单份子对话与单份投递记录

### Requirement: 同树等待从原 ToolCall 派生无环依赖
`src/core/conversation/delegation/waitGraph.ts` SHALL 在 `turnScheduler.admitBatch` 的同步准入帧内基于活跃等待边执行有向图可达性检测（覆盖 `conversation_observe(wait=true)` 与同步 `conversation_ask`），成环立即同步返回 `deadlock-detected` 错误回执，并在 `try ... finally` 中保证等待边随任意四类唤醒源（含外部宿主 `steer`/`interrupt`/`cancel`）100% 释放。

#### Scenario: 宿主 steer 唤醒观察者后等待边立即从 waitGraph 移除
- **WHEN** `A` 挂起等待 `B` 期间收到宿主 `steer` 唤醒，随后 `B` 反向调用 `conversation_observe({ targetId: 'A', wait: true })`
- **THEN** 因 `A -> B` 边已在唤醒时同步清理，`B -> A` 合法获准而不误报死锁
