## ADDED Requirements

### Requirement: 持久化非破坏性 InteractionChannel 的单事件循环落点
TypeScript 实现 SHALL 在 `src/records/interaction.ts` 与 `src/session/interactions.ts` 中落地 [human-interaction](../../../../../../openspec/changes/2026-11-28-layer-5-hitl-interaction-channel/specs/human-interaction/spec.md) 的持久化待回复队列契约：
1. `session.interactions.listPending` 与 `get` MUST 为无异步 I/O、无状态突变的纯同步内存快照投影；`subscribe({ replayPending: true })` 与 `onInteraction` 通知在任何宿主回调抛错或网络中断场景下均不得将 `pending` 条目移出待回复集合；
2. `session.interactions.resolve(interactionId, resolution)` MUST 在同步预检帧通过 `src/util/json.ts` 的规范化 JSON 比对判定同载荷幂等重放与异载荷 `interaction-already-settled` 冲突，并严格在 `await journal.append(...)` 完成物理 `fsync` 与内存 `adopt` 后才唤醒挂起的工具等待 Promise。

#### Scenario: onInteraction 宿主推送回调抛出网络异常不影响后续 listPending 重拉回复
- **WHEN** 宿主注入的 `onInteraction` 回调因外部 Webhook 断连抛出异常，随后宿主恢复连接调用 `session.interactions.listPending()`
- **THEN** 异常被安全捕获隔离，目标交互单在内存与 `Journal` 中仍保持 `status: 'pending'` 并由 `listPending()` 完整返回，随后调用 `resolve` 正常落盘唤醒对话

### Requirement: ask_user 与 tool_approval 槽位释放及有界看门狗的模块落点
TypeScript 实现 SHALL 在 `src/core/tool/askUser.ts`、`src/core/tool/approvalGate.ts` 与 `src/core/prompts/interaction/ask-user.md` 中落地内置人工交互工具与超时看门狗：
1. `askUser.ts` 与 `ask-user.md` MUST 在 `src/core/model/selection.ts` 中按 `Profile.humanInteraction.allowAskUser === true` 同源共址装配（納入 `scripts/check-package.mjs` 打包校验），并路由至 `turnScheduler.ts` 的 `SuspendWait` 车道；
2. `approvalGate.ts` 在判定业务工具需审批并写入 `pending` 记录后，MUST 同步归还其刚占用的 `ConcurrentPool` 槽位并立即推进队列中下一个无需审批的调用；
3. 所有 `expiresAt` 到期定时器 MUST 由 `Session` 集中托管并在 `resolve`、`cancel` 或 `await session.close()` 时执行 `clearTimeout` 清理；到期触发时在同一串行 `Journal.append` 队列原子落盘 `'expired'` 状态并分别生成 `ask_user` 超时未回复通知回执或 `tool_approval` 默认拒绝失败回执（`isError: true`）。

#### Scenario: 调用 session.close 后托管审批超时定时器零残留不挂住 Node.js 事件循环
- **WHEN** 会话内存在尚未到期的长时 `pending` 审批单，宿主调用 `await session.close()`
- **THEN** `interactions.ts` 清理全部托管定时器句柄，Node.js 进程可立即自然退出而无需强制 `process.exit`
