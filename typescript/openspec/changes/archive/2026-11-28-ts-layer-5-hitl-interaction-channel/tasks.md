# Tasks: TypeScript Layer 5 — 传输无关的持久化待回复 HITL 通道与内置交互工具

## 1. `InteractionRecord` 与 `session.interactions` 实现
- [x] 1.1 新增 `src/records/interaction.ts` 定义 `interaction:<interactionId>` Schema 与状态流转，并纳入 `src/storage/journalIndex.ts` 派生状态折叠计算。
- [x] 1.2 新增 `src/session/interactions.ts` 并在 `Session`（`src/session/session.ts`、`src/index.ts`）导出：实现纯同步非破坏性 `listPending(filter?)`、`get(interactionId)`，支持 `replayPending` 的 `subscribe` 异步迭代器与可选 `onInteraction` 通知，以及基于 `canonicalJson` 幂等比对和 `Journal.append` `fsync` 落盘的 `resolve(interactionId, resolution)`。

## 2. 内置 `ask_user` 与 `tool_approval` 落地
- [x] 2.1 在 `src/definitions/profile.ts` 增加 `HumanInteractionOptions`（`allowAskUser`、`askTimeoutMs`、`approvalTimeoutMs`），新增 `src/core/tool/askUser.ts` 与 `src/core/prompts/interaction/ask-user.md`（纳入 `scripts/check-package.mjs`），同源装配并接入 `SuspendWait` 车道。
- [x] 2.2 在 `src/definitions/tool.ts` 增加 `approvalPolicy`，新增 `src/core/tool/approvalGate.ts` 并与 `src/core/tool/turnScheduler.ts` 接线：进入审批等待时立即归还 `ConcurrentPool` 槽位触发同批就绪工具补位，获批后重新入池派发。

## 3. 托管到期定时器、级联取消与离线恢复
- [x] 3.1 实现托管 `expiresAt` 看门狗（`session.close()` 自动清理定时器句柄）及默认超时降级行为（`ask_user` 返回用户超时未回复通知回执供模型继续收束；`tool_approval` 默认拒绝并返回 `isError: true` 回执）。
- [x] 3.2 在 `src/session/directive.ts`、`src/core/conversation/delegation/cancel.ts` 与 `session.recover()` 中同步处理关联 `pending` 交互单的 `cancelled` 收口与离线 `expired` 结算。

## 4. 测试与验收门禁
- [x] 4.1 新增测试套件：`test/interaction-channel-pending-queue.test.ts`（验证推/拉/断线重启未 `resolve` 绝不丢消息、同载荷幂等与异载荷 `interaction-already-settled`）、`test/ask-user-and-timeout.test.ts`、`test/tool-approval-slot-release-and-timeout.test.ts`。
- [x] 4.2 执行 `pending` 落盘后与 `resolve` 落盘前后的真实子进程 `SIGKILL` 崩溃恢复验证，运行 `npm test` 与 `node scripts/check-package.mjs` 全绿。
