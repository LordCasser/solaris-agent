# TypeScript 实施 Layer 5：传输无关的持久化待回复 HITL 通道与内置交互工具

## Why

本变更是根共同提案 [2026-11-28-layer-5-hitl-interaction-channel](../../../../openspec/changes/2026-11-28-layer-5-hitl-interaction-channel/proposal.md) 在 `@solaris/agent`（TypeScript 原生 SDK）上的实施落地提案，建立在 [Layer 1](../2026-11-28-ts-layer-1-conversation-core/proposal.md) 的同源提示词装配与 [Layer 2](../2026-11-28-ts-layer-2-scheduler-and-directives/proposal.md) 的五车道调度底座之上。

当前 `typescript/src/` 尚无面向人工交互与工具审批的通道抽象。本变更在零外部传输绑定（不引入 HTTP/WebSocket 依赖）的前提下，为 `Session` 增加严格非破坏性读取的持久化待回复队列 `session.interactions`，并内置落地 `ask_user` 与 `tool_approval` 及有界超时默认降级策略。

## What Changes

- **新增持久记录与非破坏性待回复通道（`src/records/interaction.ts`、`src/session/interactions.ts`）**：
  - 定义 `interaction:<interactionId>` 持久记录（纳入 `storage/journalIndex.ts` 派生状态折叠）；
  - 在 `Session` 上挂载 `interactions: InteractionChannel`：提供纯同步内存快照读取 `listPending(filter?)`、`get(interactionId)`，有界异步迭代器 `subscribe({ replayPending?: boolean, signal?: AbortSignal })` 与可选 `onInteraction` 通知钩子（全部为纯只读投影，严禁弹出或修改 `pending` 状态），以及经 `Journal.append` `fsync` 落盘后才结案唤醒的 `resolve(interactionId, resolution)`（采用 `src/util/json.ts` canonical JSON 比对实现同载荷幂等重放、异载荷抛出 `ServiceError('interaction-already-settled')`）。
- **新增内置 `ask_user` 与 `tool_approval` 模块（`src/core/tool/`、`src/core/prompts/`）**：
  - 在 `src/definitions/profile.ts` 增加 `HumanInteractionOptions`（`allowAskUser?: boolean`、`askTimeoutMs?: number`、`approvalTimeoutMs?: number`），在 `src/definitions/tool.ts` 增加 `approvalPolicy`；
  - 新增 `src/core/tool/askUser.ts` 与提示词资产 `src/core/prompts/interaction/ask-user.md`（纳入 `scripts/check-package.mjs`）：随 `allowAskUser` 同源挂载并路由至 `SuspendWait` 车道；
  - 新增 `src/core/tool/approvalGate.ts`：在 `turnScheduler.ts` 派发业务工具前求值 `approvalPolicy`，需审批时写入 `pending` 记录并**立即归还 `ConcurrentPool` 槽位**供同对话其他就绪工具补位执行。
- **有界过期定时器、默认降级与恢复收口**：
  - 为每条在途 `pending` 记录注册受会话生命周期托管的到期定时器（`session.close()` 时统一 `clearTimeout` 不阻塞进程退出）：`ask_user` 到期默认写入用户超时未回复结构化通知回执唤醒模型继续收束；`tool_approval` 到期默认拒绝并写入 `isError: true` 工具失败回执；`Directive` 取消/打断及 `session.recover()` 同步覆盖 `cancelled` 与离线 `expired` 收口。

## Impact

- **关联根规范契约**：实现 [human-interaction](../../../../openspec/changes/2026-11-28-layer-5-hitl-interaction-channel/specs/human-interaction/spec.md)。
- **包导出扩展**：在 `src/index.ts` 导出 `InteractionChannel`、`InteractionRecord`、`InteractionResolution`、`ApprovalPolicy` 等公开类型。
