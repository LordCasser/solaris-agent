# Tasks: Layer 5 — 传输无关的持久化待回复 HITL 通道 InteractionChannel 与内置交互工具

## 1. 持久化待回复通道 `session.interactions`
- [x] 1.1 定义 `InteractionRecord`（`interaction:<interactionId>`）持久 Schema 与四态状态机（`pending -> resolved | expired | cancelled`），确保创建、决议、超时与取消均经 `SessionJournal` 原子落盘。
- [x] 1.2 实现严格非破坏性读取接口 `listPending(filter?)`、`get(interactionId)` 以及可选推模式 `onInteraction` / `subscribe({ replayPending })`，保证网络异常或进程重启未完成 `resolve` 前条目始终保持 `pending` 可重拉。
- [x] 1.3 实现 `interactions.resolve(interactionId, resolution)` 的载荷校验、同载荷幂等重放与异载荷冲突拒绝（`interaction-already-settled`）。

## 2. 内置 `ask_user` 与 `tool_approval` 装配接入
- [x] 2.1 在 `Profile.humanInteraction` 上增加 `allowAskUser` 开关，同源控制内置 `ask_user` 工具 Schema 与 Layer 4a 系统提示词装配，并将其挂载至 `SuspendWait` 零槽位挂起车道。
- [x] 2.2 在业务 `ToolDefinition` 与 `Profile` 绑定层支持 `approvalPolicy`（`'never' | 'always' | predicate`），需审批时向同一 `session.interactions` 投递 `tool_approval` 请求并立即释放 `ConcurrentPool` 执行槽位，获批后恢复排队派发。

## 3. 有界超时默认行为、级联取消与崩溃恢复
- [x] 3.1 实现必填有界 `expiresAt` 看门狗与默认超时降级：`ask_user` 超时向大模型返回结构化用户超时未回复通知回执；`tool_approval` 超时默认拒绝并返回 `isError: true` 工具失败回执（零宿主执行）。
- [x] 3.2 对接 `Directive`（`cancel` / `interrupt`）与 `conversation_cancel`，在同一收口批次原子将受影响对话的 `pending` 交互单置为 `cancelled` 并广播变更事件（且并发 `resolve` 获胜时绝不覆写已确认的人类回答）。
- [x] 3.3 在 `openSession` 与 `session.recover()` 中支持跨重启保留未到期 `pending` 交互及自动结算已越过 `expiresAt` 的过期交互。

## 4. 验证与归档门禁
- [x] 4.1 TypeScript 原生 SDK 完成 Layer 5 实施、推拉断线重拉不丢消息测试、同/异载荷幂等冲突测试、双工具默认超时行为测试、`SIGKILL` 崩溃恢复验证及独立 Carbon 复审 **`PASS / GO`**（详见 `typescript/openspec/changes/2026-11-28-ts-layer-5-hitl-interaction-channel/`）。
- [x] 4.2 Python 原生 SDK 完成 Layer 5 全部特性与崩溃恢复验证（[test_layer_5_hitl_interactions.py](../../../python/tests/test_layer_5_hitl_interactions.py) 及 [test_crash_recovery_sigkill.py](../../../python/tests/test_crash_recovery_sigkill.py)），通过 3 轮独立 Carbon 审查 **`PASS / GO`**。
- [x] 4.3 Rust 原生 SDK 完成 Layer 5 全部特性、并发 `resolve`/`steer` 竞态与真实 OS `SIGKILL` 崩溃恢复验证（[layer_5_hitl_interactions.rs](../../../rust/tests/layer_5_hitl_interactions.rs)、[carbon_r1_regressions.rs](../../../rust/tests/carbon_r1_regressions.rs)、[carbon_r2_regressions.rs](../../../rust/tests/carbon_r2_regressions.rs)、[crash_recovery_sigkill.rs](../../../rust/tests/crash_recovery_sigkill.rs)），通过 4 轮独立 Carbon 审查 **`PASS / GO`**。
- [x] 4.4 执行本层契约归档（已合并至 `openspec/specs/` 并归档至 `openspec/changes/archive/`）。
