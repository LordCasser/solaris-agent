# Tasks: TypeScript Layer 3 — Conversation 级非侵入 sideband 原语与成对合成跨对话协作

## 1. `sideband` 原语与 `probe` 实现
- [x] 1.1 新增 `src/core/sideband/sideband.ts` 与 `src/core/sideband/commit.ts`：实现闭合边界 `snapshotSeq` + `stagedBackfills` 无锁快照、原样携带 `lockedTools` + `tool_choice: 'none'` 采样、可选 `outputSchema` 校验、单轮步数配额豁免及单次有效封口的 `SidebandCommit`。
- [x] 1.2 在 `src/core/execution/turnDriver.ts` 的 `BoundaryCommit` 相位增加 `stagedBackfills` 原子排空刷入主历史逻辑。
- [x] 1.3 新增 `src/session/probe.ts` 并在公开 `Conversation` 句柄暴露只读 `probe` 方法。

## 2. `synthetic: true` 记录、线协议适配与协作工具重构
- [x] 2.1 新增 `src/records/synthetic.ts` 构造 `conversation_consulted` 与 `conversation_inbox_delivery` 成对记录；更新 `src/llm/protocol.ts` 为 `synthetic: true` 的 `assistant(tool_calls)` 消息序列化 `reasoning_content: ""`；更新 `quotas.ts` 跳过 `synthetic` 工具配额扣减。
- [x] 2.2 拆分 `src/core/conversation/delegation/message.ts` 为 `ask.ts`（双端留痕 `sideband`）与 `send.ts`（四态零丢弃路由：唤醒 `'idle'` `'persistent'`、排队 `'active'`/`'paused'`、仅 `'closed'` 返回 `target-closed`），更新 `src/core/conversation/inbox.ts` 严禁生成 `role: 'user'`。
- [x] 2.3 升级 `src/core/conversation/delegation/observe.ts` 与 `waitGraph.ts`：在 `BatchAdmit` 同步检环返回 `deadlock-detected`，对接 `SuspendWait` 车道与全部四类唤醒源。

## 3. 测试与验收门禁
- [x] 3.1 新增测试套件：`test/conversation-sideband-kv-cache.test.ts`（断言 `sideband` 与主请求前缀及 `tools` 字节完全一致）、`test/synthetic-reasoning-wire.test.ts`、`test/collaboration-ask-send-observe.test.ts`（覆盖连续两次 `ask` 可见性、`idle` 自动唤醒、四源唤醒与三节点环路拦截）。
- [x] 3.2 执行跨对话投递与唤醒边界子进程 `SIGKILL` 恢复测试，运行 `npm test` 与 `node scripts/check-package.mjs` 全绿。
