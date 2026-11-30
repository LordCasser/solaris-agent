# TypeScript 实施 Layer 3：Conversation 级非侵入 sideband 原语与成对合成跨对话协作

## Why

本变更是根共同提案 [2026-11-28-layer-3-sideband-and-collaboration](../../../../openspec/changes/2026-11-28-layer-3-sideband-and-collaboration/proposal.md) 在 `@solaris/agent`（TypeScript 原生 SDK）上的实施落地提案，建立在 [Layer 1](../2026-11-28-ts-layer-1-conversation-core/proposal.md) 与 [Layer 2](../2026-11-28-ts-layer-2-scheduler-and-directives/proposal.md) 之上。

当前 `typescript/src/core/conversation/` 与 `delegation/` 存在以下具体实现缺口：
1. `delegation/message.ts` 中的 `ask` 直接拼装裸无工具请求（剥离 `tools` 导致远端 Prefix KV Cache 全部失效），且不在被询问对话留存任何记录；
2. `conversation/inbox.ts` 与 `delegation/message.ts` 中的 `send` 将跨对话消息写为 `role: 'user'`，并在目标轮次结束时返回 `target-finished` 拒绝投递；
3. `delegation/observe.ts` 与 `delegation/waitGraph.ts` 尚未对接 Layer 2 的 `SuspendWait` 接纳期租约与宿主 `steer`/`interrupt`/`cancel` 四源唤醒。

## What Changes

- **新增 `src/core/sideband/` 与 `src/session/probe.ts`**：
  - 新增 `src/core/sideband/sideband.ts` 与 `src/core/sideband/commit.ts`：在单事件循环内存快照上同步执行 `captureSnapshot`（取最近闭合边界 `snapshotSeq` 并拼接持久 `stagedBackfills`），通过 `llm/protocol.ts` 复用目标对话冻结的 `lockedTools` + `tool_choice: 'none'` 发起独立采样（支持 JSON Schema 校验且跳过 `quotas.ts` 的单轮步数扣减），最后在 `Journal.append` 串行队列回调 `onComplete(output, commit: SidebandCommit)`。
  - 新增 `src/session/probe.ts`，在 `Conversation` 句柄上暴露只读 `probe` 方法。
- **落地 `synthetic: true` 成对工具记录与推理模型线协议兼容（`src/records/`、`src/llm/`）**：
  - 新增 `src/records/synthetic.ts` 统一构造 `conversation_consulted` 与 `conversation_inbox_delivery` 成对 `assistant(tool_calls) + role: 'tool'` 记录；
  - 更新 `src/llm/protocol.ts` 出站序列化器：凡携带 `synthetic: true` 且含 `tool_calls` 的历史 `assistant` 消息，在发往支持/要求推理字段的 Chat Completions 端点时自动注入 `reasoning_content: ""`。
- **升级跨对话通信四工具实现（`src/core/conversation/delegation/`）**：
  - 将 `delegation/message.ts` 拆分为职责清晰的 `delegation/ask.ts`（调用目标 `conversation.sideband` + `commit.recordSyntheticExchange` 双端留痕）与 `delegation/send.ts`（四态路由：唤醒 `'idle'` `'persistent'` 对话、排队 `'active'`/`'paused'`、仅对 `'closed'` 返回 `target-closed`）；
  - 升级 `delegation/observe.ts` 与 `delegation/waitGraph.ts`：在 `BatchAdmit` 同步执行 DFS 环检测（`deadlock-detected`），挂入 `SuspendWait` 车道并打通四类唤醒源。

## Impact

- **关联根规范契约**：实现 [sideband-and-collaboration](../../../../openspec/changes/2026-11-28-layer-3-sideband-and-collaboration/specs/sideband-and-collaboration/spec.md) 及对 `conversation-delegation` 的全部修订。
- **后续 TypeScript 分层衔接**：`src/core/sideband/` 与 `commitCompactionView` CAS 槽位直接供 [2026-11-28-ts-layer-4-selective-unit-compaction](../2026-11-28-ts-layer-4-selective-unit-compaction/proposal.md) 复用。
