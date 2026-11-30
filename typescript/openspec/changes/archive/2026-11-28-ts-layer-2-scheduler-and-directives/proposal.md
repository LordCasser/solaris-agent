# TypeScript 实施 Layer 2：11 相位 ReActLoop、单一自动重叠五车道 ToolScheduler 与正交 Directive 引擎

## Why

本变更是根共同提案 [2026-11-28-layer-2-scheduler-and-directives](../../../../openspec/changes/2026-11-28-layer-2-scheduler-and-directives/proposal.md) 在 `@solaris/agent`（TypeScript 原生 SDK）上的实施落地提案，直接承接 [2026-11-28-ts-layer-1-conversation-core](../2026-11-28-ts-layer-1-conversation-core/proposal.md)。

在演进前的 `typescript/src/` 中：
1. `toolScheduling` 拆分为 `overlap` 与 `control` 两套能力档位，`control` 向所有对象型业务工具注入 `queue_id` 与 `force_serial`，造成显著输入 Token 开销与业务参数名冲突；
2. 挂起等待类调用（`conversation_observe(wait=true)` / `background_task(wait)`）需要在准入同步帧立即锁定采样等待租约以确保零 `queued` 伪回执；
3. 会话控制入口分散于 `submit`、`cancel`、`interruptAndSend` 与 `configure`，尚未提供面向主对话与任意委派子对话（`conversationId`）的正交 `session.directive(Control × BehaviorSet)` 状态事务与 `Paused` 驻留态。

## What Changes

- **收敛为单一自动重叠五车道 `ToolScheduler`（移除 `ToolSchedulingMode` 与业务 Schema 注入）**：
  - 移除 `InteractiveChannel.toolScheduling.mode`（`'overlap' | 'control'`）、`core/prompts/scheduling/control.md` 以及业务工具 `queue_id` / `force_serial` Schema 投影与参数剥离逻辑；`toolScheduling` 统一采用精简 `base.md` 前缀、`<tasks view="active"|"settled"/>` 差量通知与极简 `{"status":"running"}` / `{"status":"queued"}` 占位回执，业务工具与子对话 `end` Schema 自由拥有 `queue_id` / `force_serial`。
  - 按需同源挂载 `SCHEDULE_CONTROL_TOOL`（`background_task`）：仅当通道声明 `background` 或可达工具声明 `tool.background`（如 `kind: 'service'` 常驻服务）时挂载，普通工具异步通道零控制工具开销。
  - 在 `BatchAdmit` 单同步帧内完成五车道路由（`ImmediateControl`、`SuspendWait`、`ConcurrentPool`、`ExclusiveSerial`、`ExclusiveTerminal`）、等待租约同步获取与 1 MiB 崩溃收口字节预算预检。
- **落地 `Paused` 驻留态、`CompletionGate` 后台失败即时抢占与 `BoundaryCommit` 原子认领**：
  - 在主对话（`src/core/execution/interactive/turn.ts`、`src/session/interactive.ts`）与委派子对话（`src/core/conversation/delegation/child.ts`）同构支持 `S8: PAUSED` 零采样驻留、`S1b` 阻塞压缩流打断结算，以及 `CompletionGate` 对后台工具与后台任务失败的即时抢占回流。
- **落地面向任意 `conversationId` 的正交 `Directive` 事务引擎（`src/session/directive.ts`）**：
  - 新增 `session.directive(input)` 与 `ReasoningEffort`（`'low' | 'medium' | 'high' | 'max'`，透传 OpenAI `reasoning_effort`），实现无序 `BehaviorItem[]` 槽归约、中断前目标绑定联合预检与 `BoundaryCommit` 单批原子落盘。

## Impact

- **关联根规范契约**：实现 [async-execution-engine](../../../../openspec/changes/2026-11-28-layer-2-scheduler-and-directives/specs/async-execution-engine/spec.md) 及对 `tool-conversations` 的并发与指令修订。
- **后续 TypeScript 分层衔接**：为 [2026-11-28-ts-layer-3-sideband-and-collaboration](../2026-11-28-ts-layer-3-sideband-and-collaboration/proposal.md) 与 [2026-11-28-ts-layer-5-hitl-interaction-channel](../2026-11-28-ts-layer-5-hitl-interaction-channel/proposal.md) 提供生产就绪的单一五车道调度器、`SuspendWait` 车道与 `BoundaryCommit` 事务漏斗。
