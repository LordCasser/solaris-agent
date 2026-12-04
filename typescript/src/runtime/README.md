# `runtime/` — 五层统一执行内核（L4）

`runtime/` 是 `solaris-agent` TypeScript SDK 的核心执行引擎层（L4）。遵循惯用 TypeScript/ESM 模块粒度，将四块高内聚领域直接收口为顶层单文件模块（`taskboard.ts`、`interaction.ts`、`modelRetry.ts`、`sideband.ts`），其余多文件子域划分为六个无环子目录。

## 架构位置与职责边界

本模块位于 **L4**：向下仅依赖 L0–L3（[errors/](../errors/README.md)、[util/](../util/README.md)、[definitions/](../definitions/README.md)、[records/](../records/README.md)、[storage/](../storage/README.md)、[llm/](../llm/README.md)、[surface/](../surface/README.md)），不反向依赖 L5（[observation/](../observation/README.md)、[session/](../session/README.md)、[server/](../server/README.md)）。

内部遵守严格无环偏序（0 子模块环、0 文件环）：
`prompts/` · `tools/` → `{ taskboard.ts, interaction.ts, scheduler/ }` → `context/` → `modelRetry.ts` → `sideband.ts` → `collaboration/` → `execution/`。

## 顶层内聚模块说明

| 文件 | 职责概要 |
|---|---|
| [taskboard.ts](taskboard.ts) | Layer 5 对话级任务黑板内置工具 `TASK_BOARD_TOOL`、拓扑可见性判定（`canReadConversationTaskBoard`）、支持 `MessageMeta` 零正文读取的 Layer 7 `<task_board>` 增量提醒投影（`computeTaskBoardNotice`）与结算洁净守卫（`checkTaskBoardCleanOnSettle`），零同级 `runtime/*` 依赖 |
| [interaction.ts](interaction.ts) | Layer 5 持久化非破坏性 HITL 通道（`InteractionChannelImpl` 仅水化待决交互并按需惰性读取已结单交互、托管 `expiresAt` 定时器与规范 JSON 幂等比对）、零槽位 `ASK_USER_TOOL` 参数解析/超时回执及释放并发槽位的 `evaluateToolApproval` 审批门控 |
| [modelRetry.ts](modelRetry.ts) | 跨主轮/旁路/压缩/召回共享的步内有界指数退避重试原语：定义 `AttemptRetryWatchEvent`、`isRetryableModelError`、`computeRetryDelayMs`（等抖动与 `Retry-After` 上界钳位）、基于可注入时钟且 0ms 响应取消/中断/超时的 `sleepRetryBackoff` 以及脱敏 `buildAttemptRetryEvent` |
| [sideband.ts](sideband.ts) | Layer 3 非侵入三阶段 `runConversationSideband`（支持 `toolsMode: 'inherit' | 'disabled'`、步内 `modelRetry` 多尝试退避重试与退避休眠取消安全守卫、L2 `llm/attempt.ts` 调用并将 `kind: 'probe'` 归入独立 `RequestPurpose: 'probe'`；在 `purpose === 'compaction'` 时区分 `isCompactionDeferredToCloseBarrier`［延交关闭屏障 Round 2 原子结算］与 `isCompactionAlreadyClosed`［对已自动关闭临时对话仍正常落盘终态 `sideband`/`attempt` 并跳过 `CompactionView` 杜绝孤儿记录破坏 `pointReady`］，同时保持已关闭对话只读 `sideband`/`probe` 可用）、单次有效封口 `SidebandCommit`（在目标已关闭或处于 `isClosing` 隔离屏障内时静默跳过 `stagedBackfills`/历史变更）与只读 `runConversationProbe` |

## 子目录导航

| 子目录 | 对应架构层与职责概要 |
|---|---|
| [prompts/](prompts/README.md) | 随包分发的 8 份内置系统提示词 Markdown 资产（`foundation/`、`scheduling/`、`runtime/`、`compaction/`、`interaction/`） |
| [tools/](tools/README.md) | 零同级依赖的工具基础设施：参数与证据持久引用、图片附件、回执投影、Schema 校验、超时看门狗、MCP stdio 客户端与工具源（`mcp`/`mcpTool`）、`CallRecord` 与 `submit_turn_output` |
| [scheduler/](scheduler/README.md) | Layer 2 单一自动重叠五车道 `TurnScheduler`、`SchedulingTurn` 聚拢器、调度前缀与 `<tasks>` 投影（`scheduleProjection`）、后台任务管理器及 `background_task` 控制面 |
| [context/](context/README.md) | Layer 4 上下文与发现：内置工具注册表（`registry`）、消息组装与纯文本折叠、不可分割 `ContextUnit`、选择性压缩计划（`compactionPlan`）、`FrozenRequest` 与 `<tool_changes>`、能力装配 `selection`、延迟工具/技能发现及 0 模型调用 `recall` |
| [collaboration/](collaboration/README.md) | Layer 3 跨对话协作与事件收件箱：`inbox`、`DependencyWaitGraph` 同步检环与六个正交协作工具（`spawn`/`cancel`/`close`/`observe`/`ask`/`send`） |
| [execution/](execution/README.md) | Layer 2 统一 11 相位 ReActLoop 执行引擎：`types`、`quotas`、`compaction`、`boundary`、`sampling`、`builtins`、`dispatch`、`settle`、`recovery` 与精简编排器 `turnDriver` |
