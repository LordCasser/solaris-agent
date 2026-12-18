# `runtime/` — 五层统一执行内核（L4）

`runtime/` 是 `solaris-agent` TypeScript SDK 的核心执行引擎层（L4）。遵循惯用 TypeScript/ESM 模块粒度，将五块高内聚领域直接收口为顶层单文件模块（`taskboard.ts`、`interaction.ts`、`modelRetry.ts`、`modelErrorPolicy.ts`、`sideband.ts`），其余多文件子域划分为六个无环子目录。

## 架构位置与职责边界

本模块位于 **L4**：向下仅依赖 L0–L3（[errors/](../errors/README.md)、[util/](../util/README.md)、[definitions/](../definitions/README.md)、[records/](../records/README.md)、[storage/](../storage/README.md)、[llm/](../llm/README.md)、[surface/](../surface/README.md)），不反向依赖 L5（[observation/](../observation/README.md)、[session/](../session/README.md)、[server/](../server/README.md)）。

内部遵守严格无环偏序（0 子模块环、0 文件环）：
`prompts/` · `tools/` → `{ taskboard.ts, interaction.ts, scheduler/ }` → `context/` → `modelRetry.ts` → `modelErrorPolicy.ts` → `sideband.ts` → `collaboration/` → `execution/`。

## 顶层内聚模块说明

| 文件 | 职责概要 |
|---|---|
| [taskboard.ts](taskboard.ts) | Layer 5 对话级任务黑板内置工具 `TASK_BOARD_TOOL`、拓扑可见性判定（`canReadConversationTaskBoard`）、支持 `MessageMeta` 零正文读取的 Layer 7 原生 `role: 'event'` `task_board_notice`（`<task_board_notice reason="stale" ...>`）增量提醒投影（`computeTaskBoardNotice`）与结算洁净守卫（`checkTaskBoardCleanOnSettle`），零同级 `runtime/*` 依赖 |
| [interaction.ts](interaction.ts) | Layer 5 持久化非破坏性 HITL 通道（`InteractionChannelImpl` 仅水化待决交互并按需惰性读取已结单交互、托管 `expiresAt` 定时器并对已关闭/正在终结［含持久 `subtree-close:*` 意图］对话跳过定时过期与在同锁内拦截新 `resolve` 报 `409 conversation-closed`、变更回调 `onChanged` 触发 `waitGraph.notify` 支持 POSIX `SIGTTIN` 传递计时冻结、规范 JSON 幂等比对）、零槽位 `ASK_USER_TOOL` 参数解析/超时回执及释放并发槽位的 `evaluateToolApproval` 审批门控 |
| [modelRetry.ts](modelRetry.ts) | 跨主轮/旁路/压缩共享的步内有界指数退避重试原语：定义 `AttemptRetryWatchEvent`（`code: string` 如实透传被策略重试的任意 `ModelError.code`，不伪造 `'transport'`）、`isRetryableModelError`、`computeRetryDelayMs`（等抖动与 `Retry-After` 上界钳位）、基于可注入时钟且 0ms 响应取消/中断/超时的 `sleepRetryBackoff` 以及脱敏 `buildAttemptRetryEvent` |
| [modelErrorPolicy.ts](modelErrorPolicy.ts) | 跨全四类模型调用用途（`turn`/`sideband`/`probe`/`compaction`，已移除 `'recall'`）的统一模型错误策略裁决器：定义 `DEFAULT_MODEL_ERROR_POLICY`、`ModelErrorPolicy`、`ResolveModelErrorPolicy`、`DefaultModelErrorDecision`、`ModelErrorDecision`、`ModelErrorSnapshot`（完整未剥离 `details`、`raw?: UpstreamRawError` 与 `message` 的深度冻结只读视图）与 `ModelErrorContext`；提供启动期同步零副作用校验 `validateModelErrorPolicy`（`400 invalid-server-config { field: 'modelErrorPolicy' }`，拒斥非函数/非 `'default'`/`null`/`AsyncFunction`）、`'default'` 零额外开销快路径、`delayMs` 严格非负安全整数校验与 `retryPolicy.maxDelayMs` 钳位、不可绕过的硬上限护栏（`maxAttempts`/`retryOnMidStream`/`maxTurnModelCalls`/`turnDurationMs`/四条件 `compact_and_retry` 守卫）及 fail-closed 回调与返回值检视隔离（含针对 `.then`/`Object.keys`/`.action`/`.delayMs`/Proxy 恶意 getter 或 trap 的 `try/catch` 隔离，统一报 `400 invalid-model-error-policy { reason: 'callback-threw' | 'async-callback' | 'invalid-decision' }`） |
| [sideband.ts](sideband.ts) | Layer 3 非侵入三阶段 `runConversationSideband`（将内部专用 `explicitFlags`/`snapshotOverride` 从公开 `SidebandSpec` 剥离至非导出第 3 参数 `InternalSidebandOptions`；提供共享 `buildSidebandResponseFormat` 并在 `computeBudgetWithRaw` 预算估算前构造 `responseFormat` 以与出站载荷一致；透传 `stopReason`、持久化 `modelBindingHash` 与未校准 `estimatedInputTokens`，支持 `toolsMode: 'inherit' | 'disabled'`，禁用时采样与预算均省略延迟工具目录、步内经 `modelErrorPolicy` 与 `modelRetry` 统一裁决多尝试退避重试与退避休眠取消安全守卫［`commitMutex` 锁外调用；在快照期记录 `targetClosedAtSnapshot` 并对全部旁路用途（`sideband`/`probe`/`compaction`）统一在调用 `modelErrorPolicy` 与重试前守卫会话关闭或初开目标对话关闭/正在关闭（同时不破坏对已关闭对话发起的只读 `probe`）；失败或 `invalid-model-error-policy` 均保持单批原子落盘 `[sideband=failed, attempt=failed(原 ModelError + partial usage)]`］、L2 `llm/attempt.ts` 调用并将 `kind: 'probe'` 归入独立 `RequestPurpose: 'probe'`；在 `purpose === 'compaction'` 时区分 `isCompactionDeferredToCloseBarrier` 与 `isCompactionAlreadyClosed`；Stage 3 严格先原子落盘 `[request.result, attempt(succeeded)]` 再在 `commitMutex` 锁外调用 `onComplete`，若 `onComplete` 抛出则显式将 `sideband:<runId>` 结算为 `'failed'` 以保持 `pointReady()` 干净）、单次有效封口 `SidebandCommit`（`recordEvent(spec)` 严格校验 9 类持久化事件白名单、按 `idle` 直写 / `active|paused` 入 `stagedEvents` 维护全局不变量、二次提交报 `409 sideband-sealed`、结构化校验失败报 `400 invalid-output`）与只读 `runConversationProbe` |

## 子目录导航

| 子目录 | 对应架构层与职责概要 |
|---|---|
| [prompts/](prompts/README.md) | 随包分发的内置系统提示词 Markdown 资产（`foundation/`、`scheduling/`、`runtime/`［含 `delegation*.md` `conversation_delegate` 说明］、`compaction/`、`interaction/`） |
| [tools/](tools/README.md) | 零同级依赖的工具基础设施：参数与证据持久引用、图片附件、回执投影、Schema 校验、超时看门狗、MCP stdio 客户端与工具源（`mcp`/`mcpTool`）、`CallRecord` 与 `submit_turn_output` |
| [scheduler/](scheduler/README.md) | Layer 2 单一自动重叠五车道 `TurnScheduler`、`SchedulingTurn` 聚拢器、调度前缀与原生 `role: 'event'` `tool_scheduling_results` 多模态投影（`scheduleProjection`）、后台任务管理器及 `background_task` 控制面 |
| [context/](context/README.md) | Layer 4 上下文与发现：内置工具注册表（`registry`，含平铺 3 模态 `recall_context` 与 8 协作工具）、原生 `role: 'event'` 消息组装与纯文本折叠、不可分割 `ContextUnit` 与投影期比例封顶 `<unit_spine>`、选择性压缩计划（`compactionPlan`）、`FrozenRequest` 与瞬态 `role: 'event'` Layer 7 通知、能力装配 `selection`（含常量 Layer 4a `<recall_context>` 指引）、延迟工具/技能发现及 100% 纯本地零 LLM 3 模态 `recall` |
| [collaboration/](collaboration/README.md) | Layer 3 跨对话协作与委派：`inbox`（`PostToInbox*`）、`delegationLifecycle` 结案/队列回收辅助、统一 `DependencyWaitGraph`（`explicit ∪ activeDelegation`）同步检环与八个正交协作工具（`spawn`/`configure`/`cancel`/`terminate`/`observe`/`ask`/`delegate`/`send`） |
| [execution/](execution/README.md) | Layer 2 统一 11 相位 ReActLoop 执行引擎：`types`、`quotas`、`compaction`、`boundary`、`sampling`、`builtins`、`dispatch`、`settle`（含 O(turn delegations) Step ② 按委派子 Turn 门控、POSIX `SIGTTIN`/`WUNTRACED`、QNX 延迟回复隔离与 OTP `DOWN`）、`recovery` + `recoveryHitl`（含全部 4 类委派与未决 HITL 恢复分支）及拆分后的 `driverControl`、`driverDrain`（`idle` 严格持久化 FIFO）与精简编排器 `turnDriver` |
