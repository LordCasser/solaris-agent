# TypeScript Layer 2 实施设计：单一自动重叠五车道状态机与三阶段 Directive 落点

本文件规定 [2026-11-28-layer-2-scheduler-and-directives](../../../../openspec/changes/2026-11-28-layer-2-scheduler-and-directives/design.md) 在 `typescript/src/` 中的模块设计与 Node.js 事件循环不变量。

## 1. 模块收敛与单一调度档位映射

| 模块路径 (`typescript/src/`) | Layer 2 演进动作 |
|---|---|
| `definitions/interactiveChannel.ts` & `server/agentServer.ts` | **移除 `ToolSchedulingMode` 与保留字段限制**：`ToolScheduling` 仅含 `{ serialTools?: readonly string[] }`；移除 `reserved-scheduling-field` 与 `service-requires-control-mode`，业务工具自由使用任意属性名 |
| `core/model/schedulingPrompt.ts` & `scheduleProjection.ts` | **收敛单一轻量投影**：统一渲染 `prompts/scheduling/base.md`，活跃通知统一采用 `<tasks view="active"/>` 与排空 `<tasks view="settled"/>`（保留对历史 v1–v4 日志的只读兼容解析） |
| `core/tool/schedulingSchema.ts` & `scheduledBatch.ts` | **零业务 Schema 篡改**：`projectSchedulingSchema` 原样返回工具列表；`acknowledge` 统一产出极简 `{"status":"running"}` / `{"status":"queued"}`；`SCHEDULE_CONTROL_TOOL` 仅在开启 `background` 或存在 `tool.background`（含 `service`）时按需挂载 |
| `core/tool/turnScheduler.ts` & `batch.ts` | **五车道静态分流与同步等待租约**：按内置系统工具身份与 `serialTools` 分流至 `control \| suspend \| parallel \| serial` 及独立 `end` 终结轨，`suspend` 在准入同步帧立即获取 `beginWait()` 租约 |
| `session/directive.ts`、`session/interactive.ts` & `delegation/child.ts` | **正交 `Directive` 引擎与同构 `Paused` 驻留**：支持面向 `'main'` 与任意子 `conversationId` 的无序 `BehaviorSet` 归约、联合预检、流级 `interrupt`（含摘要流）、`Paused` 挂起唤醒与子树级 `cancel` |

## 2. Node.js 事件循环与异步收束关键不变量

1. **`SuspendWait` 在 `BatchAdmit` 的同步登记（消除异步竞争窗）**：
   - 在 `driveScheduledBatch` 接纳循环中，凡路由至 `suspend` 轨（`conversation_observe(wait=true)`、`background_task(wait)`）的调用在 `scheduler.admit(jobs)` 同一同步帧立即获取 `scheduling.beginWait()` 采样锁并标记为 `nonAckRefs`，保证 `waitForRound` 在其真实结算或收到外部打断边界前绝不提前封口写出 `status: 'queued'` 伪回执。
2. **`CompletionGate` 后台异常即时抢占**：
   - `SchedulingTurn.readyToFinish` 与 `InteractiveSession.backgroundReady` 在等待在途任务排空时实时监测未读失败记录（`hasUnseenFailure()` / `status === 'failed' && !notified`）：一旦出现失败，立即返回 `false` 唤醒主/子驱动循环回流 `BoundaryCommit -> Sampling`，无需干等其余慢任务结束。
3. **`Directive` 中断前无副作用联合预检**：
   - `session.directive(input)` 在触发任何流 `observation.interrupt()` 或追加 `Journal` 记录之前，同步完成无序槽冲突检测、权限校验与目标绑定 `preflightTargetBinding`（模型范围、`reasoning` 能力与 `effort` 兼容性、`birthTools` 工具子集、输出上限）；任一校验失败直接抛出 `ServiceError`，在途生成流与持久状态保持零改动。
