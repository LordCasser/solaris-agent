# Tasks: TypeScript Layer 2 — 11 相位 ReActLoop、单一自动重叠五车道 ToolScheduler 与正交 Directive 引擎

## 1. 单一自动重叠五车道 `ToolScheduler` 收敛
- [x] 1.1 移除 `ToolSchedulingMode`（`'overlap' | 'control'`）、`prompts/scheduling/control.md` 及业务工具 `queue_id` / `force_serial` Schema 注入与保留字段拒绝；统一采用 `base.md`、`<tasks view="active"|"settled"/>` 与极简 `running/queued` 占位回执。
- [x] 1.2 实现 `SCHEDULE_CONTROL_TOOL`（`background_task`）按长驻后台/`service` 能力同源按需挂载（普通异步通道零控制工具开销，常驻 `service` 工具无缝可用）。
- [x] 1.3 实现五车道路由（`ImmediateControl`、`SuspendWait`、`ConcurrentPool`、`ExclusiveSerial`、`ExclusiveTerminal`）及 `SuspendWait` 准入期同步等待租约锁定。

## 2. 状态机门控加固与 `Paused` 相位落地
- [x] 2.1 在主对话与委派子对话实现 `S8: PAUSED` 受控驻留态、`S1b` 压缩流打断安全结算及 `BoundaryCommit` 单批原子配置/消息应用。
- [x] 2.2 加固 `CompletionGate`（`SchedulingTurn.readyToFinish` 与 `backgroundReady`）对后台任务失败的即时抢占回流。

## 3. 正交 `Directive = Control × BehaviorSet` 引擎实现
- [x] 3.1 新增 `src/session/directive.ts` 与 `ReasoningEffort`（透传 OpenAI `reasoning_effort`），支持面向 `'main'` 与任意子 `conversationId` 的 `followUp | steer | interrupt | cancel` × 无序 `BehaviorItem[]` 及 `requestId` 幂等重放。
- [x] 3.2 实现无序槽冲突检测、中断前目标绑定联合预检、单对话流隔离 `interrupt` 与后代子树级联 `cancel`。

## 4. 测试与跨语言模拟基准验证门禁
- [x] 4.1 更新并通过全部调度测试套件与 `test/directive-state-machine.test.ts`（覆盖单档异步调度、按需后台服务控制、五轨路由、无序正交事务与 `Paused` 状态转移）。
- [x] 4.2 通过 `scripts/probe-scheduling-benchmark.mjs --self-test` 及未修改 Python `0.3.0` vs 统一最终态 TypeScript `0.3.0` 的真实场景模拟对比验证。
