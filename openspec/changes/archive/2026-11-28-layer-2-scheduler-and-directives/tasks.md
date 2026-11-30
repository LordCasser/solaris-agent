# Tasks: Layer 2 — 双平面 11 相位 ReActLoop、单一自动重叠五车道 ToolScheduler 与正交 Directive 引擎

## 1. 单一自动重叠五车道 `ToolScheduler` 重构
- [x] 1.1 将 `Profile.toolScheduling` 收敛为无多档位枚举的正交配置（`maxConcurrentTools` 与 `serialTools` 子对话继承求交），移除业务工具 Schema `queue_id` / `force_serial` 注入，并实现 `background_task` 按长驻后台/`service` 能力同源按需挂载。
- [x] 1.2 实现 `BatchAdmit` 五车道分流器（`ImmediateControl`、`SuspendWait`、`ConcurrentPool`、`ExclusiveSerial`、`ExclusiveTerminal`）及 1 MiB 崩溃恢复收口预算预检。
- [x] 1.3 实现 `SuspendWait` 车道核心语义：接纳期同步获取等待租约、零 `ConcurrentPool` 槽位占用、零 `queued` 占位回执、零采样挂起等待直至唤醒后一次性写入真实终态回执。
- [x] 1.4 固化 `ConcurrentPool` 事件驱动唤醒与实测模型时延自适应合并窗口（`0ms` 即时唤醒、全慢零定时器、`quietWin`/`maxWin` 成功聚拢、`errorWin` 快失败宽限、多波补位顺延）及波次派发/尾项回执合并提交。

## 2. 11 相位 `ReActLoop`、`CompletionGate` 与 `Paused`
- [x] 2.1 实现完整的 11 相位 `ReActLoop` 状态机（含空行为集 `interrupt([])` 驻留的 `Paused` 相位）及活动状态观测投影。
- [x] 2.2 实现 `BoundaryCommit` 唯一状态收敛漏斗，按固定顺序原子吸收已认领 `Directive`、迟到工具结果交付与即时 `<tasks view="active"|"settled"/>` 差量（严格保持零变动零注入）。
- [x] 2.3 实现 `PairReceipts` 唯一原序 `role: 'tool'` 配对与 `CompletionGate` 在途排空及后台失败即时抢占重采闭环。

## 3. 正交 `Directive = Control × BehaviorSet` 事务引擎
- [x] 3.1 实现面向任意 `conversationId` 的统一 `directive` 提交接口（`followUp | steer | interrupt | cancel` × 无序正交 `BehaviorItem[]` + `requestId` 幂等重放）。
- [x] 3.2 实现无序属性槽归约、中断前目标绑定联合预检与 `BoundaryCommit` 单行原子提交（含 `reclaimQueuedInputs` 交换指纹与冲突检测）。
- [x] 3.3 实现外部 `steer` / `interrupt` / `cancel` 对 `Coalescing`、`SuspendedWait`、`CompletionGate` 与 `Paused` 相位的精确唤醒与干净收口。

## 4. 验证与归档门禁
- [x] 4.1 TypeScript 原生 SDK 完成单档异步调度与正交 `Directive` 状态机落地、全部单元测试、基准自检及独立 Carbon 复审 **`PASS / GO`**（详见 `typescript/openspec/changes/2026-11-28-ts-layer-2-scheduler-and-directives/`）。
- [x] 4.2 Python 原生 SDK 完成 Layer 2 全部特性与对抗验证（[test_layer_2_scheduler_and_directives.py](../../../python/tests/test_layer_2_scheduler_and_directives.py) 及 [test_adversarial_regressions.py](../../../python/tests/test_adversarial_regressions.py)），通过 3 轮独立 Carbon 审查 **`PASS / GO`**。
- [x] 4.3 Rust 原生 SDK 完成 Layer 2 全部特性与多线程/锁序/取消对抗验证（[layer_2_scheduler_and_directives.rs](../../../rust/tests/layer_2_scheduler_and_directives.rs)、[carbon_r1_regressions.rs](../../../rust/tests/carbon_r1_regressions.rs)、[carbon_r2_regressions.rs](../../../rust/tests/carbon_r2_regressions.rs)），通过 4 轮独立 Carbon 审查 **`PASS / GO`**。
- [x] 4.4 执行根规范归档并清理旧实验提案目录 `experimental-async-tool-scheduling`、`experimental-background-tools` 与 `2026-11-26-layered-async-tool-scheduling`（已合并归档并移除上述三个旧实验提案目录）。
