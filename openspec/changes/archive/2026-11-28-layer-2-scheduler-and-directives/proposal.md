# 架构演进 Layer 2：双平面 11 相位 ReActLoop、单一自动重叠五车道 ToolScheduler 与正交 Directive 引擎

## Why

在 [Layer 1](../2026-11-28-layer-1-conversation-core/proposal.md) 完成统一 `Conversation` 核心底座、声明式 `Profile` 与结构守卫收敛后，运行时执行引擎仍面临三项关键限制：

1. **工具执行路径与多档位割裂**：既有代码并存同步串行、固定有界并行组、完成工具专批与多档位实验异步调度（`overlap` vs `control`），不仅维护分叉复杂，重型显式编排档向每个业务工具注入 `queue_id` / `force_serial` 还会带来 $+120\% \sim +220\%$ 的输入 Token 开销与宿主参数冲突，而实测端到端延迟与零注入自动重叠档完全持平。
2. **异步并发与协议顺序矛盾需上升为单一正式内核状态机**：快慢异构工具混合发出时，既要严格保证模型输出的 `assistant(tool_calls)` 在下次采样前获得唯一一次原序 `role: 'tool'` 回执闭合，又要允许慢工具后台续跑、迟到结果无损交付，并在完成门（`CompletionGate`）即时拦截后台突发失败以防带病交付。
3. **宿主控制指令碎片化**：`followUp`、`steer`、`interrupt` 与 `cancel` 分散在不同入口，缺乏面向任意 `conversationId` 的统一幂等状态事务与无序正交行为组合。

遵循 **Gall 定律**，Layer 2 在不触碰旁路采样（Layer 3）、上下文单元压缩（Layer 4）与人工交互队列（Layer 5）的前提下，在 Layer 1 的 `Conversation` 实体之上将工具调度彻底收敛为**唯一一套最终异步调度形态**，构建可独立运行验收的**双平面 11 相位 `ReActLoop`、五车道 `ToolScheduler` 与 `Control × BehaviorSet` 正交 `Directive` 事务引擎**。

## What Changes

- **正式化 11 相位 `ReActLoop` 与单一状态收敛漏斗 `BoundaryCommit`**：
  - 明确定义 `Conversation` 推理驱动器的 11 个命名相位：`Idle`、`BoundaryCommit`、`BlockingCompact`、`Sampling`、`BatchAdmit`、`Coalescing`、`SuspendedWait`、`PairReceipts`、`CompletionGate`、`Paused`、`Closed`。
  - 确立 `BoundaryCommit` 为跨步状态变更的唯一确定性漏斗：外部待决指令吸收、后台工具迟到终态（`<tool_scheduling_results>`）与即时状态增量（`<tasks view="active"|"settled"/>`，零变动零注入）均且仅在此安全边界原子落盘，严禁中途篡改已提交历史前缀。
- **收敛为单一自动重叠五车道 `ToolScheduler`（取消多档位拆分与业务 Schema 注入）**：
  - 废除多套调度模式枚举（不再拆分同步档、自动重叠档与显式队列编排档），统一以 `maxConcurrentTools`（缺省 `1`）与 `serialTools` 正交控制并发池容量与互斥执行；领域业务工具 JSON Schema 100% 纯净透传，绝不注入 `queue_id` 或 `force_serial`。
  - 所有工具调用在 `BatchAdmit` 统一分流至五条正交车道：`ImmediateControl`（零延迟内省与控制）、`SuspendWait`（零并发槽位、接纳即获取等待租约、绝不生成 `queued` 伪回执、零采样挂起）、`ConcurrentPool`（`1..N` 并发槽位自动滚动补位 + 自适应微批合并窗口）、`ExclusiveSerial`（`serialTools` 及只读上下文工具互斥串行）与 `ExclusiveTerminal`（独占批次的 `submit_turn_output` 终结工具）。
  - 后台控制工具 `background_task`（`status | wait | cancel | detach`）按能力同源按需挂载：仅在开启长驻后台任务或装配 `kind: 'service'` 常驻工具时挂载，普通工具异步并发零控制工具 Schema 开销。
- **强化 `CompletionGate` 后台迟到失败即时抢占保护**：
  - 当模型产出最终回复或调用 `submit_turn_output` 时，若仍有在途任务未收敛，`CompletionGate` 零采样等待排空；一旦等待期间出现后台任务失败或未向模型披露的迟到终态，立即撤回完成候选并强制回流 `BoundaryCommit -> Sampling` 让模型感知后再决策。
- **建立面向任意对话的正交 `Directive = Control × BehaviorSet` 事务引擎**：
  - 将面向任意 `conversationId` 的宿主控制统一建模为 `Directive = Control(followUp | steer | interrupt | cancel) × BehaviorSet(message | model | effort | maxOutputTokens | instructions | tools | skills | timeout)`，严格按无序属性槽归约、中断前联合预检与 `BoundaryCommit` 单行原子提交三阶段执行。

## Predecessor & Successor Changes

- **前置依赖**：[2026-11-28-layer-1-conversation-core](../2026-11-28-layer-1-conversation-core/proposal.md)（同时正式收编并替代实验提案 `experimental-async-tool-scheduling` 与 `2026-11-26-layered-async-tool-scheduling`）。
- **后继演进**：[2026-11-28-layer-3-sideband-and-collaboration](../2026-11-28-layer-3-sideband-and-collaboration/proposal.md) 与 [2026-11-28-layer-5-hitl-interaction-channel](../2026-11-28-layer-5-hitl-interaction-channel/proposal.md) 直接复用本层提供的 `BoundaryCommit` 漏斗与 `SuspendWait` 车道。

## Impact

- **行为与开销最优性**：单一自动重叠调度模型在纯串行、等时宽并发与全慢任务拓扑下保持零冗余采样与零动态 `<tasks>` 注入（$N=1$ 时自然退化为串行 ReAct），在快慢异构拓扑下实现跨步物理重叠加速，同时彻底消除业务工具 Schema 税。
- **架构设计权威参考**：[18. 多轨异步工具调度、差量通知与自适应聚拢](../../../docs/design/runtime/18-async-tool-scheduling.md)、[19. 异步 ReAct 状态机与正交指令事务规范](../../../docs/design/runtime/19-async-react-and-directive-state-machine.md)。
