# 18. 多轨异步工具调度、原生事件差量通知与自适应聚拢

> **架构状态说明**：本章定义 `v0.20.0`（Schema v7）每个 `Conversation` 内部后台工具调度器（`ToolScheduler`）的完整设计规范，涵盖四阶段执行解耦、**单一自动重叠异步调度模型**（领域工具零 Schema 污染、3 点执行前复检、按需挂载 `background_task`）、**原生 `role: "event"`（`tool_scheduling_results`）统一延迟交付**、实测时延自适应微批聚拢窗（纯配置 `steer`/`configure()` 绝不提前打断），以及并行波次合并提交与崩溃收口预检。前后台双平面耦合状态机见 [第 19 章](19-async-react-and-directive-state-machine.md)。

## 18.1 设计目标与四条核心准则

`ToolScheduler` 收敛为**唯一一套正交的最终异步调度形态**，通过四条准则同时实现异构长尾重叠加速与常规拓扑近零额外开销：

1. **声明、原序封口、宿主执行与原生事件延迟投递四阶段解耦**：每个 `tool_call_id` 在步结束封口（`PairReceipts`）时写入唯一一条原序 `role: 'tool'` 回执（已完成写自适应有界投影，仍在途写极简 `{"status":"running"}` / `{"status":"queued"}` 占位回执）；转入后台继续执行的工具在完成后进入待投递缓冲（`deferredResults`），在后续 `BoundaryCommit` 统一物化为**原生 `role: "event"`（`event: "tool_scheduling_results"`，支持多模态 `parts`）**交付（彻底消除早期 TS 动态注入 `role: "system"` + `role: "user"` 的跨语言分歧），**永不产生第二条重复 `role: 'tool'` 破坏协议配对**。
2. **领域业务工具 Schema 100% 纯净透传 + 3 点执行前复检**：调度器**绝不向领域工具或远端 MCP 工具注入任何编排参数**；副作用互斥统一由宿主在 `Profile.toolScheduling.serialTools`（仅允许引用 `'default'` 核心工具）声明。动态工具与 MCP 工具在准入、审批恢复与实际派发 3 个检查点原子复检，中途被 `updateSurface` 或 `setOverrides` 禁用或更改定义时立即拦截为 `tool-disabled` / `tool-changed`。
3. **静态说明归前缀、动态仅发即时变动（零变动即零注入）**：精简并发规则固定在第 4a 层静态前缀保护 Prefix KV Cache；仅当确实存在在途任务、排空跃迁或新到达的延迟结果时才产出 `tool_scheduling_results` 通知，干净同步轮次保持 **0 字节**动态开销。
4. **自适应拓扑退化与按需挂载 `background_task`**：单工具串行链 `0ms` 直通退化为标准 ReAct，等时宽并发与多波补位自动聚拢，全慢任务零定时器静默驻留，异构快慢混合时快结果立即唤醒下游推理与慢任务物理重叠；`background_task` 仅在开启长驻后台或 `kind: 'service'` 常驻工具时按需挂载，查找未知任务在三语言统一返回 **`404 background-task-not-found`**；`ephemeral` 自动关闭与 `terminate()` 取消安全地停止全子树所有后台任务（含 `detached`）。

## 18.2 正交参数配置与按需后台控制面

运行时不设多套调度档位枚举，`Profile.toolScheduling` 仅保留正交的并发上限与互斥工具声明：

| 配置维度 | 字段定义 | 运行时语义与开销控制 |
|---|---|---|
| **并发池容量** | `maxConcurrentTools?: number`（缺省 `1`） | 控制 `ConcurrentPool` 的并发执行槽位数 $N$。$N = 1$ 且单步单调用时自然零开销串行；$N > 1$ 时自动开启跨步非阻塞重叠、空闲槽微任务级滚动补位与自适应微批聚拢 |
| **宿主互斥工具集** | `serialTools?: readonly string[]` | 声明具有共享状态变更或副作用互斥的核心领域工具（仅允许引用 `'default'` 组核心工具）；自动路由至 `ExclusiveSerial` 轨，受对话 `toolPool` 边界单调收敛 |
| **按需后台控制面** | 由长驻后台/服务能力同源决定 | 普通工具异步重叠完全依靠自动延迟结果投递与 `CompletionGate` 排空闭环，**不挂载 `background_task`**；仅开启长驻后台能力或 `kind: 'service'` 常驻工具时同源挂载 `background_task`（`status \| list \| wait \| cancel \| detach`） |

## 18.3 每步即时变动差量协议（原生 `role: "event"`，零变动即零注入）

每次在 `BoundaryCommit` 冻结请求时，`ToolScheduler` 按以下条件决定是否向上下文交付原生 `role: "event"`（`event: "tool_scheduling_results"`）：

| 当前调度器状态判定 | 是否注入在途任务状态通知（瞬态） | 是否持久化延迟终态结果（`deferredResults`） |
|---|---|---|
| 对话首步或此前从未产生跨步后台任务 | **否（0 字节）** | **否** |
| 本步或经微批聚拢后全部工具已直接写入原序 `role: 'tool'`，且当前无在途任务 | **否（0 字节）** | **否** |
| 上一轮曾向模型展示过在途任务，本轮随最后一批延迟结果到达已全部排空 | **注入一次极简排空确认标记（`<tasks view="settled" .../>`）**，防止模型误判仍有任务在跑 | **是**（持久化原生 `role: "event"` `tool_scheduling_results`，含本次新到达终态与多模态 `parts`） |
| 当前存在 `running` / `queued` 在途任务 | **是**（紧凑 `<tasks view="active" .../>` 摘要，受 4 KiB 上限约束；若与上步展示集合逐字相同则差量抑制省略） | 若有新完成项则为 **是**，否则为 **否** |

- 延迟终态结果作为独立原子 `EventUnit` 持久化于 `journal.jsonl`（不拼入相邻 `ToolStepUnit`），在出站层经 L2 `llm/projection` 统一封装为 `<runtime_event name="tool_scheduling_results">...</runtime_event>`，保障跨语言与冷暖重放完全一致。

## 18.4 五轨静态分流、槽位滚动补位与自适应聚拢窗口

### 1. 五条调度轨道与空闲槽位自动补位

工具调用按内置运行时工具优先原则静态分入五条具名轨道（完整轨道矩阵见 [第 19.3 节](19-async-react-and-directive-state-machine.md#193-后台平面五轨异步工具调度器toolscheduler)）：`ImmediateControl`、`SuspendWait`、`ConcurrentPool`（共享 `1..N` 并发槽）、`ExclusiveSerial` 与 `ExclusiveTerminal`。`ConcurrentPool` 在任意槽位释放的同一微任务周期内立即补位派发队首 `queued` 项（即使前台正处于 `Sampling` 或 `Paused`）。

### 2. 实测模型时延自适应聚拢窗口（`Coalescing`）与纯配置不打断规则

```mermaid
stateDiagram-v2
    [*] --> Parked: 批次准入且存在在途业务工具
    Parked --> WakeImmediate: 在途业务数归零 / 收到中断性指令或 wake!='never' 来信
    Parked --> CoalesceSuccess: 出现同批首个成功终态\nreadyAt = min(firstSuccess + maxWin, lastTerminal + quietWin)
    Parked --> GraceFailure: 仅出现同批局部失败终态\nreadyAt = firstFailure + errorWin
    GraceFailure --> CoalesceSuccess: 宽限窗内同批其他工具成功返回
    CoalesceSuccess --> WakeImmediate: 在途归零 或 到达 readyAt
    GraceFailure --> WakeImmediate: 在途归零 或 到达 readyAt
    Parked --> Parked: 全部慢工具运行中且无新事件（零定时器、零采样静默驻留）
    WakeImmediate --> [*]
```

- **纯配置 `steer` / `configure()` 绝不提前打断在途工具**：三语言 `wait_for_round` 统一仅由 `hasInterruptiveBoundary() || wakeableInbox` 唤醒（`wake: 'never'` 收件箱与无消息纯配置 `steer` / `conversations.configure()` 绝不提前掐断聚拢窗口或吐出伪 `"running"` 占位回执）。
- **基于工具规划轮实测耗时的动态夹取**：仅采集 `stop === 'tools'` 工具规划轮耗时，按比例夹取：`quietWin = clamp(0.20 × latency, 250ms, 900ms)`、`maxWin = clamp(0.50 × latency, 1200ms, 2400ms)`、`errorWin = clamp(0.60 × latency, 1500ms, 3000ms)`；同质 Wave 2+ 补位自动顺延 `1.25 × 最长已完成波耗时 + 50ms`，连续过早收尾自动放大聚拢窗（上限 `4000ms`）。

## 18.5 并行波次合并提交与 1 MiB 崩溃收口预检

1. **波次派发与尾项回执合并提交（Group Commit）**：首波并行工具的参数快照与 `dispatchStarted: true` 合并为单行提交后再并发调用宿主 `execute()`；整批在聚拢窗内全完且未写占位回执时，最后一项终态与整批原序 `role: 'tool'` 回执合并为单次追加（超单行 `1 MiB` 或并行总投影 `<= 384 KiB` 约束时自动保护回退）。
2. **1 MiB 崩溃恢复收口预检（Recovery Closure Preflight）**：在落盘批次声明或 `dispatchStarted: true` 前预先测算崩溃恢复补齐全部未决终态与配对回执所需字节，并消除冗余 `schedule.content` 与大参数膨胀，确保崩溃恢复批次永远不突破 `1 MiB` 日志单行上限。
