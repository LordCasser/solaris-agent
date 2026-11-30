# 18. 多轨异步工具调度、差量通知与自适应聚拢

> **架构状态说明**：本章定义每个 `Conversation` 内部后台工具调度器（`ToolScheduler`）的完整设计规范，涵盖四阶段执行解耦、**单一自动重叠异步调度模型**（无多档位模式分叉、业务工具零 Schema 污染、后台控制工具按需同源挂载）、上下文静态与动态差量分层注入、基于实测模型时延的事件驱动微批聚拢窗口，以及并行波次合并提交与崩溃恢复预检机制。关于前台推理循环与调度器的双平面耦合状态机详见 [第 19 章](19-async-react-and-directive-state-machine.md)。

## 18.1 设计目标与四条核心准则

传统“整批串行或等齐后再采样”的同步工具执行模型在遇到**慢速长尾查询 + 快线索下游链**时会被最慢工具整批拖住；而向每个业务工具强行注入显式队列号与屏障参数的重型编排模式又会带来 $+120\% \sim +220\%$ 的每轮静态 Schema Token 膨胀与宿主参数冲突，且实测端到端延迟并无额外收益。

`ToolScheduler` 收敛为**唯一一套正交的最终异步调度形态**，通过四条准则同时实现异构长尾重叠加速与常规拓扑近零额外开销：

1. **声明、原序封口、宿主执行与延迟投递四阶段解耦**：每个 `tool_call_id` 在步结束封口（`PairReceipts`）时写入唯一一条原序 `role: 'tool'` 回执（已完成写实际有界投影，仍在途写极简 `{"status":"running"}` / `{"status":"queued"}` 占位回执）；转入后台继续执行的工具在完成后进入待投递缓冲（`deferredResults`），在后续 `BoundaryCommit` 集中交付，**永不产生第二条重复 `role: 'tool'` 破坏协议配对**。
2. **领域业务工具 Schema 100% 纯净透传**：调度器**绝不向领域业务工具或远端 MCP 工具注入任何编排参数**（无 `queue_id`、无 `force_serial`），彻底根除每轮 $O(|T|)$ Schema 膨胀与同名业务字段冲突；副作用互斥统一由宿主通过 `Profile.toolScheduling.serialTools` 声明式指定（0 Schema Token、100% 确定性执行）。
3. **静态说明归前缀、动态仅发即时变动（零变动即零注入）**：严格对齐 [第 15.1 节](15-context.md#151-八层确定性请求组装管线) 的分层结构。精简并发规则（约 80–100 tokens）固定在第 4a 层静态前缀以保护 Prefix KV Cache；第 7 层本步增量区仅在确实存在在途任务、排空跃迁或新到达的延迟结果时才注入紧凑通知，干净同步轮次保持 **0 字节**动态开销。
4. **自适应拓扑退化与按需挂载后台控制**：结合实测模型规划时延动态伸缩微批聚拢窗——单工具串行链 `0ms` 直通退化为标准 ReAct，等时宽并发与多波补位自动聚拢进同一批次返回，全慢任务零定时器静默驻留，异构快慢混合时快结果立即唤醒下游推理与慢任务物理重叠；任务控制工具 `background_task` 仅在开启后台任务或常驻服务（`service`）能力时同源按需挂载。

## 18.2 单一最终调度模型与正交参数配置（消除多档位拆分）

运行时不设多套调度档位枚举，`Profile.toolScheduling` 仅保留正交的并发上限与互斥工具声明：

| 配置维度 | 字段定义 | 运行时语义与开销控制 |
|---|---|---|
| **并发池容量** | `maxConcurrentTools?: number`（缺省 `1`） | 控制 `ConcurrentPool` 的并发执行槽位数 $N$。$N = 1$ 且单步单调用时自然表现为零开销标准串行 ReAct；$N > 1$ 时自动开启跨步非阻塞重叠、空闲槽微任务级滚动补位与自适应微批聚拢 |
| **宿主互斥工具集** | `serialTools?: readonly string[]` | 声明具有共享状态变更或副作用互斥的领域工具（如 `bash`、`write_file`）。列出的工具自动路由至 `ExclusiveSerial` 轨，等待前置在途池任务排空后独占运行；子对话自动继承与自身 `birthTools` 的交集 |
| **按需后台控制面** | 由长驻后台/服务能力同源决定 | 普通工具异步重叠完全依靠自动延迟结果投递与 `CompletionGate` 自动排空闭环，**不挂载 `background_task`**；仅当开启长驻后台能力或装配 `kind: 'service'` 常驻工具时，同源挂载 `background_task`（`status \| wait \| cancel \| detach`） |

## 18.3 每步即时变动差量协议（零变动即零注入）

每次在 `BoundaryCommit` 冻结请求时，`ToolScheduler` 严格按以下条件决定是否向第 7 层注入 `<tasks>` 状态通知与延迟结果块：

| 当前调度器状态判定 | 是否注入在途任务状态通知 | 是否注入延迟结果块（`deferredResults`） |
|---|---|---|
| 对话首步或此前从未产生跨步后台任务 | **否（0 字节）** | **否** |
| 本步或经微批聚拢后全部工具已直接写入原序 `role: 'tool'`，且当前无在途任务 | **否（0 字节）** | **否** |
| 上一轮曾向模型展示过在途任务，本轮随最后一批延迟结果到达已全部排空 | **仅注入一次极简排空确认标记（`<tasks view="settled" .../>`）**，防止模型误判仍有任务在跑 | **是**（仅含本次新到达的终态结果） |
| 当前存在 `running` / `queued` 在途任务 | **是**（紧凑 `<tasks view="active" .../>` 摘要，受 4 KiB UTF-8 上限约束；若与上一已采纳步展示的在途集合逐字相同则自动执行**差量抑制**省略重复输出） | 若有新完成项则为 **是**，否则为 **否** |

**历史锚定与重放不变式**：
- 产生过动态通知或延迟结果交付的轮次，其冻结内容原位锚定在该轮历史位置重放，保持前缀不可变与远端缓存稳定；零注入的干净轮次不产生任何冗余历史块。
- 状态通知与延迟结果关联的每个 `callRef` 均记录在对应的 `ToolStepUnit` 关联元数据中，以便区间压缩与 `recall_context` 保持完整追溯链。

## 18.4 五轨静态分流、槽位滚动补位与自适应聚拢窗口

### 1. 五条调度轨道与空闲槽位自动补位

进入 `ToolScheduler` 的工具调用按内置运行时工具优先原则静态分入五条具名轨道（完整轨道矩阵见 [第 19.3 节](19-async-react-and-directive-state-machine.md#193-后台平面五轨异步工具调度器toolscheduler)）：`ImmediateControl`（即时控制轨）、`SuspendWait`（挂起等待轨）、`ConcurrentPool`（并发执行轨，共享 `1..N` 并发槽位）、`ExclusiveSerial`（排他串行轨）与 `ExclusiveTerminal`（独占终结轨，承载 `submit_turn_output`）。

在 `ConcurrentPool`（上限 `maxConcurrentTools = N`）中：
- 普通业务工具在准入时自动迟绑定至当前空闲并发槽位立即派发；
- 当 $N$ 个槽位全忙时，超出项保持 `queued` 按声明序排队；一旦任意在途任务在任意时刻（即使前台正处于 `Sampling` 或 `Paused`）完成并释放槽位，调度器在同一微任务周期内立即将队首待运行项补位派发。

### 2. 实测模型时延自适应聚拢窗口（`Coalescing`）

当批次准入后仍有 `ConcurrentPool` / `ExclusiveSerial` 工具在途时，`Coalescing` 阶段按事件驱动规则决定何时封口唤醒模型：

```mermaid
stateDiagram-v2
    [*] --> Parked: 批次准入且存在在途业务工具
    Parked --> WakeImmediate: 在途业务数归零 / 收到外部抢占或来信
    Parked --> CoalesceSuccess: 出现同批首个成功终态\nreadyAt = min(firstSuccess + maxWin, lastTerminal + quietWin)
    Parked --> GraceFailure: 仅出现同批局部失败终态\nreadyAt = firstFailure + errorWin
    GraceFailure --> CoalesceSuccess: 宽限窗内同批其他工具成功返回
    CoalesceSuccess --> WakeImmediate: 在途归零 或 到达 readyAt
    GraceFailure --> WakeImmediate: 在途归零 或 到达 readyAt
    Parked --> Parked: 全部慢工具运行中且无新事件（零定时器、零采样静默驻留）
    WakeImmediate --> [*]
```

- **基于工具规划轮实测耗时的动态夹取**：运行时仅采集 `stop === 'tools'` 工具规划轮的真实往返耗时（排除长篇总结轮与中断轮干扰），按比例夹取聚拢窗口（无观测值时取下界默认常量）：
  - 静默聚拢窗 `quietWin`：`clamp(0.20 × latency, 250ms, 900ms)`；
  - 最长聚拢上限 `maxWin`：`clamp(0.50 × latency, 1200ms, 2400ms)`；
  - 局部快失败宽限窗 `errorWin`：`clamp(0.60 × latency, 1500ms, 3000ms)`；
- **多波滚动补位顺延合并**：当本批已有完成项、且当前仍在运行的工具**全部属于滚动补位启动的后续波次（Wave 2+）**时，唤醒时刻自动顺延 `1.25 × 最长已完成波耗时 + 50ms`，将同质多波任务聚拢进同一次采样；只要仍有首波慢长尾任务在跑，则不追加顺延，立即放行快结果驱动下游推理。
- **过早收尾自适应退避**：若模型在后台仍有任务时连续产出被 `CompletionGate` 拦截的过早结项候选，自动按比例放大聚拢窗口（上限 `4000ms`），抑制无效空转采样。

## 18.5 并行波次合并提交与 1 MiB 崩溃收口预检

1. **波次派发与尾项回执合并提交（Group Commit）**：首波并行工具的参数快照与 `dispatchStarted: true` 标记合并为单行日志提交后再并发调用宿主 `execute()`；当整批工具在聚拢窗内全部完成且未产生占位回执时，最后一项终态与整批原序 `role: 'tool'` 回执合并为单次日志追加（超单行 `1 MiB` 上限时自动回退分批写入），兼顾高吞吐与崩溃恢复精确性。
2. **1 MiB 崩溃恢复收口预检（Recovery Closure Preflight）**：在落盘批次声明或将任何调用标记为 `dispatchStarted: true` 前，预先测算极端崩溃后 `recover()` 单行补齐全部未决调用终态与配对回执所需的字节数，确保崩溃恢复批次永远不会突破日志单行上限。
