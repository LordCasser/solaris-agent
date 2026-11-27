# 18. 异步工具调度架构设计与实现指导

> **实施范围声明**：本章对应根 OpenSpec 变更 [2026-11-26-layered-async-tool-scheduling](../../../openspec/changes/2026-11-26-layered-async-tool-scheduling/proposal.md)。**当前阶段仅在 TypeScript 原生 SDK（`typescript/`）进行实现与验收**；Rust 与 Python 不在本轮实施范围内，待 TypeScript 完成分层优化验收后再单独评估跨语言采纳与共同 Schema 升版。

本章在前期实验验证（[typescript-async-tool-scheduling-experiment.md](../validation/typescript-async-tool-scheduling-experiment.md)）的基础上，确立异步工具调度的最终架构设计、上下文分层注入模型、事件驱动唤醒与合并语义，以及面向 TypeScript SDK 的逐模块实现指导与验收门禁。

---

## 18.1 架构定位与核心原则

现行共同基线（`tool-conversations`）采用“固定分组、原序配对、整批闭合后再采样”的同步批次模型。在存在**异构长尾工具 + 下游依赖链**的真实任务中，同步批次会被最慢工具整批阻塞；而在**纯串行依赖链**、**等时宽并发**或**全慢长耗时**任务中，朴素异步调度又容易引入额外模型轮次、空转采样和过高的固定提示词开销。

最终架构遵循四条刚性设计原则：

1. **四阶段解耦**：将**模型声明（Declaration）**、**原序回执配对（Primary Pairing）**、**宿主执行（Host Execution）**与**真实终态交付（Late Delivery）**彻底分离，单写 Journal 作为唯一状态权威。
2. **上下文四区自动分层（静态归静态，动态只发即时变动）**：严格遵守 [15. 构建模型上下文](15-context.md#151-请求组装) 的分层组装顺序。固定的调度语义与工具参数契约按本仓库既有的**系统提示词资产区**与**工具 Schema 区**自动分层注入，保持整会话前缀稳定与 KV-Cache 高命中；**每轮动态注入的内容严格收敛为“当前即时的情况变动与必须让模型感知的通知”**，无变动即零注入。
3. **自适应拓扑退化与重叠**：通过事件驱动唤醒与有界合并/宽限窗口，使调度器在不同拓扑下自动趋近最优形态——纯串行 `0ms` 退化为 ReAct，等时宽并发自动聚拢退化为同步批量，全慢任务零采样驻留，异构长尾下快线索立即驱动下游链并行重叠。
4. **安全与确定性优先**：冻结请求重试字节逐字稳定、崩溃冷恢复零副作用、原生产者读权在每次投影/压缩/召回/续读时实时复核、传输确认前绝不放行 `force_serial` 屏障后项。

---

## 18.2 上下文与工具的四区自动分层架构

### 18.2.1 映射至既有上下文组装模型

本仓库模型请求的七层上下文结构由 [15. 构建模型上下文](15-context.md#151-请求组装) 确立。异步工具调度的所有模型可见内容必须严格落入对应层级，不得跨层混写或重复粘贴：

```mermaid
flowchart LR
    subgraph L_Static["静态前缀区（会话内固定，KV-Cache 稳定命中）"]
      S1["第 1–3 层：guard.md + channel / role instructions"]
      S2["第 4 层（执行边界与工具提醒）：\ncore/prompts/scheduling/*.md 按通道档位自动装配"]
      S3["工具 Schema 区（payload.tools）：\n控制工具自解释 + 业务工具极简调度标签"]
    end

    subgraph L_Hist["第 6 层：逻辑历史流"]
      H1["user / assistant / 唯一原序 role:tool 回执\n+ 曾真实触发过异步通知的锚定历史块"]
    end

    subgraph L_Delta["第 7 层：本轮即时情况变动通知区（零变动即零注入）"]
      D1["即时状态变动通知（仅存在在途/排队/屏障/刚发生的状态跃迁时）"]
      D2["tool_scheduling_results（仅存在本次新到达的迟到/屏障结果时）"]
    end

    L_Static --> L_Hist --> L_Delta
```

### 18.2.2 能力档位与工具区单点真相

实验表明，绝大多数异步收益来自**并发重叠 + 微批合并 + 迟到结果自动交付**，而显式队列号（`queue_id`）、传输屏障（`force_serial`）与完整 5 动作任务控制（`background_task`）仅在需要显式编排或长驻服务管理时才被调用。因此通道声明 `toolScheduling` 支持两档能力分层（向后兼容现有 `toolScheduling: {}` 写法）：

| 档位 | 配置形态 | 静态系统提示词区（`core/prompts/scheduling/`） | 工具 Schema 区（`payload.tools`） | 典型固定输入增量 |
|---|---|---|---|---|
| **轻量异步档（Tier 1）** | `toolScheduling: { mode: 'overlap', serialTools? }` | 仅加载精简基础资产（~60–80 tokens）：说明并发执行、未完成 ACK 含义、迟到结果自动经 `tool_scheduling_results` 送达、中间轮次不写冗余摘要 | **不挂载** `background_task`；业务工具**不注入** `queue_id` / `force_serial` | **~120–180 tokens/轮** |
| **完整编排档（Tier 2）** | `toolScheduling: {}` 或 `{ mode: 'control', serialTools? }` | 在基础资产之上追加队列顺序与屏障规则（~150–180 tokens）；**绝不重复** `background_task` 参数字段用法与示例 | 挂载 `SCHEDULE_CONTROL_TOOL`（参数约束、类型与示例**单点归属**于该工具 schema）；业务工具仅附极简标签（`queue_id`: `"Optional serial queue 1..N."`，`force_serial`: `"Optional serial barrier."`） | **~450–650 tokens/轮**（不再随业务工具数线性膨胀） |

> **KV-Cache 刚性约束**：能力档位在会话/通道装配时静态固定，**禁止在单次 Turn 中途动态增删 `payload.tools` 或改写静态系统前缀**，防止击穿供应商的 Prompt Prefix Cache。

### 18.2.3 每轮即时变动通知协议（零变动即零注入）

每轮准备出站请求时，运行时不再无条件发射 `<tasks view="snapshot" limit="..."/>`。仅当存在以下**模型此刻必须感知的即时事实**时，才在尾部注入通知：

| 运行态判定条件 | 是否注入状态变动通知 | 是否注入 `tool_scheduling_results` |
|---|---|---|
| 首轮（尚未有本 Turn 调度调用） | **否（0 字节）** | **否** |
| 纯串行链 / 整批经微批合并全部进入原序 `role:tool` 且当前无在途任务 | **否（0 字节）** | **否** |
| 上一轮仍有在途任务，本轮有新迟到结果送达且所有在途任务已全部排空 | **仅极简终结态提示**（或由结果块明确 `all_settled: true`，防止模型误以为仍有任务而多发 `wait`） | **是**（仅含本次新交付项） |
| 当前存在 `running` / `queued` / `awaiting-send` 任务，或自上次模型可见截点以来发生关键跃迁（溢位补位启动、后台失败/取消、容量截断、强制屏障激活） | **是**（紧凑即时通知，仅列活动项、摘要计数与关键变动事件，受 4 KiB UTF-8 上限约束） | 若有新结果则为 **是**，否则为 **否** |

**历史锚定与重放不变式**：
- 零注入的“干净轮次”不向 `schedulingHistory` 写入任何历史块。
- 真实发生过异步通知或迟到结果交付的轮次，其冻结通知和 `tool_scheduling_results` 锚定在该轮 `assistant` 之前，后续轮次原样重放（保证尾部追加、前缀不可变、KV-Cache 稳定，以及压缩/召回/权限审计可追溯）。
- **差量抑制**：同一内容不得连续注入两次。冻结时从同一 History 路径取最近一条真正带通知的已采用投影，若本次 `<tasks>` 与其逐字相同、屏障为空、且本次全部在途 `callRef` 都已在其 `origins` 里（即模型已经见过同样的在途集合），则本轮省略该通知。判断只依赖已提交事实，所以压缩、中断或未被采纳的轮次会自动重新发出；被抑制的轮次仍需更新 Turn 内存中的"已展示在途集合"，否则排空时无法发出唯一一次 `allSettled`。
- 通知或结果涉及的每一条 `callRef` 均记入 `scheduling.origins`，每次出站、读取响应、压缩与召回前必须复核所有 `origins` 的当前读权；任意来源撤权即拒绝披露。

---

## 18.3 核心调度状态机与唤醒语义

### 18.3.1 Turn 级固定队列状态机（`TurnScheduler`）

- 通道声明 `limits.maxConcurrentTools = N`（正安全整数，缺省 `1`）展开为 `1..N` 条固定逻辑队列。
- 调用按资格分为四种模式：`parallel`（普通可并发工具）、`serial`（`serialTools` 指定或系统串行边界工具）、`force`（`force_serial: true` 传输确认屏障）与 `control`（`background_task` 控制动作）。
- **迟绑定自动分派**：
  - 显式指定 `queue_id`（`1..N`）：同批按声明序、跨批 FIFO 追加到该队列；越界/非整数仅拒绝该项且宿主零派发。
  - 省略 `queue_id`：有空队时立即选最小编号空队并持久提交分配与派发标记；全忙时保持 `queued` 且队列号留空；任一队释放时以“最早可运行的未分配调用”匹配“最先空出的队列”补位，无需等待整批收齐或下次模型请求。
  - 屏障后尚不可运行的显式指定调用不得预占空队阻塞屏障前工作。

### 18.3.2 事件驱动唤醒与有界合并/宽限窗口（`SchedulingTurn.waitForRound`）

在批次接纳并进入宿主后、冻结下一次普通请求前，`waitForRound` 按以下状态转移决策唤醒时机：

```mermaid
stateDiagram-v2
    [*] --> Parked: 批次接纳，尚有 runningCount > 0
    Parked --> WakeImmediate: runningCount == 0\n或 gate != undefined\n或 hasBoundary() == true
    Parked --> CoalesceA: Trigger A：本批出现首个成功终态\nreadyAt = min(firstSuccess + 1200ms, lastTerminal + 250ms)
    Parked --> GraceB: Trigger B：本批仅出现失败终态\nreadyAt = firstFailure + 1500ms
    Parked --> GraceC: Trigger C：本批全在跑但有前批未读终态\nreadyAt = max(startedAt + 2000ms, lastUnseen + 250ms)
    GraceB --> CoalesceA: 宽限期内出现同批成功终态
    CoalesceA --> WakeImmediate: runningCount == 0 或到达 readyAt
    GraceB --> WakeImmediate: runningCount == 0 或到达 readyAt
    GraceC --> WakeImmediate: runningCount == 0 或到达 readyAt
    Parked --> Parked: 无事件且无前批未读（零定时器、零采样驻留）
    WakeImmediate --> [*]
```

- **常量契约与实测伸缩**（可通过内部构造参数在测试中注入假时钟验证）：
  - **未观测到模型时延时**（会话首轮、仅受控模拟）严格使用固定默认值，行为与早期版本逐毫秒一致：
    - `COALESCE_QUIET_MS = 250`：同批终态静默聚拢窗。
    - `COALESCE_MAX_MS = 1_200`：自首个成功终态起的最长聚拢上限，防止慢长尾拖延下游链启动。
    - `ERROR_SIBLING_GRACE_MS = 1_500`：同批局部快失败宽限窗，避免快失败提前打碎健康并行批次。
    - `UNSEEN_GRACE_MS = 2_000`：前批迟到终态合并窗。
  - `CONFIRMATION_MS = 60_000`：无 Turn 截止时的传输确认兜底超时（不随模型时延伸缩）。
- **实测时延自适应（已实现）**：`SchedulingTurn.recordModelLatency()` 以 EMA（0.5/0.5）吸收每次**真实**普通采样的往返耗时；恢复用的已保存回复与被中断的轮次不贡献样本，主对话与每个 child 各自独立估计。存在观测值时四个窗口按比例夹取：

  | 窗口 | 系数 | 夹取区间 |
  |---|---|---|
  | 静默聚拢 `quiet` | 0.20 × 观测值 | 250 – 900 ms |
  | 最长聚拢 `max` | 0.50 × 观测值 | 1 200 – 2 400 ms |
  | 快失败宽限 `error` | 0.60 × 观测值 | 1 500 – 3 000 ms |
  | 未读宽限 `unseen` | 0.60 × 观测值 | 2 000 – 3 500 ms |

  下界即上列默认值，因此慢模型只会放宽、不会收窄；上界保证单个窗口不会无限增长。
- **同类候选后悔回退（已实现）**：`readyToFinish` 只在"因仍有在途工作或模型未见终态"而拒绝时累计 `wastedCandidates`（上限 2），被采纳的工具轮清零。计数非零时 `max`/`quiet` 乘以 `1 + 0.5 × n`，`max` 另加 4 000 ms 硬上限。语义是：模型刚刚证明自己会过早收尾，就应该更耐心地等一批结果一起交付，而不是反复产生被丢弃的纯文本候选。
- **滚动补位多波合并（已实现）**：`runStartedAt` 记录每个 `callRef` 首次进入运行态的时刻，`waitForRound` 记录本批各项首次终态时刻。当本批已有成功终态、且**剩余在途项全部是补位启动或尚未派发**时，唤醒时刻取 `max(静默窗目标, newestRunningStart + 1.25 × 最长已完成耗时 + 50 ms)`，从而把同质的新一波工作与已完成的这一波合并进同一次采样。只要还有 Wave-1 留下的慢尾在跑，该条件即为假、不追加任何延迟——这是 `heterogeneous` / `investigation` 保持早唤醒、而 `multi-wave-equal` 不产生额外轮次的原因。
- **明确不做的事**：不根据工具名或历史耗时猜依赖图，也不因某个工具"看起来慢"就提前或推迟唤醒。分层调度只依据已提交的调度事实（谁在跑、何时开始、何时终态）与实测模型时延。

### 18.3.3 一次原序回执、传输确认屏障与完成门

1. **一次原序回执**：冻结下一次普通请求前，按模型原声明序为每个 `tool_call_id` 写入唯一一条 `role:tool` 消息（已有终态写实际投影；仍在途写 `queued` / `running` ACK 或服务交接回执）。后续迟到终态更新原 `call:<callRef>` 的 `status`、`evidence`、`continuation` 与 `schedule.content`，**绝不产生第二条 `role:tool`**。
2. **1 MiB 恢复收口预检**：写入 `running` 派发标记前预检单批收口字节数；超限直接以 `not-executed / record-too-large` 拒绝，必要时先落盘可配对回执释放预算。
3. **`force_serial` 传输确认屏障**：`F` 落盘终态后进入 `awaiting-send` 并阻塞后项 `C`；冻结与本地发送开始均不放行；仅在承载 `F` 结果的请求收到传输层确认（内置 HTTP adapter 为成功 SSE 响应头）并持久记录确认后，`confirmed()` 才释放 `C`。确认前断线仅重试原冻结请求，输入逐字相同。
4. **零采样完成门与显式 `wait`**：
   - `background_task(action="wait")` 接纳后挂起当前对话采样（`activeWaits > 0`），挂起期间零模型请求；超时为正常回执不终止任务；目标只依赖屏障 `F` 放行时以 `reason: barrier` 配对结束。
   - 模型给出最终文本或 child 调用 `end` 时，若仍有未收敛任务，驱动在 `readyToFinish` 零采样等待收敛；期间若有强制屏障先驱动必需发送，若有模型未见的新终态则按剩余预算携带新材料重采。
5. **提交合并与崩溃形状不变（本轮新增）**：
   - **波次派发合并**：一个初始并行波次内的普通调用先完成授权与实参准备，随后把各自的 `dispatchStarted: true`、队列号、`prepared` 快照与来源合并为**一次** journal 追加；全部逐项复核落盘后才各自调用宿主 `execute()`。任一兄弟调用在合并前被停止或授权阻塞，整波不落盘、零派发。系统工具、后台工具、服务与后续滚动补位仍走原有的逐项派发路径。
   - **终态与原序回执合并**：整批最后一项终态落盘时，若整批都已终态且都还没有 ACK，则把按声明序生成的原序回执与该项终态放进同一次追加，缩短"终态可见但回执未就绪"的窗口。
   - 两处合并都以**预算为前置条件**：先按恢复收口与单行字节复核，超限即回退到逐项/分批写入。因此合并只减少提交次数，不改变崩溃后可见的恢复形状，也不改变 `factRead` 的校验前提。
   - **档位化 ACK**：`overlap` 档的回执只写 `{"status":"running"}` / `{"status":"queued"}`，不携带 `taskId`、`batch_ref` 或 `queue_id`——该档没有控制工具，这些字段无人消费。`control` 档字节不变。冷恢复时按该调用所属原批请求冻结的 v5 档位选择同一种重建方式再逐字节比对，两种形式不会被互相接受。

---

## 18.4 TypeScript 实现指导

> 本节仅面向 `typescript/` 原生 SDK 实现。Rust 与 Python 本轮不实施。

### 18.4.1 模块改动落点与职责边界

| 目标文件 | 改动类型 | 具体职责与实现要点 |
|---|---|---|
| `typescript/src/core/prompts/scheduling/base.md`（新增） | 新增静态资产 | Tier 1 精简基础异步调度提示词（≤80 tokens）：说明并发执行、未完成 ACK、`tool_scheduling_results` 交付与简洁中间回复。使用 `{{limit}}` 占位符由加载器替换。 |
| `typescript/src/core/prompts/scheduling/control.md`（新增） | 新增静态资产 | Tier 2 显式编排补充提示词（≤180 tokens）：仅说明 `queue_id`、`force_serial`、何时使用单次 `wait(mode="any")` 与不轮询原则；**不得重复** `background_task` 的字段列表、类型和 JSON 示例。 |
| [typescript/src/core/prompts/README.md](../../../typescript/src/core/prompts/README.md) | 同步文档 | 登记新增的调度提示词资产与消费方。 |
| [typescript/scripts/check-package.mjs](../../../typescript/scripts/check-package.mjs) | 打包白名单 | 校验 `dist/src/core/prompts/scheduling/{base,control}.md` 随 `.tgz` 完整分发（`package.json` 的 `build` 已整目录复制 `src/core/prompts`）。 |
| [typescript/src/definitions/interactiveChannel.ts](../../../typescript/src/definitions/interactiveChannel.ts) | 配置扩展 | 扩展 `ToolSchedulingConfig`：增加可选 `mode?: 'overlap' | 'control'`（默认 `'control'` 保持既有 `toolScheduling: {}` 语义兼容，同时支持显式 `'overlap'` 轻量异步档）；将 `mode` 纳入通道实现指纹与绑定校验。 |
| [typescript/src/core/tool/schedulingSchema.ts](../../../typescript/src/core/tool/schedulingSchema.ts) | Schema 精简 | 接收 `mode`：`mode === 'overlap'` 时不向业务工具追加 `queue_id` / `force_serial`；`mode === 'control'` 时保留两字段与校验逻辑，但将每工具重复的冗长 `description` 精简为单行短标签（`Optional serial queue 1..N.` / `Optional serial barrier.`）。 |
| [typescript/src/core/tool/schedulingControl.ts](../../../typescript/src/core/tool/schedulingControl.ts) | 单点真相 | 保持现有逐字段 `description` 与结构化 `invalid-arguments` 诊断作为模型学习 `background_task` 的唯一权威位置；在 `mode === 'overlap'` 下不向冻结工具面挂载 `SCHEDULE_CONTROL_TOOL`。 |
| [typescript/src/core/model/scheduleProjection.ts](../../../typescript/src/core/model/scheduleProjection.ts) | **核心升级（v5）** | 1. 新增 `version: 5` 投影格式，支持 `mode: 'overlap' | 'control'` 与**可选 `xml`**（当无在途任务、无屏障、无关键状态变动时省略 `xml`；当 `xml === undefined && results.length === 0` 时，本轮不输出任何动态通知消息，仅保留静态前缀装配标记）。<br>2. 新增 `allSettled?: true`（或紧凑事件标记）：当上一轮曾存在在途任务而本轮随迟到结果全部排空时，告知模型已无剩余在途任务。<br>3. `guidance()` 对 `version === 5` 从 `core/prompts/scheduling/` 读取并按 `mode` 装配静态前缀（一次性拼入 `system` 前缀）；对 `version: undefined | 2 | 3 | 4` **100% 保留原有硬编码文案与重放行为**，确保旧 Journal 零回归。<br>4. `schedulingMessages()` 仅对真实携带通知/结果的锚点调用 `appendProjection`，彻底消除空快照与空历史重放。 |
| [typescript/src/core/tool/schedulingTurn.ts](../../../typescript/src/core/tool/schedulingTurn.ts) | 变动跟踪与 `freeze()` | 在 `SchedulingTurn` 中维护上次已交付/已投影的活动任务集合与状态变动摘要；`freeze()` 构建 `version: 5` 投影时判定本轮是否存在**即时变动或活动项**，无变动且无迟到结果时生成“无动态通知”的轻量投影（保留静态 `limit`/`mode` 用于前缀与工具面）。**本轮补充**：`recordModelLatency()` 记录实测模型时延并缩放四个合并窗；`wastedCandidates` 实现同类候选后悔回退；`runStartedAt` 支持滚动补位多波合并；`freeze()` 对逐字重复的在途通知做差量抑制（仍更新在途集合以保证 `allSettled` 只发一次）。`waitForRound` 的事件驱动与三类有界合并窗口的**默认值**不变。 |
| [typescript/src/core/tool/scheduledBatch.ts](../../../typescript/src/core/tool/scheduledBatch.ts) | 提交合并 | **本轮补充**：`markScheduledDispatchBatch()` 把一个初始并行波次的派发标记合并为一次追加并逐项复核落盘；`commitScheduledTerminal()` 在整批最后一项终态时把原序回执与终态合并进同一次提交；`acknowledge(record, ack, mode)` 按档位产出回执。三者都以预算为前置条件，超限回退到逐项写入。 |
| [typescript/src/core/model/request.ts](../../../typescript/src/core/model/request.ts) | 出站投影协同 | `providerRequest` 按 `scheduling.mode` 调用 `projectSchedulingSchema(visible.tools, scheduling.limit, scheduling.mode)` 与 `schedulingMessages`，并确保静态估算 `estimateProjectedTokens` 精确反映缩减后的出站字节数。 |
| [typescript/src/core/execution/interactive/turn.ts](../../../typescript/src/core/execution/interactive/turn.ts) & [child.ts](../../../typescript/src/core/conversation/delegation/child.ts) | 通道档位接线 | 将 `channel.toolScheduling.mode` 传入 `SchedulingTurn` 与工具面构建（`overlap` 档不挂载 `SCHEDULE_CONTROL_TOOL`，`control` 档保持挂载），child 继承父通道 `toolScheduling.mode` 与 `serialTools` 交集。 |

### 18.4.2 关键实现约束与反例检查清单

编码与 Review 阶段必须逐条核验以下不变量：

1. **旧版冻结请求 100% 字节兼容**：`version` 为 `undefined` / `2` / `3` / `4` 的已有持久化记录经 `readScheduleProjection`、`assertScheduleProjection` 和 `providerRequest` 后输出必须与重构前逐字节一致。
2. **零变动轮次真正零动态消息**：首轮、`serial` 每一轮、`wide-equal` 合并后的次轮、`error-grace` 合并后的次轮，其出站 `payload.messages` 中**不得出现任何 `<tasks .../>` system 消息**，`schedulingHistory` 长度必须为 `0`。
3. **排空跃迁不丢感知**：当第 $k$ 轮曾向模型展示过在途任务（如 `customs_audit` 为 `running`），而第 $k+1$ 轮该任务完成并随 `tool_scheduling_results` 交付且已无其他在途任务时，第 $k+1$ 轮必须带出清晰的“已全部排空 / 无剩余在途任务”信号，防止模型误判仍有任务在跑。
4. **KV-Cache 前缀稳定性**：同一会话内连续多轮请求的 `system` 前缀文本与 `payload.tools` JSON 序列化结果必须**逐字节完全一致**（除非发生了显式的延迟工具准入或阻塞压缩）。
5. **授权与压缩闭环**：在 `version: 5` 投影下，迟到结果、状态变动通知涉及的 `callRef` 均须进入 `origins`；撤权后 `authorizeAnswerSources`、`session.response`、`session.compact`、`recall`、`read_artifact` 全部拒绝访问。
6. **预算与 1 MiB 边界**：`fitScheduleProjection` 与 `estimateProjectedTokens` 在 `xml` 省略时仍正确裁剪 `results` 并满足 `P < B`。

### 18.4.3 验证与回归验收线

实现完成后，在 `typescript/` 下须全部通过以下五级验收（不可省略任一级）：

1. **新增专项单测**：
   - `schedule-projection.test.ts`：覆盖 `version: 5` 静态提示词资产加载、`overlap` vs `control` 工具面差异、零变动轮零注入、在途/跃迁/排空即时通知、v1–v4 历史重放回归、撤权零泄露。
   - `scheduling-schema.test.ts` & `scheduling-control.test.ts`：验证短标签 schema、`overlap` 档不暴露 `queue_id`/`force_serial`/`background_task`、参数剥离与冲突拒绝。
   - `scheduling-turn.test.ts` & `interactive-scheduling.test.ts`：验证单调用 0ms 退化、微批合并、局部失败宽限、全慢零空转、传输确认屏障与 KV-Cache 前缀逐字节一致。
2. **全量 TypeScript 回归**：`cd typescript && npm test` 全量通过（0 失败）。
3. **分发包源码外消费验收**：`cd typescript && npm run test:package` 通过，确认新 `core/prompts/scheduling/*.md` 资产打入 `.tgz` 且 ESM 运行时与 `tsc --strict` 全通过。
4. **多拓扑受控 + 真实模型基准对比**：运行 [probe-scheduling-benchmark.mjs](../../../typescript/scripts/probe-scheduling-benchmark.mjs)（`--self-test`、`--mode simulated --scenario all` 及 `--mode live` 对比 `react` / `batch` / `async8(control)` / `async8(overlap)`），量化核对：
   - 固定输入 token 税较 v4 显著下降（目标：`overlap` 档降幅 ≥75%，`control` 档降幅 ≥50%）；
   - `serial` / `wide-equal` / `error-grace` / `all-slow` 零退化、零空转；
   - `heterogeneous` 与含慢审计 `investigation` 保持重叠收益且 `controlErrors === 0`。
5. **OpenSpec 严格校验**：在仓库根目录与 `typescript/` 目录执行 `openspec validate --all --strict --no-interactive` 全部通过。
