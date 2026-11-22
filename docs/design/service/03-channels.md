# 3. Channel 定义

本章定义四类业务通道（`generation`、`workflow`、`interactive`、`loop`）的装配结构、SDK 执行接口、分阶段调查规划设计、四个典型业务场景的落地方式，以及固定间隔 `loop` 的调度与恢复规则。

- **当前已实现范围（v0.2.0）**：四类通道的完整生命周期、工具三级过滤、workflow 稳定 `key` 直接请求（含同 key 在途唯一约束）与单轮调查子对话（含同阶段多 key 并行调查与必备 `end` 工具）、workflow 通道级期限（`deadlineMs`）、已提交工具事实读取、`interactive` 多模式输入（`followUp`/`steer`/`interruptAndSend`）与 `loop` 固定间隔调度均已在三语言交付。
- **后续阶段目标设计**：由总控规划模型产生产生阶段列表并在运行中按 `planChange` 动态增删阶段的声明式模板（`plannedInvestigation`，§3.2）仍属后续设计，当前宿主可直接通过 `advance(checkpoint, context)` 编码固定或条件分支流程。

## 3.1 四类 channel 与 SDK 入口

| 通道类型 | 核心执行结构 | 输入接纳与输出交付 |
|---|---|---|
| `generation` | 单次无工具模型请求 + `readOutput` 校验，不创建 `Conversation` 或 `Turn` | 每个会话接纳唯一一条外部输入；仅在完整输出通过校验落盘后交付结果 |
| `workflow` | 宿主程序通过持久化 `checkpoint` 驱动 `initial` 与 `advance`，按阶段发起直接请求或创建单轮调查 `Conversation` | 接纳一条初始输入（`rewind` 后支持新 `requestId` 显式续行）；公开阶段进度与校验后的最终结果 |
| `interactive` | 维护持续的主 `Conversation`，支持多轮 `followUp`、同轮 `steer` 补充与 `interruptAndSend` 打断重发 | 公开当前分支消息历史、流式 `text`/`reasoning` 预览、工具活动与每轮结构化输出 |
| `loop` | 在同一会话内维护固定间隔调度器，每次触发生成一条独立 `Submission` 并执行一轮完整 `workflow` | 首次外部输入启动调度，后续轮次由运行时自动按节拍接纳；轮次不重叠、错过不补跑、不自动串联历史上下文 |

### 对话配置与工具选择

通道与对话的工具权限遵循确定性的集合交集规则：

| 配置位置 | 职责与权限边界 |
|---|---|
| `server.registeredTools` | 全局登记本机工具与远端 MCP 工具的定义、来源规则与执行函数；仅登记不代表向通道开放 |
| `channel.tools` | 声明当前通道允许使用的用户工具上限（省略时默认无用户工具）；`read_artifact` 需在此显式启用 |
| `conversation.tools` | 具体对话选用的工具集：省略时继承 `channel.tools`；传入 `[]` 时禁用全部用户工具；传入列表时与 `channel.tools` 求交集 |
| `execute.configurations` | `workflow` / `loop` 中供宿主代码按 `configurationKey` 选用的具名 `ConversationConfig` 映射表 |
| `interactive.conversation` | `interactive` 主对话使用的 `ConversationConfig` |
| `delegation.targets` | 允许模型通过 `conversation_create` 动态创建的子对话候选配置映射表（与 `execute.configurations` 命名空间独立） |

每个 `ConversationConfig` 包含 `model`（完整 `providerId/modelId`）、`instructions`、可选 `sampling`、可选 `context`（`headroomTokens`、`keepRecentTokens`）与可选 `tools`。调查及委派目标声明 `end` 输出 Schema。interactive 主对话使用[最终助手回复](../runtime/05-conversations.md#512-最终回答与配对完整性)完成。通道级固定知识通过 `channel.knowledge` 提供，允许会话内选择的技能目录与调用预算通过 `channel.configuration` 声明。

### Workflow 与 Loop 的程序控制接口

在 `workflow` 与 `loop` 通道中，宿主提供 `initial(input)`、`advance(checkpoint, context)` 以及可选的同步进度投影函数 `progress(checkpoint)`：

- `initial(input)` 在首次接纳输入（或接纳新轮次）时根据解析后的输入生成初始 `checkpoint`，并与接纳记录同批持久化；进程恢复时直接从已保存的 `checkpoint` 进入 `advance`，绝不重复执行 `parseInput` 或 `initial`。
- `advance(checkpoint, context)` 接收当前检查点快照与受控执行上下文 `context`，可使用以下原语推进工作：

| `context` 方法 | 行为语义与幂等边界 |
|---|---|
| `request(key, configurationKey, material, options?)` | 发起或读取一次无工具的直接模型请求。稳定 `key` 在当前输入内唯一绑定配置与材料；已完成时直接返回缓存响应，同一 `key` 禁止并发发起第二个在途调用 |
| `investigate(key, configurationKey, material, deadlineAt?)` | 创建或读取一个拥有独立上下文与工具循环的单 `Turn` 调查 `Conversation`。调查对话必须通过内置 `end` 工具提交符合 `end` Schema 的结构化候选；若模型未调工具直接停止，运行时在剩余额度内自动追加纠正提示要求补调 `end` |
| `toolFacts(query)` / `readToolValue(query)` | 按调查引用与稳定提交边界分页只读查询已闭合工具调用的事实记录（状态、参数与结果摘要），或按 UTF-8 字节边界分段读取大体积参数与原始证据 |
| `save(checkpoint)` | 在当前步发起的请求与调查全部闭合收尾后，原子保存新 `checkpoint`（及 `progress(checkpoint)` 生成的公开进度快照），驱动工作流进入下一阶段 |
| `finish(candidate)` | 在所有子工作闭合收尾后，使用通道 `readOutput` 校验 `candidate` 并原子提交当前业务输入的 `completed` 终态 |

宿主可在单次 `advance` 中并发发起多个不同稳定 `key` 的 `investigate` 或 `request` 并通过 `Promise.all` / `asyncio.gather` / `tokio::join!` 等待它们全部返回；运行时在单会话串行队列内按 `key` 合并状态，待全部并发子调查收尾后再执行 `save` 或 `finish`。此外，`workflow` 通道定义支持声明通道级 `deadlineMs`，在未显式传入输入级截止时间时自动为每次执行绑定总时限。

## 3.2 计划驱动的分阶段调查（后续扩展设计）

> **状态说明**：本节描述在 `advance` 原语之上构建“总控规划器生成阶段计划 + 阶段调查返回 `planChange` 动态增删后续阶段”的高层模板（`plannedInvestigation`）。当前 `v0.2.0` 已交付底层的多阶段 `checkpoint`、稳定 `key` 调查、受监督子委派与工具事实核验原语；动态计划修订模板留作后续扩展（见 [PRD W-06](../../prd/workflow.md)）。

在分阶段调查模式中，复杂研判任务被拆解为“规划（Planner）→ 逐阶段专项取证（Stage Investigation）→ 汇总报告（Reporter）”三个层次：

1. **阶段隔离上下文**：每个调查阶段只接收当前阶段的目标与必要前序结论摘要，在各自独立的 `Conversation` 中执行高频工具查询，仅将经过核实的阶段结论（`StageResult`）与关键证据引用写回会话 `checkpoint`，避免第一阶段的海量原始日志撑爆后续阶段的上下文窗口。
2. **受控动态计划修订（`planChange`）**：当某个阶段取证发现新线索（如确认横向移动涉及新主机）需要追加后续调查阶段时，子调查仅在 `end` 结构中提交修订建议；由总控流程在阶段边界校验总阶段数上限（`maxStages`）、修订次数上限（`maxPlanRevisions`）且不触碰已完成阶段前缀后，与新 `checkpoint` 同批原子提交。

## 3.3 固定流程与 SDK 使用方式

在绝大多数生产场景（如标准化的告警富化或三步研判流水线）中，调查阶段顺序由业务逻辑确定，无需额外调用规划模型动态生成阶段表。业务开发者直接使用 `workflow` 通道的 `initial` 与 `advance` 编写类型安全的阶段状态机：

1. `initial(input)` 返回 `{ stage: "enrich", alertId: input.alertId }`；
2. `advance` 在 `stage === "enrich"` 时调用 `context.investigate("enrich-host", "enricher", ...)`，读取返回的候选与 `context.toolFacts(...)` 核验关键取证工具确已成功执行后，调用 `context.save({ stage: "verdict", enrichment })`；
3. `advance` 在 `stage === "verdict"` 时调用 `context.request("final-verdict", "analyst", ...)` 生成最终研判结构体，最后调用 `context.finish(verdict)` 完成整单交付。

这种模式将确定性的阶段流转、证据门槛校验交给宿主代码，而将灵活的多步工具查询与归纳交给阶段调查对话，兼顾了工程可控性与调查深度。

## 3.4 四个场景如何落地

下表总结四个典型业务场景如何映射到四类通道配置：

| 业务场景 | 通道类型 | 关键配置与执行特征 |
|---|---|---|
| 自然语言转 SQL（NL2SQL） | `generation` | 无用户工具；固定知识注入表结构说明；`readOutput` 校验单条只读 `SELECT` 语法与表名白名单，不合格直接报错 |
| 告警研判工作流 | `workflow` | 配置资产、日志、情报等只读查询工具及调查 `end` Schema；`advance` 分阶段取证并核对 `toolFacts`，最后汇总结构化研判报告 |
| 交互式威胁狩猎 | `interactive` | 配置主对话查询工具与可选 `delegation` 子调查；开启 `followUp`、`steer`、`interruptAndSend` 与空闲安全点 `rewind` |
| 周期性安全巡检 | `loop` | 复用 `workflow` 阶段执行器并配置固定 `intervalMs`；首轮输入锚定巡检范围，各轮独立取证并归档单轮报告 |

## 3.5 固定间隔 loop

`loop` 通道用于在同一持久会话内按固定时间间隔周而复始地执行一项确定性 `workflow`，其调度与生命周期遵循以下严格契约（公开规格见 [loop-channel](../../../openspec/specs/loop-channel/spec.md)）：

### 1. 首次接纳锚点与非重叠节拍

- **启动与首轮立即执行**：会话创建后初始处于 `idle` 状态，不自动触发任何工作。调用方首次调用 `submit` 提交业务输入时，运行时在同一提交批次中冻结该输入内容作为长期调度的固定模板、记录首次接纳时间戳作为调度锚点（`anchor`）、立即接纳并启动第 1 轮执行，并将下一次计划触发时间设为 `nextAt = anchor + intervalMs`。启动后，`loop` 会话拒绝接纳第二个外部 `submit` 输入。
- **固定节拍与漏点跳过**：每当一轮执行进入终态（`completed`、`failed` 或仅针对当前轮的 `cancelled`）并完成收尾后，调度器根据当前时间 `now` 与初始锚点计算未来的下一个触发点：
  $$\text{nextAt} = \text{anchor} + k \times \text{intervalMs} \quad (\text{取满足 } \text{nextAt} > \text{now} \text{ 的最小正整数 } k)$$
  若某一轮执行耗时较长或服务曾停机，导致跨过了中间一个或多个计划时间点，被跨过的历史时间点一律跳过，绝不排队补跑或并发启动重叠轮次。
- **轮次上下文隔离**：每次定时触发时，调度器在同一提交批次中创建一条带有内部唯一 `requestId`、记录计划时间 `scheduledAt` 与本轮 `deadlineAt` 的新 `Submission` 及初始 `workflow` 检查点。每一轮均从干净的初始上下文开始执行，不自动拼接上一轮的对话历史。

### 2. 权限、双粒度取消与显式恢复

- **逐轮权限复核**：定时调度不持有永久免检票据。每次到达 `nextAt` 准备接纳新轮次时，运行时重新调用宿主 `authorize` 核对当前主体的 `execute` 权限；若权限被拒或未知，调度器暂停触发并将 `loop.status` 置为 `blocked`，待宿主修复后通过显式 `recover` 恢复。
- **双粒度取消（`scope`）**：
  - `scope: "session"`（默认）：持久化停止整个 `loop` 调度（将 `loop.status` 收尾为 `stopped`），即使当前处于两轮之间的 `waiting` 空闲期或尚未首次提交也立即生效；若当前有在途轮次，同时取消该轮并等待有限收尾。停止后不再触发任何未来轮次。
  - `scope: "current-turn"`：仅取消当前正在运行的这一轮 `Submission` 并等待其收尾，长期调度保持有效，收尾后继续等待下一个未来 `nextAt` 触发点（若当前无活动轮次则返回 `nothing-to-cancel`）。
- **状态投影与恢复**：会话视图中的 `loop` 字段实时投影 `{status, intervalMs, nextAt?, reason?}`（其中 `status` 取值为 `idle`、`waiting`、`working`、`blocked`、`stopping`、`stopped`）。进程重启后显式调用 `recover` 时，先处理已保存的停止决定与当前活动轮的到期收尾，再恢复未完结的活动轮或重新挂载指向未来 `nextAt` 的定时器。
