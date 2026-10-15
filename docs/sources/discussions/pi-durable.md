# Pi Durable 原始讨论摘录与演进

整理日期：2026-10-15。保留用户与助手的可访问原文，不把历史建议当最终产品决定。时间保留 UTC；北京时间为 UTC+08。

## 来源完整性

[原始 ChatGPT 会话](https://chatgpt.com/c/6acc4f20-ff48-83ee-9bf1-3a750137082f) 的三条用户消息可完整读取，三条助手长回复读取接口未返回正文，下面明确留缺，不伪造逐字稿。本房间后续讨论则有完整正文。另有单独交付的 [54 KB 历史分析报告](../../archive/reports/2026-10-12-pi-durable-grow-report.md)，保留原文件作为历史快照。

## A. 初始研究请求

### 2026-10-12T03:08:17.353000Z · user

来源：[原消息](https://chatgpt.com/c/6acc4f20-ff48-83ee-9bf1-3a750137082f?messageId=b4e78a7d-9d10-4d2b-82b3-1e7be93edebf)

[https://earendil.com/posts/pi-durable/](https://earendil.com/posts/pi-durable/) 分析解释这个pi-durable

### 2026-10-12T03:08:29.236816Z · assistant

来源：[原消息](https://chatgpt.com/c/6acc4f20-ff48-83ee-9bf1-3a750137082f?messageId=dbf5eb53-7f6b-4fc7-8524-5c083f16051d)

[助手长回复正文不可读取；此处不重建。]

### 2026-10-12T03:37:57.783000Z · user

来源：[原消息](https://chatgpt.com/c/6acc4f20-ff48-83ee-9bf1-3a750137082f?messageId=caa29198-46ff-41df-bb07-7523c8b6bab1)

[https://github.com/earendil-works/pi/tree/main/packages/durable](https://github.com/earendil-works/pi/tree/main/packages/durable) 代码在这里

### 2026-10-12T03:38:10.450547Z · assistant

来源：[原消息](https://chatgpt.com/c/6acc4f20-ff48-83ee-9bf1-3a750137082f?messageId=31a83541-7b4b-4ec0-b31a-f20107b5c603)

[助手长回复正文不可读取；此处不重建。]

### 2026-10-12T07:08:34.214000Z · user

来源：[原消息](https://chatgpt.com/c/6acc4f20-ff48-83ee-9bf1-3a750137082f?messageId=fda4f972-f1ef-4a9d-bebf-ab9074f48593)

继续基于代码仓库分析

### 2026-10-12T07:09:26.355641Z · assistant

来源：[原消息](https://chatgpt.com/c/6acc4f20-ff48-83ee-9bf1-3a750137082f?messageId=078ca8fc-6e00-4532-86d1-5d35fd4dc033)

[助手长回复正文不可读取；此处不重建。]

## B. 在 Grow 对照讨论中的追问与回答

以下来自同一用户与助手的后续房间对话；message ID 为可核对来源标识，不构造未经验证的消息 URL。

### 2026-10-12T06:45:03.579403+00:00 · user

来源消息：`Sentinel_68c4e822a67c819188b5d96d2ff96aa0`

[分析Pi Durable架构](chatgpt-conversation://6acc4f20-ff48-83ee-9bf1-3a750137082f) 也分析一下这个，看看哪些思路我们可以借鉴

### 2026-10-12T06:45:26.608998+00:00 · aeon

来源消息：`Sentinel_62c0ac2d5adc81919fe7807c678f826a`

我会接着那段 Pi Durable 的讨论，结合源码和 Grow 现有架构做对照，重点看可恢复执行、任务依赖、原子状态提交和 Code Mode 重放，筛出真正值得借鉴的部分。

### 2026-10-12T07:15:28.971168+00:00 · aeon

来源消息：`Sentinel_fe2abf11440c8191968545fa8530ef2e`

结论：值得借鉴，但真正适合 Grow 的增量主要是“恢复契约、取消意图持久化、执行语义版本校验”。不建议把 Pi Durable 整套搬过来。Grow 已有 journal、后台压缩和持久提交机制，部分边界比 Pi 更严格。

这次云端对照固定在 Pi 42705224、Grow 7b7d56ab，按公开提交分析，不把你本地未提交改动算成已发布能力。

1. 最优先：给 Workflow 增加“执行语义兼容性”检查

Grow 已冻结脚本和参数，校验操作顺序、类型与参数 hash，并复用原 operation_id；缺口候选是升级后的执行语义。

例如同一脚本、同一日志，升级 Rhai 或修改 host API 后，类型转换、默认行为发生变化，文件格式仍能读取，并不代表可以安全继续。

Pi 在恢复前检查 module version 与 VM fingerprint。Grow 可以沿现有 manifest／恢复入口补执行契约版本，覆盖 Rhai 配置、host API 和 JSON↔Rhai 转换语义。不兼容就阻止新的 host 调用，明确提示不能恢复。这项侵入性较小，也不需要另建 journal。
[Pi 的恢复兼容性检查](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/codemode/codemode.ts#L607-L634)

2. 借鉴恢复分类，不默认“崩了就重跑”

Pi 把工作拆成可持久化阶段，并要求工具原定义与当前定义都声明 replay-safe，才允许中断后重跑。

Grow 应明确区分四种行为：恢复已接纳输入、复用已完成结果、重跑明确安全阶段、保留未知结果等待对账。现有 HumanIntent、Rhai、子 Agent 和普通工具已经各有策略，先统一描述和故障测试，别为了统一而重写成一个通用调度器。

尤其是外部操作：远端成功、本地 Completed 未落盘，不能推导成“没执行”。需要远端幂等键、查询对账，或者明确保持 outcome_unknown。Pi 的 journal 同样不能消除这个窗口。
[Pi 的工具恢复闸门](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/harness/tool.ts#L151-L185)

3. 扩大自动恢复前，先持久化取消意图

Pi 区分“归谁管理”和“在等谁的结果”：等待某个任务，不等于有权取消它。取消时先保存 abortRequested，再发运行时信号；重启后继续传播取消。

Grow 已有 coordinator、取消 barrier 和 Goal／Workflow 作用域。值得补的是：取消意图携带具体 child IDs、generation／revision，落盘后才发信号；重启先处理取消，再允许恢复执行。

这不是已证实的当前缺陷。Grow 目前冷恢复不会随便重跑普通子任务；它更像是以后扩大自动恢复的前置条件。也不能照搬 Pi 的 background 语义，否则可能改变 Grow 用户点 Stop 的效果。
[Pi 先持久化取消](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/harness/scheduler.ts#L332-L365)

4. 后台压缩只考虑一个小增量

Grow 已有后台计算、冻结输入、安全提交边界和迟到结果校验，不需要重新引入“后台压缩”。可考虑的是：摘要已经算完、尚未发布时进程退出，重启后能否复用这个候选，减少重复计算。

仍必须保留 Grow 对原文范围、控制状态和模型配置的严格校验。Pi 的规范甚至允许摘要期间部分 application edit 被旧摘要覆盖，这个行为不适合照搬。该项先看摘要成本和重启频率，优先级低于前面三项。
[Pi 明示的压缩编辑边界](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/docs/spec.md#L2349-L2366)

不建议跟的部分：
- 通用 Documents 存储系统：Grow 已有 Timeline 单一事实、原子 ControlEvent、持久 ACK 后推进及可重建投影
- 整套异步 JS 重放 VM：Pi 要记录 Promise 完成顺序；Grow 当前 Rhai 的固定顺序并行收集没有同样的需求
- 直接替换存储：Pi 默认 SQLite／JSONL 对断电持久性有明确限制，不能因名字叫 Durable 就认为比 Grow 更可靠

我的排序是：执行语义版本校验 → 恢复与副作用契约/故障测试 → 自动恢复所需的持久取消 → 条件性摘要候选恢复。暂不自动立项。最终结论基于云端源码与现有测试代码阅读，本轮云端没有执行测试；此前本机测试数量不作为这份结论的验证依据。

### 2026-10-12T07:19:16.503891+00:00 · user

来源消息：`Sentinel_6e7e07060d2481919fe2b5a7fd6f9815`

没到具体的点上，比如pi的plan，Durable Document，主agent和subagent或者Task的控制关系

### 2026-10-12T07:19:25.705862+00:00 · aeon

来源消息：`Sentinel_e8f823a8b0a08191aefe4b1248e1f622`

对，上一版偏到了恢复可靠性，没展开你要看的具体抽象。这次聚焦三件事：Pi 的 Plan 到底怎么建模、Durable Document 怎么读写和随会话分叉，以及主 Agent／子 Agent／Task 之间谁创建、谁等待、谁能控制和取消。再逐项对照 Grow，不再泛谈持久化。

### 2026-10-12T07:25:31.492302+00:00 · aeon

来源消息：`Sentinel_0d54efd8a230819183f567784b684d4a`

这次落到具体抽象上看，我要修正上一版的重点：Durable Document 值得认真借鉴，它带来的不只是可靠落盘，而是让“计划、进度、任务结果”等工作状态成为程序、模型和 UI 都能读取的结构化对象。

1. Pi 的 Plan，实际是什么？

Pi Durable 的官方 plan-mode 示例很小：
- 定义一个属于 conversation 的 PlanDoc，内容只有 steps: string[]
- 进入计划模式时，仅开放读取代码和 submit_plan 两类工具
- Agent 调 submit_plan，把步骤写入 Doc，然后结束本轮运行
- 宿主读取计划供用户查看；随后恢复普通工具，再提交“Go ahead”启动后续工作

因此，这里的核心是“配置切换＋结构化计划文档＋明确结束规划阶段”，不是内建的审批执行状态机。这个 PlanDoc 没有步骤状态、负责人、依赖或批准版本。[Durable Plan 示例](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/examples/27-plan-mode.ts)

同仓库的普通 coding-agent 还另有更丰富的 plan-mode 扩展示例，包括待办状态、执行选择和完成标记；不能把它与 Durable 示例拼成一个已经实现的完整系统。

对 Grow 真正值得借鉴的是：计划不只是一篇供人批准的 Markdown，还可以配一份可查询的结构化执行状态。

建议分成两层：
- 计划正文：继续用 Grow 不可变 artifact、revision/hash 和审批机制，回答“批准做什么”
- 计划进度：记录 step_id、状态、关联 task、结果引用，回答“现在做到哪、谁在做、结果在哪里”

步骤完成只更新进度，不修改已批准正文的 hash。改变工作范围才生成新计划版本、重新审批。这样主 Agent 能查询哪些步骤被阻塞，UI 也能展示准确进度，不必从聊天文本重新提取。

这里的进度对象是我的 Grow 适配建议，不是声称 Pi 的 PlanDoc 示例已经包含这些字段。

### 2026-10-12T07:26:00.423752+00:00 · aeon

来源消息：`Sentinel_d1379a030d1081919f1b11fef572f2f7`

2. Durable Document：把“工作状态”从聊天记录里独立出来

它不是 Markdown 文件，也不是向量记忆库，而是挂在 session、conversation 或 task 上的有类型 JSON 状态。比如计划步骤、当前调查结论、子任务索引、执行进度。

它有几个具体能力：
- 类型与版本：通过 kind、version 定义文档种类和数据版本
- 事务读写：在 commit 中取得可编辑副本，字段修改随事务提交；可以和对应 transcript entry 一起提交
- 历史读取：latest 只需最新状态；rewindable 支持查询“写到某条消息时，文档是什么样”
- 分叉策略：initial 从初始值开始；current 取分叉当时最新值；asOf 取历史分叉点对应的值

例如主会话先有计划 v1，后来改成 v2。用户从 v1 所在的旧消息开一个分支，asOf 可以让新分支拿到当时的计划，而不是错误继承今天的 v2。这比“只复制聊天文本，然后让模型猜当时进度”明确得多。[文档读写与历史示例](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/examples/01-documents.ts)

但有两个重要限定：
- 写入 Doc 不会自动进入模型上下文。扩展要明确把需要的字段投影到 prompt section，或提供查询工具。
- 自定义 Doc 不会自动出现在 UI。界面要通过 snapshot／watchDoc 等接口订阅它。

因此，它提供的是“同一个状态对象，按需供工具、模型和 UI 使用”的机制，而不是自动共享一切。多 Agent 如何更新同一计划、谁能改哪些字段，也仍由应用定义。

对 Grow，我现在更倾向于借鉴一个轻量的“结构化工作对象”层：
- 计划正文仍负责审批；结构化状态负责进度、依赖和 task/result 引用
- 主 Agent 通过工具查询和更新，UI 读取同源投影
- 子 Agent 返回步骤结果，由持有计划的 owner 校验并更新，避免几个子 Agent 直接覆盖整份计划
- 会话分叉时，明确工作对象复制什么、不复制什么；历史进度可以继承，但不能把活跃 task ID 当作新分支也拥有的任务

这比我上一版笼统说“不搬 Doc 系统”更准确：存储和事实源不必重建，但这个面向 Agent 的结构化工作状态抽象，很值得借。

### 2026-10-12T07:26:49.354059+00:00 · aeon

来源消息：`Sentinel_06f3d3e661a88191a1fc1c4ac8be3df5`

3. 主 Agent、子 Agent、Task：Pi 把“会话”“工作”“控制关系”拆开了

先分清对象：
- Conversation：独立的历史与会话状态
- Agent：这个会话使用的模型、工具、提示词等配置
- Task：真正运行的工作单元，可以是一次模型生成、工具调用、压缩或应用自定义流程，不一定使用 LLM
- Subagent：应用创建的另一条 Conversation，它内部还会产生很多 Task

所以 Task 不等于子 Agent，也不天然等于计划中的一个步骤。Pi 没有内置一个负责分工的 MainAgentManager；主 Agent 能怎么分派，取决于应用给它什么工具。

前台子 Agent 示例的实际流程是：主模型调用 subagent 工具 → 本次工具 Task 创建并拥有 child conversation → 配置子模型和工具 → 向子会话提交任务并等待 → 把子会话答案作为工具结果返回主模型。取消这个工具 Task，会沿所有权关系取消子会话的工作。[前台子 Agent 完整实现](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/examples/22-subagent-foreground.ts#L45-L73)

最值得借鉴的是三种关系分离：

① ownership：谁负责谁的生命周期
决定取消传播、父工作结束时是否必须等子工作收尾。

② waiting.on：当前阶段在等待谁
可以拥有 A/B/C，但先只等 A/B；A/B 结束后就能进入集成阶段。也可以等待并不由自己拥有的任务。

③ 控制权限：谁能给谁发消息、改变配置、停止执行
这是暴露的工具/API 和授权策略决定的，不能因为“等待它”就获得取消权，也不能把 owner 树直接当权限树。Grow 的通信授权和 Goal／Workflow 作用域应继续保留。

这里有一个容易漏掉的语义：父 Task 只等 A/B 后继续工作，不代表它可以结束时丢下 C。若 C 仍是普通 owned 工作，父提交完成会进入 completing，等 C 收尾后才真正 terminal。也就是“父已决定完成”和“整棵工作树已结束”分开。[等待与收尾规则](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/docs/spec.md#L2156-L2243)

用你的主从 Agent 场景举例：

主 Agent 派 A 查后端、B 查前端、C 监测 CI。
- A/B 是本轮必须拿到的结果，主等待两者后集成
- C 要跨越本轮继续运行，就放在显式后台生命周期中，而不是仅让主“不 await C”
- A 失败是否取消 B，要由编排策略决定。Pi 默认一轮工具是 allSettled，A 失败不会自动停 B；自定义 coordinator Task 才能选择 failFast
- 用户改计划，不会自动广播到 A/B/C。应用需要向相关子会话发送更新，并定义旧结果是否还有效
- C 如何报告，由独立 Reporter Task 负责：等子结果，再向主会话投递后续输入。它不是依赖主 Agent 一直阻塞等着

后台示例还把“长期子会话的归属”和“每次发送/回报”分成 Anchor 与 Reporter。这种拆法有价值：子 Agent 可以长期存在，主 Agent 可以多次给它工作，每次交互有独立结果和状态，而不必反复新建子 Agent。[后台子 Agent 示例](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/examples/23-subagent-background.ts)

不过不能直接复制 Stop 行为：Pi 普通 abort 不停止后台工作，示例里的后台报告甚至可能在 Stop 后重新唤醒主 Agent。Grow 应明确“停止当前前台”“停止本次目标全部工作”“暂停后台回报”的区别，保留既有迟到任务与结果处理。

落到 Grow，我会重新排序为：
1. 结构化计划进度对象：把步骤、依赖、task 和结果关联起来，让主 Agent 与 UI 共享可查询状态
2. 控制关系显式化：区分生命周期归属、结果等待、通信/取消权限；支持等子集、分阶段汇总，明确 completing 的收尾语义
3. 长期子 Agent 的多次交互：将子会话生命周期与单次任务投递/结果回报分开；先对照 Grow 已有能力补差异
4. 为这些能力补恢复与取消保证，作为底层正确性条件

这才是 Pi 对 Grow 更有启发的地方：不是多加一个持久化框架，而是让“计划描述什么、状态存在哪里、谁执行、谁等谁、谁能停谁”成为明确、可操作的模型。

## C. 结论演进（整理者摘要）

早期回答侧重恢复、取消和语义版本；用户随后要求落到 Plan、Document、主从 Agent / Task 控制。后续回答把结构化工作对象与控制关系提升为重点。这是分析重点的修正，不能把早期“不搬 Doc 系统”单独引用为永久否决，也不能把后续建议写成已批准的 Solaris 需求。
