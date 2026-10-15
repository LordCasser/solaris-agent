# Pi Durable 与 Grow 架构对照

日期：2026-10-12

## 核心结论

Pi 对 Grow 最值得借鉴的产品抽象，是把“计划内容、工作进度、执行主体、等待关系”明确拆开，再让工具、模型与 UI 读取同一份结构化状态。恢复、journal 和原子提交是这套体验的支撑，不应成为比较的全部。

具体建议是：保留 Grow 已有的不可变批准计划，增加一层很小的 PlanProgress；让每个批准步骤关联执行中的 Task 或子 Agent、阻塞原因和结果证据；主 Agent 继续负责业务验收。再把 ownership、waiting 和控制权限分别表达清楚，区分长期存在的 child conversation 与一次性的投递、等待、报告工作。

这不是用 Pi 的 Plan 示例替换 Grow。Grow 已有更完整的计划审批、Coordinator、通信权限、Goal 和 Rhai Workflow。应借 Pi 的结构化工作状态和组合方式，把已有能力接成一致的产品闭环。

建议排序：

1. **先做一个 Plan 工作状态最小闭环。** 不改批准内容，单独记录步骤身份、当前进度、执行引用与证据，由工具、模型、UI 同源读取。
2. **明确主子 Agent 与 Task 控制语义。** 区分谁负责谁、正在等谁、谁被允许操作谁；区分 child 的长期身份与单次 reporter。
3. **让工作状态具有历史语义。** rewind/fork 使用相同 Timeline cutoff，旧 Task 引用保留为证据，不让分支冒充拥有旧任务。
4. **最后补对应的可靠性支撑。** 执行契约指纹、取消意图持久化、跨账本对账、压缩候选恢复，按具体产品需求取舍。

## 分析范围与验证边界

起点是 [Pi Durable 文章](https://earendil.com/posts/pi-durable/)，结论以以下固定源码版本为准：

- Pi：`4270522473e677ddba7b093caa0064a3df51d459`，提交于 2026-10-12。
- Grow：`7b7d56ab98a686223bc659567c79c1363729cd66`，提交于 2026-10-03。

本次为云端公开源码的只读静态核查，未访问用户 Mac，未修改仓库，未执行代码或测试。测试链接表示阅读了现有测试，不代表本次运行通过。文中明确区分源码已有能力与建议组合；建议不等于已完成实施或已建立项目。

前半部分解释 Plan、Durable Document、主子 Agent 与 Task 控制，以及如何融入 Grow。后半部分保留恢复、原子提交、Code Mode journal、后台压缩的技术审计。Memory、统一 Dock、模型窗口选择和 Remote 落地不在建议范围；已另立项的 MCP 多轮与计划保留不重复展开。

## 一 Pi 的 Plan 到底是什么

### Durable 计划模式是应用示例

Durable 的 `27-plan-mode.ts` 定义了一个 PlanDoc，内容只有 `{ steps: string[] }`：

- kind 为 `app.plan`，version 为 1。
- scope 为 conversation。
- history 为 rewindable，fork 为 asOf。
- 初始 steps 为空数组。

`app.plan` 是示例应用起的名字，不是内核保留的计划类型。这个 Doc 没有计划 ID、步骤 ID、pending/running/done、批准人、approved revision、完成证据或计划执行器。

模型调用 `submit_plan` 后，工具通过 commit 覆盖 steps，返回“Plan submitted”，并要求结束当次 run。它表示提交计划数据，不代表批准。host 另行把会话配置成只提供 read 和 submit_plan，附加只读规划指令；离开模式时再恢复默认工具并投递“Go ahead”。示例没有实现审批 UI、审批身份或审批结果持久化。

[Durable 计划模式完整实现](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/examples/27-plan-mode.ts#L28-L110)

### coding-agent 的 Plan extension 是另一套示例

Pi 仓库还有 `coding-agent/examples/extensions/plan-mode`。它保存 enabled、executing、todos 和进入计划模式前的工具集合，解析模型回复中的编号计划；UI 提供 Execute、Stay、Refine；模型用 `[DONE:n]` 标记完成，插件更新进度 widget，再通过 session entry 保存状态。

这是更完整的计划交互范例，但仍是 coding-agent extension。它不是 Durable 内建的审批执行引擎，也不是基于 PlanDoc 的实现。工具限制主要是禁用内建 edit/write、对 bash 作命令匹配，不能当作通用权限沙箱。

- [coding-agent 状态、工具切换和保存](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/coding-agent/examples/extensions/plan-mode/index.ts#L21-L138)
- [模型投影与 UI 执行选择](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/coding-agent/examples/extensions/plan-mode/index.ts#L200-L337)
- [todo 与完成标记解析](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/coding-agent/examples/extensions/plan-mode/utils.ts#L103-L167)

### Grow 的批准计划应当保留

Grow 已有 Drafting、AwaitingApproval、Executing、Amending，以及 Submit、Amend、Complete、Cancel；批准绑定不可变 artifact hash 与 revision，检查过期决策，按 phase 生成模型上下文。主 Agent 对完整计划负责，子 Agent 只能补充有界研究；实质变更必须走 amendment。

因此，用 Pi 的 steps 数组或 `[DONE:n]` 文本标记替换 Grow Plan 会丢失已有契约。值得借鉴的是批准之后的结构化执行进度，不是降低审批模型。

- [Grow Plan 状态](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/behavior.rs#L102-L181)
- [Grow 批准与修订](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/behavior.rs#L592-L708)
- [Grow 不可变计划文件](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/behavior.rs#L947-L993)
- [Grow 提交后打开审批](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/actor/tool/preparation.rs#L1116-L1185)

## 二 Durable Document 是结构化工作状态

### 它把存储状态与聊天文本分开

Document 是可寻址、有版本的 JSON object，由 `defineDoc<T>` 返回 typed token，包含 kind、version、initial，可选择 migrate 和 checkpointWhen。`defineDocFamily` 再用 key 区分同类的多个成员。

它的价值不是多存一份聊天记录，而是让应用拥有一份明确的工作状态。工具更新它，模型上下文按需读取并渲染它，UI 订阅同一份已提交数据。三个消费者不必各自维护一份清单。

类型参数也不等于完整业务校验。步骤能否完成、谁能更改计划、状态能否转移，仍由应用检查。

- [Document 定义与 scope 类型](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/types.ts#L41-L113)
- [定义、地址与迁移实现](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/documents.ts)

### scope 决定文档属于谁

- **session**：同一 Session/storage 内共享，只提供当前值。不是跨账号或跨 Session 的全局数据库。
- **conversation**：会话各有一份，可选择历史与 fork 策略。长期计划和工作状态适合放在这一层。
- **task**：属于具体 Task，只保留当前值。Task terminal 时，在同一事务中退休；不会随 conversation fork 复制。

因此，想在执行完后继续查看的计划进度，不应只放 task-scoped Doc。临时 journal、游标或运行中间态可放 task 文档；永久结果要留下 outcome、conversation 文档或 entry 引用。

[Task terminal 原子退休文档](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/session/transaction.ts#L775-L805)

### history 与 fork 是两个不同选择

history 的实际值是 `latest` 和 `rewindable`：前者只承诺当前内容可读，后者允许按历史 entry 的提交点读取。

fork 的实际值是 `initial`、`current`、`asOf`：

- **asOf**：子会话得到 fork entry 所属 commit 结束时的文档值，只能搭配 rewindable。
- **current**：子会话得到创建 fork 时父会话当前已提交的值。
- **initial**：不复制实例；子会话第一次 `tx.doc()` 时才初始化。刚 fork 后 snapshot 仍可能是 undefined。

例子：在 entry E 时，步骤 2 还在实施；后来父会话完成了步骤 2。此时从 E fork，asOf 得到“实施中”，current 得到“已完成”，initial 则第一次写访问时重新初始化。这是工作状态的分支语义，不只是对话文本的分支。

子实例获得新 DocumentId，后续修改不回写父实例。Session 文档仍共享，Task 及 task 文档不复制。若被复制的 JSON 里包含 TaskId，只是复制了一个引用，不能据此认为 Task 本身也被复制或归子会话所有。

历史点按 commit 计算；同一 commit 内不同 entry 不能代表 Doc 的不同中间状态。

- [真实 fork 选择逻辑](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/session/forks.ts#L25-L96)
- [策略与独立副本测试](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/session-forks.test.ts#L29-L149)

### 文档如何更新和观察

`defineDoc` 只定义 token，不创建实例。`tx.doc(token, ownerId)` 首次写访问创建实例，返回只在该事务中有效的可变 draft。host、tool、hook、Task phase 都可以经 commit 更新。callback 失败不生效，结束后不能继续修改旧 draft。

底层顺序是 storage.commit → adopt → publish，更新先持久化，再成为对外可见状态。任务 checkpoint 和相关文档更新可以放进同一次提交。

- [创建 draft](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/session/transaction.ts#L593-L622)
- [提交与发布顺序](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/session/session.ts#L695-L763)

读取包括 snapshot、snapshotAsOf；UI 可显式使用 documentState 或 watchDoc 订阅已提交 revision。退休后重建同一逻辑地址会产生新 incarnation，旧 observer 不会自动变成新实例的观察者。

版本升级可按需迁移：读只在内存迁移，首次成功写访问再保存新版本完整 base；不需要启动时改写所有历史文档。

- [历史查询](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/session/session.ts#L436-L480)
- [UI state 订阅示例](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/examples/04-chord-state.ts)
- [版本迁移实现](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/documents.ts#L181-L222)

### 模型和 UI 都需要显式投影

定义一个 Doc 不会自动出现计划卡片，也不会自动进入模型 prompt。

- UI 必须调用 snapshot/watchDoc/documentState。ConversationView.docs 自动挂载的是 pi.agent、pi.live、pi.inbox、pi.provider、pi.usage，不包括任意自定义 PlanDoc。
- 模型必须通过工具返回内容，或由 prompt section 调用 snapshot，将选定字段渲染为文本。
- Doc 变动不会自动启动新一轮模型推理；继续执行仍由 submission、Task wait 和应用控制触发。

`11-extension-state.ts` 演示 todo 工具写 Todos.items，section 在请求前读取同一个列表。`27-plan-mode.ts` 本身没有把 PlanDoc.steps 重新渲染成动态 section。不能把两者混成已经实现好的计划系统。

- [ConversationView 自动挂载清单](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/harness/view.ts#L25-L55)
- [工具写入与 section 读取同一状态](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/examples/11-extension-state.ts#L20-L58)
- [system section 差量记录](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/harness/prompt.ts#L21-L93)

## 三 主 Agent 子 Agent 与 Task 怎么控制

### 五个实体分别回答不同问题

- **Harness**：运行容器，在一个 storage 上组织 registry、模型、调度与输入投递，不是特殊的主 Agent 对象。
- **Conversation**：一条有独立历史和状态的会话。root 是主入口，不自带特殊管理权限。
- **Agent**：会话的配置，包括模型、工具、extensions、指令、cwd。它不是一个独立执行线程，也不是 Task。
- **Task**：持久状态机，例如 generation、tool、compaction 和应用自定义任务。一个子 Agent 会话会运行许多个 Task；普通 Task 也可以完全不调用模型。
- **Submission**：向一个会话投递的一次输入或写入，以及它的回执。它不是运行中的 Agent。

所以 Task 不等于子 Agent，也不等于用户计划中的一步。业务步骤如何映射到一次或多次执行，要由应用决定。

[Pi 核心概念与执行关系](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/README.md#concepts)

一次常见执行是：主 conversation 接收 input，generation Task 调模型，模型提出工具调用，每次调用成为 tool Task；工具结束后继续 generation，最终回答并结算原 submission。

### 前台子 Agent 是工具操作另一条会话

示例 22 的 subagent 工具在 commit 中查找自己以前创建的 child，没有才创建；child conversation 的 owner 是这次 tool Task。随后复制并收窄 Agent 配置，向 child submit 输入，等待结果，再将 child 的 assistant entry 返回给主 Agent。

常见生命周期链条是：主 conversation → generation Task → subagent tool Task → child conversation → child generation/tool Tasks。

Pi 提供创建、配置、投递、等待、停止的原语。任务拆分、角色分工、允许递归几层、子失败是否重试、何时验收集成，都是应用策略，没有内置 MainAgent/SubagentManager 替应用做决定。

[完整前台子 Agent 工具](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/examples/22-subagent-foreground.ts#L45-L73)

### ownership waiting control 必须分开

1. **ownership 决定生命周期。** 谁取消时连带取消谁，谁还活着会拖住谁的完成，沿 owner 关系判断。
2. **waiting.on 决定何时继续。** 一个 Task 可以只等待自己三个 child 中的两个，也可以 allSettled 等待自己不拥有的 Task。
3. **control 决定代码能操作谁。** Pi 同一 Harness/Session 内取得 conversation handle 的实现只检查 ID 是否存在，不要求属于自己子树。实际模型能否投递、停止或修改配置，由宿主暴露的工具、ID 限制和权限 hook/wrapper 决定。

owner 不是安全权限。拥有 child 不会自动产生全部控制权限；不拥有也不代表受信代码不能发消息。`abortOwned` 和 failFast 有直接 owner 限制，但不能把这些局部约束当成整个 Session 的授权模型。它也不是开箱即用的跨账号、跨机器通信协议。

- [conversation 获取](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/harness/harness.ts#L199-L201)
- [控制接口](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/harness/types.ts#L127-L133)
- [TaskRuntime owner 限制](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/types.ts#L212-L235)

### 等待结束与父任务完成是两道门

waiting 保存 checkpoint 和 on，等指定 Task 进入 terminal 后继续对应 phase。allSettled 等全部结果，再由父代码决定；failFast 发现一个非 completed 结果时取消其余 on 成员，但父 Task 不会因此自动判失败，它仍需读取 outcomes 决定自己的结果。

completing 表示父已决定自己的结果，但仍有普通 owned 子树未结束。父不再运行新代码，调度器等子树完成收尾后才转 terminal。

例如父拥有 A/B/C，只等 A/B，可以在 A/B 完成后先做集成；但它提交 completed 时如果 C 仍活着，就会停在 completing。若 C 必须独立后台运行，需要在创建时就选择相应 ownership/background 结构。

直接 await waitForTask 或 submission.wait 是当前调用代码中的等待；提交 waiting checkpoint 才是调度器知道的持久依赖。前台示例用 replay-safe 工具重新取得原 child/submission 恢复 await，复杂编排可以直接用 waiting/on。

- [结构化并发规范](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/docs/spec.md#L2156-L2243)
- [等待子集测试](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/harness-structured.test.ts#L506-L534)

### 长期 child 与一次 reporter 分开

后台示例 23 用两个角色分离会话身份与一次交互：

- root 创建 background Anchor Task，Anchor 拥有 child conversation，给 child 一个稳定的 ownership 连接。
- root 另外创建 background Reporter Task，负责向 child 投递一次输入、等待回答，再回报主会话。

Anchor 本身会提交完成，child conversation 并不因此删除，之后还能接任务。一次 Reporter 完成不等于 child 身份消失；下一次交流可以另有一次 reporter。这样“保留一个工作伙伴”和“这次请它做一件事”不必混成同一生命周期。

主 turn 可以先结束；普通 waitForIdle 不等后台子树，普通 abort 不穿过后台边界，显式包含 background 的 abort 才覆盖相应后台工作。显式 waitForTask 仍能等待后台 Task。

这是一个可组合模式，不是已经实现的无限监控服务。轮询、停止条件、报告筛选和重试仍由应用决定，晚到报告是否允许重新唤起主会话也需要产品规则。

- [Anchor 与 Reporter 实现](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/examples/23-subagent-background.ts#L38-L125)
- [原子创建 Anchor child Reporter](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/examples/23-subagent-background.ts#L185-L211)

### 一个具体的主子控制场景

假设 A 调查后端、B 调查前端，主 Agent 等 A/B 后集成；C 持续检查 CI。A/B 可以使用前台子 Agent 工具，C 使用后台 child 与 reporter。主本轮等待 A/B 两个长工具和 C 的短启动工具结束，之后继续集成，不等待 C 后台工作。角色、权限、环境隔离、C 的检查循环和报告筛选仍由应用定义。

**用户修改计划时**，向主会话 submit steer 会在当前工具轮结束后的边界放入，不能抢占正在执行的 A/B 长工具。要立即改变 A 的方向，应用需要直接向 A 投递 steer，或取消后重新提交；主会话的新计划不会自动广播给所有 child。followUp 则等待当前 run 最终回答后再启动下一 run。

**用户按 Stop 时**，若映射普通 root.abort，A/B 普通 owned 子树会取消，C 仍可能继续；若产品含义是本次工作全停，应用必须显式覆盖相应后台工作。仅取消 await 的 Context 不会停止任务本身。防止 Stop 后迟到 spawn 仍需要 admission gate 或 generation token。

**A 失败时**，内置 generation 等工具轮使用 allSettled，B 不自动取消。主 Agent 收到 A 错误和 B 结果后决定重试或降级。业务若要求 A 失败就停 B，需要拥有 A/B 的 coordinator Task 显式采用 failFast。返回 isError 与抛错的 Task 终态也不同，不能只凭结果文本推导取消策略。

**C 报告时**，示例 Reporter 向 root 投递 followUp；主忙时排队，空闲时启动一轮。示例明确晚于 Stop 到来的报告可以再次唤醒主会话。因此“Stop 后不再报告”“只接纳当前批准计划版本”都必须成为应用策略。

- [默认工具轮 allSettled](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/harness/generation.ts#L570-L618)
- [steer 与 followUp 边界](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/README.md#busy-conversations)
- [工具抛错与收尾](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/harness/tool.ts#L391-L423)
- [Stop 后报告重新唤醒](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/examples/23-subagent-background.ts#L108-L116)

### 稳定身份把这些控制连起来

前台示例按原 tool taskId 查 ownerTaskId，找回旧 child，再使用固定 requestId 找回原 submission。后台示例在应用文档中保存 child conversationId、reporter TaskId 和已报告 answer IDs。重启后不是使用旧内存 handle，而是按持久 ID 重新获取。

父 Task 结束不删除 child 会话；后来可以继续询问。旧 handle 生命周期结束，也不撤销已经接纳的 submission。这支持“同一个子 Agent，多次工作”，但具体管理工具仍要应用封装：后台示例只有 spawn/send/stop/status，等待发生在 Reporter 内部，并没有完整的面向模型的分组 wait 工具。

- [按身份恢复 child 与 submission](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/examples/22-subagent-foreground.ts#L52-L68)
- [handle 失效与 submission 保留测试](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/harness-ownership.test.ts#L1003-L1055)

## 四 怎样融入 Grow

### 最小新增是 PlanProgress

以下是建议设计，不是 Pi 或 Grow 当前已有的一体化实现。

批准计划保持不可变 Markdown、artifact hash 和 revision。运行进度另有一份 typed projection，可包含：

- approved_artifact_hash、approved_artifact_revision。
- progress_revision。
- 每个步骤的 step_id、pending/running/blocked/done 状态。
- 可选 Task/subagent/Workflow run 引用、阻塞说明、result_ref、evidence_ref。

step_id 绑定某个已批准版本中的步骤。本轮不需要通用依赖图、第二个文档数据库或多层计划引擎。

关键规则：

- 给步骤打勾或追加证据只改变工作状态，不修改批准 hash。
- 新增大步骤、改变目标或架构仍走 amendment。
- 新批准版本建立新映射，旧 done 不无条件搬过去。
- **子任务 completed 是执行事实，不自动证明业务步骤 done。主 owner 必须结合结果证据确认。**
- 计划步骤完成也不自动意味着整个 Plan 或 Goal 完成；这些仍是各自的业务决策。

### 一个可实现的完整交互闭环

1. 主 Agent 按现有 Grow Plan 流程提交完整计划，用户批准某个确定 hash/revision。
2. 主 Agent 派出某一步的子工作；记录该步骤与实际 child/run 的关联，UI 显示谁负责什么。
3. 子工作提交阶段进展、阻塞或结果引用，状态更新必须携带批准版本和步骤身份。
4. 主 Agent 收到结果，检查证据是否满足该步骤的完成条件；满足才确认 done，否则保持 running/blocked 或继续委派。
5. UI、工具查询和主模型下一次请求读取同一个 progress projection；Doc/进度变化本身不自动开启模型 turn。
6. 分支或 rewind 使用同一 Timeline cutoff 得到相应工作状态；旧 Task 引用作为历史证据，不能自动重连成分支拥有的活任务。

Pi 原语允许在同一 commit 创建 child Task 并保存关联，也允许 Task 写下一 checkpoint 时同步更新文档。但上面的审批和步骤验收必须由应用实现，不能归功于 `27-plan-mode` 示例。

- [Task checkpoint 与其他写入同提交](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/examples/12-tasks.ts#L10-L38)
- [同事务创建子任务并等待](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/examples/24-child-tasks.ts#L57-L84)

### 与现有架构的接点

- **Timeline**：继续是事实来源。把带批准身份、步骤身份、结果引用的 typed progress 事实写入已有 Timeline，折叠出当前工作状态。没有必要另起一个可独立写入、必须双写对账的 Documents 数据库。
- **Behavior**：继续负责 Plan 审批和协作协议。progress update 不创建新 Behavior，不自动切换执行模式。
- **Goal**：继续负责目标、预算和自动续跑。进度可以关联 goal_id/revision，但不因打勾就改 definition_revision 或自动 Complete。
- **Rhai Workflow**：继续负责可执行程序、冻结脚本与 journal。progress 展示它贡献了哪个业务步骤，不替代脚本 revision、seq 或 request hash 的执行权威。
- **SubagentCoordinator 与通信**：继续负责准入、deadline、具体取消范围、消息投递授权与结果交付。可以增加一致的 owner/waiting/背景边界投影，不能以 Pi owner 树替换 Grow 的 security parent 或直接父子路由检查。

- [Grow Coordinator 职责](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs#L1-L83)
- [Grow Goal 职责与结构](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/goal_tracker.rs#L1-L38)
- [Grow Workflow Run 冻结源](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/workflow/store.rs#L58-L70)

### 产品收益与实施成本

这层能力的收益不只在 crash recovery：用户能直接看见计划中的分工与阻塞；主 Agent 接续时不必从聊天猜当前做到哪一步；批准合同保持稳定；fork/rewind 的进度与对话时点一致；模型可以接收有来源的小量状态投影，而不是反复贴完整计划。

最小 PlanProgress 是中等规模集成：关键工作在步骤身份、批准版本关联、写入权威、三端同源读取和历史 cutoff。它依赖已有机制，不要求先迁移整个执行引擎。若多个功能后来都出现相同需求，再考虑抽通用 typed artifact API。

长期 child 与单次 reporter 的产品成本主要在明确“停止本次等待”“取消本次执行”“不再接收后续报告”“关闭 child”的区别，并处理晚到结果。不能简单把 Grow 的 run_in_background 改成 Pi 的 background，否则会改变现有 Stop 语义。

### 产品层验收

1. 批准后更新步骤进度，批准 hash/revision 不变化。
2. 子 Task completed 但证据不足，步骤不能自动 done；主 owner 能拒绝或要求补充。
3. Plan amendment 后旧 worker 迟到，只能归入旧版本证据，不能给新步骤打勾。
4. UI、工具查询、下一次模型请求呈现相同 progress_revision；模型投影在 Timeline 有来源。
5. 从历史 entry fork，进度反映当时状态；不会把今天的 done 状态或原任务控制权带回过去。
6. 一个 child 的多次委派拥有独立回执与 reporter；一次 reporter 完成后，child 仍可继续使用。
7. 取消等待不被误当成取消执行；Stop、后台任务与晚到报告遵循显式策略。

## 技术审计

以下保留执行可靠性的源码核查，作为上述产品抽象的支撑。这里的技术优先级只适用于扩大恢复或改变持久化语义时，不取代前文的 PlanProgress 与控制体验优先级。

## 技术审计 A 明确恢复什么

### Pi 的机制

Pi 将执行表示为持久化 phase/checkpoint。启动时扫描 pending、running、waiting、completing，把遗留 running 改回 pending，再调度执行。重启依据是 checkpoint，不是旧 Promise、调用栈或工具进程。

工具恢复另有安全闸门：只有持久化时和当前定义都声明 `replay=safe` 才重跑；默认 unsafe，返回“中断，可能部分执行”。phase 必须写出新 checkpoint 或终态，缺少持久化进展会被判为失败。这适合开发者明确分阶段的执行，不能理解成任意 Agent 中断后都可以安全续跑。

- [Pi 重启扫描](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/harness/scheduler.ts#L288-L320)
- [Pi phase 进展检查](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/harness/scheduler.ts#L1338-L1377)
- [Pi 工具恢复策略](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/harness/tool.ts#L151-L185)

### Grow 已有的能力

Grow 当前已经有不同领域的恢复方式：

- HumanIntent 恢复原 input_id/payload，不重复 Hook 或重新 admission；缺图输入单独失效，正常输入继续。
- Workflow 按现有 journal 恢复。
- 子 Agent 优先对账 canonical child result，再补 parent terminal/receipt；无活体也无结果时按进程中断取消，证据损坏则保持错误状态。
- 普通工具的未闭合执行恢复成 outcome_unknown。
- Goal 保留 stable goal_id、definition_revision、预算、用量不完整状态及 Active-only continuation。

- [Grow 输入恢复](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/actor/input_admission.rs#L367-L473)
- [Grow 子 Agent 恢复顺序](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/agent/subagent/mod.rs#L2957-L3071)
- [Grow 普通工具未知结果](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/chat-state/src/timeline.rs#L2915-L2924)
- [Grow Goal 定位与身份](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/goal_tracker.rs#L1-L42)

### 建议与成本

先明确每类工作属于“恢复输入”“恢复已完成结果”“重新执行明确安全阶段”还是“保留未知结果等待处理”，再考虑扩大恢复范围。这是低成本的契约和故障测试工作，无需引入通用 DurableTask 引擎。

恢复到可信状态与恢复执行是两件事。Grow 目前很多地方主动选择前者，这是安全取舍，不能直接判为缺失能力。现有 idle arbitration 已串起 pending controls、manual compaction、用户队列、notifications、Goal continuation，不能为了引入“调度器”再加一层调度。

[Grow idle arbitration](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/actor/idle_arbitration.rs#L83-L101)

## 技术审计 B 持久化取消意图与依赖

### Pi 的机制

Pi 分开两种关系：

- owner：谁负责它、取消影响谁、父任务何时算完成。
- waiting.on：消费哪些结果。

父任务要结束但仍有普通 owned work 时会进入 completing。failFast 只能取消自己直接拥有的依赖，不能因为“等了别人的结果”就获得取消权。取消先提交 abortRequested，再发运行时信号；重启重新传播取消，旧 invocation 被写入闸门挡住。

这套关系适合恢复调度，但不应宣传成完整任意 DAG 工作流引擎：这里核查到的是自依赖、等待 owner、failFast owner 等校验，不是任意依赖图的全面环检测。

- [Pi completing 与依赖校验](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/harness/scheduler.ts#L1448-L1498)
- [Pi 先持久化取消](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/harness/scheduler.ts#L332-L365)
- [Pi 恢复取消传播](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/harness/scheduler.ts#L573-L628)
- [Pi invocation 写入闸门](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/harness/scheduler.ts#L1731-L1756)

### Grow 已有的能力

Grow 已有单 writer SubagentCoordinator、具体 child 集合的取消 barrier、Session/Goal/Workflow 作用域，还有 lifecycle root 与 immediate security parent 的区别。不能把这些压成 Pi 的一棵 owner 树。

Goal cancel 以 goal_id + definition_revision 定位；cancel barrier 等待取消时捕获的具体 child IDs，不被同一长期 Goal 后续产生的新任务无限延长。

- [Grow coordinator 与 barrier](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs#L39-L86)
- [Grow 取消准入](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs#L399-L469)
- [Grow security lineage](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/chat-state/src/timeline.rs#L639-L682)

### 真正候选增量

若以后要自动续跑某类子任务，先在该领域补 durable CancelRequested，记录 scope、具体 child IDs、所属 generation/revision，持久 ACK 后发取消；重启先完成取消 reconciliation，再开放运行。现有 Subagent Timeline 主要是 Spawned/Ended，部分取消范围保存在 coordinator 内存集合。

- [Grow 当前 Subagent 事件](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/chat-state/src/timeline.rs#L709-L720)
- [Grow 当前取消分派](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/actor/tasks_cancel.rs#L530-L570)
- [Grow 已有持久 turn cancellation](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/actor/tasks_cancel.rs#L1009-L1080)

这是中等成本，涉及 schema、fold、恢复、admission 和 ACK 丢失测试。它不是已证明的当前错误：Grow 冷恢复本来不自动重跑普通子任务，现有 fail-closed 行为已经阻止不少危险情况。价值主要是保留准确取消意图、可重试清理，以及为未来安全续跑建立前提。

等待依赖只在出现实际“某个业务阶段必须跨重启等多个结果”时补进现有 Workflow/领域事件。不要给 Goal 加计划 DAG，也不要平行新增 scheduler。

### 不要直接映射 background

- Pi background 是普通 idle/abort 不穿透的生命周期边界。
- Grow background 包含等待超时与交付方式切换；默认 foreground wait budget 为 45 秒，超时后子任务继续，用户 Stop 仍可取消此前 turn 的后台子任务。caller 消失后普通 Task 后台化，Workflow child 则取消。

直接映射会悄悄改变 Grow 的 Stop 和 Workflow 语义。

- [Pi background 契约](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/types.ts#L279-L295)
- [Grow timeout 与 caller gone](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/tools/src/implementations/grow_build/task/coordinator_state.rs#L483-L534)

## 技术审计 C 保留原子事实与可重建投影

### Pi 的机制

Pi 的通用性很清楚：同一 StorageWrite[] 可以包含 entry、task、submission、document；流程为 prepare → storage.commit → adopt → publish。SQLite 后端把这些放进一个数据库事务。

- [Pi 提交与发布顺序](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/session/session.ts#L690-L775)
- [Pi SQLite 原子批次](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/storage/sqlite/storage.ts#L175-L198)

### Grow 已有的能力

Grow 已有：

- Timeline 持久 ACK 后才 accept 到 actor 状态。
- ACK 模糊时重试同一不可变 event，不跳过序号。
- 永久错误 poison writer，阻止后续事实复用未接纳序号。
- ControlEvent 同时保存状态 snapshot 和准确 model_contexts。
- summary/UI 是可重建投影；投影刷新失败不把已成功 canonical commit 重新报成失败。

- [Grow 提交闸门](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/chat-state/src/actor/mod.rs#L52-L143)
- [Grow 原子 ControlEvent](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/chat-state/src/timeline.rs#L552-L606)
- [Grow Goal 与 Behavior 原子上下文提交](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/actor/goal_support.rs#L1383-L1429)
- [Grow canonical 与投影分离](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/storage/jsonl/mod.rs#L1224-L1279)

### 建议

在存储层，优先核查具体跨账本不变量：例如 child result、Workflow completed、parent receipt 之间能否靠稳定身份补齐。相同 session 内优先使用复合 Timeline fact；跨账本优先对账和幂等收据。前文建议的 PlanProgress 可以复用这条事实来源，提供独立可寻址的 typed projection；不必为获得 Document 的产品能力而同时引入第二个持久化权威或通用文档数据库。

### 外部副作用不在原子保证里

Pi tool.execute 在最终 settle 前执行，custom global.execute 也在 Code Mode journal 提交前执行。因此“远端成功、本地结果提交失败”的窗口仍存在。该窗口由源码执行顺序支持，本次没有运行新的故障注入实验。

- [Pi 外部执行与最终提交之间的窗口](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/harness/tool.ts#L391-L427)
- [Pi custom global 执行](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/codemode/codemode.ts#L783-L810)
- [Pi journal-before-delivery](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/codemode/codemode.ts#L952-L995)

正确措辞是：内部已提交结果可复用；未知外部结果需要远端幂等键、查询对账或明确人工判断。不能宣称任意副作用 exactly-once。`replay=safe` 是工具作者给出的恢复契约，不是框架替任意远端系统提供去重。

### 不宜照搬存储层

Pi README 明确 Node SQLite 默认 WAL + synchronous=NORMAL，进程崩溃可恢复，但主机崩溃/断电可能丢最近提交；JSONL 默认不 fsync，且全历史驻内存；storage 无跨进程 locking。

Grow durable JSONL 已做文件/目录同步，macOS 使用 F_FULLFSYNC。没有理由因“durable”名称换掉 Grow 存储，也不能称 Pi 默认落盘保障更强。

- [Pi 存储限制](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/README.md#L648-L657)
- [Grow durable append](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/storage/jsonl/mod.rs#L1282-L1425)
- [Grow 文件同步策略](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/storage/mod.rs#L2590-L2610)

## 技术审计 D 执行兼容性与已有 journal

### Grow 已有的 journal

Grow 已有完整的操作意图日志：

operation_id → durable pending → host dispatch → durable completed → 返回 Rhai。

恢复校验 seq/kind/canonical request hash；Completed 复用，Pending 保留原 operation_id。首次 pending 写入失败不会 dispatch；完成记录失败不会把结果交给 Rhai。Agent 调用拿 operation_id 作 child ID，恢复查询 canonical child：Completed 复用，Open 禁止重复 spawn，Missing 才创建。

- [Grow host_call](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/workflow/src/engine.rs#L273-L344)
- [Grow journal](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/workflow/src/journal.rs#L259-L357)
- [Grow child 对账](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/workflow/host_service.rs#L531-L599)

Grow Run 使用冻结的 script/args，恢复拒绝修改 args，resume 等待上一次 terminal durable ACK；已有 Completed、Paused、AwaitingUser、BudgetExceeded、Cancelled、Failed 等状态。因此不能把 Pi Code Mode 的结果日志包装成 Grow 缺失的 Workflow 基础。

- [Grow resume 与冻结输入](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/workflow/manager.rs#L314-L423)
- [Grow outcome 类型](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/workflow/src/run.rs#L40-L49)

### Pi 异步日志解决的是不同问题

Pi 的额外日志主要解决异步 JS：A/B 并发发出，B 先返回可能触发新的调用，因此记录结果交付顺序、虚拟时钟、issuedAfter，并在恢复追上历史前禁止新增调用。

Grow Rhai parallel 按固定 pending 列表等待和返回，当前没有相同的 Promise 调度非确定性，不能照搬整套 VM drain/ACK。同步 Rhai 的 batch 预检和逐调用 pending-before-dispatch 已经承担了相当一部分保护。

- [Pi 异步重放与 issued 校验](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/codemode/codemode.ts#L679-L781)
- [Grow 固定顺序并行收集](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/workflow/src/engine.rs#L640-L740)
- [Grow parallel 预检](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/workflow/src/engine.rs#L542-L568)

### 真正推荐的增量

- 冻结执行契约版本，覆盖 Rhai 引擎/配置、host API 行为、JSON↔Rhai 转换语义。
- 恢复时在任何新 host 调用前检查。
- 不匹配就明确拒绝恢复，不按新语义默默重放。

Pi 已有 module version 与 VM fingerprint；Grow 已有 manifest 格式版本、冻结 script/args 和 sampler contract fingerprint，但本次核查的 Run 状态与恢复入口未见等价的 Rhai 执行语义指纹。格式兼容不等于执行语义兼容。

- [Pi module version](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/codemode/codemode.ts#L441-L468)
- [Pi fingerprint 闸门](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/codemode/codemode.ts#L607-L634)
- [Grow Run 状态](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/workflow/tracker.rs#L1105-L1143)

成本小到中等，可沿用 manifest/Timeline seed 与严格验证。另可审视“正常 Completed 前是否已消费全部既存 journal 历史”，这是纵深防护建议，不是已复现 bug；不要顺带改变 pause/await_user 语义。

[Grow 当前完成映射](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/workflow/src/engine.rs#L207-L230)

### 两端副作用窗口的具体区别

- Pi nested result 已提交、Code Mode delivery journal 未提交时，可以找回既有 nested task/result，不必重做已完成工具。
- Pi 外部副作用已发生、nested result 未提交时仍是未知窗口，safe 策略不能代替外部幂等。
- Grow child 已完成、Workflow complete_operation 未提交时已有 canonical child 对账；这不代表 child 内所有外部副作用都 exactly-once。
- Grow scratch file 采用固定 name/content 的原子覆盖。重启可能重复写相同内容，属于收敛写入，不是只执行一次。
- Grow 普通工具已有 durable Started → 执行 → durable Completed，冷恢复保留 outcome_unknown。正常路径先持久化工具终态，再触发 PostToolUse；Pi afterTool 在最终 settle 前，两者的 Hook 窗口不同。

- [Pi nested result 与 terminal 同提交](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/harness/tool.ts#L583-L644)
- [Grow scratch 写入](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/workflow/host_service.rs#L798-L849)
- [Grow tool durable boundaries](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/event_tracker.rs#L319-L407)
- [Grow terminal 在 PostToolUse 前](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/actor/tool/mod.rs#L656-L668)

## 技术审计 E 跨重启复用压缩候选

### Grow 已有且值得保留的部分

Grow 已有冻结输入、闭合 Step 提交、迟到结果丢弃、完整 SurfaceRange identity、control authority 和 model/backend/window 校验。硬阈值会提升同一个后台 worker，沿用原 deadline，不必再请求一次摘要。

它还会等待下一次真实 request projection 再发送完成效果通知，避免把 Surface-only 中间估计报成最终压缩效果。摘要来源预算不足时缩小真实完整选区，并同步收窄 replacement target。这些都不是待引入的新功能。

- [Grow context-compaction 契约](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/openspec/specs/context-compaction/spec.md#L7-L171)
- [Grow 提升与双重校验](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/actor/compaction.rs#L2160-L2360)
- [Grow 有界来源准备](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/actor/compaction.rs#L1050-L1136)

### Pi 的真正增量

Pi 将 select/summarize/retry(deadline) 做成持久任务，后台结果通过 durable submission 等待安全边界。摘要请求、退避、已完成但未发布的结果可以跨重启延续。

summarize checkpoint 固定 model、thinkingLevel、streamOptions、maxTokens、tail、firstKept；成功后的 usage、结果放置或 queued submission、任务终态同一次 commit。中断请求仍可能实际发出两次，不能据此保证 provider 只执行或收费一次。

- [Pi 持久压缩阶段](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/harness/compaction.ts#L40-L56)
- [Pi 冻结请求与结果事务](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/harness/compaction.ts#L141-L226)
- [Pi durable submission](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/src/harness/compaction.ts#L411-L447)
- [Pi 重发与待发布结果恢复测试](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/harness-compaction.test.ts#L1702-L1783)

Grow 当前重启对未 replacement 的 compaction 补 Failed/process_interrupted，未结束 Sideband 补 Cancelled；已经提交 replacement 的事务可以补完成。缺口是计算连续性，不是原始历史安全。

- [Grow 压缩恢复](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/chat-state/src/timeline.rs#L2925-L2941)
- [Grow Sideband 恢复](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/storage/jsonl/mod.rs#L729-L755)

### 建议与成本

列条件性 P2：先只恢复“Sideband 已完成、摘要未发布”的候选，保存输入关联、精确 target、authority、route、result_ref；冷恢复仍走既有安全边界验证，不能顺便自动重启已中断 turn。未完成请求先维持现有中断语义。

这是中等成本，主要涉及生命周期 fold、启动恢复规则、候选是否仍合法及是否已经消费。无需独立 scheduler、第二份 transcript 或替换 SessionActor。没有摘要耗时、重启率与浪费 token 数据，不应宣称高收益。

只有确认中断重发收益显著，再考虑 attempt/deadline/pinned request 恢复；不能在重启时重置总 deadline、重试预算、Goal 预算或授权边界。

### 不应照搬的压缩规则

Pi 的 stale 判断基于 head cut 单调性，其规范明确允许摘要期间的 application edit 被旧摘要覆盖，并有对应测试。Grow 的精确 Surface/authority 校验更适合现有架构。

Pi 到硬阈值还允许另开 blocking compaction，让较旧后台结果随后 stale。Grow 提升同一 worker 的方式应保留，不应倒退成重复摘要请求。

- [Pi 编辑窗口的明确说明](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/docs/spec.md#L2349-L2366)
- [Pi 编辑窗口测试](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/harness-compaction.test.ts#L1859-L1876)
- [Pi 后台与阻塞摘要并发测试](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/harness-compaction.test.ts#L1198-L1220)

## 技术审计 F 故障验收建议

最有价值的是跨现有组件的组合崩溃点，而不是再实现一遍结果日志。

1. pending/intent 落盘失败：外部 dispatch 次数必须为零，内存 seq 不越过失败事实。
2. pending 已落盘、dispatch 前退出：恢复沿用 operation_id。
3. 外部执行成功但 Completed 未落盘：保持 outcome_unknown 或对账，不能认为“没记住就是没执行”。
4. child result 已落盘但 Workflow completed/parent receipt 未落盘：只补缺失链，不新建 child、不重复通知。
5. canonical child 仍 Open：禁止再次 spawn，不伪造成功。
6. ACK 丢失：重试同一不可变事实，不产生第二事件；canonical 成功而 UI/summary 失败时，允许重建投影。
7. CancelRequested 已落盘、signal 前崩溃：恢复先取消，不能先恢复执行；取消范围不越过 Goal revision/generation。
8. 取消进行一半时退出：只补剩余目标，不误杀另一 Session、另一 Goal revision 或后来新建的工作。
9. foreground→background 与 completion/Stop 竞态：只有一次交付，backgrounded 不记为 completed，保留现有 Stop 范围。
10. 引擎/host 语义版本变化：在新增 host 操作前拒绝恢复；已完成运行仍可查看。
11. 正常完成前少消费历史、同 seq 改参数：明确检测分歧，不放行后续副作用；不顺带改变 pause/await_user 契约。
12. 摘要算完、replacement 前退出：有效候选最多消费一次，变更后的 Surface/authority/route 必须拒绝。
13. replacement 已落盘、Completed 未落盘：补终态，不重复摘要、usage 或续接。
14. 后台压缩跨越硬阈值：继续提升同一请求、保留原 deadline，不因持久 descriptor 额外请求摘要。
15. resident viewer reconnect 不能执行冷恢复，误关活体 writer/child。
16. Goal 已 Paused/Complete 后旧子任务迟到：可以归账，但不能重新激活 Goal 或取消无关前台。
17. journal 无换行尾片和截断尾片不能升级为事实；完整坏行、超限或不连续序号必须 fail closed。

这些是建议验收，不代表全部缺少测试。已有可复用的测试入口包括：

- [Pi storage failure 与提交前不可见测试](https://github.com/earendil-works/pi/blob/4270522473e677ddba7b093caa0064a3df51d459/packages/durable/test/session-documents.test.ts#L440-L477)
- [Grow ACK 丢失与相同事件重试测试](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/chat-state/src/actor/tests.rs#L3260-L3320)
- [Grow 永久错误关闭 writer 测试](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/chat-state/src/actor/tests.rs#L3415-L3502)
- [Grow 后台压缩异步场景测试](https://github.com/LordCasser/grow/blob/7b7d56ab98a686223bc659567c79c1363729cd66/crates/codegen/shell/src/session/actor/tests/compaction_pre_prune_tests.rs#L84-L455)

## 最终取舍

优先借鉴 Pi 对工作状态和执行关系的分层：批准计划回答“同意做什么”，结构化进度回答“现在做到哪一步”，Task 和子 Agent 回答“由谁执行”，ownership、waiting、control 分别回答“谁负责”“等谁”“允许操作谁”。这些是产品抽象，恢复与原子提交负责让它们可信。

Grow 不必替换已有 Plan、Goal、Workflow、Coordinator 或 Timeline。最小有价值的下一步是 PlanProgress 闭环：稳定步骤身份、批准版本关联、Task 与结果证据、工具和模型及 UI 的同源读取、历史 cutoff。主 owner 结合证据确认业务步骤完成，不能用 Task completed 自动替代验收。

在这一闭环需要更强执行连续性时，再引入执行语义指纹、持久取消和明确的恢复策略；后台压缩候选恢复按实际收益决定。先形成可解释、可控制的协作体验，再抽象通用框架。
