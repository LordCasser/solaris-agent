# delegation：受监督的父子对话

委派让一个 conversation 创建**同 session 内的子 conversation**，与它并行推进，再按需观察、等待、问答或停止。子项不是新 session、不是新 submission：它与父级共享同一个 Journal 提交边界、同一个外部输入的期限与停止信号，只在记录上拥有自己的 conversation id、turn id、消息命名空间与锁定工具集。

## 架构位置与职责边界

位于 [conversation](../README.md) 之内、[tool](../../tool/README.md) 之上：一次协调调用是普通 ToolCall，走同一套参数校验、当前授权、持久接纳、证据与 assistant/tool 配对路径（[tool/batch](../../tool/batch.ts) 识别保留名后转交本模块）。本模块决定"子项如何创建、何时算收尾、谁能观察谁、等待何时返回"；记录形状与解析归 conversation，模型请求与 attempt 归 [model](../../model/README.md)，输入接纳、停止决定与提交边界归 [session](../../../session/README.md)。

core 不反向导入 session：本模块经 [`DelegationPort`](state.ts) 这个结构化端口取得提交、授权、凭证、期限与停止信号能力，并用 `attemptObservation(ref, number)` 将 child/ask 的本次真实身份显式绑定到 Session 持有的累计句柄；终态写入、停止汇总及拒写后的观测保留由 Session 原批负责。`Session` 在 [session](../../../session/README.md) 侧满足该端口，`InteractiveSession` 提供主 conversation 的 `MainAdapter`，因此每次写入仍经过同一个提交边界，冷重放与在线执行重建同一状态。

`DelegationPort.trackTool(callRef)` 同样薄转发 Session 唯一的本地 active 集合；`child.ts` 将该端口传给其 ToolChain。`tools.ts` 在原授权与 schema 解析后的实际协调操作前登记，并在操作真实等待退出后释放；`observe.ts` 的显式恢复以原 admitted callRef 登记等待，普通派发与恢复各只登记一层。停止或关闭使 observe 退出即可释放，但 child 的宿主工具若吞 abort，仍由工具 worker 的真实 Promise 结算释放。登记不写 Journal、不授予执行权，冷重放不恢复本地活动。

扩展阅读：共同合同 [conversation-delegation](../../../../../openspec/specs/conversation-delegation/spec.md)；声明形状见 [definitions/delegation.ts](../../../definitions/delegation.ts)。

## 当前能力

**创建**（[`createChild`](child.ts)）：`conversation_create {key,target,material?}` 在**父 turn** 里按稳定 key 定位子项——同 turn 同 key 且 target/material 相同则找回同一个 child（重试不重复创建），不同则 `delegation-key-conflict`。合法目标由冻结声明决定，越界依次返回 `delegation-target-not-allowed`、`delegation-generation-limit`、`delegation-capacity`（同 session 内仍 `working` 的委派子项数 ≥ `maxChildren`）。创建批次把子项记录、它的 system 前缀消息、材料消息与创建回执**原子提交**，回执形如 `{conversationId, generation, status, wait:{conversationIds:[id], wait:true}}`；回执落盘后子项的驱动才启动（`start`），父级立即拿回身份继续自己的工作。

**子项载体**（[`Child`](child.ts)）：独立 conversation id、独立 turn id、独立消息命名空间 `message:<conversationId>:<index>`、按目标配置解析的锁定工具集（用户工具 + 锁定 `end` + `read_artifact`，达到 `maxGeneration` 时不再暴露 `conversation_create`）。子项的 system 前缀由 SDK 组装：guard 围栏 + 目标指令 + end 完成义务 + 身份段（自身 id、代数、**父 conversation id**）。子项只在 end 候选通过校验时 completed，纯文本停止会追加运行时完成协议反馈并继续（与 F6 调查同构）。无工具纠正分支直接消费本次 `DispatchResult`，仅显式已采用 responseRef 才在原 assistant＋反馈两消息批保存原 text、独立完整有序 blocks 与引用；身份仍取 child 原 index／时间／input／turn，反馈 user 不带 blocks/ref，缺引用保持原文本形状，length 仍沿原纠正循环。该批在全部原宿主回调之后、紧邻提交前复核 child 记录仍为 working 且 session 未 closing：宿主同步 cancel／close 已先行时整批不写，已采用 result 与 attempt 保留；invocation 绑定 child 的原 qualify 仍先行抛出，不被本地门掩盖。子项将实际内部 `DispatchResult` 传给共享工具批次；仅其显式已采用 responseRef 使原声明保存同一 text 与完整 blocks 副本，无引用迟到结果保持原空正文配对。子项工具链沿用所属 channel/session 固定的 `maxConcurrentTools`、原输入期限及自身 working/closing 派发资格，交给 [core/tool](../../tool/README.md) 的同一批消费者；并发额度只作用于该 child 的单批普通工具，不占用或放大 `maxChildren`。工具总额度在每批派发前由原 child turn 的持久 call 身份派生，父级与后代不混计，running/terminal 替换不重复计费，恢复仍消费原额度；S6 验收补齐了既有 child 入口每批把已用数传0的缺口，该问题并非并行分组引入。子项的 `read_artifact` 归属仅看该 child 自身的提交历史，并叠加当前批次已产生的事实，不借用父级分支内容。`Child.isDriving` 是仅进程内的只读驱动状态，由原 `startDrive`／finally 维护，供活动快照核对同 conversationId／turnId；不能用 `drive` Promise 仍被引用推断活动，冷重放为 false。

**观察与等待**（[`runObserve`](observe.ts)、[waitGraph.ts](waitGraph.ts)）：`conversation_observe {conversationIds?,wait?}` 只读已提交事实，返回有界活动摘要（身份、代数、状态、当前活动与计数），不返回历史正文；省略 `conversationIds` 时取当前 turn 的直接子项，超过 100 个 → `observation-too-large`。`wait:true` 在原 ToolCall 上挂起（call 记录先持久为 `running`，不新建 wait id、不新建任务、不发模型请求），回执 reason 为 `snapshot` / `message` / `completed`。等待循环里"复查事实"与"注册唤醒"之间没有 await 点，因此不存在丢失唤醒的窗口；通知只负责唤醒，返回值按已提交记录重新读取。

**等待图**（[waitGraph.ts](waitGraph.ts)）：依赖边只由两种已提交形状派生——隐式的"父级必须等未终结子项收尾"边与每个 conversation 已接纳的 `observe(wait)` 边——因此重启能重建同一张图。接纳一次阻塞等待前先做环检测，候选目标沿现有依赖可达 caller（含自身）→ `wait-deadlock`，details 为 `{constraint:"wait-cycle", conversationId, targetConversationId}`，不挂起也不停止目标。因为隐式父子边先于显式等待成立，互等的双方中被拒绝的固定是子项一方。

**ask / send**（[message.ts](message.ts)）：`ask` 先从目标原始历史确定**最近一次闭合边界**的物理 index,再经 `DelegationPort.readContext(key,throughIndex)` 固定并授权该前缀的摘要投影,用 `buildInteractiveMessages` 保留完整工具声明与 provider 回执身份,追加固定问答指令和问题后冻结一次无工具请求。请求首批克隆保存目标实际 HistorySnapshot 的私有 `historySource:{branchId,head,untilCommit,conversationKey,conversationId}`,并保留与其 `untilCommit` 相等的 `historyUntilCommit`;来源身份在 History 授权回调前捕获,不取 request 出生时或最新镜像的坐标,loop 的 branchId/head 保持 null。闭合 index 只裁消息,不缩小物理提交上界;来源字段不进入模型 wire 或预算估值。之后读取 ask 回执时,History 从同路径该上界恢复原始来源与当时采用,不随新的滚动摘要或后来来源扩大。ask 沿发送方的 attempt、期限与停止信号采样，不修改目标历史、不等目标的主 turn，答案作为发送方的工具回执返回。它的冻结请求因此写 `purpose="ask"`（不是主回答的 `answer`），`owner` 是**发送方**对话与原输入——被问目标的对话只是取样来源，不因被问而获得归属（E3，见 [core/model](../../model/README.md)）。`send` 以 callRef 作为稳定消息身份，把接收事实（`inbox:<callRef>`，`delivery:pending`）与 accepted 回执**同批提交**；目标在模型/批次闭合后按接纳顺序消费，消费状态与追加的消息同批写入，内部消息带发送方 id 并显式声明"参考材料而非授权"。目标已收尾 → `target-finished`。`send` 经共享 [inbox.ts](../inbox.ts) 的同步 `deliver(next-step)` 保留同树定位、working/turn 检查和当前 read 的原顺序,原 inbox 记录仍交回工具批次;`consume` 以同一 owner 的 `claim` 合并确定 pending 集的消费修订和按 `Caller.history()` 物理末尾构造的消息,由原边界一次提交,空集不写入。两者的材料读取都要求当前 read 授权（`requireMaterialRead`）。

**收尾**（[`closeChild`](child.ts)、[cancel.ts](cancel.ts)、[receipts.ts](receipts.ts)）：父级成功提交前先消费已接纳消息、等所有所属 child 收尾（`readyToFinish`）；主 conversation 可额外传同步 `interrupted` 判据,在进入 join 前与每次通知后检查有效外部 steer 或主 turn 失效并返回 false,让 session 放弃旧候选;回调不 claim、不写入,child/workflow 省略该参数并保持原等待约束。停止、期限、撤权与 session 关闭沿父子关系下传。`conversation_cancel` 只作用于**本 turn 的直接子项**，收尾整棵子树（一次性提交，最深优先）：未回执的 call 配对为失败回执、pending 的 inbox 消息标为 discarded、各子项记录写终态。取消是本地停止，不宣称撤销外部副作用；兄弟与父级继续执行。委派父级不限于 interactive 主 conversation：channel 声明 `delegation` 时，workflow 的调查以第 0 代身份驱动同一套机制（见 [core/execution/workflow](../../execution/workflow/README.md)），其输入终态批次同时配对调查的未回执协调调用并级联收束调查子树。

**workflow invocation 监督（S7）**：只有 workflow 调查创建的 child 捕获原 `Caller` 不可变的 signal／qualify 与清理 sink，创建 append 成功后经原 start 回调纯加载 opening messages、登记并启动；拒写或 receipt 回调撤销不留下 carrier／driver。孙级沿创建链继承，不在复用 carrier 写当前 token；原 invocation 关闭会结束模型、工具、ask、observe 和 join 的等待。准备及宿主回调之后的新派发、材料消费与成功采用复核原资格；原 pending attempt 和工具停止配对仍经 Session 的通用清理，不因失效资格被全部挡掉。Context 从本模块既有 children 选择同 signal 的 drive 有限等待，不新增任务表。显式恢复重建不携带旧进程 token；interactive／主 turn 缺省保持原输入生命周期。

**恢复**（[`resumeAfterRestart`](child.ts)）：子项记录、消息与 inbox 都从 Journal 重放（`adoptChildren` 校验记录形状、消息位置连续与配对，坏形状 → `corrupt-session`）。被打断的 turn 经显式 `recover()` 续行：挂起在已接纳 `observe(wait)` 上的子项重新进入原等待（`resumeWait` 只重读事实，若收尾已为它配对则不再写），同一批次里与等待并列声明的其余调用先按 failed/`result-unknown` 收束并配对回执（它们可能已派发却没有留下证据）；S6 声明中的 false 调用闭合为 `not-executed`，true 与旧 absent 按原失败原因闭合；恢复中的 admitted wait 先保留原位置，原 wait 回执及它后方尚未派发的 false siblings 在同一次完成批按模型顺序配齐，之后才允许下一模型。旧串行未带标记的同批兄弟仍沿原 `failed/result-unknown` 收尾路径。其余子树以 `failed/result-unknown` 收尾。子项身份、代数与父关系不因重启改变，也不重新占 `maxChildren` 名额。

**固定 History 消费**:真实 session 通过 `DelegationPort.historyConversations` 在当前固定分支快照中收窄历史树,`requireSameTree` 的 ask/send/observe 目标解析因此拒绝未继承的兄弟 child;继承 child 的条目与 `history()` 保持截点版本和原身份。`readHistory(conversationKey)` 保留固定路径的原始历史读取口。child 新模型请求使用 `readContext(conversationKey)` 返回的完整模型投影与同次 `historySource`,在原资格检查后、原请求首批提交前克隆来源;来源是 child 自身 key/CID,在 History 授权回调前固定,不从后来 live 记录补坐标。`readContext(conversationKey,throughIndex?)` 返回结构型 `{messages,untilCommit,historySource}`（来源为只含 branchId/head/untilCommit/conversationKey/conversationId 的五字段坐标）;ask 仍传最近闭合边界,child 省略裁剪参数。来源仅在 request 私有记录中保存,不进入模型 wire 或预算估值;端口类型由 core 定义,不导入 session 类型,也不触发 child 自身压缩。全卷 `children`、`Caller.history()` 的物理追加位置和等待/收尾调度不因读取投影改变;具体边界由 [session/history.ts](../../../session/history.ts) 拥有。

## 已知偏离（相对共同合同全量语义）

- **工具列表顺序**：系统工具追加在用户工具之后（`…, end, read_artifact, conversation_create, observe, cancel, message`），Python 把委派工具排在 `read_artifact`/`end` 之前。集合一致，顺序不同。
- **主 conversation id**：本实现用固定 `"main"` 作为主 conversation 的身份（与 journal 记录键一致），Python 用生成的 UUID；子项前缀与 `conversationId` 归属判定因此以 `"main"` 为准。workflow session 没有主 conversation,调查是第 0 代根、以自身 journal 键（`conversation:investigation:<key>`）参与树索引。
- **子项没有独立的 `turn:` 记录**：子项把 turn id 存在自己的 conversation 记录里，终态写在同一条记录上；Python 额外提交 `turn:<childTurn>`。因此"子项 turn 终态"在 TS 里读的是子项记录。
- **等待期没有额外模型/工具许可队列**：本实现不增加委派专用许可；S6 的 `maxConcurrentTools` 只限制各 conversation 单批普通工具，协调等待是屏障，`maxChildren` 仍独立，因此不引入跨 conversation 的单许可互锁。
- **子项驱动的停止条件**：驱动循环同时检查子项自身是否仍 `working`、`closing` 与原输入是否已收尾（`DelegationPort.inputSettled`）。interactive 的输入不写 `inputRecord`（那是 generation/workflow 的记录形状），因此第三条在 interactive 上恒为 false；子项实际由 turn 收尾时的级联关闭（cancel/失败）与完成前的 join 结束。`blocked` 的 turn 既不 join 也不级联关闭子项——子项驱动没有收到停止信号，按代码路径会继续推进到各自终态（该场景目前没有专门测试）。
- **workflow 恢复不续等调查**：workflow 的恢复把被打断的调查连同其委派子树整体收尾重建（见 [core/execution/workflow](../../execution/workflow/README.md)），不像 Python 那样保留挂起在 observe 等待上的调查并续等；interactive 的主 turn 恢复仍续等（`resumeAfterRestart`）。
- **未实现**：跨 session 或跨根的观察（一律 `conversation-forbidden`）、按 `owner` 聚合 ask/child 用量的范围解析（请求已带归属,E3;读路径接线随 F11-2）、派生份数上限与重试预算。

## 文件

- [`index.ts`](index.ts)：本模块对 [conversation](../README.md) 与 [session](../../../session/README.md) 的再导出面，不承载逻辑。
- [`state.ts`](state.ts)：`DelegationState`（冻结的 `maxGeneration`/`maxChildren`/`targets`、children 与 inbox 内存索引、等待者、`closing` 标志、经 session 的提交边界）、`DelegationPort`(含 `historyConversations`/`readHistory` 与 child 完整投影、ask 闭合前缀共用的 `readContext` 固定读口)/`MainAdapter`/`Caller`/`ConversationEntry`/`InboxRecord` 类型、conversation 索引（`conversations`/`requireSameTree`/`rootKey`：interactive 以主 conversation 为根，workflow 以调查为根，索引条目经 `DelegationPort.investigations` 提供）、有界摘要（`summary`/`activity`）、`suspendedCall`（尾随的已接纳等待：`running` 且带 prepared 快照；无 prepared 的派发标记不算）、`childrenOf`/`childKey`/`inboxKey`/`callRecord`、按 change id 路由的重放采用（`adopt`）。
- [`child.ts`](child.ts)：`Child` 载体与 `ChildRecord` 形状、`prefixText`、`createChild`（稳定 key/冲突/边界校验/原子创建批与回执）、`allowedTarget`、子项驱动循环（`startDrive`/`driveChild`/`runRound`(新冻结请求经端口读取固定历史，工具分支透传实际 `DispatchResult` 给共享声明生产者)/`send`/`roundFailure`/`rememberPlainText`/`settleChild`）、终态与子树收尾（`closeChild`/`closeSubtree`/`stageTurnClosures`/`stageCascade`）、重放与恢复（`adoptChildren`/`restoredChild`/`loadChildMessages`/`resumeAfterRestart`）。
- [`observe.ts`](observe.ts)：`conversation_observe` 的目标解析（`resolveTargets`，上限 `MAX_TARGETS`）、快照/消息/完成三态（`runObserve`）、挂起与返回（`awaitTargets`/`observeValue`）、恢复的等待续行（`resumeWait`）与每轮开始钩子（`beforeRound`：续行已接纳等待前先收束被打断批次的其余调用）。
- [`message.ts`](message.ts)：`conversation_message` 的 `ask`（`closedHistory` 物理末端 + 端口已授权摘要投影 + 完整 wire 消息 + `ASK_INSTRUCTION` + 首批克隆目标 `historySource` 与 `historyUntilCommit` 冻结上界及预算检查）与 `send`（inbox 接纳、`target-finished`、当前 read 授权）、消息消费（`pendingFor`/`consume`/`discardPending`）与内部消息文本。
- [`cancel.ts`](cancel.ts)：`conversation_cancel` 只解析本 turn 的直接子项，再把整棵子树按 `cancelled` 收尾。
- [`receipts.ts`](receipts.ts)：批次无法自己完成的回执写入——等待接纳（`admitCall`，替换当前调用的 S6 false 占位而不改 siblings）、续行返回（`completeCall`，原 wait 与后方 false 未派发项按原序同批配对），以及收尾时为未回执 call 配对（`stageOpenClosures`，false 为未执行，其余为失败；`keep` 留下续行等待，`closeInterruptedBatch` 保留后方 false 至 wait 完成并维持旧 absent 的结果未知路径）。
- [`specs.ts`](specs.ts)：四个保留工具的 schema 与固定指引、`offer(maxGeneration, generation)`（深层隐藏 create）、`prepareArguments`（schema 子集 + 拒绝未声明字段）。
- [`tools.ts`](tools.ts)：`runCoordination` 的派发：校验后按保留名路由到 create/observe/cancel/message，并把 staged facts（子项创建批、inbox 接纳）交回工具批次同批提交。
- [`waitGraph.ts`](waitGraph.ts)：唤醒（`notify`/`watch`，可选期限与 workflow invocation signal）、父级 join（`joinChildren`，可选 caller 原资格）、完成前闸门（`readyToFinish`）、依赖边构建（`edges`/`waitEdges`）、环检测（`deadlockTarget`/`reaches`）。

上一级：[conversation](../README.md) · [core](../../README.md) · [TypeScript README](../../../../README.md)
