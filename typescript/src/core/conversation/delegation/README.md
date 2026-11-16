# delegation：受监督的父子对话

委派让一个 conversation 创建**同 session 内的子 conversation**，与它并行推进，再按需观察、等待、问答或停止。子项不是新 session、不是新 submission：它与父级共享同一个 Journal 提交边界、同一个外部输入的期限与停止信号，只在记录上拥有自己的 conversation id、turn id、消息命名空间与锁定工具集。

## 架构位置与职责边界

位于 [conversation](../README.md) 之内、[tool](../../tool/README.md) 之上：一次协调调用是普通 ToolCall，走同一套参数校验、当前授权、持久接纳、证据与 assistant/tool 配对路径（[tool/batch](../../tool/batch.ts) 识别保留名后转交本模块）。
- 本模块决定"子项如何创建、何时算收尾、谁能观察谁、等待何时返回"；
- 记录形状与解析归 conversation，模型请求与 attempt 归 [model](../../model/README.md)，输入接纳、停止决定与提交边界归 [session](../../../session/README.md)。

core 不反向导入 session：
- 本模块经 [`DelegationPort`](state.ts) 这个结构化端口取得提交、授权、凭证、期限与停止信号能力，并用 `attemptObservation(ref, number)` 将 child/ask 的本次真实身份显式绑定到 Session 持有的累计句柄；
- 终态写入、停止汇总及拒写后的观测保留由 Session 原批负责。
- `Session` 在 [session](../../../session/README.md) 侧满足该端口，`InteractiveSession` 提供主 conversation 的 `MainAdapter`，因此每次写入仍经过同一个提交边界，冷重放与在线执行重建同一状态。

`DelegationPort.trackTool(callRef)` 同样薄转发 Session 唯一的本地 active 集合；
- `child.ts` 将该端口传给其 ToolChain。
- `tools.ts` 在原授权与 schema 解析后的实际协调操作前登记，并在操作真实等待退出后释放；
- `observe.ts` 的显式恢复以原 admitted callRef 登记等待，普通派发与恢复各只登记一层。
- 停止或关闭使 observe 退出即可释放，但 child 的宿主工具若吞 abort，仍由工具 worker 的真实 Promise 结算释放。
- 登记不写 Journal、不授予执行权，冷重放不恢复本地活动。

扩展阅读：共同合同 [conversation-delegation](../../../../../openspec/specs/conversation-delegation/spec.md)；声明形状见 [definitions/delegation.ts](../../../definitions/delegation.ts)。

## 当前能力

### **创建**

- （[`createChild`](child.ts)）：`conversation_create {key,target,material?}` 在**父 turn** 里按稳定 key 定位子项——同 turn 同 key 且 target/material 相同则找回同一个 child（重试不重复创建），不同则 `delegation-key-conflict`。
- 合法目标由冻结声明决定，
- 越界依次返回 `delegation-target-not-allowed`（details `{constraint:"target", target, conversationId}`）、
- `delegation-generation-limit`（`{constraint:"generation", limit, actual, conversationId}`，
- `actual` 是尝试的下一代）、
- `delegation-capacity`（`{constraint:"capacity", limit, actual, conversationId}`，
- `actual` 是当前仍 `working` 的子项数；
- 同 session 内该数 ≥ `maxChildren`）。
- 这些 details 随原 call 保存，不包含 material。
- 创建批次把子项记录、它的 system 前缀消息、材料消息与创建回执**原子提交**，回执形如 `{conversationId, generation, status, wait:{conversationIds:[id], wait:true}}`；
- 回执落盘后子项的驱动才启动（`start`），父级立即拿回身份继续自己的工作。
- 同一提交写入记录 `birthTools`（用户工具名，按目标声明顺序）：channel 声明的用户工具上限 ∩ 目标配置当时解析出的工具面 ∩ 原输入冻结选择（`selection.conversations["delegate:<target>"].tools`）∩ 创建时当前授权。
- 交互 channel 的 `tools=[]`、workflow/loop 没有 channel 级用户工具、输入未开放该选择位或尚无 `selection` 时该侧不限制；
- 显式拒绝剔除该工具，授权不明则 `authorization-unavailable` 且不提交 child。
- 交集为空仍可创建，只是没有用户工具，系统工具照常。
- 此后 child 的面只读这份记录：父级放宽、装配刷新改配置或授权扩大都不扩张已存在的 child，同 key 幂等找回不重算。

### **子项载体**

- （[`Child`](child.ts)）：独立 conversation id、独立 turn id、独立消息命名空间 `message:<conversationId>:<index>`、按记录 `birthTools` 锁定的工具集（用户工具 + 锁定 `end` + `read_artifact`，达到 `maxGeneration` 时不再暴露 `conversation_create`）。
- 子项每轮按**创建它的输入**上已冻结的 `selection` 在该 `delegate:<target>` 选择器上取模型与额度；
- 该 selection 的 `maxModelCalls` / `maxToolCalls` 是整棵外部提交的共享额度，子项 answer、其摘要和 ask 的冻结都计入，且与提交同一次同步调用；
- channel 自己声明的 `limits.maxModelCalls` 另按**该 child 对话**计：每轮冻结前、每次派发前、其 summary 冻结与每次 attempt 前、以及它发出的 ask 冻结前都复查本对话 answer／summary／ask 的持久 attempt，用满即把该 child 收尾为 `failed/model-limit`，接纳它的输入继续；
- 普通工具以记录里的出生面为上限，选择只能再收窄，不读当前显式层，也不读目标配置的当前工具声明（模型换绑走目录，前缀仍带自己的完成义务）。
- 子项的 system 前缀由 SDK 组装：guard 围栏 + 目标指令 + end 完成义务 + 身份段（自身 id、代数、**父 conversation id**）。
- 子项只在 end 候选通过校验时 completed，纯文本停止会追加运行时完成协议反馈并继续（与 F6 调查同构）。
- 无工具纠正分支直接消费本次 `DispatchResult`，仅显式已采用 responseRef 才在原 assistant＋反馈两消息批保存原 text、独立完整有序 blocks 与引用；
- 身份仍取 child 原 index／时间／input／turn，反馈 user 不带 blocks/ref，缺引用保持原文本形状，length 仍沿原纠正循环。
- 该批在全部原宿主回调之后、紧邻提交前复核 child 记录仍为 working 且 session 未 closing：宿主同步 cancel／close 已先行时整批不写，已采用 result 与 attempt 保留；
- invocation 绑定 child 的原 qualify 仍先行抛出，不被本地门掩盖。
- 子项将实际内部 `DispatchResult` 传给共享工具批次；
- 仅其显式已采用 responseRef 使原声明保存同一 text 与完整 blocks 副本，无引用迟到结果保持原空正文配对。
- 子项工具链沿用所属 channel/session 固定的 `maxConcurrentTools`、原输入期限及自身 working/closing 派发资格，交给 [core/tool](../../tool/README.md) 的同一批消费者；
- 并发额度只作用于该 child 的单批普通工具，不占用或放大 `maxChildren`。
- 工具总额度在每批派发前由原 child turn 的持久 call 身份派生，父级与后代不混计，running/terminal 替换不重复计费，恢复仍消费原额度；
- S6 验收补齐了既有 child 入口每批把已用数传0的缺口，该问题并非并行分组引入。
- 子项的 `read_artifact` 归属仅看该 child 自身的提交历史，并叠加当前批次已产生的事实，不借用父级分支内容。
- `Child.isDriving` 是仅进程内的只读驱动状态，由原 `startDrive`／finally 维护，供活动快照核对同 conversationId／turnId；
- 不能用 `drive` Promise 仍被引用推断活动，冷重放为 false。

### **观察与等待**

- （[`runObserve`](observe.ts)、[waitGraph.ts](waitGraph.ts)）：`conversation_observe {conversationIds?,wait?}` 只读已提交事实，返回有界活动摘要（身份、代数、状态、当前活动与计数），不返回历史正文；
- 省略 `conversationIds` 时取当前 turn 的直接子项，超过 100 个 → `observation-too-large`。
- `wait:true` 在同一串行边界先经 [`releasedWait`](waitGraph.ts) 看这一次能否返回。
- 返回与删边是两件事。
- 本等待所属 conversation/turn 已有当前可投递消息（同一 `completionGate` 判据：空来源可投递、拒绝/不可确认不可投递）→ `message`：这只决定此刻能否返回。
- 来源需要当前 read 时，允许可被撤销，**不参与边构造**。
- 没有目标或任一 wait-any 目标已不再 working → `completed`，同样只决定能否返回，不删边。
- 本次自己不能返回时，先在同一串行段结算同 session 内其它已接纳且已满足返回条件的 `observe(wait)`：能提交配对回执的，回执落盘后才构图；
- 停止、期限、当前 execute 授权或原执行资格不允许，或提交被拒绝时，该等待仍占边。
- 然后才检测等待图，通过后才把原 ToolCall 持久为 `running`（不新建 wait id、不新建任务、不发模型请求）；
- 成环抛 `wait-deadlock`，不留下已接纳的 running 记录。
- 恢复时，已经能按 `message` 返回的等待在让出之前写完回执；
- 目标已终结的 `completed` 回执留在让出之后，避免在同步重启里提前发布结果。
- 边不因目标状态或可读消息消失，只有调用离开 `running` 之后才没有这组边，恢复也不会把已结束调用重新画回去。
- 构图、结算时的再次授权和恢复的参数准备都先经 `originalArguments` 还原 `rawArguments`：内联原文原样使用，精确 `argumentsRef` 标记读回 artifact；
- 读回失败是 `corrupt-session`，不把标记当成省略了目标。
- 多一个键的参数仍当内联原文。
- 已接纳的 `running` 记录本身保存完整原文，不在接纳时引用化。
- 回执 reason 为 `snapshot` / `message` / `completed`，消息优先于 completed。
- 现场入口、等待循环和恢复共用这一顺序。
- turn 归属在首次派发与恢复都取该 conversation 自己的 turn（child 取记录 turn，重放输入取原接纳 turn），不取打开输入的那个父/主 turn。
- 等待循环里"复查事实"与"注册唤醒"之间没有 await 点，因此不存在丢失唤醒的窗口；
- 通知只负责唤醒，返回值按已提交记录重新读取。

### **等待图**

- （[waitGraph.ts](waitGraph.ts)）：依赖边只由两种已提交形状派生——隐式的"父级必须等未终结子项收尾"边与每个 conversation 已接纳且调用仍为 `running` 的 `observe(wait)` 边——因此重启按当前事实重建同一张图，不保留已结束调用的边。
- 显式等待是一整组边，指向仍能解析的全部目标，不看目标此刻是否 `working`。
- 目标已终结、目标列表为空或当前有可投递消息都只是返回条件，不是删边依据；
- 配对收尾事实提交后整组边才消失。
- 当前可读的消息可以撤销，所以它不参与构边：读被收回后边还在，两个 observe 不会因此同时停在 `running`。
- 返回条件尚未成立时才做环检测，候选目标沿现有依赖可达 caller（含自身）→ `wait-deadlock`，details 为 `{constraint:"wait-cycle", conversationId, targetConversationId}`，不挂起也不停止目标。
- 接纳下一次阻塞等待前，同一串行段先结算已满足返回条件的既有等待并提交回执，再按最新事实构图；
- 回执写不进去就不省略边。
- 恢复用同一顺序复核：`message` 在让出前完成原调用，目标已终结的 `completed` 在让出后写回执，都不写成 `wait-deadlock`；
- 仍被阻塞的环同样拒绝，不把它续成真实等待。
- 因为隐式父子边先于显式等待成立，互等的双方中被拒绝的固定是子项一方。

### **ask / send**

- （[message.ts](message.ts)）：`ask` 先从目标原始历史确定**最近一次闭合边界**的物理 index,再经 `DelegationPort.readContext(key,throughIndex)` 固定并授权该前缀的摘要投影,用 `buildInteractiveMessages` 保留完整工具声明与 provider 回执身份,追加固定问答指令和问题后冻结一次无工具请求。
- 该请求抄**发送方输入**已冻结的 `selection`、选择器取被问会话的(主对话为 `main`,因此按预设替换前缀;child 为 `delegate:<target>`;调查为其 configuration 名),不读当前显式层。
- 请求首批克隆保存目标实际 HistorySnapshot 的私有 `historySource:{branchId,head,untilCommit,conversationKey,conversationId}`,并保留与其 `untilCommit` 相等的 `historyUntilCommit`;
- 来源身份在 History 授权回调前捕获,不取 request 出生时或最新镜像的坐标,loop 的 branchId/head 保持 null。
- 闭合 index 只裁消息,不缩小物理提交上界;
- 来源字段不进入模型 wire 或预算估值。
- 之后读取 ask 回执时,History 从同路径该上界恢复原始来源与当时采用,不随新的滚动摘要或后来来源扩大。
- 冻结之后、登记 attempt 之前,`exceedsContext` 按**目标模型**窗口判定这一请求:输入估值取自共享 `llm/protocol.estimateInputTokens`(与主 turn、压缩同一函数),因此同一条历史在 ask 与主轮次得到同一 `context-budget` 结论,不复算第二份字节估算;
- `estimatedInputTokens + maxOutputTokens >= contextTokens` 即 `context-budget`,未声明窗口的模型不设限。
- ask 沿发送方的 attempt、期限与停止信号采样，不修改目标历史、不等目标的主 turn，答案作为发送方的工具回执返回。
- ask 在冻结请求的同一窗口占用**发送方**对话的 channel `maxModelCalls`：用满则以 `model-limit` 收束整次 ask，请求不冻结、provider 零调用。
- 凭证解析与 execute 检查之后、登记 pending attempt 之前,ask 还对这份冻结目标 History 做一次 `recheck()` 并按当前 `read` 复核该请求的完整 `sources`:拒绝 → `forbidden`,不可确认 → `authorization-unavailable`,provider 零调用且不登记 attempt。
- 它的冻结请求因此写 `purpose="ask"`（不是主回答的 `answer`），`owner` 是**发送方**对话与原输入——被问目标的对话只是取样来源，不因被问而获得归属（E3，见 [core/model](../../model/README.md)）。
- `send` 以 callRef 作为稳定消息身份，把接收事实（`inbox:<callRef>`，`delivery:pending`）与 accepted 回执**同批提交**；
- accepted 回执提交后 `waitGraph.notify` 唤醒挂起的 observe（被拒/失败不通知），但 send 不唤醒接收方执行、不消费消息——消息保持 pending 到接收方自己的边界。
- 目标在模型/批次闭合后按接纳顺序消费，消费状态与追加的消息同批写入，内部消息带发送方 id 并显式声明"参考材料而非授权"。
- 目标已收尾 → `target-finished`。
- `send` 经共享 [inbox.ts](../inbox.ts) 的同步 `deliver(next-step)` 保留同树定位、working/turn 检查和当前 read 的原顺序,原 inbox 记录仍交回工具批次;
- `consume` 以同一 owner 的 `claim` 合并确定 pending 集的消费修订和按 `Caller.history()` 物理末尾构造的消息,由原边界一次提交,空集不写入。
- 两者的材料读取都要求当前 read 授权（`requireMaterialRead`）。
- 明确拒绝只失败这一次协调调用，code 为 `conversation-forbidden`，details 为 `{constraint:"material-read", conversationId}`，不指名来源调用，也不撤销父执行；
- 授权不明保持 `authorization-unavailable` 且不发明 details。

### **材料来源闭包**:

- `send` 冻结的 `sources` 是该发送方已接触材料的真实集合——它自己已提交的**全部**工具回执(不按 turn 裁剪)按各自 call 记录解析出的来源、它消费过的内部消息所转述的来源,以及同一输入选定的 `skill:<id>`,去重保序;
- 不聚合父或兄弟历史。
- 每条回执先取 call 记录 `sources`(派发时冻结的集合);
- 旧记录缺失时 `read_artifact` 沿 `artifactRef` 找到更早的原始 producer 递归取来源、ask 取该冻结请求的 `sources` 加目标闭包,其余按 `session.toolSources` 快照里该名字的声明——都不读当前注册表,未声明即 `authorization-unavailable`,不缩成空集。
- ask 成功回执把自己的 call 记录 `sources` 冻结为目标闭合快照的材料闭包(闭合历史里的工具回执来源加它消费过的转述来源),因此之后即使目标工具定义被改写或移除,转述回答仍按原来源检查;
- 旧 ask 缺该字段时用请求里的 `historySource` + `historyUntilCommit` 从固定 records 还原目标原文与每条回执来源,冻结身份不一致为 `corrupt-session`,不静默读成空集。
- `send` 因此经 `sentSources` 冻结自己的集合,并把同一次检查做成两问:发送方既有 `requireMaterialRead` 之后按 `{action:"read",channel,sessionId,principal,sources}` 检查**接收方**对同一集合的当前 read(空集合不回调宿主),拒绝 → `conversation-forbidden` + `{constraint:"material-read",conversationId}`,不明 → `authorization-unavailable`。
- entry 冻结 `{messageId,senderConversationId,targetKey,targetTurn,content,delivery,sources}` 与 accepted 回执同批提交。

### **消费与完成门**:

- `consume` 在追加前逐条复查已冻结来源,只 claim 本次仍放行的条目——拒绝或不可确认的保持 pending,冻结请求因此不会拿到接收方已无权读取的材料;
- 内部消息条目带上转述来源(`sources`),后续请求与再次 send 继续传递同一集合。
- `readyToFinish` 用同一判据把 pending 分成三态:`consumable` 允许 defer(下一轮消费后才收尾)、明确拒绝失败为 `conversation-forbidden`、不可确认是既有 `authorization-unavailable` blocked 检查点——成功终态不得丢弃已接纳消息;
- 授权回调期间新接纳的消息未被本次判定覆盖,候选继续 defer。
- 每次 claim 都逐条重入宿主做来源检查,所以停止、关闭、已收尾输入与期限必须在 claim 前和完成门之后各重读一次:`readyToFinish` 用带 `qualify` 的 caller 视图(被 guard 的 caller)让 claim 在载体已终结时抛 `cancelled`、期限已过时抛 `deadline`,并在门回调返回后重查同一组事实再决定 defer/失败/放行;
- interactive 主 conversation 与其 child 自己没有资格回调,该视图补上这次重读。
- child 作为接收方时同一三态:它没有自己的 blocked 状态,不可确认既不终结也不丢弃——end 回执照常配对、消息保持 pending、child 保持 working,检查点落在创建它的输入上(`DelegationPort.blockOwner`),获准 `recover()` 后由 `resumeParked` 在同一 child conversation/turn 上重新驱动,消息在下一边界消费恰一次后以正常终态收束;
- 明确拒绝仍走 child 自己的 failed/`conversation-forbidden` 失败路径。
- 失败的 turn 在同批把该 turn 的 pending entry 标为 `discarded`(取消/失败时未消费消息保持明确未处理,不流入下一主输入)。

### **收尾**

- （[`closeChild`](child.ts)、[cancel.ts](cancel.ts)、[receipts.ts](receipts.ts)）：父级成功提交前先消费已接纳消息、等所有所属 child 收尾（`readyToFinish`）；
- 主 conversation 可额外传同步 `interrupted` 判据,在进入 join 前与每次通知后检查有效外部 steer 或主 turn 失效并返回 false,让 session 放弃旧候选;
- 回调不 claim、不写入,child/workflow 省略该参数并保持原等待约束。
- 停止、期限、撤权与 session 关闭沿父子关系下传。
- `closeChild` 是 child 成功终态的最后读点:完成门来源回调之后重查 child 自己的状态、创建它的输入、`closing` 与期限——已终结/关闭返回不重写,输入已收尾或期限已过改为 `cancelled`/`failed`+`deadline`,仍有可投递消息或未判定消息时 defer,不可确认配对 end 回执后抛给 `blockOwner`,明确拒绝本地 failed;
- 已提交的 end 回执先于完成门的 claim 落盘,所以 claim 按它之后的 count 追加,deferred 不会覆盖已消费消息。
- child 的迟到结果由 `handleResult` 以 child 自己的终态为闸门:不再派发、不再询问宿主 `execute`、不发布候选;
- 带 toolCalls 的结果先把声明写入 child 历史,再按该终态原因把每个调用闭合为 `not-executed` 并各配一条回执,纯文本没有完成动作可保留,只闭合此前未配对的调用。
- 调查的 deferred end 回执随候选暂存,完成门 claim 之后由 `retainEnd` 按当前消息数重排其声明与回执,不重写已提交的格子。
- `conversation_cancel` 只作用于**本 turn 的直接子项**，收尾整棵子树（一次性提交，最深优先）：未回执的 call 配对为失败回执、pending 的 inbox 消息标为 discarded、各子项记录写终态。
- 取消是本地停止，不宣称撤销外部副作用；
- 兄弟与父级继续执行。
- 委派父级不限于 interactive 主 conversation：channel 声明 `delegation` 时，workflow 的调查以第 0 代身份驱动同一套机制（见 [core/execution/workflow](../../execution/workflow/README.md)），其输入终态批次同时配对调查的未回执协调调用并级联收束调查子树。

### **workflow invocation 监督（S7）**：

- 只有 workflow 调查创建的 child 捕获原 `Caller` 不可变的 signal／qualify 与清理 sink，创建 append 成功后经原 start 回调纯加载 opening messages、登记并启动；
- 拒写或 receipt 回调撤销不留下 carrier／driver。
- 孙级沿创建链继承，不在复用 carrier 写当前 token；
- 原 invocation 关闭会结束模型、工具、ask、observe 和 join 的等待。
- 准备及宿主回调之后的新派发、材料消费与成功采用复核原资格；
- 原 pending attempt 和工具停止配对仍经 Session 的通用清理，不因失效资格被全部挡掉。
- Context 从本模块既有 children 选择同 signal 的 drive 有限等待，不新增任务表。
- 显式恢复重建不携带旧进程 token；
- interactive／主 turn 缺省保持原输入生命周期。

### **恢复**

- （[`resumeAfterRestart`](child.ts)）：子项记录、消息与 inbox 都从 Journal 重放（`adoptChildren` 校验记录形状、消息位置连续与配对，坏形状 → `corrupt-session`；
- `birthTools` 缺失、含非字符串或重复名字同样是 `corrupt-session`）。
- 重放后的用户工具面是记录 `birthTools` ∩ 当前 target 面：部署后新增的工具不复活，记录里的工具因定义消失而不可派发。
- 被打断的 turn 经显式 `recover()` 续行：挂起在已接纳 `observe(wait)` 上的子项重新进入原等待（`resumeWait` 只重读事实，若收尾已为它配对则不再写）。
- 已接纳指 `running`、prepared 非空、且不是 `dispatchStarted: false`；
- 接纳提交会去掉这个 `false`。
- 同一批次里尚未跨过自己线性化点的兄弟（协调占位与未轮到的普通调用都是 `false`）闭合为 `not-executed`；
- `true` 与旧 absent 的已派发标记仍按 failed/`result-unknown`。
- 恢复中的 admitted wait 先保留原位置，原 wait 回执及它后方尚未派发的 false siblings 在同一次完成批按模型顺序配齐，之后才允许下一模型。
- 旧日志里缺席该字段的同批兄弟仍沿原 `failed/result-unknown` 收尾路径。
- 其余子树按该 child **自己最后回答轮已判定的 code** 收尾（`childVerdict`：按 `owner`＝该 child 的 submission/turn/conversation 且 `purpose` 为 `answer`／缺省过滤冻结请求，取最后一个有 attempt 的匹配请求的最后一个 attempt，`judgedFailure` 认可才用）；
- 崩溃没有留下判定时才是 `failed/result-unknown`。
- 子项终态只写 `code`：child conversation 没有诊断字段，attempt 记录上的 `error.details` 保持原处，不复制到终态。
- 子项身份、代数与父关系不因重启改变，也不重新占 `maxChildren` 名额。

### **固定 History 消费**:

- 真实 session 通过 `DelegationPort.historyConversations` 在当前固定分支快照中收窄历史树,`requireSameTree` 的 ask/send/observe 目标解析因此拒绝未继承的兄弟 child;
- 继承 child 的条目与 `history()` 保持截点版本和原身份。
- `readHistory(conversationKey)` 保留固定路径的原始历史读取口。
- child 新模型请求使用 `readContext(conversationKey)` 返回的完整模型投影与同次 `historySource`,在原资格检查后、原请求首批提交前克隆来源;
- 来源是 child 自身 key/CID,在 History 授权回调前固定,不从后来 live 记录补坐标。
- `readContext(conversationKey,throughIndex?)` 返回结构型 `{messages,untilCommit,historySource}`（来源为只含 branchId/head/untilCommit/conversationKey/conversationId 的五字段坐标）;
- ask 仍传最近闭合边界,child 省略裁剪参数。
- 来源仅在 request 私有记录中保存,不进入模型 wire 或预算估值;
- 端口类型由 core 定义,不导入 session 类型。
- child 的 answer 轮在同一固定投影上调用共享 compaction:本地预算与 endpoint `context-overflow` 共用一次机会,与主 turn 和调查相同;
- ask 仍不压缩。
- 全卷 `children`、`Caller.history()` 的物理追加位置和等待/收尾调度不因读取投影改变;
- 具体边界由 [session/history.ts](../../../session/history.ts) 拥有。

## 已知偏离（相对共同合同全量语义）

- **工具列表顺序**：系统工具追加在用户工具之后（`…, end, read_artifact, conversation_create, observe, cancel, message`），Python 把委派工具排在 `read_artifact`/`end` 之前。集合一致，顺序不同。
- **主 conversation id**：
  - 本实现用固定 `"main"` 作为主 conversation 的身份（与 journal 记录键一致），Python 用生成的 UUID；
  - 子项前缀与 `conversationId` 归属判定因此以 `"main"` 为准。
  - workflow session 没有主 conversation,调查是第 0 代根、以自身 journal 键（`conversation:investigation:<key>`）参与树索引。
- **子项没有独立的 `turn:` 记录**：子项把 turn id 存在自己的 conversation 记录里，终态写在同一条记录上；Python 额外提交 `turn:<childTurn>`。因此"子项 turn 终态"在 TS 里读的是子项记录。
- **请求级 `sources` 的派发前复查只覆盖 `skill:<id>`**：
  - `send` 冻结的转述来源会随消费进入历史并写入后续冻结请求的 `sources`，但派发窗口 `outbound`/`History.recheck` 目前只按 `skill:<id>` 与冻结 History 的原 producer 问询；
  - Python 在同窗口按整份 `request.sources` 复查。
  - 消费与完成门已逐条复查，故材料不会在无权状态下进入接收方历史。
- **等待期没有额外模型/工具许可队列**：本实现不增加委派专用许可；S6 的 `maxConcurrentTools` 只限制各 conversation 单批普通工具，协调等待是屏障，`maxChildren` 仍独立，因此不引入跨 conversation 的单许可互锁。
- **子项驱动的停止条件**：
  - 驱动循环同时检查子项自身是否仍 `working`、`closing` 与原输入是否已收尾（`DelegationPort.inputSettled`）。
  - interactive 的输入不写 `inputRecord`（那是 generation/workflow 的记录形状），因此第三条在 interactive 上恒为 false；
  - 子项实际由 turn 收尾时的级联关闭（cancel/失败）与完成前的 join 结束。
  - 完成门不可确认时 child 不关闭、只停自己的驱动，检查点落在创建它的输入上；
  - 该 turn 既不再 join 也不能继续推进，获准 `recover()` 后由 `resumeParked` 重新驱动同一 child conversation/turn。
- **adopted replacement 的续行分载体接线**：
  - `adoptedContinuations` 读同一 input 所有对话上已采用、
  - 尚未派发的 replacement，
  - Session 的任务内续行按每个位置自己的 conversationKey 交给该对话的载体：委派 child 走 `continueChild`（先按重启规则处置子树），
  - 主 turn 走 `InteractiveSession.continueTurn`（`runTurn` 的 `resume` 让替代成为原 turn 的下一轮，
  - 先 `resumeAfterRestart` 让完成门的 join 有结果），
  - workflow/loop 调查走 `WorkflowSession.continueInvestigation`（`WorkflowContext` 在同一 conversation/turn 上续 drive，
  - 先 `resumeAfterRestart`）。
  - 三者的共同点：不新建请求、不新建 turn/conversation、`replaces` 不计新逻辑调用、已保存候选不重采样、崩溃遗留 pending attempt 按原身份收尾后从下一序号重发。
- **workflow 恢复不续等调查**：
  - workflow 的恢复把被打断的调查连同其委派子树整体收尾重建（见 [core/execution/workflow](../../execution/workflow/README.md)），不像 Python 那样保留挂起在 observe 等待上的调查并续等；
  - interactive 的主 turn 恢复仍续等（`resumeAfterRestart`）。
- **未实现**：跨 session 或跨根的观察（一律 `conversation-forbidden`）、派生份数上限与重试预算。按 `owner` 聚合 ask/child 用量已由 [usageScope.ts](../../surface/usageScope.ts) 的 `usageScope` 按冻结 owner 纳入监督后代与 ask。

## 文件

- [`index.ts`](index.ts)：本模块对 [conversation](../README.md) 与 [session](../../../session/README.md) 的再导出面，不承载逻辑。
- [`state.ts`](state.ts)：`DelegationState`（冻结的 `maxGeneration`/
  - `maxChildren`/
  - `targets`、
  - children 与 inbox 内存索引、等待者、
  - `closing` 标志、
  - 经 session 的提交边界）、
  - `DelegationPort`(含 `historyConversations`/`readHistory` 与 child 完整投影、ask 闭合前缀共用的 `readContext` 固定读口、共享额度入口 `commitModel`/`admitTools`/`toolCeiling`/`failTree`，以及把 child 完成门的不可确认交给承接输入的 `blockOwner`)/`MainAdapter`/
  - `Caller`/
  - `ConversationEntry`/
  - `InboxRecord` 类型、
  - conversation 索引（`conversations`/
  - `requireSameTree`/
  - `rootKey`：interactive 以主 conversation 为根，
  - workflow 以调查为根，
  - 索引条目经 `DelegationPort.investigations` 提供）、
  - 有界摘要（`summary`/
  - `activity`）、
  - `suspendedCall`（尾随的已接纳等待：`running`、
  - prepared 非空、
  - 且 `dispatchStarted` 不是 `false`；
  - `false` 占位和无 prepared 的派发标记都不续等）、`childrenOf`/`childKey`/`inboxKey`/`callRecord`、按 change id 路由的重放采用（`adopt`）。
- [`child.ts`](child.ts)：`Child` 载体与 `ChildRecord` 形状、
  - `prefixText`、
  - `createChild`（稳定 key/冲突/边界校验/出生工具上限 `birthTools`/原子创建批与回执）、
  - `allowedTarget`、
  - 子项驱动循环（`startDrive`/
  - `driveChild`(可选 `resume` 让采用后的 replacement 成为同 conversation/turn 的下一轮)/`runRound`(新冻结请求经端口读取固定历史，派发前走共享 compaction，工具分支透传实际 `DispatchResult` 给共享声明生产者)/`runFrozenRound`(派发已采用的 replacement：不冻结新请求、`replaces` 不计新逻辑调用、
  - 已保存的纯文本答案直接交付、崩溃遗留的 pending attempt 先记 `stop-unknown` 再从下一序号重发)/`handleResult`(先以 child 自己的终态为闸门,迟到结果交 `discardLateResult` 只配对不派发)/`ownCloseCode`/
  - `discardLateResult`/`send`/
  - `roundFailure`/
  - `rememberPlainText`/
  - `settleChild`(deferred 时返回 false 让循环继续)，
  - 每轮与每次派发先经 `takeModelCall` 复查本 child 对话额度；
  - 完成门的 `authorization-unavailable` 由 `childChain.readyToFinish` 与 `childChain.settle` 标记后交给 `blockOwner`，
  - 不关闭 child)、
  - 终态与子树收尾（`closeChild`(成功终态前重查自身/输入/关闭/期限与待投递消息)/`closeSubtree`/
  - `stageTurnClosures`/
  - `stageCascade`）、
  - 重放与恢复（`adoptChildren`/
  - `restoredChild`/
  - `loadChildMessages`/
  - `resumeAfterRestart`(只处理仍在 working 且无活驱动的子项：重建已接纳等待，或按 `childVerdict` 用该 child 自己最后回答轮已判定的 `code` 连子树收尾，无判定才是 `result-unknown`)/`resumeParked`(重驱动 blocked 检查点下没有活驱动的 working child)/`hasParkedChild`/
  - `continueChild`(先按同一重启规则处置子树，再把 adopted replacement 交同一 child conversation/turn 的驱动，返回时 child 已有自己的终态并唤醒父 observe)）、
  - `judgedFailure`/
  - `requestAttempts` 的复用（终态只写 code，
  - 诊断留在 attempt）。
- [`observe.ts`](observe.ts)：`conversation_observe` 的目标解析（`resolveTargets`，上限 `MAX_TARGETS`）、快照/消息/完成三态（`runObserve`：先 `releasedWait`，再 `settleReleasedWaits` 提交其它已可返回等待的配对回执，然后环检测；
  - 当前 read 与目标状态只决定此刻能否返回、不删边，通过后才在同一同步边界接纳 `running`）、挂起与返回（`awaitTargets` 每次唤醒后用同一返回顺序，调用已离开 `running` 则不再等待；
  - `observeValue` 携带该次 reason）、恢复的等待续行（`resumeWait`：先把持久化 `rawArguments` 还原成原文再 `prepareArguments`；
  - 与现场入口同一顺序；
  - 已能按 `message` 返回的在让出前完成，目标已终结的回执留在让出之后，仍阻塞的环写 `wait-deadlock` 回执而不是挂起）与每轮开始钩子（`beforeRound`：续行已接纳等待前先收束被打断批次的其余调用）。
  - 结算（`settleOne`）在复核 execute 和准备回执前使用同一份还原原文，授权回调看不到标记。
- [`message.ts`](message.ts)：`conversation_message` 的 `ask`（`closedHistory` 物理末端 + 端口已授权摘要投影 + 完整 wire 消息 + `ASK_INSTRUCTION` + 首批克隆目标 `historySource` 与 `historyUntilCommit` 冻结上界及预算检查（`exceedsContext` 复用共享 `estimateInputTokens` 的 wire 估算,
  - 不保留本地字节副本）,
  - 冻结前按发送方对话的 `takeModelCall` 复查其 channel 额度,
  - 成功回执另带目标材料闭包 `AskReceipt.sources`;
  - 模型失败离开本层时把 `publicDiagnostics` 允许的诊断带进失败回执——有 details 的回执用 `{error:{code,message,details}}`,
  - 只有 code 的保持原形）与 `send`（inbox 接纳、
  - `target-finished`、
  - 发送方与接收方两次当前 read 授权、
  - `sentSources` 冻结同一闭包）、
  - 材料闭包解析（`MaterialScope`/
  - `receiptSources`/
  - `materialSources`/
  - `askSources`/
  - `askTargetSources`，
  - 含旧记录的 producer 与 toolSources 回退）、
  - 消息消费（`pendingFor`/
  - `consume` 的逐条复查/`discardPending`/
  - `discardClosedTurn`）、
  - 完成门（`CompletionGate`/
  - `completionGate`/
  - `consumablePending` 同时是 observe 入口与等待复查的判据/`unjudgedPending`/
  - `completionError`）与内部消息文本。
- [`cancel.ts`](cancel.ts)：`conversation_cancel` 只解析本 turn 的直接子项，再把整棵子树按 `cancelled` 收尾。
- [`receipts.ts`](receipts.ts)：批次无法自己完成的回执写入——等待接纳（`admitCall`：整段替换当前调用,去掉 `dispatchStarted: false`,因此冷开不再是未派发;
  - 不改仍为 `false` 的兄弟）、续行返回与接纳前结算（`completeCall`，原 wait 与后方 false 未派发项按原序同批配对；
  - `callRunning` 为假时不再写第二份回执），以及收尾时为未回执 call 配对（`stageOpenClosures`，false 为未执行，其余为失败；
  - `keep` 留下续行等待，`closeInterruptedBatch` 保留后方 false 至 wait 完成并维持旧 absent 的结果未知路径）。
  - 可选 `ClosureView` 只替换本次扫描读到的记录和历史，供派发预检量同一收口的字节，不提交。
- [`specs.ts`](specs.ts)：四个保留工具的 schema 与固定指引、`offer(maxGeneration, generation)`（深层隐藏 create）、`prepareArguments`（schema 子集 + 拒绝未声明字段）。
- [`tools.ts`](tools.ts)：`runCoordination` 的派发：校验后按保留名路由到 create/observe/cancel/message，并把 staged facts（子项创建批、inbox 接纳）交回工具批次同批提交；已提交接纳的 send 经 `start` 在回执批 durable 后 `notify` 唤醒观察等待者（失败/拒绝不通知）。
- [`waitGraph.ts`](waitGraph.ts)：唤醒（`notify`/`watch`，可选期限与 workflow invocation signal）、父级 join（`joinChildren`，可选 caller 原资格）、完成前闸门（`readyToFinish`：消费/join/三态门，并在每次 claim 前及门回调后经 `guardedCaller`/`stillOwns` 重查载体终态、输入、关闭与期限）、解除条件（`releasedWait`：可读消息优先于 wait-any 终态；
  - 两者只决定现在是否返回）、依赖边构建（`edges`/`waitEdges`/`blockingTargets`：仍 `running` 的已接纳等待先还原 `rawArguments`，再向每个仍可解析的目标连边，不看目标状态；
  - 标记读不回是 `corrupt-session`）、环检测（`deadlockTarget`/`reaches`；
  - `replaceCycleDecision` 只给测试替换这一判定，用来留下真实的已接纳环，恢复前必须装回）。

上一级：[conversation](../README.md) · [core](../../README.md) · [TypeScript README](../../../../README.md)
