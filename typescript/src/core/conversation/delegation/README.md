# `core/conversation/delegation/` — 受监督的父子对话委派与同树通信

`delegation/` 实现同一会话内的受监督父子对话创建、观察与无采样挂起等待、级联取消、跨对话无工具快照问答（`ask`）与安全边界线索投递（`send`），以及有向等待图防死锁检查。

## 架构位置与职责边界

本子模块位于 [conversation/](../README.md) 内部，通过 [`DelegationPort`](state.ts) 结构化端口与会话提交边界交互，并由 [core/tool/batch.ts](../../tool/batch.ts) 在识别到四个系统保留协调工具名时转交执行：

- **同会话、同输入树监督**：子对话（`Child`）与父对话共享同一个 `Session` 的 `Journal`、同一条根外部输入的截止时间收紧链与共享调用配额（`maxModelCalls`/`maxToolCalls`），拥有各自独立的 `conversationId`、`turnId`、消息命名空间（`message:<conversationId>:<index>`）与出生锁定的工具集合（`birthTools`）。
- **收尾不变式**：任何父对话在提交最终完成结果前（`readyToFinish`），必须先消费完自身收件箱中的可读消息，并等待其名下创建的全部直接与间接子对话进入终态收尾。
- **后台任务随自己的 Turn 收敛**（[实验](../../../../../docs/design/validation/typescript-background-tools-experiment.md)）：宿主为 `interactive` 通道声明 `background` 且 Session 把任务表接入 `DelegationPort.background`/`backgroundBranch` 时，child 与主对话共用 Session 的单一任务表和名额。child 固定暴露 `background_task` 且不允许 `detach`，其任务以 child 记录 key 寻址、始终由自己的 Turn 收尾；child 终态一经落盘（自身完成、局部取消、父级级联、恢复闭合）即经 `DelegationState.adopt` 调用任务表 `stopTurn`，对仍在运行的任务发出真实终止请求。

## 核心能力

1. **原子创建与出生工具集冻结（`child.ts`）**：
   - `conversation_create({key, target, material?})` 在父 `Turn` 内按稳定 `key` 幂等定位子对话：相同 `key` 且参数一致时直接返回已有子对话回执；参数不同则报 `delegation-key-conflict`。
   - 依次校验 `target` 是否在 `delegation.targets` 中（否则报 `delegation-target-not-allowed`）、下一代代数是否超过 `maxGeneration`（否则报 `delegation-generation-limit`）、当前会话运行中子对话数是否达到 `maxChildren`（否则报 `delegation-capacity`）。
   - 计算子对话出生工具集 `birthTools`（通道上限 ∩ 目标配置工具 ∩ 输入冻结 `selection` ∩ 当前主体执行权），在同一批次中原子提交子对话记录、系统前缀消息、初始材料消息与父工具回执，随后异步启动子对话的“模型请求 ⇄ 工具批次”循环。
2. **显式观察、无采样挂起等待与有向图防死锁（`observe.ts`、`waitGraph.ts`）**：
   - 主轮认领纠正输入时，更早的父期限会唤醒委派等待。子对话的 caller 在下一次等待时读取当前根期限。
   - `conversation_observe({conversationIds?, wait?})` 支持查看同一有效归属树内目标对话的状态与已提交 `end` 结果摘要。
   - 当 `wait: true` 时，首先在 `waitGraph.ts` 中合并“活动父对话到未终结子对话的隐式收尾边（`Parent → Child`）”与“在途挂起等待的显式边（`Waiter → Target`）”，执行深度优先环路检测：若候选等待边会形成环路（如自等待、子等祖先或兄弟互等），立即返回 `wait-deadlock` 工具错误。
   - 无环时将当前工具调用持久化标记为挂起等待并释放执行槽；当任一目标终结（返回 `completed`）或调用方自身收到新内部消息（返回 `message`）时立即唤醒。
3. **局部与级联取消（`cancel.ts`）**：
   - `conversation_cancel({conversationId})` 仅允许父对话取消其直接创建的子对话，在同一提交批次中将目标及其未完结后代整棵子树标记为 `cancelled`，补齐未配对工具的停止回执并唤醒相关等待者。
4. **同树 `ask` 快照问答与 `send` 安全边界投递（`message.ts`）**：
   - `ask`：捕获目标对话最近一次已闭合步边界的历史快照与材料来源闭包，按发问输入为目标选择器冻结的模型 key 核验绑定和当前执行权，检查发送方模型额度与含技能正文的出向输入预算，使用绑定 Provider 的凭证发起一次 `purpose: "ask"` 的无工具辅助采样；回答直接作为发送方工具回执返回，不污染目标对话历史。
   - `send`：核算发送方已接触材料的来源闭包（`sources`）并校验接收方对该来源集合的当前 `read` 权限。成功的合成 `recall` 回执把全部候选（含未引用项）的来源并入该闭包，并在冻结前按当前读取权复核；通过后将消息（`inbox:<callRef>`）与发送方 `accepted` 回执同批落盘并唤醒目标的 `observe(wait=true)`；目标对话在完成当前工具批次后的安全边界调用 `consume` 批量消费并入上下文。

每条新 `send` 将发送方接触的原调用按 `callRef` 去重保存到 `producers`，消费时随内部消息原子保存。接纳、消费与最终完成会重新询问这些调用的具体 `prepared` 资源。旧收件沿用原 `sources`。`send` 可指定一个 `artifactRef`，发送方可交接本输入本路径的成功产出或自己已消费的交接。多跳交接保留最初生产者的对话、调用及展示字节标识。后台材料的交接保留领取调用的 `p1.`，并从领取方的固定对话历史追溯原工具。接纳、消费、读页和完成时分别复核原工具冻结参数与来源的当前读权。新输入中显式转交前一输入的引用返回 `artifact-not-found`；普通 `send` 的谱系若依赖前一输入，接纳前返回 `conversation-forbidden`，诊断为 `material-read`。两种情况均在宿主执行问询前配对失败。
5. **child 的后台任务（实验，`child.ts`、`state.ts`，[设计](../../../../../docs/design/validation/typescript-background-tools-experiment.md)）**：
   - **启用条件**：`port.channel.kind === 'interactive'` 且 `port.background` 与 `port.backgroundBranch` 均由 Session 接入；否则 child 的工具面、链路与完成门与未启用时完全一致，`workflow`/`loop` 会话不受影响。
   - **工具面**：构造 `Child`（创建与冷开恢复同一规则）时把 `BACKGROUND_TASK_TOOL` 加入定义集，模型看到与主对话相同的固定 Schema；child 不允许 `detach`，任务始终由自己的 Turn 收尾。
   - **链路**：`childChain` 提供 `get deadlineAt()`（每次读取当前可被收紧的输入期限）与 `background={tasks, branchId, conversationKey: record.key, allowDetach: false, onBoundary, hasBoundary}`。`onBoundary` 把批次的唤醒挂到 `DelegationState.waiters` 并返回退订函数，树级 `notify` 在每次可能投递邮件的提交后触达它；`hasBoundary` 用 `releasedWait(state, caller, []) === 'message'` 读取当前权限下本 child 可领取的邮件，只有此时挂起的 `wait` 才按 `message` 释放。
   - **冻结提示**：每轮在 `buildRequest` 之后、首次预算估算之前，把本 child 对话在当前分支上、经原交接调用 `prepared`/`sources` 当前读权复核的任务写成 `FrozenRequest.backgroundNotes`（`{taskId, status, retention}`，经 `readBackgroundNotes` 排序冻结）；运行中的任务始终列出，终态任务列出直到某次已提交请求展示过它，请求提交成功后对其中终态调用 `markNotified`。读权明确拒绝的任务不列出；无法判定时抛 `authorization-unavailable` 并先经 `escalate` 记录，由驱动交给 `blockOwner`。
   - **完成门**：`readyToFinish` 先运行现有 delegation 门（消费消息、join 自己的 child、判定消息读权），通过后再等待本 Turn 的任务有界收敛（任务事件、树通知、child 期限与停止信号共同唤醒）；若存在模型可读但尚未在回执或冻结提示中交付的终态，返回 `false` 让原循环进入新一轮，由模型用单目标 `wait` 领取。`closeChild('completed')` 在最终同步提交前再次核对：仍有任务运行或仍有可读未交付终态则推迟候选。
   - **阻塞语义**：启用后台的 child 在批次内遇到 `authorization-unavailable`（`settle({status:'blocked'})`）时不关闭 child：批次已配对回执，child 保持 `working` 停驻，`blockOwner` 把检查点交给接纳它的输入，显式 `recover` 后由 `resumeParked` 重新驱动。
   - **终止**：child 记录由 `working` 变为终态并落盘后，`DelegationState.adopt` 调用 `tasks.stopTurn(record.key, record.turnId)`；所有关闭路径（自身 `end`、`conversation_cancel`、父 Turn 的级联闭合、重启恢复）都经该口。`Child.signal` 仍是共享的父 `Submission.signal`，不承担单独 child 取消。

### 子对话异步工具调度（实验）

启用 `interactive.toolScheduling` 后，每个 child 的 Turn 在进入首轮普通采样时创建一个独立的调度器。队列上限与档位来自通道，串行名单是通道 `serialTools` 与 child 自身有效工具面的交集，工具受 child 出生工具面约束。接纳仍经过输入树共享工具额度，冻结与发送仍经过原模型额度。child 拿到真实（非恢复的已保存）回复时把自己的采样往返耗时交给 `SchedulingTurn.recordModelLatency`，与主对话各自维护独立的时延估计，互不污染。`control` 档 child 提供调度版 `background_task`，其任务地址、队列和送达位置归该 child 的 Turn；`overlap` 不挂载控制工具，仅当通道声明了 `background` 时提供项目 1 的 `background_task`。[设计与验收](../../../../../docs/design/validation/typescript-async-tool-scheduling-experiment.md)

普通 answer 从新一轮边界和冻结到响应持久化期间持有采样租约，工具批和 `end` 在释放后处理。调度视图、结果和历史投影使用同一个冻结截点，正文按出站预算装入。冻结和发送均复核原生产者的实际 `prepared` 与来源。有效传输确认绑定实际请求和挂起中的尝试序号，压缩替换沿用这一规则。有效回复采用后，调度器推进该冻结清单的交付位置。

`end` 必须独占声明批。完成门等待当前 Turn 的工作收敛，期间零额外采样。若出现待发送屏障或模型尚未见过的可读结果，child 进入下一轮，再判定最终候选。子树取消提交后先采用所有 child 终态，再停止对应调度器和资源。关闭 Session 时先关闭派发与写入门，再停止调度器；冷开只还原记录，显式恢复在原 child Turn 范围关闭旧工作并保留原 ACK。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [index.ts](index.ts) | 子模块统一导出入口，汇总导出状态、工具、观察、消息、取消与等待图接口 |
| [state.ts](state.ts) | 定义 `DelegationPort`（含可选的 Session 后台任务表 `background` 与分支读取 `backgroundBranch`）、`MainAdapter`、`ChildRecord`、`InboxRecord` 等核心数据结构，以及子对话与收件箱记录的重放解析函数；`adopt` 路由已提交批次，并在全批 child 终态采用后停止对应 Turn 的调度器及后台任务。`schedulingEnabled` 表示实验已声明，`schedulingControl` 仅在 interactive 且档位为 `control` 时为真 |
| [specs.ts](specs.ts) | 定义 `conversation_create`、`conversation_observe`、`conversation_cancel`、`conversation_message` 四个系统协调工具的 JSON Schema、参数解析与代数可见性规则 |
| [tools.ts](tools.ts) | 协调工具派发总入口，衔接参数校验、当前授权、活跃调用跟踪（`trackTool`），并将通信 `ask` 的实际采样引用传回工具批 |
| [child.ts](child.ts) | 实现 `createChild` 原子创建、`Child` 对话运行循环（含冻结模型绑定派发、出向预算、阻塞压缩、遗漏 `end` 纠正与工具批次执行）、`readyToFinish` 完成门与恢复续行。子对话只有在自己的已采用答案上才补系统 `recall`，不借父对话的采用范围，也不继承父 turn 的延迟候选。启用后台实验时接入后台任务与可恢复的 `blocked` 检查点。启用异步调度时管理普通采样租约、冻结投影、传输确认、完成门及冷恢复收口 |
| [observe.ts](observe.ts) | 实现状态快照查询和 `wait: true` 无采样挂起。调度等待由进程内原批持有。其他对话释放该等待时按保存的业务参数和来源复核授权。传统已接纳的等待可以在显式恢复时续等 |
| [waitGraph.ts](waitGraph.ts) | 实现内存等待通知器与环路判断。隐式父子收尾边与显式 `observe` 等待边共同参与检查。调度等待以活跃调用及其冻结业务参数计算目标 |
| [cancel.ts](cancel.ts) | 实现 `cancelChild` 直接子对话校验与整棵后代子树的级联取消收尾 |
| [message.ts](message.ts) | 实现 `conversation_message` 的 `ask`（闭合快照无工具采样，调度调用通过原 `askRequestRef` 核对实际采样）与 `send`（复核 `catalogSkills` 等来源、写入收件箱并在安全边界 `consume`）。调度调用用实际终态核对发送结果和 ready 续页，保留提前配对的 ACK |
| [receipts.ts](receipts.ts) | 生成协调回执及 `p1.` 续读绑定。停止和显式恢复共用声明原序扫描，按调度调用的持久派发标记收尾。已配对 ACK 的调用只写工作终态，已有终态但缺原回执的调用用已保存投影补配。其他对话提前释放一个存活的调度 `observe` 时，`completeCall` 保存该次终态及投影，原批次负责配对。普通目录与技能工具的恢复仍沿用其冻结声明与已提交的证据 |
