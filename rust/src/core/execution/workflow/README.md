# core/execution/workflow：程序驱动的流程与隔离调查

`workflow/` 执行宿主程序控制的单次流程:从持久检查点逐阶段调用 `advance`,并在阶段内按稳定 key 创建或复用直接请求与隔离调查。

## 架构位置与职责边界

职责参照 [arch_example/core/execution/workflow](../../../../arch_example/core/execution/workflow/README.md)。关键边界来自该文档:

- 业务状态只有经 `save` 或 `finish` 与当前执行资格同批提交后才成为流程进度或结果;模型正文、工具回执或网络流结束都不是阶段完成的证明。
- 恢复以检查点为锚重入 `advance`：仍 active 的调查按原对话复用，冷恢复已闭合的中断调查按同 scoped 稳定 key 重建新 turn，额度沿原事实累计；已完成的调查按 key 找回候选并复核原历史读取权。
- 调查是独立 conversation,拥有自己的历史、工具批次与证据;它不属于公开消息面,父流程只按 callRef 读已提交事实。

策略不持有会话事实:检查点、对话投影、调用记录与提交边界都在 [session](../../session/README.md);这里只读已提交事实并在返回时交回新事实。channel 声明在 [definitions/workflow_channel.rs](../../../definitions/workflow_channel.rs),记录形状在 [records/checkpoint.rs](../../../records/checkpoint.rs),工具链在 [core/tool](../../tool/README.md)。

## 当前功能

S3 提交接线：`context.rs` 的显式 `save` 经 session 的 `commit_checkpoint` 请求 workflow-checkpoint，只有直接请求、调查、child、调用配对与收件已收尾时才发点（父 accepted 输入可以保留）。`finish` 只提交终态 node；`investigation.rs` 的创建、反馈和候选批经 `SessionState::append` 同批补 node/head，含 workflow revision 也不会自动变成 save point。装饰与物理提交归 session，本层仍在成功 append 后按原顺序 apply。

S4 阻塞压缩：调查每个 answer 准备只调用一次 `Session::history_context(target)`，冻结其已授权模型投影后，在 answer pending 前等待共享 [`execution/compaction.rs`](../compaction.rs)。同 turn 已闭合工具 step 即使 turn 仍 running 也可组成摘要前缀；摘要为原调查/loop 采样绑定与 owner、无工具，最多两个独立编号 attempt，不计入原调查 answer 次数。采用前复核原固定 History 来源当前 read 权、execute/原期限与已提交停止，最后同步锁内一次提交 adoption/replacement；无效摘要和无选区保留原预算失败。滚动摘要只装既有块与新增覆盖原文，材料原文在替换块逐字保留；调查原消息与旧冻结 payload 保留。generation、阶段 direct request 与 child 自身不进入该压缩触发，阶段 direct request 仍经过共享 dispatch 的严格输入预算检查。真实入口回归见 [`tests/compaction_trigger.rs`](../../../../tests/compaction_trigger.rs)，包含 workflow/loop running 多 step、摘要期间取消与返回后撤权。

F6:

- `run_workflow(session, submission, record)`:每轮读最后一份检查点、把副本与新上下文交给宿主 `advance`;`advance` 返回后先看停止信号(取消或关闭生效即不做任何收尾写入),否则按错误上抛;输入未收尾且本次没有提交任何进度时以 `workflow-no-progress` 失败。阶段失败映射为输入终态(`deadline`、模型 code、服务 code),宿主 panic 由 [驱动护栏](../../../session/driver.rs) 收为 `internal-error`。
- [`WorkflowContext`](context.rs):公开句柄(经包根导出),只属于它那一次 `advance` 调用,关闭或输入收尾后所有方法以 `invalid-workflow-call` 拒绝。方法:`request`(无工具直接采样,派发前登记 pending attempt,成功 attempt 与同 key 缓存**同批**提交)、`investigate`(按稳定 key 创建/复用隔离调查并返回完成候选)、`save`/`finish`(提交前复查停止、期限与执行授权:撤权 → `forbidden`,期限已过 → `deadline`)、`tool_facts`/`read_tool_value`(按 callRef 读已提交调用与完整证据:先核对归属,再发起带产出工具与来源的 read 授权,见下)。
- **事实读取的归属与来源(A10)**:`tool_facts`/`read_tool_value` 的顺序是**先核对归属、再发起授权**。归属判据通过 `Session::workflow_call` 核对 call 与 turn 同属本输入树；continuation 还可读 `input.continuation.head` 固定前缀 snapshot 内的原 call 与 turn，保留原输入身份。归属不成立就是 `invalid-workflow-call`,**并且一次授权问询都不发起**,因此调用方探测不到"存在但无权"的 callRef,其 prepared 参数与证据值也不外泄。一条调查的委派 child 在本输入下创建它的 turn(child turn 携带父输入的 requestId),所以父句柄读到的是自己那棵树(含 child)的调用,而不是别的输入里的记录。授权描述复用逐次派发那一个入口([`core/tool/dispatch`](../../tool/README.md) 的 `authorize`):宿主看到与派发同形的 `tool`+`sources` —— 主体是该调用自己的 `name` 与已持久化的 prepared 快照,来源由 `Session::declared_sources(name)` 按本 session **全部可派发工具面**(channel 用户工具 + 每个 workflow 命名配置 + 每个委派目标)解析,因为调查用的配置工具可能不在主 channel 的声明里。宿主拒绝 → `forbidden` 403,当前无法确认 → `authorization-unavailable` 503,与 Python/TS 同码。观察面(F11)经同一判据暴露 facts 时:归属核对由持有具体 submission/requestId 的调用方按同一形状做,来源与授权描述直接取这一对(`declared_sources` + `dispatch::authorize(..., "read", ...)`),不另建第二份来源解析或平行的授权描述类型。
- [investigation.rs](investigation.rs):一条调查按**它自己的对话记录 id** 寻址；记录 id 优先采用 checkpoint 的显式 UUID scope（续行的新调查），否则使用 loop 的 `r<轮序>`；初始 workflow 不带 scope。继承条目保留原 conversationKey，同名新调查不会覆写祖先物理键。创建调查对话(系统前缀 = 围栏 + 配置指令 + 自动声明的完成义务;开口 = 材料消息;批次顺序 turn → 对话记录 → 0/1 号消息 → 检查点条目)、复用 active 调查、跑完整工具链(请求冻结按配置的模型与输出上限,工具批提交进调查自己的对话)直到 `end` 候选;普通文本停止把原正文与运行时反馈同批入史后沿原调查继续。循环受 channel 声明的 `maxModelCalls` 约束：按同一 submission、同一 scoped 稳定调查的历次 answer attempt 计数，包含关闭前 pending/stop-unknown；恢复重建 turn 不刷新额度，祖先、其他 key、ask 与 child 的采样不计入，超出 → `model-limit`;`end` 的候选只有当检查点条目仍为 `active` 时才提交——停止或失败已收尾的调查保持自己的状态,迟到的 end 不改写、不发布候选;输入已收尾后到达的结果被丢弃,其批次已提交的调用按收束原因闭合。
- [run.rs](run.rs):推进循环与停止优先级。

直接请求与调查入口复用继承缓存；采用完成调查候选前按原 conversationKey 复核当前 History 权限。`owned_call` 委托 Session port 读取当前输入树或固定继承前缀，`authorize_read` 还原 preparedRef 并复核原 sources。恢复的 model/tool 额度按原 request owner 跨 turn 汇总。

F7b(调查作为委派父级):

channel 声明 `delegation` 时,装配把解析好的绑定交进 session,调查因此成为同 session 委派树的**第 0 代父级**,与 interactive 主 conversation 走同一套机制,不另建第二套:

- **工具面**:调查的请求注入四个协调工具(第 0 代看得到 `conversation_create`,达到 `maxGeneration` 的后代不再暴露它),顺序与 interactive 一致——协调工具、`read_artifact`、`end`。工具批次本来就把保留名路由到 [delegation](../../conversation/delegation/README.md) 的派发入口,因此调查里的协调调用与主 turn 逐项同链(授权 → 参数校验 → 派发 → 证据/配对)。
- **执行者事实**:调查的协调调用以**调查自己的 turn** 归属(`owner_record`),所以 `child` 的父链接、稳定 key、"本 turn 的直接 child"判定与取消目标都锚在调查上,而不是发起流程输入的那个 turn;调查本身也在委派树索引里([`state::conversations`](../../conversation/delegation/state.rs)),它的 child 因此能按同树规则观察/问询父调查。
- **join 闸门**:`end` 候选在提交前先消费已接纳的内部消息并 join 本调查 turn 的全部 child;有已接纳消息时候选推迟(回执先配对入史,下一轮由模型重判),child 未收尾时不提交完成。因此 workflow 的最终结果不会先于 child 收尾交付。
- **轮前钩子**:每轮模型请求前续行挂起的 `observe(wait)` 并消费收件箱材料(内部消息标记发送方、不构成新授权)。
- **取消与终态级联**:workflow 输入失败、取消或恢复收束时,[session/workflow.rs](../../../session/workflow.rs) 的 `stage_closures` 在**同一批**里闭合活动调查、它未配对的调用、它的 turn 与它的 child 子树,所以重放永远不会看到"父调查已收尾而 child 仍 working"。
- **恢复**:被打断的调查以 `result-unknown` 收尾并级联闭合子树(与 TS 一致:不续等挂起的等待,而是从检查点重建调查);重建后的调查是新 turn,不复用旧 child。
- **关闭不是取消**:`close()` 立起 `closing` 闸门,结算中的调查因此不提交候选、不写终态,检查点保持可恢复。

未声明 `delegation` 的 workflow 完全不变:调查的工具面只有用户工具 + `read_artifact` + `end`,轮前钩子与 join 闸门都不启用。

## 文件

| 文件 | 当前功能 |
|---|---|
| [`../workflow.rs`](../workflow.rs) | 父模块声明:连接 context/investigation/run,导出 `WorkflowContext` 与 `run_workflow`。 |
| [`context.rs`](context.rs) | `WorkflowContext` 句柄:资格检查、`save`/`finish` 的停止/期限/授权复查、直接请求采样(pending 登记 + attempt 与缓存同批)、调查入口、调用按 callRef 在当前输入树或固定继承前缀定位，preparedRef 还原原参数后按产出工具来源逐次授权、停止信号。 |
| [`investigation.rs`](investigation.rs) | 隔离调查的创建/复用、模型轮次上限、工具循环、固定 History 上的共享阻塞压缩、迟到结果丢弃、active 守卫下的候选提交、普通文本反馈;声明委派时:调查自己的执行者记录(`owner_record`)、轮前协调钩子(续行等待 + 消费消息)、end 前的 join/消息闸门与完成唤醒。 |
| [`run.rs`](run.rs) | `advance` 推进循环:检查点副本、停止优先、无进度保护。 |

## 共同合同

- [根 openspec](../../../../openspec/) · [workflow-channel](../../../../openspec/specs/workflow-channel/spec.md) · [conversation-delegation](../../../../openspec/specs/conversation-delegation/spec.md) · [tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)

端到端验收见 [`../../../../tests/workflow.rs`](../../../../tests/workflow.rs)(F6,十七场景)、[`../../../../tests/workflow_fact_access.rs`](../../../../tests/workflow_fact_access.rs)(A10 事实读取的归属与来源授权,三场景)、[`../../../../tests/workflow_delegation.rs`](../../../../tests/workflow_delegation.rs)(F7b 父级语义,七场景)与 [`../../../../tests/workflow_delegation_decl.rs`](../../../../tests/workflow_delegation_decl.rs)(声明与装配)。

[上一级](../README.md)
