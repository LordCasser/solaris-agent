# core/execution：执行编排

`execution/` 把一条已接纳输入推进到已持久化终态，并承载各 channel 的执行策略。

## 架构位置与职责边界

职责参照 [arch_example/core/execution](../../../../arch_example/core/execution/README.md)。关键边界来自该文档：

- 主驱动入口负责选取工作；每个 session 的有效主工作由已提交输入与停止事实管理。admission 先提交输入再通知驱动，resume 先重建原状态再请求推进。
- 策略各自独立：generation 直接采样；interactive 把一项输入纳入持续主 conversation；workflow 运行宿主 checkpoint 回调；loop 管固定节拍。它们消费 definitions 的声明，而非各自定义另一套作者 API。
- 一次 await 返回后继续操作前，复查原输入的已提交停止、终态与 closing，停止优先。读取和退出观察不调用驱动。

- 父模块声明在 [../execution.rs](../execution.rs)。策略不持有会话事实：
  - 输入、队列、conversation 历史与提交边界都在 [session](../../session/README.md)，这里只读已提交事实并在返回时交回新事实；主驱动入口（选择策略、panic 护栏、失败分流）落在 [`session/driver.rs`](../../session/driver.rs)。

## 当前功能

- S7 的 [`qualification.rs`](qualification.rs) 只定义共享消费者需要的 `Qualification`/`Permit`：workflow 提供原 invocation，纯提交 helper 按 gate→`SessionState` 持到 append/完整镜像；Clock、授权、凭证、parse、投影及外部 future 均在 gate 外。
- `prepare_qualified` 在冻结及授权/凭证之后复查原资格；`dispatch_qualified` 在外部 future 首次执行前复查并同时等待 invocation 撤销。
- 摘要开始、attempt 与采用同样消费原资格。
- 普通 generation/interactive 和冷恢复 child 传 `None`，不持全局 current token、不建第二调度器。
- 创建于调查的 child 与后代持创建链捕获的原 `Arc<dyn Qualification>`，不会借后续 advance 的资格复活；本地撤退及 pending 结算见 [workflow](workflow/README.md) 与 [delegation](../conversation/delegation/README.md)。

- F11 工具声明的内部交接由实际采样 caller 完成：
  - `interactive.rs` 仅在原成功 attempt 已采用后，沿 `round` → `after_result` → `run_batch` 借用原 result 与 `compact_before_dispatch` 返回的最终 reference（可为 replacement）。
  - 协议 JSON 不被修改，未知的 provider `responseRef` 不作为来源；plain完成把同一对 `(result, reference)` 交给 Session 的 `complete_turn`，由 Session 在最终锁内决定是否消费（见 [session/interactive](../../session/interactive/README.md)）。
  - 工具声明仍由 tool 模块在原批保存，结果采用与 Journal/guard 仍归 Session。
  - 定向公开入口覆盖见 [`tests/tool_response_message.rs`](../../../tests/tool_response_message.rs) 与 [`tests/main_plain_response.rs`](../../../tests/main_plain_response.rs)。

F1 generation、F4 interactive、F6 workflow 与 F8 loop 四条策略已落地（F5 为工具轮次加入 shared 链路），共享同一段请求冻结与派发逻辑（[../execution.rs](../execution.rs)）：

- `prepare(session, sampling, messages, history_source, specs, sources, attribution, deadline)`：
  - 冻结请求记录（`specs` 非空时把有效工具 schema 冻结进记录，`attribution` 冻结本次采样的执行归属，`sources` 是输入已固定的 `skill:<id>` 列表、非空时与 payload 同批冻结，空列表不写该键）并追加 `request:<ref>`。
  - interactive、workflow/loop 调查与 child 显式借用同次 `ContextHistory.history_source`，在原请求首批保存私有 `historySource:{branchId,head,untilCommit,conversationKey,conversationId}`；loop 调查保留 null branch/head，不从追加时的 current 或镜像重取。
  - child 来源取它自身的 key/CID 与同次 messages，不重读父级或 latest，真实 interactive/workflow → child 验收见 [`tests/child_material_snapshot.rs`](../../../tests/child_material_snapshot.rs)，loop 轮调查的 child 沿同一机制（F7b，见 [loop](loop/README.md)）。
  - generation 与阶段 direct request 传 `None`，保持缺省。
  - 之后检查 execute 授权、按该 provider 解析凭证，派发前再查一次期限。
  - 采样身份由调用方给出：`channel_sampling(session)` 取 channel 级声明，workflow 的每轮取它自己的命名配置。
  - 服务侧失败与到期竞争时**期限优先**于撤权与授权不明（`expiry_first`）。
- `attribution(session, carrier, request_id, purpose)`：执行归属的唯一构造点。
  - `Carrier::Direct` 是任何 conversation 之外的采样（generation 输入、workflow 阶段请求），`Carrier::Conversation(target, turn)` 是一条 conversation 内的采样（interactive 主 turn、调查轮、委派 child 轮、ask）。
  - `origin` 取发起方的执行类——直接采样与 conversation 内采样都取本 session kind 的取值，委派 child 自身份发起时记 `child-<channel kind>`；`owner` 是发起该请求的业务输入，只有真的在某条 conversation 里采样时才附带它的 turn 与 `conversationKey`。
  - 直接采样因此不合成虚假 conversation。
- `dispatch(session, sampling, submission, reference, number, request, secret, deadline)`：调用方显式传真实 `requestRef` 与 attempt number（summary 为 1/2），在原资格 gate→state 内为已登记 pending 取得观测句柄；
  - 模型 future 首次被驱动才标 active，drop 仅撤销本地 active，不提交 Journal。
  - 发送一次，并以本输入的协作取消作为另一个等待点；取消时返回 `Dispatch::Cancelled`，原 Session 停止路径冻结已观测计量。
  - 失败沿同一个 `Error` 回来：执行层在写失败 attempt 时把它的 `details` 交给 `core::model::public_diagnostics`（唯一落盘门，只接受 `{"upstream":{"type":<受控 token>}}`），驱动器随后把同一份 `Error` 的 code 与 details 交给 `fail_input`，因此 attempt 与终态写的是一份数据；
  - `retryable` 不进记录，由 [公开投影](../surface/README.md)按 code 派生。
  - 派发前预算检查：目录声明窗口时，按冻结的 `maxOutputTokens` 计算 `B = contextTokens - maxOutputTokens`，共享 wire 估值须严格 `< B`，否则 `context-budget` 且零协议调用；无窗口保持原派发行为，`W <= O` 直接拒绝。
  - generation、direct workflow、answer 与 summary 共用此门槛。
  - 估算用冻结请求；`run_attempt` 之前，`skill_text::outbound` 只把选中 skill 的正文附到协议副本，来源授权已由调用方在登记 pending 之前完成。
- **请求来源的登记前检查**：
  - 每个真实发送点在最后一次宿主回调之后、登记 pending attempt 之前调用 `skill_text::authorize_request_read`，按当前 `read` 复核冻结请求自己的**整份** `sources`——选中的 `skill:<id>` 与已消费内部消息转述的材料都在这里，不只看技能正文。
  - 拒绝走 `forbidden`/既有 failed 路径，不可确认落 `blocked`，provider 零调用；因为检查先于 pending 登记，被拒派发不会留下一条被当作花费的 attempt。
  - round/ask/summary/direct request 各自在 `register` 前完成；generation 在冻结后、登记前查一次，并在登记后的最后 execute 回调之后、实际 stream 之前再查一次（见下）。
  - 真实验收见 [`tests/source_window_final.rs`](../../../tests/source_window_final.rs)。
- [compaction.rs](compaction.rs)：interactive 主对话、workflow/loop 调查与委派 child 在 answer pending 登记前阻塞执行 `compact_before_dispatch`。
  - 本轮只调用一次 `Session::history_context`，从同一固定 records/order/original 派生闭合 step，预算 H=0、近期原文至少 B/4；按 context 规则选最老前缀，running turn 的已闭合 step 可被覆盖。
  - 摘要使用原模型、输出上限、origin/owner 与期限，purpose 为 `summary`，不带工具，并沿用原请求已固定的 `sources`；source marker、区间事实和 summary request 同批开始，最多两个编号 1/2 的真实 attempt。
  - 无选区、摘要输入超预算、无效候选、两次模型失败或替换仍超预算时保留原 request，由 dispatch 报其预算错误，不增加修复轮。
  - 滚动摘要输入采用当前摘要块与新增覆盖原文，引用仍从原物理选区派生。
  - 有效候选在等待后先核停止/closing，再沿原固定 History 复核当前 read，并检查 execute 与原期限；最终同一同步锁内再核停止/closing，将 adoption 与 replacement 两事实一次 append/apply，拒写不发布半批。
  - 旧消息与冻结 payload 不改写，源请求只补 `compactionAttempted` 并保留原 `contextBudget` 和 `historySource`；
  - summary 首批从原 answer 复制来源并附 `range:{from,to}`，值直接取此次实际 span 的半开物理索引，重试仍用同一冻结 summary；
  - replacement 沿原 answer clone 保留完整五字段来源，不携 summary range。
  - 来源只供后续 response/preview 的材料读取，不进入 wire 或预算估值，也不新增授权、History 或时钟读取。
  - summary 经自己的 `build_request` 冻结独立预算，replacement 在替换 messages 后调用 model 的 `reestimate_budget` 按新 messages/原 tools 重估 E，原窗口/输出预留/headroom 保持，不从当前目录重建该 basis；私有预算不进入 wire，不改变本函数原 fits/停止/授权/采用门。
  - 本地 `P >= B` 与 endpoint `context-overflow` 共用这一次机会：请求已有 `compactionAttempted`、这次无法采用，或替换后再溢出时，失败 attempt 保留 provider 的 `context-overflow`，输入以 `context-budget` 收尾，不第二次摘要，也不重发同一 payload。
  - `child-interactive`/`child-workflow`/`child-loop` 走同一入口；generation 与无 conversation 的 direct request 不压缩。
  - 调查、loop 与 child 的既有 `maxModelCalls` 按各自 conversation 的 answer、ask 与 summary attempt 计数：ask 在发送方窗口采样，因此花发送方那份额度；child 的轮次计入 child 自己的 conversation，其他 conversation、ask 目标与祖先 submission 不计入。
  - 摘要 attempt 在冻结摘要请求与压缩记录前、以及每次重发（第二次 attempt、恢复续做）派发前各复核一次剩余额度，已写入的 attempt 记录让重试只多占一次；采用后的 replacement 由调用方派发前的同一检查覆盖。
  - 超额是 `model-limit`：调查使整输入 failed，child 以自己的 failed 终态收尾。
  - 输入 `selection.limits.maxModelCalls` 是另一份额度：根采样、调查、child、ask 与摘要共用，按已提交且不带 `replaces` 的请求计数；超额的新请求不冻结、不外呼，整棵输入以 `model-call-limit` 收尾。
  - 未写入 selection 时这份额度不启用。
  - 中断摘要接 D5 恢复（D9 后半）：`Session::recover` 发现被打断输入留下已提交未采用的压缩（`unfinished`：源请求带 `compactionAttempted` 且仍是该输入那条 conversation 最新 answer 请求、压缩记录无 `replacement`、摘要请求形状自洽）时改道续做。
  - 同一读取方给触发门多一个 conversation 参数：一条摘要只服务一条请求，同一输入的其它 conversation（child、调查、父级）各自拥有自己的机会，既不被别的 conversation 的后续 answer 取代，也不替它拒绝再开一次摘要。
  - `resume_interrupted` 沿用原 `request:<summary>` 与 `compaction:<source>`：已保存候选只经 `check_summary` 复核后采用；否则先把遗留 pending attempt 按原身份记 `stop-unknown`，再以同一下一序号重发（至多两次、原期限、原 execute 权与来源复核）。
  - 采用仍走原预算重估与带 `replaces` 的替换，因此不新增逻辑模型调用；
  - 采用之后先续行采纳位置所属的 carrier——`continuations` 读出已采用、仍未派发且位置仍开放（委派 child 仍 working、replacement 仍是那条 conversation 最新 answer）的位置，委派 child 由 [delegation](../conversation/delegation/child.rs) 在原 conversation/turn 上派发并在派发前处置自己的子树；
  - 主 turn 与调查采用后仍按既有收尾收束输入（`result-unknown` / 检查点续行），机会用尽按 `context-budget`。
  - 同一位置的新轮由 `unfinished` 拒绝再开第二次摘要。
  - 验证见 [`tests/summary_resume.rs`](../../../tests/summary_resume.rs) 与 [`tests/child_recovery_edges.rs`](../../../tests/child_recovery_edges.rs)（child 摘要续行的冷开组）。
  - `headroom` 与 `keepRecent` 仍固定为 H=0、近期原文至少 B/4，不可配置。
  - 每个 summary attempt 还在发送前复核一次：`can_execute` 的 execute 授权之后、provider 之前对同一冻结 History 复核当前 read，并按当前 `read` 复核摘要请求自己沿原 answer 复制的整份 `sources`（`design-f12` B4 复审），任一拒绝沿既有失败路径收束本轮并只留一份失败 attempt，provider 零调用；
  - 采用前复查保持，验证见 [`tests/auth_surface.rs`](../../../tests/auth_surface.rs) 的摘要窗口用例。
- `stop_text(result)`：纯文本完成合同（`length` → `truncated-output`，非 `stop` 或带 `toolCalls` → `unexpected-tool-call`）。
- [generation.rs](generation.rs)：围栏基线 + 单次采样 + 声明输出校验；
  - 冻结前按本输入已固定的 `selection` 取模型、输出额度、`generate` 预设前缀与 `skill:<id>` 来源，派发沿用同一采样身份；
  - 冻结与凭证/期限回调之后、登记 pending attempt 之前先按当前 `read` 复核整份请求来源（被拒/不明零 attempt、provider 零调用）；
  - 登记后、provider 调用前重新检查当前 execute 授权，登记本身不是发送许可，拒绝则不发送并按既有失败顺序把该 attempt 收成无 usage 的 failed 终态（不重置额度），停止或关闭已胜出则不覆盖；
  - execute 回调是发送前最后一个宿主回调，它之后、实际 stream 之前再复核一次整份来源，拒绝先把已登记 attempt 按原身份收成 failed，provider 零调用且不遗留 pending。
  - 成功采用返回 false 时直接退出，不执行 `read_output` 或完成输入。
  - 终态交回 `Session::complete_input`/`fail_input`。
  - blocked 续行走 `resume_ref`：加载已冻结的 `request:<ref>`，不重建消息、不再追加 request，登记前复核同一份来源，attempt 序号取该 ref 已有编号的下一个，终态记录保留这个序号。
  - 这是 generation session 的唯一执行路径。
- [interactive.rs](interactive.rs)：成功 attempt 未获采用时返回原 `Flow::Stopped`，不进入后续消息、完成门或工具批。
  - turn 起点按本输入 `main` 的选择收窄普通工具面，每轮再按同一副本取模型、输出额度、`main` 预设前缀与 `skill:<id>` 来源，不读当前显式层。
  - turn 按"模型轮次→工具批"循环推进——循环起点先扫清已收束 turn 下残留的未配对调用；每轮从一次已授权的固定 History 取得摘要投影（0 号前缀恰好一次），并用当前 turn/call 记录调用 `project_interactive_messages`：紧邻的上一个 turn 已取消且工具回执配齐时，冻结消息多一条停止说明，已提交消息不变，说明不落盘。
  - 随后与当时有效工具 schema 冻结成请求，先完成必要阻塞压缩；
  - 派发窗口在最后一次宿主回调之后先复核固定 History，
  - 再按当前 `read` 复核请求自己的整份来源，
  - 两者都通过才登记实际 answer pending（被拒/不明不登记，provider 零调用），
  - 纯文本完成即收束 turn，工具批缺省串行，
  - 显式上限大于1时按固定组并行、回执仍按模型顺序配对入史后继续下一轮（[../tool/batch.rs](../tool/batch.rs)），
  - 单独成批的 `end` 以其校验后参数作为 turn output 完成；
  - 停止信号在任一等待点生效后不做收尾写入；
  - 输入已收尾后到达的模型结果被丢弃，其批次已提交进历史的调用按收束原因闭合（配对不变式在迟到后仍成立）。
  - 每个批次带它的提交目标与完成动作（`Batch`），因此同一条工具链既完成 interactive turn 也完成 workflow 调查。
  - S5 只在主循环接入外部 steer：先续等并配齐原 observe/工具批，再调用 Session claim，按当前 turn 派生有效期限传给新 round/tool/join。
  - 主完成门在 child join 期间订阅原 wake，发现有效 pending 即推迟旧候选；普通答案与 end 的最终同步提交仍由 Session 再次检查并返回 deferred。
  - end 推迟批先保存原配对回执再纳入 steer，原循环、turn 和工具额度继续使用；child/workflow 的共享 `ready_to_finish` 不消费外部 steer。
- [workflow/](workflow/README.md)：宿主程序控制的流程——每轮把最后一份检查点副本与新 [WorkflowContext](workflow/context.rs) 交给 `advance`；阶段经 `save`、终态经 `finish` 与检查点同批提交；隔离调查在同一工具链上跑到 `end` 候选。
  - 停止信号生效后不做收尾写入，未提交进度的 `advance` 以 `workflow-no-progress` 失败。
  - 调查的对话记录 id 带上所属轮的命名空间，因此 loop 各轮的同名稳定 key 是两条互不相干的对话。
- [loop/](loop/README.md)：固定间隔的一轮——轮次本身就是一条 workflow 输入，因此 `run_loop` 委托 `run_workflow`，本策略不持有定时器、时间点或停止决定（那些在 [session/loop.rs](../../session/loop.rs)）。
  - 单轮失败不就地重试：该轮的终态与它留下的调度 revision 同批提交，下一轮就是下一个固定时点。

## 文件

文件 | 当前功能

- [`../execution.rs`](../execution.rs)
  - 策略声明与共享 helper：
  - `prepare` 在首批显式复制可选的固定 History 来源、严格输入预算检查后的 `dispatch`/`Dispatch`、`expiry_first`、`stop_text`，导出阻塞压缩入口。
- [`qualification.rs`](qualification.rs)
  - 共享内部 `Qualification`/`Permit`、同步 gate→state 提交/attempt helper 与可选撤销等待；不拥有 invocation、checkpoint 或宿主调度。
- [`tree_quota.rs`](tree_quota.rs)
  - 两本模型/工具额度。
  - 输入 selection 上的 `maxModelCalls` / `maxToolCalls` 是整棵外部 submission 的共享额度：计数来自已提交请求（排除 `replaces`）和 `ToolCall`；检查与冻结/派发提交同一把锁。
  - 超额模型请求不写入；超额工具批由 tool 批保存未执行回执后以 `tool-call-limit` 收尾。
  - `take_model_call` 另读 channel `maxModelCalls` 这一 conversation 上限：按 attempt 计入本 conversation 的 answer、ask 与 summary（child 的轮次计入 child 自己），超出 `model-limit`，与树额度并行。
- [`compaction.rs`](compaction.rs)
  - 固定 History 上的阻塞摘要：
  - 闭合 step 选区、开始三事实同批并保存实际来源 range、最多两次 summary attempt、当前来源/执行权与停止复查、采用与 replacement 两事实原子提交，replacement 保留原 answer 来源与新 payload 的预算 E（原 W/O/H 与 source 标记预算保持）。
  - 摘要冻结前与每个 attempt 派发前复核本 conversation 的 channel `maxModelCalls`。
  - 恢复侧 `unfinished`（按 conversation 收窄）与 `continuations`（已采用未派发的位置）是两个只读读取方，`resume_interrupted` 承同一机会续发或采用。
- [`generation.rs`](generation.rs)
  - generation 执行策略：消息组装、单次采样、输出校验与终态交回。
- [`interactive.rs`](interactive.rs)
  - interactive turn 循环：
  - 残留调用扫清、原批配齐后的主 steer claim、每个边界刷新有效期限、历史投影与模型轮次、紧邻已取消 turn 的停止说明、迟到结果丢弃、工具批次派发。
  - 主完成门在 child join 等待中发现 pending 并推迟，普通文本/end 接收 Session 最终同锁复查的 deferred 决定后继续原循环；其他 conversation 的完成门不变。
- [`loop.rs`](loop.rs)
  - loop 父模块声明：
  - 连接 `run` 并再导出 `run_loop`。
  - 因 `loop` 是 Rust 关键字，父模块以 `mod r#loop;` 声明，文件名仍是 `loop.rs`。
  - 职责见 [loop/README.md](loop/README.md)。
- [`loop/run.rs`](loop/run.rs)
  - `run_loop`：把一个定时轮委托给 `run_workflow` 驱动到持久终态（F8）。
- [`workflow.rs`](workflow.rs)
  - workflow 父模块声明：
  - 连接 context/investigation/invocation/run，导出公开句柄 `WorkflowContext` 与 `run_workflow`。
  - 职责见 [workflow/README.md](workflow/README.md)。
- [`workflow/context.rs`](workflow/context.rs)
  - `WorkflowContext`：一次 `advance` 的受限句柄（request/investigate/save/finish/tool_facts/read_tool_value）；
  - 直接请求按本输入在该命名配置上的 `selection` 取模型、额度与 `skill:` 来源，凭证之后、登记 pending 之前按当前 `read` 复核整份请求来源；
  - 登记后到 stream 前的停止/期限/拒权先把该 attempt 按原身份写 `stop-unknown` 或 failed 再传播，不遗留 pending。
- [`workflow/investigation.rs`](workflow/investigation.rs)
  - 隔离调查：
  - 创建/复用对话、工具循环、普通文本反馈与候选提交；每轮请求按输入的 `selection` 固定该配置的模型、额度、普通工具面与来源；每轮开始与每次 replacement/溢出重发派发前复核本 conversation 的 channel `maxModelCalls`；派发窗口先复核固定 History，再复核请求自己的整份来源，均先于 pending 登记。
- [`workflow/invocation.rs`](workflow/invocation.rs)
  - 原 advance 的 gate/active key、取消通知及原 input/branch/期限资格；loop 只要求调度 `active` 仍是本轮且未停止，轮级 `blocked` 不拒绝续行；RAII 覆盖 panic/drop。
- [`workflow/run.rs`](workflow/run.rs)
  - `advance` 推进循环：检查点副本、停止优先、无进度保护。

- 阻塞压缩与预算门槛的真实 server 回归见 [`tests/compaction_trigger.rs`](../../../tests/compaction_trigger.rs)，定向命令为 `cd rust && CARGO_TARGET_DIR=/tmp/solaris-s4-rust-target cargo test --test compaction_trigger`。
- public messages 与冷开幂等仍交付原始物理消息；控制测试中的迟到 producer 在 Rust 的取消路径中面对已丢弃的接收流。

- 原请求来源写侧的真实入口验收见 [`tests/request_material_snapshot.rs`](../../../tests/request_material_snapshot.rs)：interactive、workflow/loop 调查、read 回调重入、rewind、summary 重试/实际 range/replacement、同 key 冷恢复与旧记录缺省。
- 这里只保存以后读取所需的 basis。
- 公开 response 是 `Session::response`；preview 授权是 `authorize_preview`，事件由 `Session::watch` 交付。
- ask 在 [`delegation/message.rs`](../conversation/delegation/message.rs) 写入 `historySource` 与 `historyUntilCommit`（[`tests/ask_material_snapshot.rs`](../../../tests/ask_material_snapshot.rs)）。
- child 首批来源见上述独立回归。

## 共同合同

- [根 openspec](../../../../openspec/) ·
  - [generation-channel](../../../../openspec/specs/generation-channel/spec.md) ·
  - [interactive-channel](../../../../openspec/specs/interactive-channel/spec.md) ·
  - [workflow-channel](../../../../openspec/specs/workflow-channel/spec.md)

[上一级](../README.md)