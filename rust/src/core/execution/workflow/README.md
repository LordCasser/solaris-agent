# core/execution/workflow：程序驱动的流程与隔离调查

`workflow/` 执行宿主程序控制的单次流程:从持久检查点逐阶段调用 `advance`,并在阶段内按稳定 key 创建或复用直接请求与隔离调查。

## 架构位置与职责边界

职责参照 [arch_example/core/execution/workflow](../../../../../arch_example/core/execution/workflow/README.md)。关键边界来自该文档:

- 业务状态只有经 `save` 或 `finish` 与当前执行资格同批提交后才成为流程进度或结果;模型正文、工具回执或网络流结束都不是阶段完成的证明。
- 恢复以检查点为锚重入 `advance`：仍 active 的调查按原对话复用，冷恢复已闭合的中断调查按同 scoped 稳定 key 重建新 turn，额度沿原事实累计；已完成的调查按 key 找回候选并复核原历史读取权。
- 调查是独立 conversation,拥有自己的历史、工具批次与证据;它不属于公开消息面,父流程只按 `callRef` 读已提交事实。

- 策略不持有会话事实:
  - 检查点、对话投影、调用记录与提交边界都在 [session](../../../session/README.md);这里只读已提交事实并在返回时交回新事实。
  - channel 声明在 [definitions/workflow_channel.rs](../../../definitions/workflow_channel.rs),记录形状在 [records/checkpoint.rs](../../../records/checkpoint.rs),工具链在 [core/tool](../../tool/README.md)。

## 当前功能

- S3 提交接线：
  - `context.rs` 的显式 `save` 经 session 的 `commit_checkpoint`（无 progress）或 `commit_projected_checkpoint`（有 progress）请求 `workflow-checkpoint`，只有直接请求、调查、child、调用配对与收件已收尾时才发点（父 accepted 输入可以保留）。
  - `finish` 只提交终态 node；`investigation.rs` 的创建、反馈和候选批经 `SessionState::append` 同批补 node/head，含 workflow revision 也不会自动变成 save point。
  - 装饰与物理提交归 session，本层仍在成功 append 后按原顺序 apply。

- S7 首增量：
  - `WorkflowContext` 的 clones 共用本次 `advance` 的 `Arc<Invocation>`（内部 gate 为短 `Mutex`），gate 只保存唯一 `closed` 事实和在途调查 key。
  - `investigate` 在配置解析、缓存查找、调查创建和宿主回调前登记；同 key 第二在途请求以 `invalid-workflow-call` 拒绝，零第二派发。
  - RAII guard 不持锁，覆盖成功、错误、panic 展开及 future drop 的 key 释放；完成缓存仍沿原 History 权限读取，恢复的新 invocation 不继承在途集合。
  - 不同 key 可经 `tokio::join!` 等原生 future 组合重叠等待，conversation、turn 与预算各自独立。
  - 创建在 `new_turn` 的时间回调后取 state 锁，候选沿原 state 锁读取最新 checkpoint，仅合并自身 key；两者都在 append 成功后 apply，真实 Journal 拒写不发布 carrier 或候选。
  - 阶段提交、调查登记及后续推进复用同一 gate→`SessionState` 锁序。
  - 定向验证见 [`tests/parallel_investigations.rs`](../../../../tests/parallel_investigations.rs)：workflow/loop 的 K2/K4 同时阻塞、逆序完成与兄弟候选保留，同 key 拒绝及完成缓存、future drop 重试、创建与候选的真实 Journal 拒写；
  - panic/被 drop 的原 advance future 由 [`tests/workflow_invocation.rs`](../../../../tests/workflow_invocation.rs) 覆盖。

- S7 阶段提交门：
  - `save`/`finish` 初门先以 invocation 的在途集合拒绝无效提交，再在锁外执行原授权、`read_output` 和最终 Clock 读取。
  - 全部回调返回后，gate→`SessionState` 下重查 closed、在途集合、停止、closing、原 input/期限及 workflow 当前 branch；不重复授权，不按 checkpoint 条目状态猜测在途，也不将直接 `request` 等待扩大为调查门。
  - `save` 保持原 `workflow-checkpoint` 批与最新 key；`finish` 经 Session 的原成功组批，loop 终态和 schedule 仍同批。
  - append 成功后先纯镜像全部事实，再设置 changed、释放 gate、发布结果，最后执行原 loop rearm；Journal 拒写不镜像、不设置 changed、不 rearm。
  - `rearm` 仍持原 `SessionState` 锁调用时间/timer，这是既有调度边界，本项只保证它不持 invocation gate；timer panic 不改已发布成功。
  - 定向回归见 [`tests/workflow_phase_gate.rs`](../../../../tests/workflow_phase_gate.rs)：两项 pending/剩一项 pending 拒绝、全部返回后阶段与最终提交、跨线程授权/输出/时钟重入、回调后原期限、完成缓存读取期间的调查资格、直接请求用法、真实 Journal 拒写与 timer panic。

- S7 invocation 撤销：
  - [`invocation.rs`](invocation.rs) 只持原 input/branch/deadline 的绑定、gate closed/active keys 和 watch 撤销通知，不复制 checkpoint。
  - valid key 后先在 gate 下检查最新 input live 并登记，再释放锁进入 Clock/配置/缓存回调，防止 finish 与 register 竞态及 Clock 同 key 重入。
  - `run` 在调用 advance 之前安装 RAII guard，覆盖同步 panic、await panic 和原 future drop；正常返回在同 gate 下 close/取 active 快照，非空以 `invalid-workflow-call` 拒绝，优先于 changed。
  - 宿主 advance 的自有 pending 受原 submission cancel/期限约束。
  - 所有失败组批前先关闭资格，按原 `requestId` 从既有 child 表撤销并限时 join，再由 Session 结算原 pending。
  - 调查 drive/Settlement 和创建后代显式捕获原 token；模型/summary/工具和最终候选在宿主回调后经同一资格门，关闭后不追加新请求、成功证据、候选或阶段。
  - direct request 不加入调查屏障，但旧 token 完成不得覆盖新 phase；成功缓存与最新 checkpoint 在同门合批，计量从 Session 持有的真实 attempt 观测句柄冻结进该批；外层 request future drop 只撤销本地 dispatch active，由原 invocation 清理结算已观测值。
  - 真实入口覆盖见 [`tests/workflow_invocation.rs`](../../../../tests/workflow_invocation.rs)，含含孙级 held 后 Unknown 和冷开零派发；正常 join/显式恢复仍由原委派测试验证。

- 直接请求同 key 在途唯一：
  - `request` 在稳定 key 校验后、命名配置解析与缓存查找之前经 `register_request` 登记；本次 advance 内同 key 只允许一个在途请求，第二条以 `invalid-workflow-call` 拒绝，不冻结新请求、不登记 attempt、provider 零调用、不触发宿主回调；完成后同 key 的顺序调用仍按原语义走完成缓存或已判定失败重放。
  - 在途集合是 invocation 内存态（`Gate::active_requests`），与调查集合（`active_keys`）并列且互不读取：在途直接请求不阻塞 `save`/`finish`，不参与 advance 返回时的在途裁决与 close 记账，`request` 与 `investigate` 同名 key 互不干涉，恢复的新 invocation 不继承。
  - RAII guard 覆盖成功、错误、panic 展开与 future drop 的 key 释放；登记沿用 gate→`SessionState` 锁序，不持锁跨 await；不同 key 并发派发、缓存与 attempt 身份保持独立。
  - 定向验证见 [`tests/unique_direct_request.rs`](../../../../tests/unique_direct_request.rs)：同 key 第二条在途拒绝与零外部动作、释放后顺序调用返回缓存正文且 provider 计数不变、在途期间 `save` 仍可提交、不同 key 并发重叠与后提交者保留先提交者的检查点项。

- S4 阻塞压缩：
  - 调查每个 answer 准备只调用一次 `Session::history_context(target)`，冻结其已授权模型投影后，在 answer pending 前等待共享 [`execution/compaction.rs`](../compaction.rs)。
  - 原 answer 首批通过共享 prepare 显式复制同次 History 的五字段 `history_source`，其中 loop 的 branch/head 保持 null；summary 从原 answer 复制同一来源并附实际半开物理 `range:{from,to}`，replacement 沿原 answer clone 保留五字段且不带 summary range。
  - 私有来源不进入 wire 或预算估值，不新增 History/授权/时钟调用；阶段 direct request 仍传 `None`。
  - 来源写侧的真实入口验收见 [`tests/request_material_snapshot.rs`](../../../../tests/request_material_snapshot.rs)，response/preview reader 与 ask/child 来源接线仍属后续增量。
  - 同 turn 已闭合工具 step 即使 turn 仍 running 也可组成摘要前缀；
  - 摘要为原调查/loop 采样绑定与 owner、无工具，最多两个独立编号 attempt，与本调查的 answer、它发出的 ask attempt 一起计入本 conversation 的既有 `maxModelCalls`；
  - 摘要冻结前与每次 attempt（含恢复续做）派发前复核剩余额度，采用后的 replacement 也由调查派发前的同一检查覆盖。
  - 采用前复核原固定 History 来源当前 read 权、execute/原期限与已提交停止，最后同步锁内一次提交 adoption/replacement；无效摘要和无选区保留原预算失败。
  - 滚动摘要只装既有块与新增覆盖原文，材料原文在替换块逐字保留；调查原消息与旧冻结 payload 保留。
  - 委派 child 的 answer 走同一压缩入口。
  - 阶段 direct request 不压缩，仍经过共享 dispatch 的严格输入预算检查。
  - 真实入口回归见 [`tests/compaction_trigger.rs`](../../../../tests/compaction_trigger.rs)，包含 workflow/loop running 多 step、摘要期间取消与返回后撤权。

- F11 initial 业务投影：
  - workflow 首输入和 loop 每轮的 initial/progress 在 Session 锁外求值，完整检查点与 input（loop 另含 schedule）沿原接纳批保存；提交前复查原名额/分支或 waiting schedule。
  - `run.rs` 给 advance 的副本复用 `records::checkpoint::callback_view`，与 progress 一样只剔除顶层私有 `progress`，其余 checkpoint 字段保留。
  - 显式 `save` 仅在声明 progress 时构造 prospective 投影：第一次锁外取时刻后，沿原 gate→state 检查资格并由 Session 捕获 latest checkpoint、`with_saved` 候选与该 workflow record 的最后已提交 seq；
  - 两锁释放后复用 `workflow::evaluate_progress`，再锁外取最终时刻，在同一 gate→state 顺序重查资格及 record version 后沿原 `workflow-checkpoint` 批提交，成功才设置 changed。
  - 版本变化（包括同值重写）为 `invalid-workflow-call`，零旧投影采用、不重跑；全局 Journal seq 不作为版本门，未改变 workflow 的 request/attempt 批不误拒。
  - 未声明 progress 仍走原单门 latest 合并路径，不增加时钟或授权调用。
  - request 缓存、调查候选、finish 保留最近 details；cold/read/恢复准备/continuation 不执行 progress，只有后续合法 save 产生新投影。
  - 真实验收见 [`tests/progress_save.rs`](../../../../tests/progress_save.rs)，共同边界见 [F11 设计](../../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-inputs.md)。
  - 当前不包含观察流或跨语言 milestone/full/package 验收。

- F11 工具声明：
  - `investigation.rs::round` 捕获原 `qualification::record_attempt` 的实际采用 bool。
  - 仅 true 时把原 result 与本地最终 reference 借用交给共享 `run_batch`（压缩后为 replacement）；false 保留原控制流，并在仍进入原工具配对路径时传 None，声明保持空 content、无 blocks/ref。
  - 正文和身份不由 provider 字段或历史搜索推断。
  - 普通文本反馈、候选、停止与 invocation 资格语义保持原边界；workflow/loop 各自 CID、下一冻结 payload、replacement 与冷响应验证见 [`tests/tool_response_message.rs`](../../../../tests/tool_response_message.rs)。

- F11 缺 `end` 的普通文本纠正：
  - 同一次 `round` 的采用 bool 也交给 `remember_plain_text`。
  - 仅已采用时（`adopted.then_some(reference.as_str())`，压缩后即 replacement 的 ref）assistant 消息在**原两消息批**里带 `stop_text` 返回的原正文、原 result 的完整有序 blocks 与该本地 ref；运行时 `FEEDBACK` 用户消息两种情况下都不带 blocks/ref，它由 runtime 生成、不是模型响应。
  - 物理 assistant 消息只省可由原 `request.result` 精确恢复的 content/blocks，`index`、`turnId` 与工具配对字段仍由 `append_messages` 产生，不写 provider 身份或公共 metadata；provider 结果里的 `responseRef`、相等正文和 latest 记录都不构成来源。
  - 未采用（None）时保持旧纯文本消息形状。
  - 资格、候选、进度、模型/工具额度、`stop_text` 的 length 与工具拒绝语义、轮后继续都沿用原边界，不新增时钟、授权或业务记录。
  - 实测关闸与取消都在采用之前生效：关闭把原 pending attempt 按 `stop-unknown` 收束并保留 active 检查点，取消在派发选择处停止，两者都零纠正对，因此 None 分支只是保留旧形状的防御路径。
  - 真实验收见 [`tests/correction_response_workflow.rs`](../../../../tests/correction_response_workflow.rs)：
  - workflow 各轮与 loop 单轮的实际 `investigate`/`finish`、有序 reasoning/text 与空块、同批反馈、下一冻结 payload 的逻辑项、默认 adapter 本地 HTTP 真实 wire 与唯一 estimator、350KB 单 canonical 附件与冷开零采样、取消/关闭零迟到消息。

F6:

- `run_workflow(session, submission, record)`:每轮读最后一份检查点、把副本与新上下文交给宿主 `advance`;`advance` 返回后先看停止信号(取消或关闭生效即不做任何收尾写入),否则按错误上抛;输入未收尾且本次没有提交任何进度时以 `workflow-no-progress` 失败。
  - 阶段失败映射为输入终态(`deadline`、模型 code、服务 code),宿主 panic 由 [驱动护栏](../../../session/driver.rs) 收为 `internal-error`。
- [`WorkflowContext`](context.rs):公开句柄(经包根导出),只属于它那一次 `advance` 调用,关闭或输入收尾后所有方法以 `invalid-workflow-call` 拒绝。
  - 方法:`request`(无工具直接采样,本次 advance 内同 key 在途唯一、重复调用在配置解析与缓存查找之前拒绝;按本输入在该命名配置上的 `selection` 取模型、额度与 `skill:` 来源;凭证之后、登记 pending 之前按当前 `read` 复核整份请求来源,被拒/不明零 attempt、provider 零调用;登记后到实际 stream 前的停止/期限/拒权先把该 attempt 按原身份写成 `stop-unknown` 或 failed 再传播,不遗留 pending；
  - 协议成功但正文截断或含工具时，经原 invocation 资格门保存 succeeded attempt 与已观测计量、返回原业务错误，不缓存稳定 key；
  - 有效正文的成功 attempt 与同 key 缓存仍**同批**提交，存储失败直接传播，定向验证见 [`tests/direct_attempt_accounting.rs`](../../../../tests/direct_attempt_accounting.rs)；
  - 崩溃后重入同一阶段时，先按「这份冻结请求除 `frozenAt` 外的全部字段」在已提交日志里找回同一请求的 attempt：命中已判定的失败（`stop-unknown` 不算判定）就以该 code 与它保留的诊断立即返回，不冻结新请求、不消耗额度、不登记 attempt、provider 零调用；
  - 未判定的发送照旧重发，停止与期限先于这次重放）、
  - `investigate`(按稳定 key 创建/复用隔离调查并返回完成候选)、
  - `save`/`finish`(提交前复查停止、期限与执行授权:撤权 → `forbidden`,期限已过 → `deadline`)、
  - `tool_facts`/`read_tool_value`(按 `callRef` 读已提交调用与完整证据:先核对归属,再发起带产出工具与来源的 read 授权,见下)。
  - - **事实读取的归属与来源(A10)**:`tool_facts`/`read_tool_value` 的顺序是**先核对归属、再发起授权**。
  - 归属判据通过 `Session::workflow_call` 核对 call 与 turn 同属本输入树；continuation 还可读 `input.continuation.head` 固定前缀 snapshot 内的原 call 与 turn，保留原输入身份。
  - 归属不成立就是 `invalid-workflow-call`,**并且一次授权问询都不发起**,因此调用方探测不到"存在但无权"的 `callRef`,其 prepared 参数与证据值也不外泄。
  - 一条调查的委派 child 在本输入下创建它的 turn(child turn 携带父输入的 `requestId`),所以父句柄读到的是自己那棵树(含 child)的调用,而不是别的输入里的记录。
  - 授权描述复用逐次派发那一个入口([`core/tool/dispatch`](../../tool/README.md) 的 `authorize`):宿主看到与派发同形的 `tool`+`sources` ——
  - 主体是该调用自己的 `name` 与已持久化的 prepared 快照,来源由 `Session::declared_sources(name)` 按本 session **全部可派发工具面**(channel 用户工具 + 每个 workflow 命名配置 + 每个委派目标)解析,因为调查用的配置工具可能不在主 channel 的声明里。
  - 宿主拒绝 → `forbidden` 403,当前无法确认 → `authorization-unavailable` 503,与 Python/TS 同码。
  - 观察面(F11)经同一判据暴露 facts 时:归属核对由持有具体 submission/requestId 的调用方按同一形状做,来源与授权描述直接取这一对(`declared_sources` + `dispatch::authorize(..., "read", ...)`),不另建第二份来源解析或平行的授权描述类型。
- [investigation.rs](investigation.rs):一条调查按**它自己的对话记录 id** 寻址；记录 id 优先采用 checkpoint 的显式 UUID scope（续行的新调查），否则使用 loop 的 `r<轮序>`；初始 workflow 不带 scope。
  - 继承条目保留原 `conversationKey`，同名新调查不会覆写祖先物理键。
  - 创建调查对话(系统前缀 = 围栏 + 配置指令 + 自动声明的完成义务;开口 = 材料消息;批次顺序 turn → 对话记录 → 0/1 号消息 → 检查点条目)、复用 active 调查、跑完整工具链(请求冻结按配置的模型与输出上限,再按本输入的 `selection` 取该配置的模型、额度、普通工具面与 `skill:` 来源,工具批提交进调查自己的对话)直到 `end` 候选;
  - 普通文本停止把原正文与运行时反馈同批入史后沿原调查继续(已采用的结果在同一批的 assistant 消息上带完整 blocks 与本地 `responseRef`)。
  - 循环受 channel 声明的 `maxModelCalls` 约束：按同一 submission、同一 scoped 稳定调查的历次 answer、它发出的 ask 与 summary attempt 计数，包含关闭前 pending/stop-unknown；恢复重建 turn 不刷新额度，祖先、其他 key、ask 目标与 child 的采样不计入，超出 → `model-limit`。
  - 每轮开始与每次 replacement/溢出重发派发前复核同一本额度，因此压缩不能把调查送出上限。
  - selection 固定的 `maxModelCalls` 不替换这份额度，而是按整棵外部 submission 另计，超额为 `model-call-limit`（见 [tree_quota](../tree_quota.rs)）;
  - `end` 的候选只有当检查点条目仍为 `active` 时才提交——停止或失败已收尾的调查保持自己的状态,迟到的 end 不改写、不发布候选;
  - 输入已收尾后到达的结果被丢弃,其批次已提交的调用按收束原因闭合。
  - `own_close_code` 读检查点条目给出这条调查自己的终态原因,`discard_late` 因此也挡在输入仍 running、只有调查自己被关闭的迟到结果前面(带 `toolCalls` 先入史,再按自己的原因闭合未派发调用,声明与回执各恰一条)。
  - 完成门的来源检查与终态时钟都会重入宿主,所以候选提交前重读关闭闸门、条目状态与期限:回调期间先移动的事实拥有终态,到期的候选按 `deadline` 失败。
- [run.rs](run.rs):推进循环与停止优先级。

直接请求与调查入口复用继承缓存；采用完成调查候选前按原 `conversationKey` 复核当前 History 权限。`owned_call` 委托 Session port 读取当前输入树或固定继承前缀，`authorize_read` 还原 `preparedRef` 并复核原 sources。恢复的 model/tool 额度按原 request owner 跨 turn 汇总。

F7b(调查作为委派父级):

channel 声明 `delegation` 时,装配把解析好的绑定交进 session,调查因此成为同 session 委派树的**第 0 代父级**,与 interactive 主 conversation 走同一套机制,不另建第二套:

- **工具面**:
  - 调查的请求注入四个协调工具(第 0 代看得到 `conversation_create`,达到 `maxGeneration` 的后代不再暴露它),顺序与 interactive 一致——协调工具、`read_artifact`、`end`。
  - 工具批次本来就把保留名路由到 [delegation](../../conversation/delegation/README.md) 的派发入口,因此调查里的协调调用与主 turn 逐项同链(授权 → 参数校验 → 派发 → 证据/配对)。
- **执行者事实**:
  - 调查的协调调用以**调查自己的 turn** 归属(`owner_record`),所以 `child` 的父链接、稳定 key、"本 turn 的直接 child"判定与取消目标都锚在调查上,而不是发起流程输入的那个 turn;调查本身也在委派树索引里([`state::conversations`](../../conversation/delegation/state.rs)),它的 child 因此能按同树规则观察/问询父调查。
- **join 闸门**:`end` 候选在提交前先消费已接纳的内部消息并 join 本调查 turn 的全部 child;有已接纳消息时候选推迟(回执先配对入史,下一轮由模型重判),child 未收尾时不提交完成。因此 workflow 的最终结果不会先于 child 收尾交付。
- **轮前钩子**:每轮模型请求前续行挂起的 `observe(wait)` 并消费收件箱材料(内部消息标记发送方、不构成新授权)。
- **取消与终态级联**:workflow 输入失败、取消或恢复收束时,[session/workflow.rs](../../../session/workflow.rs) 的 `stage_closures` 在**同一批**里闭合活动调查、它未配对的调用、它的 turn 与它的 child 子树,所以重放永远不会看到"父调查已收尾而 child 仍 working"。
- **恢复**:被打断的调查以 `result-unknown` 收尾并级联闭合子树(与 TS 一致:不续等挂起的等待,而是从检查点重建调查);重建后的调查是新 turn,不复用旧 child。
- **关闭不是取消**:`close()` 立起 `closing` 闸门,结算中的调查因此不提交候选、不写终态,检查点保持可恢复。

未声明 `delegation` 的 workflow 完全不变:调查的工具面只有用户工具 + `read_artifact` + `end`,轮前钩子与 join 闸门都不启用。

## 文件

文件 | 当前功能

- [`../workflow.rs`](../workflow.rs)
  - 父模块声明:
  - 连接 context/investigation/invocation/run,导出 `WorkflowContext` 与 `run_workflow`。
- [`context.rs`](context.rs)
  - `WorkflowContext` 句柄:
  - invocation gate 的关闭事实与同 key 调查/直接请求各自的 RAII 在途资格、`save` 的 prospective progress 两锁外求值与单 record 版本门、`save`/`finish` 的停止/期限/授权复查、直接请求采样(pending 登记 + attempt 与缓存同批)、调查入口、调用按 `callRef` 在当前输入树或固定继承前缀定位，
  - `preparedRef` 还原原参数后按产出工具来源逐次授权、停止信号。
- [`investigation.rs`](investigation.rs)
  - 隔离调查的创建/复用、模型轮次上限、工具循环、首批保存实际 History 来源及同一固定 History 上的共享阻塞压缩、迟到结果丢弃、active 守卫下的候选提交、普通文本反馈(已采用时 assistant 消息带原正文、完整有序 blocks 与本地 ref,运行时反馈不带);声明委派时:调查自己的执行者记录(`owner_record`)、轮前协调钩子(续行等待 + 消费消息)、end 前的 join/消息闸门与完成唤醒。
- [`invocation.rs`](invocation.rs)
  - 本次 advance 的唯一 gate/通知、调查与直接请求各自的 key RAII（两个独立在途集合）、原 input 资格实现与关闭 guard；不持业务事实。
- [`run.rs`](run.rs)
  - `advance` 推进循环:
  - 普通检查点独立副本（剔除私有 progress）、cancel/原期限、正常返回关闭与 active 裁决、子项本地收尾、停止优先及无进度保护。

## 共同合同

- [根 openspec](../../../../../openspec/) ·
  - [workflow-channel](../../../../../openspec/specs/workflow-channel/spec.md) ·
  - [conversation-delegation](../../../../../openspec/specs/conversation-delegation/spec.md) ·
  - [tool-conversations](../../../../../openspec/specs/tool-conversations/spec.md)

- 端到端验收见 [`../../../../tests/workflow.rs`](../../../../tests/workflow.rs)(F6,十七场景)、
- [`../../../../tests/workflow_fact_access.rs`](../../../../tests/workflow_fact_access.rs)(A10 事实读取的归属与来源授权,三场景)、
- [`../../../../tests/workflow_delegation.rs`](../../../../tests/workflow_delegation.rs)(F7b 父级语义,七场景)与 [`../../../../tests/workflow_delegation_decl.rs`](../../../../tests/workflow_delegation_decl.rs)(声明与装配)。

[上一级](../README.md)
