# workflow:workflow channel 的执行编排

## 用途:

F6 workflow 执行策略——按持久检查点驱动宿主 `advance` 阶段循环、提供公开句柄 `WorkflowContext`、运行隔离调查 conversation(复用 F5 工具全链路含 end 候选)。

## 架构位置与职责边界:

- 本包是 [core/execution](../README.md) 的第三种策略,被 session 的驱动任务调用;
  - 检查点记录形状与 journal 键归 [records/checkpoint](../../../records/README.md),
  - session 侧接纳/取消/恢复协调归 [session](../../../session/README.md) 的 `session/workflow.py`,
  - 共享模型轮次在 [core/execution/round](../README.md),
  - 工具批次/回执/证据归 [core/tool](../../tool/README.md)。
  - 本包不拥有输入幂等、队列或停止决定。
  - 职责详情见 [arch_example/core/execution](../../../../../../arch_example/core/execution/README.md)。

## 当前功能(F6、S3、S7 单驱动、阶段提交门与 invocation 撤销):

- `Investigation._append` 显式委托 root `Session._append`,调查创建、请求、工具配对、候选收束等批保持原组批和镜像顺序,由 session 同批补 timeline node。
  - 只有 `WorkflowContext.save` 调用的 `_commit_workflow` 申请合格的 `workflow-checkpoint`;直接 request 的 attempt+缓存和调查完成虽修订 workflow,均不申请 point,`finish` 只推进终态 node。
  - 首次 initial checkpoint 的接纳与 `workflow-start` 由 session 协调。

- `run.run_workflow(session, submission, record)`:阶段循环——每次以最新已提交检查点的克隆调用宿主 `advance(checkpoint, ctx)`(同步或协程均可),阶段结果经 `ctx.save` 落为新检查点 revision,终态经 `ctx.finish`;
  - advance 未保存也未完成 → failed/`workflow-no-progress`(防无限循环);
  - ModelError/TimeoutError/ServiceError 统一经 `fail_or_block` 映射(authorization-unavailable 落 blocked 检查点),
  - cause 自带的 `details` 一并交给终态(`Session._fail_input`/`_block_input` 用同一 `public_diagnostics` 过滤,无诊断时仍只有 `code`),
  - 宿主未预期异常由 session 驱动兜底落 internal-error;
  - 每次退出先撤销 ctx，再错误组批与有限回收(句柄只在本次 advance 内有效)。
- `context.WorkflowContext`(包根导出):`request(key, configuration, material?)` 无工具单采样(走 generation 消息组装与 attempt 语义,结果文本按稳定 key 缓存进检查点 `requests`,同 key 二次调用直接返回已保存文本;同 key 在途时(缓存尚不存在的窗口)第二条在本 invocation 的在途集合处先于配置解析与缓存查找以 `invalid-workflow-call` 拒绝,被拒调用零外部动作,原调用任何退出路径释放 key,完成后顺序调用仍走缓存/失败重放;有效文本的 attempt 与缓存**同批提交**,崩溃窗口内不会出现「已作答但未缓存」而重采样;协议成功但文本因 length/工具调用被拒绝时,原 invocation 仍合格才单独保存 succeeded attempt 及已观测 usage/finalFields,不缓存无效文本,输入保留原业务失败码;失败 sample 先按原编号结算 attempt 再抛出,该 attempt 已判定的失败在重驱时按请求自身语义身份找回——冻结请求除 `frozenAt` 外的字段即稳定 key 的身份,恢复续行重建同一请求后直接以记录里的 `code` 与 `public_diagnostics` 过滤后的 `details` 离开本层,不冻结新请求、不派发、不重读时钟;`stop-unknown` 是丢失的结局而非判定,仍按既有规则重发);
  - `investigate(key, configuration, material?)` 创建/复用隔离调查(completed 条目交付原候选前复用 `session._history_context(existing["conversationKey"])` 复核原 conversation 的当前来源闭包;拒绝/未知沿既有 workflow driver 映射为 failed/forbidden 与 blocked/authorization-unavailable,不重采样;active 条目续跑;否则新建 conversation 并登记);
  - `save(value)` 以顺序键 `"1","2",...` 存入 `saved` 并落新 revision;
  - `finish(output)` 经 channel `read_output(output, state)` 终验(非 ServiceError 异常 → failed/`invalid-output`)后完成输入;
  - `tool_facts(callRef)` 投影已提交调用事实(callRef/name/status/prepared/error);
  - `read_tool_value(callRef)` 复用 F5 证据再水化读取内联值或 artifact 原值;
  - 两者允许本 submission 树(call 与其 turn 的 requestId 必须等于本次输入)或 continuation 的固定 head 前缀内原 call+turn,别处的 callRef → `invalid-workflow-call`,且被拒时连授权都不发起;
  - 继承不改写原归属。
  - 并按产生该事实的工具发 `check_tool("read", tool)`——access 携带 `tool` 与该工具声明的 `sources`。
  - `save`/`finish` 在提交前复查停止、期限(`deadline`)与当前执行授权(不明 → blocked),阶段或最终成功不得越过已生效决定。
  - 稳定 key 形状 `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$`(兼作 journal 记录 id 片段),非法或句柄失效 → `invalid-workflow-call`;`tool_facts`/`read_tool_value` 前置 action=read 授权。
- `investigation`:隔离调查 conversation——`create` 在同批写入 turn 记录、
  - conversation 记录(`conversation:investigation:<稳定key>`,loop 轮次为 `conversation:investigation:r<轮序>:<稳定key>` 以免同 key 跨轮互相覆盖;记录携带自身 journal 键 `key` 与配置名)、
  - 系统前缀(guard 围栏+配置指令+自动 end 完成义务)、
  - 开口材料消息,
  - 并把 `{conversationKey, status:"active"}` 登记进检查点 `investigations`;
  - `Investigation` 载体镜像 Session 上工具链读取的全部属性(journal/protocol/channel/principal/授权回调/call 记录/自身 conversation 与消息,generation=0),使 F5 的 `run_batch`/回执/证据直接作用于调查自己的 conversation 与 turn;
  - 活动载体在 session 内以**自己的 conversation 记录键**(`carrier.record_key`)索引,故同一 session 的多个调查(含不同轮次)不会互相顶替;
  - `drive(session, submission, record, carrier, revoke, *, resume=None)` 循环复用 [round](../README.md) 冻结请求(模型/采样取自配置,工具面=配置工具+read_artifact+按配置 end schema 生成的 end,channel 声明 delegation 时另注入协调系统工具);
  - `resume=(requestRef, request)` 是恢复续行交给同一调查 conversation/turn 的已采用 replacement,
  - 首轮直接经 `run_frozen_round` 派发、不再冻结请求,
  - 其后的轮次才按原方式组装,
  - 并按 channel 声明的 `limits.maxModelCalls`/
  - `maxToolCalls` 给该调查设上限(模型轮经 [tree_quota](../tree_quota.py) 的 `take_model_call` 按原 submission 与 conversationKey 范围内已持久的 answer、summary 与它发出的 ask attempts 计——ask 在发送方一侧采样,所以占同一 conversation 额度；工具额度计同范围原 turn 的调用，pending/stop-unknown 不赠送恢复额度，root workflow、loop 原 round 与 continuation 共用此规则,超出使输入 failed/`model-limit`|`tool-limit`——遗漏 end 的纠正循环与被禁 end 的循环因此有界;这是本 conversation 的既有限额。
  - 输入 selection 另固定的 `maxModelCalls`/`maxToolCalls` 才是整棵外部 submission 的共享额度,
  - 未固定时不启用),
  - 每轮前经委派轮前钩子(恢复挂起的 observe 等待、消费已接纳内部消息),
  - 模型结果交回时先按「输入是否已收束」与「检查点条目是否仍 active」分流(`_own_close_code`;局部取消或 `_close_interrupted` 会让条目先于输入终态闭合),
  - 迟到结果丢弃并按该条目自己的 code(无则按 input 的收束原因)经 `close_late_result` 等价收尾——已取消的调查因此不可被迟到 end 改写为 completed(P0-A),
  - 迟到调用也不会在条目闭合后开始新动作;
  - 进 batch 前的复查不解除授权窗口,共享批次链对调查的每个调用在派发前再复查一次输入是否已收束(见 [core/tool](../../tool/README.md)),停止落盘后的调用按收束原因闭合为 not-executed、零外部动作。
  - 完成(end 候选)前经 `ready_to_finish` 消费消息并等待本 turn 委派 child 终态([core/conversation/delegation](../../conversation/delegation/README.md));
  - 普通文本停止按遗漏 end 纠正——先沿原 `stop_text` 拒绝 length/工具停止；
  - 已采用结果的 assistant 保存原 text、独立克隆的完整有序 blocks 与实际 `responseRef`，无引用的内部结果仍只保存原 text，不按相等正文反查来源。
  - 原文与不带 blocks/ref 的运行时 FEEDBACK user 消息同批连续入历史，
  - append/apply 成功后继续循环(文本不构成成功候选),
  - standalone end 经配置 schema 校验后以参数为候选,
  - 与 turn 闭合、
  - 检查点登记同批提交(`commit_candidate` 对非 active 条目拒绝改写;提交前经完成门三态复查接收方当前 read——可投递 →
  - 配对 end 回执并 defer(`None`;`ready_to_finish` 已先按当时的计数把内部消息消费入史时,`_retain_extra` 剥离本 conversation 的 message 与计数变更,再用 `append_messages` 按 `carrier.conversation` 的当前 `messageCount` 重排回执并同批提交——`append_messages` 仍是唯一计数所有者,不覆盖刚消费的消息、计数不回退),
  - 拒绝 →
  - 先 `discard_pending` 再沿既有 `conversation-forbidden` 失败,不可确认 →
  - 保留消息与 active 条目并抛 `authorization-unavailable` 落父输入 blocked 检查点;来源回调后重读条目/turn/input/期限/`_closing`);
  - `restore` 从重放的 conversation 记录重建活动调查载体。

## S7 首个增量（同 key 单驱动与不同 key 重叠）：

- 一次宿主 `advance` 可用原生 `asyncio.gather` 组合不同 key 的 `investigate`；workflow 与 loop 沿用同一消费者，各调查保留自己的 conversation、turn、冻结请求、工具调用与预算。
  - `WorkflowContext._active_investigations` 仅登记本 invocation 的在途 key，在缓存查找、创建及宿主回调之前登记，所有返回、异常与取消均通过 `finally` 释放；重复 key 在第二次外部动作前以 `invalid-workflow-call` 拒绝，第一条继续。
  - 完成后的按 key 读取仍通过原 History 当前来源授权，不重采样。

- Session 仍是唯一 Journal/checkpoint 所有者。
  - 创建批先组装，append 成功后才登记 carrier，再由原 apply 路由采用；真实 Journal 拒写不留下幽灵 carrier。
  - 创建与候选提交在时钟回调结束后取最新 checkpoint，只合并自身 key；候选的 active 复查也放在 `closed_turn` 时钟之后，避免回调已收束条目又被旧候选改成 completed。
  - end 回执、turn 终态与候选保持原子批，append/apply 成功后才交付候选。
  - 定向验收见 [test_parallel_investigations.py](../../../../../tests/test_parallel_investigations.py)，含 K2/K4 模型及工具等待同时阻塞、逆序完成、独立身份和预算、同 key 零第二派发、创建/候选真实拒写与同步时钟重入。
  - 本模块的受控验证不替代 S7 跨语言里程碑，设计依据见[首个增量内部约定](../../../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s7-investigations.md#首个增量的内部约定)。

## S7 阶段提交门：

- `save`/`finish` 初门在问 execute 授权前拒绝本 invocation 仍未返回的调查，错误为 `invalid-workflow-call`，不等待、不写阶段或成功。
  - 已完成缓存读取也在原 History 授权返回后才从集合释放；直接 `request` 不加入此集合,它有自己的在途集合(见「直接请求同 key 在途唯一」),不参与 save/finish 门与 advance 返回时的在途裁决。
  - 保存值及最终输出先克隆为纯 JSON，避免容器子类在 Journal 序列化期间重新进入宿主；最终输出的 JSON 非法仍报 `invalid-json`。
  - 授权、`read_output`、最终时间戳与 loop 调度 staging 后，
  - Session 在原 append 前调用 Context 的 `_qualify`：先读原 deadline 的当前时钟，
  - 再同步核对 closed、active 为空、原 input 仍 accepted、workflow 当前 branch（loop 为原 active round）、closing 与已保存停止，
  - 且不再问授权。
  - `save` 在资格通过后从最新 checkpoint 纯构造本次 saved revision，保留时钟回调期间已完成的兄弟调查；声明 `progress` 时由原 Session 求值该 prospective checkpoint，复制结果后再执行同一资格门并确认原 checkpoint 镜像身份未变，投影与 saved 同批保存。
  - 重入 save/缓存/候选修订使外层 invalid-workflow-call，不能覆盖内层事实，也不重复求值；未声明时保留原最新合并顺序。
  - `finish` 不重算 progress，保持最近 details，并保持原 input 成功与 loop 调度修订同批。
  - `_changed` 只在 append/apply 返回后设置，拒写不发布部分镜像。
  - 公开 workflow/loop、回调重入、停止/关闭、原 deadline 与真实 Journal 拒写验收见 [test_workflow_phase_gate.py](../../../../../tests/test_workflow_phase_gate.py)；invocation 撤销与有限收尾见下项。

## S7 invocation 撤销：

- Context 是本次资格的唯一所有者，返回、异常、取消、close 和原期限都先撤销资格，再进入任何失败 staging 或宿主收尾回调。
  - 返回时仍有调查在途即 `invalid-workflow-call`，此前 save 已置 changed 也不进入下一 phase。
  - 原 Session driver 只持有一个宿主 phase await task；Context 登记调用方已有的调查/直接 request tasks，嵌套计数且不取消当前 driver。
  - 退出时连同 Session 按原 input 选择的现有 child tasks 一起取消，复用原 stop 等待上界做有限 join，并消费迟到异常；宿主或 provider 吞取消不能拖住 driver。
  - 局部 deadline 被宿主捕获后仍由撤销通知交原 driver 保存 deadline，不能误当外部取消而遗留 waiter。

- 每次 `InvestigationRun` 及其 `ChildRun` 捕获不可替换的原资格，经 [execution/qualification.py](../qualification.py) 的显式运行视图使用原 carrier 的实时 conversation、消息和 Session 投影；
  - 不复制 checkpoint、不在可复用载体上更新“当前 token”，冷恢复不继承旧资格。
  - History、时钟、授权、凭证、parse、execute 与投影回调返回后，以及下一请求、工具、summary、证据和候选提交前均复查；模型 `_consume` 在原期限时钟之后、实际 stream 前再检查。
  - 旧 direct request 不加入调查阶段屏障，但其迟到文本不能采用进新 phase 的 checkpoint。
  - 撤销只撤掉新动作和成功写入，原 attempt 未知结算、停止/恢复配对继续由 Session 负责；Unknown 保留 blocked 与原 child 持久事实，本地 task 仍有限退出。
  - 真实 workflow/loop 数量为 2/4 的重叠逆序成功、detached 返回、host park、局部期限、吞取消迟到、回调 close/大投影、委派 ask/child 与冷开验证见 [test_workflow_invocation.py](../../../../../tests/test_workflow_invocation.py)。

## 直接请求同 key 在途唯一：

- 稳定 key 的缓存条目只在采样完成时与成功 attempt 同批提交,在途期间必然缺失;宿主在原生异步组合的 key 列表里写重 key 会让两条同 key 调用都派发——双倍计费、后提交者静默覆盖前者缓存,且无任何错误表面化。
  - `request` 在稳定 key 校验后、命名配置解析与缓存查找前对本 invocation 做 check-then-add(两步之间无 await),第二条同 key 调用以 `invalid-workflow-call` 拒绝:不冻结新请求、不登记 attempt、provider 零调用、不触发宿主回调。
  - 原调用成功、失败或被取消都经 `finally` 与 task 登记一并释放 key;完成后同 key 的顺序调用仍按既有语义返回完成缓存正文或重放已判定失败(`stop-unknown` 不算判定)。
  - 该集合与 `_active_investigations` 互不读取:save/finish 的门与 advance 返回时的在途裁决只数调查;集合是 invocation 内存态,不进 Journal、不进 checkpoint,恢复的新 invocation 不继承;不同 key 并发与 `request`/`investigate` 同名 key 互不干涉(不同持久存储)。
  - 定向验收见 [test_direct_request_uniqueness.py](../../../../../tests/test_direct_request_uniqueness.py);在途直接请求不阻塞 save 的显式回归见 [test_workflow_phase_gate.py](../../../../../tests/test_workflow_phase_gate.py)。本模块的受控验证不替代跨语言里程碑,合同见根 [workflow-channel spec](../../../../../../openspec/specs/workflow-channel/spec.md)。

调查的成功只能来自有效 end 调用;`missing-end-schema`(配置无 end schema 即用于调查)在模型调用前拒绝。直接 request 与纯程序流程不属于该完成合同。

调查 carrier 与 `ConversationRun` 薄转发原 Session 的同步 `_track_tool(call_ref)`，使真实用户工具和协调等待登记到同一 `_active_tool_calls`；本包不创建活动状态，不把端口当作资格。工具消费者在实际调用边界登记与释放，调查冷恢复仍由新 Session 初始化空集合。

- 调查 carrier 与 `ConversationRun` 通过 `_observe_attempt(request_id, reference, number)` 薄委托 Session，直接 request 在原 pending 登记后同样传 exact handle 给 model；本包不保存第二观测表。
  - 取消、close 或 invocation 有界放弃后，原 Session 从本地观测冻结 usage/finalFields 到原 attempt，成功 append 后封闭并释放；观测不恢复旧资格，direct request 的有效文本缓存与业务拒绝语义保持原合同。

## 文件

- `__init__.py`:包入口,再导出 `run_workflow` 与 `WorkflowContext`。
- `run.py`:阶段循环、原 driver 持有的宿主 await、先撤销的错误映射及原任务/后代有限回收；advance 经 records 的 `callback_view` 取得独立普通 checkpoint，只排除私有已提交 `progress`，其余原字段（含 continuation scope）保持不变。
- `context.py`:`WorkflowContext` 公开句柄、原 invocation 资格与原 task 登记、直接 request 采样链(含 `_active_requests` 在途 key 集合的登记与释放,与 `_active_investigations` 互不读取);
  - 直接 request 的模型失败先按原编号结算 attempt(带 cause 允许的诊断),再以 `ServiceError(code, details=public_diagnostics(...))` 离开本层,使同一条 `details` 到达 `run_workflow` 的终态映射;
  - 同一请求已判定的失败由 `_failed_sample` 在读日志时找回:它把本次待派发请求与 `snapshot.requests`/`snapshot.attempts` 的已提交事实按除 `frozenAt` 外的冻结值比较,
  - 命中 `failed` attempt 即以该记录的 `code` 与过滤后的 `details` 返回一个 `ServiceError`,
  - 采样链在 `commit_model_request`、凭证与派发之前抛出,
  - 所以恢复重驱既不新增冻结请求也不消耗 attempt 或 provider 调用,
  - 停止与期限仍由它前面的 `_execution_check` 先判;
  - 成功 sample 在原 stop_text 验证、succeeded attempt 的 finishedAt 时钟与最终 execution check 后，
  - 从捕获的 canonical input requestId 用 records 的 `bind_input` 绑定最新 checkpoint，
  - 再由 `with_request(..., response_ref=request_ref)` 合并完整逻辑 `{status:"completed",text,responseRef}`；
  - ref 只取本次本地实际生成并发送的 frozen request，与原成功 attempt/result 经唯一 Session 的 `_commit_sample` 同批采用，不信任协议携带的 responseRef、不按相等 text 或 latest request 猜来源。
  - 登记 pending attempt 之后、实际 stream 之前的期限/停止/拒权异常先把该 attempt 按原编号写终态(deadline/failed 或 stop-unknown)再传播，不留下无人收尾的 pending；资格检查抛错不再跳过这次结算。
  - 现有 storage codec 在物理缓存仅省 text，canonical 有序 blocks 只存原 request，后续 save/continuation 继续复用单份正文；`request` 的公开返回仍为 str。
  - 缓存命中不回填 legacy owner/ref，不新增批次或 progress 求值；save/finish 及普通 callback checkpoint 副本保留 inputRef，新 loop 轮仍从空 maps 开始。
  - length/工具条件拒绝仍只采用协议结果，停止、关闭、原 invocation 失效或正文拒写不能留下新缓存；时钟重入与不同 key 逆序完成继续合并最新 checkpoint。
  - 实际公开 workflow/loop、活动 ref→response、300KB Unicode、旧 head 与 B→C 续行、冷命中、拒写和迟到验收见 [test_response_cache_producer.py](../../../../../tests/test_response_cache_producer.py)。
  - 本 invocation 调查在途登记与 save/finish 的初门、最终同步资格门归此处；事实读取通过 session History port 固定继承前缀,授权时从 preparedRef 还原原资源参数,返回事实形状仍保留有界引用。
- `investigation.py`:隔离调查持久载体与捕获原资格的 `InvestigationRun`、创建/恢复、工具循环与 end 候选提交；
  - 工具分支将完整内部 result 作为 `run_batch(response=...)` 传递，
  - 声明引用实际已采用的原响应并保留正文与有序 blocks，
  - 普通文本纠正通过 `remember_plain_text` 保留原 content、独立 blocks 与实际已采用 responseRef，
  - 运行时 FEEDBACK 仍为无引用 user 消息，
  - 两条沿原批次提交后才开始下一轮；
  - 对应真实 workflow/loop、冷重放、length 与撤销/停止验收见 [test_response_correction_workflow.py](../../../../../tests/test_response_correction_workflow.py);
  - 新调查按 checkpoint 显式 scope(优先于 loop round)构造键,继承条目不迁移。
  - root workflow、loop 原 round 与 continuation 均从原 submissionId + conversationKey 范围内的 answer 与 summary attempts 计模型预算，
  - 包括恢复前 pending/stop-unknown 的 attempt，
  - 不混 ask、child、其他 key 或祖先 input；
  - 工具预算沿同一原 turn 集合在原 batch guard 执行。
  - `_history`/`_history_context` 按本 conversation 委托 session History,物理 `_messages` 与 count 保留完整分配身份。
  - 调查预算统一采用前述持久请求/调用范围，不因恢复重建 carrier 清零；材料 read 授权发生在 round 准备阶段并沿原 driver 映射 blocked。

## 共同合同:

[根 openspec](../../../../../../openspec/) · [workflow-channel](../../../../../../openspec/specs/workflow-channel/spec.md)
