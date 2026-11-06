# workflow：程序控制的单次流程

workflow 是四类执行策略之一：每个分支只接纳一次外部输入，由宿主的 `advance` 回调决定阶段推进。程序需要模型判断时按稳定 key 创建**隔离调查**（自带 conversation、turn、工具批次与证据）或做一次**无工具直接请求**；业务状态只有经 `ctx.save` 或 `ctx.finish` 提交成检查点后才成为流程进度或结果。

## 架构位置与职责边界

位于 [execution](../README.md) 之下、[conversation](../../conversation/README.md) 与 [model](../../model/README.md) 之上：检查点记录形状归 [records](../../../records/README.md)，模型请求与 attempt 归 model，工具动作、证据与回执归 [tool](../../tool/README.md)，输入接纳、检查点提交与停止决定归 [session](../../../session/README.md)。本模块只决定"这一阶段怎么推进、何时算阶段完成或整体完成"。

core 不反向导入 session：本模块经 [`WorkflowPort`](port.ts) 这个结构化端口取得提交能力（检查点、attempt、request 持久化、终态、工具授权、凭证）。`WorkflowSession` 在 [session](../../../session/README.md) 侧满足该端口，因此每次写入仍经过同一个提交边界，冷重放与在线执行重建同一状态。

与 interactive 的差别：workflow 不创建主 conversation，调查是程序创建的隔离 conversation（`conversation:investigation:<key>`），消息 id 带 conversationId（`message:<conversationId>:<index>`），因此调查历史永不进入主对话的公开消息面。

与 loop 的关系（F8）：[loop](../loop/README.md) 的一轮就是这个模块的一次完整输入——同一 `advance`/调查/直接请求/检查点语义。两处不同全在记录层：loop 轮的检查点额外携带 `round` 与 `schedule`（本轮可信的 `source`/`scheduledAt`/`deadlineAt`，宿主可读），调查 conversation 记录 id 因此带轮序前缀（`conversation:investigation:r<n>:<key>`，见 [records](../../../records/README.md)），所以同 session 的多个轮次不会互相覆盖同名 stable key。channel 声明的 `limits` 也不再恒为空：loop 的 `timeoutMs` 是本轮期限，`maxModelCalls`/`maxToolCalls` 是本轮各调查的预算，因此本模块的端口多了一个 `deadline()`（普通 workflow 返回 undefined，语义与 F6 相同）。

## 当前能力

**调查期（每个 `advance` 一次）**：[`WorkflowContext`](context.ts) 是宿主面对的公开句柄（经包根导出），只在其自身 invocation 内有效——`close()` 之后或输入已收尾时调用一律 `invalid-workflow-call`，因此保存旧句柄再在后续阶段 `finish` 无法采用过期结论：

- `ctx.request(key, configuration, material?)`：一次无工具直接采样（`tools` 不进入请求），文本按稳定 key 缓存进检查点 `requests`，同 key 再调用直接返回原文本、不再采样。
- `ctx.investigate(key, configuration, material?)`：按稳定 key 创建或复用隔离调查。同一 invocation 的不同 key 可用 `Promise.all` 显式重叠等待；同 key 在缓存查找、创建和宿主回调前先登记在途资格，重复在途调用在第二次外部动作前拒绝为 `invalid-workflow-call`，原驱动继续，所有退出由 `finally` 释放。已 `completed` 的 key 在原 conversation 的固定 History 来源闭包通过当前 read 授权后返回已提交候选，不重采样或重写身份；仍 `active` 的复用原 carrier；配置缺 `end` schema → `missing-end-schema`（模型调用前拒绝）。
- `ctx.save(value)` / `ctx.finish(output)`：初门先检查原 input／句柄和本 invocation 的在途调查；仍有任一 `investigate` 未返回（包括已完成缓存的当前 read 回调窗口）时以 `invalid-workflow-call` 拒绝，零阶段／成功提交。无在途调查时再检查原期限与当前 `execute` 授权（拒绝为 `forbidden`，不明为 `authorization-unavailable`，原 driver 落 blocked）。授权、`readOutput`、宿主值 JSON 物化、完成时间与 loop 调度组批回调后，经 `WorkflowPort.save/complete` 把资格函数传到原 Session 的最终同步 append 边界，再复核句柄、原 input、在途集合、停止／关闭、期限及当前 branch；最终门不重复授权。直接 request 不占调查集合。
- `ctx.save(value)`：把宿主值先物化为独立纯 JSON，经 port 传递纯 `revise(latest)`；原 Session 在最终资格回调返回后才从最新 checkpoint 构造下一 revision 的 `saved[顺序键]`，保留资格时钟回调内提交的兄弟修订。真实写入成功后才设置 `changed`，保留原 workflow-checkpoint point。
- `ctx.finish(output)`：先跑声明的 `readOutput(output, state)` 校验（宿主异常 → `invalid-output`，ServiceError 原样透出），结果物化为纯 JSON 后进入原完成路径；原完成 timestamp、调查收尾与 loop terminal schedule 全部组批后才运行最终门，成功终态与调度仍同批。若捕获调查异常后仍留 active carrier，原 closure 事实／回执照常 staging，最终资格后才将匹配原 key／conversation 的失败修订纯合并到最新 checkpoint，避免覆盖最终时钟中的嵌套 save。拒写不采用记录或设置 `changed`。
- `ctx.toolFacts(callRef)` / `ctx.readToolValue(callRef)`：按 callRef 读取已提交事实（`{callRef, name, status, prepared, error?}`）与完整证据。`WorkflowPort.call` 由 session 定位本 submission 调查/委派树的原 call 与 turn,或 continuation.head 固定快照内明确继承的原 call/turn；core 不导入 session History。树的 child 归属沿原 `parent.conversationKey` 链核对原 requestId,链断、成环、兄弟 A4 或未知引用一律 `invalid-workflow-call`,且零授权问询。地址成立后先物化原 preparedRef 参数快照,再以原工具 name、prepared 实际资源与声明 sources 问询当前 read；facts 返回原参数副本,完整 value 只在通过后读取证据正文。false → `forbidden`,不明 → `authorization-unavailable`。

**调查的工具循环**（[round.ts](round.ts)）：每轮一次 `readContext` 固定并授权原始消息与采用投影,冻结锁定工具 schema（用户工具 + `read_artifact` + 锁定 end；channel 声明 `delegation` 时另注入四个协调系统工具，见下）。派发前消费共享 [compaction](../compaction.ts) 的预算/闭合 step/阻塞摘要与原子采用;running 调查无需等待整个 turn 终结,采用前仍复查同一 snapshot 原来源 read。随后登记 `pending` answer attempt → 一次 attempt → 无 toolCalls 时保留正文并追加运行时完成协议反馈（不是用户输入、不是回执）→ 有 toolCalls 时交 [tool/batch](../../tool/README.md) 按原 session 固定的 `maxConcurrentTools` 消费（缺省串行，显式大于1按固定组并行）。`chainOf` 同时传原轮期限与停止/关闭派发资格，分组、准备、派发提交和原序回执均归 tool；关闭保留检查点，业务停止后只允许尚未配对的原调用收尾事实。调查的 system 前缀由 SDK 自动组装：guard 围栏 + 配置指令 + end 完成义务，宿主不手写控制提示。只有有效 end 调用才交付候选；end 独占批次、混合批整批 `invalid-batch` 沿用 F5 合同。调查的 `read_artifact` 归属以该 investigation 自身的提交历史和当前批次已产生的事实为准。

**并行调查的提交边界（S7）**：context 的在途集合只记录本 invocation 的驱动资格，检查点与 live carrier 仍由原 `WorkflowSession` 唯一拥有。创建先在内存组批，开口消息的时钟回调全部返回后才读取最新 checkpoint，仅合并自己的 key；原 append 成功后才注册 carrier 并采用已提交开口消息，拒写不留下幽灵 carrier。成功 end 由工具批准备 evidence、声明和回执，通过调查专用 `completeEnd(candidate, extra)` 端口交给 context。无新材料时先等待所属 child 收尾，最终复核原 input、停止／关闭、期限、当前 active 条目与 carrier，从最新 checkpoint 合并自身 key，将 end facts 与候选一次 append；成功后才删除 carrier 并返回候选。真实拒写不采用声明、成功回执或候选，也不删除 carrier。若 join 前后有合法内部材料，先成功 append 原 end 配对，再消费消息并返回原模型循环，消息下标连续且旧候选不进入 checkpoint。逆序完成保留兄弟候选。

**invocation 撤销（S7）**：每次 `advance` 的 context 独占 closed 资格、AbortController 和原 input signal relay；[`invocation.ts`](invocation.ts) 提供显式端口视图，固定原 requestId／deadline／signal，准备、授权、凭证、工具投影和时钟回调返回后的实际写入／派发都消费原资格。正常返回、异常、取消、关闭与原 loop 期限先关闭并 abort，再进入原失败／blocked 组批；正常返回时捕获的 active 快照非空即 `invalid-workflow-call`，早先 `changed` 不允许进入下一 phase。context 只跟踪本次 public Promise 以消费 rejection，并从原委派 children 选择继承同 signal 的现有 drive，按原 Session `stopWaitMs(originalDeadline)` 有限收尾；不增加调度器或 checkpoint owner。直接 request 不占调查阶段门，但旧异步结果不能写缓存或 changed。已派发 attempt 与固定工具批的通用停止配对由原 Session 独立收尾，只闭合仍 pending／未配对身份，不接受证据、成功结果或 checkpoint；Session closing 后不追加。

**调查作为委派父级**（F7，channel 声明 `delegation` 时）：调查是同 session 委派树的第 0 代根——[`chainOf`](investigation.ts) 给工具链注入 `coordination`（四个保留协调工具经 [delegation/tools](../../conversation/delegation/README.md) 派发，staged 事实与回执同批提交）与调查专用 `completeEnd`（先识别待消费消息，无新材料时 join 本调查 turn 的全部 child，交 context 最终选择材料 deferred 或原子候选提交），每轮开始前经 `resumeCoordination` 续行挂起的 observe 等待并消费内部消息；chain 的提交边界在关闭时拒绝追加；业务停止已闭合的 call 不被迟到结果改写，原 batch 仍负责尚未配对调用的有限收尾。协调 caller 与普通工具链都沿用原 loop 轮期限。child 的创建、观察、取消级联、ask/send 与 interactive 完全共用同一机制（[core/conversation/delegation](../../conversation/delegation/README.md)）；调查 conversation 本身也在树索引里（[`WorkflowSession.delegationEntries`](../../../session/README.md)），其 child 以它为父级、可按同树规则观察/问询它。

**执行编排**（[run.ts](run.ts)）：`submit` 先提交「accepted 输入 + 首检查点（`state=initial(content)`）」批次，然后逐阶段调用 `advance`；每阶段经 `ctx` 调用自动提交检查点更新。`finish` 提交终态即停。`advance` 抛错 → ServiceError 取其 code，其余 `internal-error`；`authorization-unavailable` → blocked 而非 failed。一阶段什么都没提交 → `workflow-no-progress`（不会无限循环）。协作停止（cancel/close）结束等待且不写任何终态：已保存停止决定先行，close 保留可恢复检查点。

**批次原子性**：失败或 blocked 终态、cancel 的停止决定与 cancelled 终态，都与「把仍 `active` 的调查按该原因收尾」在同一批次提交（`closureChanges`/`adoptClosures`），因此已生效停止之后不存在遗留的 active 调查，也不会有局部成功被公开为完成阶段。声明 `delegation` 的 channel 在同一批次内同时配对调查未回执的协调调用（含已接纳的 observe 等待）并按 `cancelled/<原因>` 级联收束调查 turn 的整棵 child 子树。

**恢复**（[session/workflow.ts](../../../session/README.md)）：检查点是恢复锚。`recover()` 把被打断的 `active` 调查同批收尾为 `failed/result-unknown`（委派 child 子树随同一批次级联收束，已接纳的调查等待由收尾批次配对），**不**让输入失败；随后 `advance` 从最后已提交 revision 续行（宿主按同一稳定 key 重新 `investigate`/`request` 找回既有结果，不重跑已完成的调查）。已保存停止决定优先，指向的输入收尾为 cancelled。

**显式分支续行**：[session/continuation.ts](../../../session/continuation.ts) 在已选 rewind branch 上接纳 `continueWorkflow(requestId,{branchId})`,从固定 checkpoint 直接调用本模块的 advance,不 initial、不重新解析正文、不发布新的 workflow-start。checkpoint 的 UUID `scope` 为新调查提供独立 namespace,继承 requests 与 investigation conversationKey/turn/call/request 身份保持。空 B 冷恢复零派发；B 已接纳后只恢复 B,保留接纳时间和 scope。root workflow、loop 与 continuation 调查统一按原 input 和 scoped conversationKey 累计 `maxModelCalls` 的持久 answer attempts（pending／stop-unknown 同样收费，混合 attempt 键按原身份去重），`maxToolCalls` 按这些原 answer turn 与当前 turn 的已提交 call 累计；重建 turn 不重置额度，祖先、其他 key、直接 request、ask、child、summary 不扣这份预算。

**检查点记录**（[records/checkpoint.ts](../../../records/checkpoint.ts)）：`workflow` 记录 `{state, saved, investigations{key→{conversationKey, status, candidate?|code?}}, requests{key→{status, text}}, revision, scope?}`；每次提交 revision 递增，同一 journal id 覆盖，冷重放取所选分支版本。`saved` 的键为顺序序号（`"1"`, `"2"`, …）；continuation 克隆原 revision,scope 只改变新调查的键。

## 已知偏离（相对共同合同全量语义）

- 工具批次的提交纪律统一见 [core/tool](../../tool/README.md)：缺省1保留 safe 批原子与 unsafe 逐调用 running；显式大于1先声明未派发标记，再按组持久派发与原序配对。被打断的 false 项收尾为未执行，true/旧 absent 为结果未知。
- 恢复**不续等**调查上已接纳的委派等待：被打断的调查连同其委派子树以 `result-unknown`/`cancelled` 收尾后重建重跑；Python 保留原调查位置并续等（见其 `recover` 的 keep 集）。
- 普通 workflow 接受 `maxModelCalls`/`maxToolCalls` 调查额度与显式普通工具批并发 `maxConcurrentTools`，没有 timeoutMs 或额外 transition 配置；只有 loop 轮会因原 `timeoutMs` 到期（阶段提交、调查轮、工具等待及派发边界复查）以 `deadline` 收尾。
- `ctx.finish` 之后不再检查 `readOutput` 之外的业务条件；父流程采纳、进度投影与观察面（F11）尚不存在。
- 未实现：进度投影（程序确定的总阶段数）、end 候选的压缩后恢复、跨进程恢复。

## 文件

- `context.ts` — `WorkflowContext`（公开句柄：`request`/`investigate`/`save`/`finish`/`toolFacts`/`readToolValue`，句柄有效期、本 invocation AbortController／relay／deadline timer、公有 Promise 和原 child drive 的有界 drain、在途 key 资格与 `changed` 标记；`check` 管原 input 与句柄有效性，`admissible` 初门检查在途调查、期限与当前 execute 授权，`qualifyPhase` 供原 Session 最终 append 前复核 invocation 资格）、`ToolFacts`；事实归属委托 port.call，原 preparedRef 在资源授权前物化，已完成调查缓存交付委托 port.readInvestigation；创建先 append 后 register，候选最后同步复核当前 active key/carrier，合并最新 checkpoint 与 end facts；新材料 deferred 先配齐原 end 再 consume，`drive` 每轮先经委派钩子续行挂起等待，已收尾输入不再采用候选。
- `invocation.ts` — `invocationPort`：显式转发实际 WorkflowPort 消费口，固定原 input、deadline 与本 context signal；读／授权／凭证回调后以及 request／attempt／summary／cache／checkpoint 提交前消费原资格，创建成功后的 register/drop 保持纯镜像；停止 attempt／工具批通过原 Session 专用清理 sink，不复制记录。
- `port.ts` — `WorkflowPort`：策略需要的全部提交能力（增加固定 `readContext`、停止/当前分支守卫的 `appendContext` 和摘要 attempt sink；检查点、batch 追加、配置 binding、carrier 注册、attempt、request 持久化、终态、授权、凭证、`deadline()`（本轮期限，普通 workflow 恒为 undefined），以及声明时的 `DelegationState`）；`save/complete` 传递阶段成功专用资格函数到原 Session 最终 append；`call` 由 session 选择本树/继承固定前缀,`readInvestigation` 复核已采用候选的原 History 当前授权；`RoundChannel` 是 workflow 与 loop 两种轮次 channel。
- `investigation.ts` — 调查 conversation 记录形状与重放校验（`investigationKey`/`messageKey`/`parseConversation`/`loadMessages`，重放容忍已接纳的协调等待）、锁定工具集（声明 delegation 时注入协调工具）、创建批次（含 `active` 检查点登记）、`Investigation` carrier、`coordinationCaller`/`resumeCoordination`（调查的协调 caller 与轮前钩子）、`chainOf`（ToolChain 绑定到调查自己的 conversation 与历史，传固定并发上限、原期限、停止/关闭资格、提交闸门、委派派发与成功 end 的 join/候选合批交接）。
- `request.ts` — 无工具直接采样（`sampleDirect`）与完成合同 `stopText`。
- `round.ts` — 一次调查模型轮：一次固定原文/采用投影准备、冻结 answer、调用共享 compaction 做闭合 step 预算检查与阻塞摘要/采用,再沿原 attempt 派发；纯文本停止的运行时反馈与工具批次推进。root workflow、loop、continuation 的 `answerRequests` 统一按本 input 与 scoped conversationKey 汇总原 answer turn；model 按原身份计持久 attempt（含 pending／stop-unknown，混合键去重），tool 计这些原 turn 与当前 turn 的已提交 calls，调查重建不刷新额度。
- `run.ts` — `runWorkflow`：每 phase 正常返回／异常先 close 与有界 drain，再判断原 active 快照／changed 或映射失败；保存后 detached 调查早返仍失败，不进入下一 phase。输入取消、关闭及原 loop deadline 同时结束宿主自己的 await 与本 invocation 等待，关闭保留原恢复锚。

上一级：[execution](../README.md) · [TypeScript README](../../../../README.md) · 共同合同：[workflow-channel](../../../../../openspec/specs/workflow-channel/spec.md)、[tool-conversations](../../../../../openspec/specs/tool-conversations/spec.md)