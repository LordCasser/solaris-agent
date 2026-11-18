# workflow：程序控制的单次流程

workflow 是四类执行策略之一：每个分支只接纳一次外部输入，由宿主的 `advance` 回调决定阶段推进。程序需要模型判断时按稳定 key 创建**隔离调查**（自带 conversation、turn、工具批次与证据）或做一次**无工具直接请求**；业务状态只有经 `ctx.save` 或 `ctx.finish` 提交成检查点后才成为流程进度或结果。

## 架构位置与职责边界

位于 [execution](../README.md) 之下、[conversation](../../conversation/README.md) 与 [model](../../model/README.md) 之上：检查点记录形状归 [records](../../../records/README.md)，模型请求与 attempt 归 model，工具动作、证据与回执归 [tool](../../tool/README.md)，输入接纳、检查点提交与停止决定归 [session](../../../session/README.md)。
- 本模块只决定"这一阶段怎么推进、何时算阶段完成或整体完成"。

core 不反向导入 session：
- 本模块经 [`WorkflowPort`](port.ts) 这个结构化端口取得提交能力（检查点、attempt、request 持久化、终态、工具授权、凭证）。
- `attemptObservation(ref, number)` 仅转交 Session 持有的本次精确观测句柄；
- invocation 失效不授权迟到成功，原失败清理和 attempt+cache 批在 Session 取得快照合并已观察计量，成功追加后才封存。
- `WorkflowSession` 在 [session](../../../session/README.md) 侧满足该端口，因此每次写入仍经过同一个提交边界，冷重放与在线执行重建同一状态。

`WorkflowPort.trackTool(callRef)` 经 `WorkflowSession` 和 `invocationPort` 原样转发同一个 Session 的登记端口，`investigation.ts` 的 `chainOf` 将它交给真实工具批。
- 端口仅表达实际工作生命周期，不做资格、授权或提交；
- driver 撤销后仍等待真实 host Promise 结算才释放的规则由 [tool/batch](../../tool/README.md) 执行，调查及其 child 不各持一份活动集合。

与 interactive 的差别：workflow 不创建主 conversation，调查是程序创建的隔离 conversation（`conversation:investigation:<key>`），消息 id 带 conversationId（`message:<conversationId>:<index>`），因此调查历史永不进入主对话的公开消息面。

与 loop 的关系（F8）：
- [loop](../loop/README.md) 的一轮就是这个模块的一次完整输入——同一 `advance`/调查/直接请求/检查点语义。
- 两处不同全在记录层：loop 轮的检查点额外携带 `round` 与 `schedule`（本轮可信的 `source`/`scheduledAt`/`deadlineAt`，宿主可读），调查 conversation 记录 id 因此带轮序前缀（`conversation:investigation:r<n>:<key>`，见 [records](../../../records/README.md)），所以同 session 的多个轮次不会互相覆盖同名 stable key。
- channel 声明的 `limits` 也不再恒为空：workflow 与 loop 的 `timeoutMs` 都是该输入（loop 为该轮）从接纳起算的期限，`maxModelCalls`/`maxToolCalls` 是调查预算。端口 `deadline()` 读这条已持久的期限；workflow 未声明时仍返回 undefined。

## 当前能力

**调查期（每个 `advance` 一次）**：[`WorkflowContext`](context.ts) 是宿主面对的公开句柄（经包根以类型导出），只在其自身 invocation 内有效——句柄已关闭或输入已收尾时调用一律 `invalid-workflow-call`，因此保存旧句柄再在后续阶段 `finish` 无法采用过期结论。公开类型只有业务推进方法，driver 使用的 `signal`/`drain`/`close`/`changed` 与其恢复入口 `continueInvestigation` 留在实现类 `WorkflowInvocation` 上：

- `ctx.request(key, configuration, material?)`：
  - 一次无工具直接采样（`tools` 不进入请求），文本按稳定 key 缓存进检查点 `requests`，同 key 再调用直接返回原文本、不再采样，不再看这次的 material。
  - 同一 invocation 内同 key 在途唯一：第一条调用从登记到成功或失败退出的整个窗口内，第二条同 key 调用在命名配置解析、缓存查找与任何宿主回调/外部派发之前拒绝为 `invalid-workflow-call`（镜像 `investigate` 的同 key 在途唯一），不冻结新请求、不登记 attempt、不调用 provider；key 随原调用退出释放，后续顺序调用仍按既有语义返回完成缓存正文或重放已判定失败。
  - 该在途集合是本 invocation 的内存态，独立于调查在途集合：不阻塞 `save`/`finish`、不参与 advance 返回时的在途裁决与 close 记账、不进任何持久记录，恢复的新 invocation 不继承；`request` 与 `investigate` 使用同一 key 字符串互不干涉（`requests` 与 `investigations` 是不同持久存储）。
  - 公开类型是 `string`，运行时同样只接受字符串或省略：非字符串在冻结之前拒绝为 `invalid-input`（400），不派发模型、不写 `request:`。
  - 字符串仍用 `canPersist` 拒绝孤立 surrogate（`invalid-json`）并原样进入 user content，不再经 `toJSON` 物化，因此不会拼出没有 `content` 的 user 消息。
  - key、configuration、缓存命中和 `execute` 授权仍先于这次判定，各自保持原来的码。
  - 有效文本、当次实际 frozen request 的 `responseRef` 与其 succeeded attempt 仍同批提交；
  - 协议自带字段不决定引用。
  - 本阶段的停止与期限门（context 的 `execute` 检查、run 的 out-of-time 检查）先判定；
  - 此后、冻结登记之前，`sampleDirect` 用「冻结请求除 `frozenAt` 外的全部字段」作为语义身份，在已提交记录的 `requests`/`attempts` 里找回同一请求，命中最后一个有 attempt 的匹配请求且其最后一个 attempt 为 `failed`（`code` 非 `stop-unknown`）时，直接以该 `code` 与 `publicDiagnostics` 允许的 `details` 抛出——不登记 request、不消耗 modelCall 额度、不写 attempt、不调用 provider。
  - `stop-unknown` 是结局丢失而非判定，仍按既有规则重发；
  - `pending`/`succeeded` 的最后 attempt 也不是判定。
  - 在 succeeded attempt 的宿主时钟返回后，`sampleDirect` 从最新 checkpoint 纯绑定 Context 已捕获的 canonical `requestId` 为当前 `inputRef`，再由原 `withRequest` 接收实际 frozen ref、增加一次 revision，交原 `commitSample` 最终资格与一次批次。
  - 已有归属必须一致，缓存命中零写入、不回填；
  - 协议成功但文本因截断或工具调用被业务拒绝时，经原 invocation／input 提交资格单独保存 succeeded attempt 及协议观测的 usage／finalFields，不缓存该 key，并抛出原业务错误。
  - 资格失效拒写，存储异常沿原路径传播。
- `ctx.investigate(key, configuration, material?)`：
  - 按稳定 key 创建或复用隔离调查。
  - 同一 invocation 的不同 key 可用 `Promise.all` 显式重叠等待；
  - 同 key 在缓存查找、创建和宿主回调前先登记在途资格，重复在途调用在第二次外部动作前拒绝为 `invalid-workflow-call`，原驱动继续，所有退出由 `finally` 释放。
  - 已 `completed` 的 key 在原 conversation 的固定 History 来源闭包通过当前 read 授权后返回已提交候选，不重采样或重写身份；
  - 仍 `active` 的复用原 carrier。
  - 这两条都不看这次的 material。
  - 新调查在配置绑定之后、开口批次之前先拒绝缺 `end` schema（`missing-end-schema`），再要求 material 为字符串或省略，否则 `invalid-input`（400）：模型不调用，journal 不留下 conversation 或 user 消息。
  - 调查轮自己的 `execute` 授权仍在开口批次之后、派发之前，不因这次类型检查提前。
- `ctx.save(value)` / `ctx.finish(output)`：初门先检查原 input／句柄和本 invocation 的在途调查；
  - 仍有任一 `investigate` 未返回（包括已完成缓存的当前 read 回调窗口）时以 `invalid-workflow-call` 拒绝，零阶段／成功提交。
  - 无在途调查时再检查原期限与当前 `execute` 授权（拒绝为 `forbidden`，不明为 `authorization-unavailable`，原 driver 落 blocked）。
  - 授权、`readOutput`、宿主值 JSON 物化、完成时间与 loop 调度组批回调后，经 `WorkflowPort.save/complete` 把资格函数传到原 Session 的最终同步 append 边界，再复核句柄、原 input、在途集合、停止／关闭、期限及当前 branch；
  - 最终门不重复授权。
  - 直接 request 不占调查集合。
- `ctx.save(value)`：
  - 把宿主值先物化为独立纯 JSON（`canPersist` 判原始树；
  - 根 `toJSON` 仍只在这一次 `JSON.stringify(persistableReplacer)` 里运行，避免 `clone` 把非有限数写成 `null`）。
  - 非有限数抛 `TypeError`，driver 记 `internal-error`（Python 的 `clone` 在成为 service error 之前失败）；
  - 孤立 surrogate 仍是 `invalid-json`。
  - 经 port 传递纯 `revise(latest)`。
  - 没有 progress 声明时，原 Session 在最终资格回调返回后从最新 checkpoint 构造下一 revision 的 `saved[顺序键]`，保留资格时钟提交的兄弟修订。
  - 有声明时，同一资格通过后捕获最新 basis、派生含新 saved 的 prospective checkpoint 并求值 progress；
  - JSON 复制后再次复核原资格，最后要求 checkpoint 仍为同一 basis identity，变化则 invalid-workflow-call、不重跑投影。
  - 仅 request／attempt 的无 checkpoint 批不使 basis 失效。
  - 真实写入成功后才 adopt 并设置 `changed`，私有 progress 与 saved 保持原批、原 workflow-checkpoint point；
  - execute 仍只在 Context 初门问询。
- `ctx.finish(output)`：
  - 先跑声明的 `readOutput(output, state)` 校验（宿主异常 → `invalid-output`，ServiceError 原样透出），结果用同一次宿主物化拒绝非有限数（含 `toJSON` 的结果）以及其余 stringify `TypeError`（环、`bigint`）为 `invalid-json`，不把 `null` 交付为 output，然后进入原完成路径；
  - 原完成 timestamp、调查收尾与 loop terminal schedule 全部组批后才运行最终门，成功终态与调度仍同批。
  - 若捕获调查异常后仍留 active carrier，原 closure 事实／回执照常 staging，最终资格后才将匹配原 key／conversation 的失败修订纯合并到最新 checkpoint，避免覆盖最终时钟中的嵌套 save。
  - 拒写不采用记录或设置 `changed`。
- `ctx.toolFacts(callRef)` / `ctx.readToolValue(callRef)`：按 callRef 读取已提交事实（`{callRef, name, status, prepared, error?}`）与完整证据。
  - `WorkflowPort.call` 由 session 定位本 submission 调查/委派树的原 call 与 turn,或 continuation.head 固定快照内明确继承的原 call/turn；
  - core 不导入 session History。
  - 树的 child 归属沿原 `parent.conversationKey` 链核对原 requestId,链断、成环、兄弟 A4 或未知引用一律 `invalid-workflow-call`,且零授权问询。
  - 地址成立后先物化原 preparedRef 参数快照,再以原工具 name、prepared 实际资源与声明 sources 问询当前 read；
  - facts 返回原参数副本,完整 value 只在通过后读取证据正文。
  - false → `forbidden`,不明 → `authorization-unavailable`。

### **调查的工具循环**

- （[round.ts](round.ts)）：每轮一次 `readContext` 固定并授权原始消息与采用投影，在原 answer 首批前独立复制实际 History 的 `historySource:{branchId,head,untilCommit,conversationKey,conversationId}`（loop 的 branchId/head 为 null），不以 request 出生位置或最新同 key 生命周期补坐标；
- 来源不进入 wire 或预算。
- 冻结锁定工具 schema（装配解析出的用户工具面 + `read_artifact` + 锁定 end；
- 省略 `tools` 的配置继承可继承面，显式 `[]` 则没有用户工具；
- channel 声明 `delegation` 时另注入四个协调系统工具，见下）。
- 派发前消费共享 [compaction](../compaction.ts) 的预算/闭合 step/阻塞摘要与原子采用;
- running 调查无需等待整个 turn 终结,采用前仍复查同一 snapshot 原来源 read。
- 本地估算允许发送但 endpoint 返回 `context-overflow` 时回到同一次机会,已 `compactionAttempted` 后再超限为 `context-budget` 且不重发原 payload,失败 attempt 保留 provider code。
- 最后一次宿主回调之后、attempt 登记之前,对同一冻结 History 再复核一次材料当前 read(F12 D4 派发前窗口;拒绝沿既有撤权失败路径,provider 零调用);
- 溢出后的替换请求重复该窗口。
- 随后登记 `pending` answer attempt → 一次 attempt → 无 toolCalls 时将实际内部 `DispatchResult` 的原 text 写入 assistant；
- 仅当结果携已采用的 responseRef 时独立复制完整有序 blocks 与该引用，缺引用保留原 assistant 形状、不合成 blocks。
- assistant 与运行时完成协议反馈仍按原连续 index／时间／requestId／turnId 在一次两消息批提交，
- 反馈 user 只含原文本、
- 不带 blocks/ref，
- 下一轮冻结沿原历史保留该 assistant 身份及正文（不是用户输入、
- 不是回执）→ 有 toolCalls 时将实际内部 `DispatchResult`（原 text、
- 完整 blocks 与仅已采用时的 responseRef）交 [tool/batch](../../tool/README.md) 构造原声明，
- 再按原 session 固定的 `maxConcurrentTools` 消费（缺省串行，
- 显式大于1按固定组并行）。
- `chainOf` 同时传原轮期限与停止/关闭派发资格，分组、准备、派发提交和原序回执均归 tool；
- 关闭保留检查点，业务停止后只允许尚未配对的原调用收尾事实。
- 调查的 system 前缀由 SDK 自动组装：guard 围栏 + 配置指令 + end 完成义务，宿主不手写控制提示。
- 只有有效 end 调用才交付候选；
- end 独占批次、混合批整批 `invalid-batch` 沿用 F5 合同。
- 调查的 `read_artifact` 归属以该 investigation 自身的提交历史和当前批次已产生的事实为准。

### **并行调查的提交边界（S7）**：

- context 的在途集合只记录本 invocation 的驱动资格，检查点与 live carrier 仍由原 `WorkflowSession` 唯一拥有。
- 创建先在内存组批，开口消息的时钟回调全部返回后才读取最新 checkpoint，仅合并自己的 key；
- 原 append 成功后才注册 carrier 并采用已提交开口消息，拒写不留下幽灵 carrier。
- 成功 end 由工具批准备 evidence、声明和回执，通过调查专用 `completeEnd(candidate, extra)` 端口交给 context。
- 无新材料时先等待所属 child 收尾，最终复核原 input、停止／关闭、期限、当前 active 条目与 carrier，从最新 checkpoint 合并自身 key，将 end facts 与候选一次 append；
- 成功后才删除 carrier 并返回候选。
- 真实拒写不采用声明、成功回执或候选，也不删除 carrier。
- 若 join 前后有合法内部材料，先成功 append 原 end 配对，再消费消息并返回原模型循环，消息下标连续且旧候选不进入 checkpoint。
- 逆序完成保留兄弟候选。

### **invocation 撤销（S7）**：

- 每次 `advance` 的 context 独占 closed 资格、AbortController 和原 input signal relay；
- [`invocation.ts`](invocation.ts) 提供显式端口视图，固定原 requestId／deadline／signal，准备、授权、凭证、工具投影和时钟回调返回后的实际写入／派发都消费原资格。
- 正常返回、异常、取消、关闭与原 loop 期限先关闭并 abort，再进入原失败／blocked 组批；
- 正常返回时捕获的 active 快照非空即 `invalid-workflow-call`，早先 `changed` 不允许进入下一 phase。
- context 只跟踪本次 public Promise 以消费 rejection，并从原委派 children 选择继承同 signal 的现有 drive，按原 Session `stopWaitMs(originalDeadline)` 有限收尾；
- 不增加调度器或 checkpoint owner。
- 直接 request 不占调查阶段门，但旧异步结果不能写缓存或 changed。
- 已派发 attempt 与固定工具批的通用停止配对由原 Session 独立收尾，只闭合仍 pending／未配对身份，不接受证据、成功结果或 checkpoint；
- Session closing 后不追加。

### **调查作为委派父级**

- （F7，
- channel 声明 `delegation` 时）：调查是同 session 委派树的第 0 代根——[`chainOf`](investigation.ts) 给工具链注入 `coordination`（四个保留协调工具经 [delegation/tools](../../conversation/delegation/README.md) 派发，
- staged 事实与回执同批提交）与调查专用 `completeEnd`（先走共享 `readyToFinish`：消费已接纳消息、
- join 本调查 turn 的全部 child、
- 按接收方当前 read 给三态结论，
- 再交 context 最终选择 deferred 或原子候选提交；
- deferred 时 end 回执随候选暂存，由 `retainEnd` 在 claim 之后按调查历史的当前消息数重排声明与回执，不覆盖已消费的格子；
- 明确拒绝把该调查的 pending 消息显式标为 `discarded` 后走 `conversation-forbidden` 失败，不可确认沿既有 blocked 检查点保留消息），每轮开始前经 `resumeCoordination` 续行挂起的 observe 等待并消费内部消息；
- chain 的提交边界在关闭时拒绝追加；
- 业务停止已闭合的 call 不被迟到结果改写，原 batch 仍负责尚未配对调用的有限收尾。
- 协调 caller 与普通工具链都沿用原 loop 轮期限。
- child 的创建、观察、取消级联、ask/send 与 interactive 完全共用同一机制（[core/conversation/delegation](../../conversation/delegation/README.md)）；
- 调查 conversation 本身也在树索引里（[`WorkflowSession.delegationEntries`](../../../session/README.md)），其 child 以它为父级、可按同树规则观察/问询它。

### **执行编排**

- （[run.ts](run.ts)）：`submit` 先提交「accepted 输入 + 首检查点（`state=initial(content)`）」批次，然后逐阶段调用 `advance`；
- 每阶段经 `ctx` 调用自动提交检查点更新。
- `finish` 提交终态即停。
- `advance` 抛错 → ServiceError 取其 code，其余 `internal-error`；
- `authorization-unavailable` → blocked 而非 failed。
- 一阶段什么都没提交 → `workflow-no-progress`（不会无限循环）。
- 协作停止（cancel/close）结束等待且不写任何终态：已保存停止决定先行，close 保留可恢复检查点。

### **业务投影**：

- Session 在完整 initial checkpoint 及显式 save 的 prospective checkpoint 上同步求值可选 progress，并随原批保存私有 `workflow.progress`，save 的资格及 basis 复查见上文，详见 [session](../../../session/README.md)。
- run 的 advance 和投影共用 `records/checkpoint.callbackView`：剔除私有 progress 后交付独立普通 JSON，其余 scope／round／schedule 保留。
- 请求缓存、调查候选、attempt、finish、continuation、冷开及恢复准备不重算，finish 保留最近已提交 details。

### **批次原子性**：

- 失败或 blocked 终态、cancel 的停止决定与 cancelled 终态，都与「把仍 `active` 的调查按该原因收尾」在同一批次提交（`closureChanges`/`adoptClosures`），因此已生效停止之后不存在遗留的 active 调查，也不会有局部成功被公开为完成阶段。
- 声明 `delegation` 的 channel 在同一批次内同时配对调查未回执的协调调用（含已接纳的 observe 等待）并按 `cancelled/<原因>` 级联收束调查 turn 的整棵 child 子树。

### **恢复**

- （[session/workflow.ts](../../../session/README.md)）：检查点是恢复锚。
- `recover()` 把被打断的 `active` 调查同批收尾为 `failed/result-unknown`（委派 child 子树随同一批次级联收束，已接纳的调查等待由收尾批次配对），**不**让输入失败；
- 随后 `advance` 从最后已提交 revision 续行（宿主按同一稳定 key 重新 `investigate`/`request` 找回既有结果，不重跑已完成的调查；
- 直接 request 若上一次派发已判定失败，`sampleDirect` 重放该 `code` 与 `details` 而不重发，见上文 `ctx.request`）。
- 已保存停止决定优先，指向的输入收尾为 cancelled。
- 留下 adopted replacement 的调查不属于这次收尾：`Session` 先把该位置交给 [session/workflow.ts](../../../session/workflow.ts) 的 `continueInvestigation`（同一 conversation/turn 上续 drive，先按重启规则处置该 turn 的 child，使完成门的 join 得到结果），候选写回原检查点条目后，上面的 advance 从该条目取回候选而不是重开调查；
- 已经续行到终态的调查在后续收尾批次里保持自己的终态。

### **显式分支续行**：

- [session/continuation.ts](../../../session/continuation.ts) 在已选 rewind branch 上接纳 `continueWorkflow(requestId,{branchId})`,从固定 checkpoint 直接调用本模块的 advance,不 initial、不重新解析正文、不发布新的 workflow-start。
- checkpoint 的 UUID `scope` 为新调查提供独立 namespace,继承 requests 与 investigation conversationKey/turn/call/request 身份保持。
- 若 checkpoint 有 `inputRef`，原 staging 核对它等于固定 head 选中的 source requestId 后重绑定为新 input；
- 缺字段的 legacy 不补写，条目正文与其他 metadata 保持。
- 空 B 冷恢复零派发；
- B 已接纳后只恢复 B,保留接纳时间和 scope。
- root workflow、
- loop 与 continuation 调查的 per-conversation `maxModelCalls` 统一由 [treeQuota](../treeQuota.ts) 的 `takeModelCall` 累计：本 input 与 scoped conversationKey 的 answer、
- 为它采样的 summary 与它发出的 ask 都按持久 attempt 计（pending／stop-unknown 同样收费，
- 混合 attempt 键按原身份去重），
- 并在每轮冻结前、每次派发前、
- summary 冻结前与每次 summary attempt 前复查，
- 用满即 `model-limit`；
- `maxToolCalls` 按这些原 answer turn 与当前 turn 的已提交 call 累计；
- 重建 turn 不重置额度，祖先、其他 key、直接 request 与被问目标不扣这份预算（发送方自己的 ask 计入它自己的对话）。
- 输入 selection 若固定了 `maxModelCalls` / `maxToolCalls`，根请求、调查、child、ask 与摘要请求另按整棵外部提交累计；
- `replaces` 与同 ref 的再次 attempt 不重复计模型额，取消不退额。
- 未声明时树额度不介入。

### **检查点记录**

- （[records/checkpoint.ts](../../../records/checkpoint.ts)）：`workflow` 记录 `{state, saved, investigations{key→{conversationKey, status, candidate?|code?}}, requests{key→{status, text, responseRef?}}, revision, inputRef?, scope?, progress?}`；
- 每次提交 revision 递增，同一 journal id 覆盖，冷重放取所选分支版本。
- `saved` 的键为顺序序号（`"1"`, `"2"`, …）；
- continuation 克隆原 revision,scope 只改变新调查的键。

## 已知偏离（相对共同合同全量语义）

- 工具批次的提交纪律统一见 [core/tool](../../tool/README.md)：缺省1保留 safe 批原子与 unsafe 逐调用 running；显式大于1先声明未派发标记，再按组持久派发与原序配对。被打断的 false 项收尾为未执行，true/旧 absent 为结果未知。
- 恢复**不续等**调查上已接纳的委派等待：被打断的调查连同其委派子树以 `result-unknown`/`cancelled` 收尾后重建重跑；Python 保留原调查位置并续等（见其 `recover` 的 keep 集）。
- 普通 workflow 接受 `timeoutMs`（接纳起算的输入期限）、`maxModelCalls`/`maxToolCalls` 调查额度与显式普通工具批并发 `maxConcurrentTools`，没有额外 transition 配置。声明了期限的 workflow 与 loop 轮一样，到期后阶段提交、调查轮、工具等待及派发边界复查以 `deadline` 收尾；未声明则没有期限。同输入恢复不刷新 `deadlineAt`。
- `ctx.finish` 之后不再检查 `readOutput` 之外的业务条件；F11 已接入 initial/save details、find/list，以及 `Session.watch` 对非 interactive 输入的 `progress` 事件（[session/watch.ts](../../../session/watch.ts)）。
- 未实现：end 候选的压缩后恢复、跨进程恢复。

## 文件

- `context.ts` — 
  - `WorkflowContext`（宿主可用的业务接口：`request`/`investigate`/`save`/`finish`/`toolFacts`/`readToolValue`）与实现它的 `WorkflowInvocation`（句柄有效期、本 invocation AbortController／relay／deadline timer、公有 Promise 和原 child drive 的有界 drain、调查与直接请求两组互不读取的在途 key 资格（`active`/`activeRequests`）与 `changed` 标记；
  - `check` 管原 input 与句柄有效性，`admissible` 初门检查在途调查、期限与当前 execute 授权，`qualifyPhase` 供原 Session 最终 append 前复核 invocation 资格）、`ToolFacts`；
  - 事实归属委托 port.call，原 preparedRef 在资源授权前物化，已完成调查缓存交付委托 port.readInvestigation；
  - 创建先 append 后 register，候选最后同步复核当前 active key/carrier，合并最新 checkpoint 与 end facts；
  - 新材料 deferred 先配齐原 end 再 consume，`drive` 每轮先经委派钩子续行挂起等待，已收尾输入不再采用候选；
  - `drive(carrier, resume?)` 的 `resume` 让一次恢复把已采用的 replacement 当作该调查的下一轮（不重建检查点、不重采样），`continueInvestigation(carrier, position)` 是恢复入口：它把该调查 key 登记为本 invocation 的在途工作后走同一 drive，候选仍经同一 `commitCandidate` 落入原检查点条目。
  - `save`/`finish` 的宿主值经 `hostJson` 物化：`canPersist` 拒绝原始树上的非有限数，`persistableReplacer` 拒绝只在 `toJSON` 之后才非法的值，不经 `clone` 写成 `null`。
- `invocation.ts` — 
  - `invocationPort`：显式转发实际 WorkflowPort 消费口，固定原 input、deadline 与本 context signal；
  - 读／授权／凭证回调后以及 request／attempt／summary／cache／checkpoint 提交前消费原资格，创建成功后的 register/drop 保持纯镜像；
  - 停止 attempt／工具批通过原 Session 专用清理 sink，不复制记录。
- `port.ts` — 
  - `WorkflowPort`：策略需要的全部提交能力（增加固定 `readContext`、停止/当前分支守卫的 `appendContext` 和摘要 attempt sink；
  - 检查点、batch 追加、配置 binding、carrier 注册、attempt、request 持久化、终态、授权、凭证、`deadline()`（本轮期限；workflow 未声明 `timeoutMs` 时为 undefined，loop 轮按其声明写入），以及声明时的 `DelegationState`）；
  - `save/complete` 传递阶段成功专用资格函数到原 Session 最终 append；
  - `call` 由 session 选择本树/继承固定前缀,`readInvestigation` 复核已采用候选的原 History 当前授权；
  - `RoundChannel` 是 workflow 与 loop 两种轮次 channel。
- `investigation.ts` — 
  - 调查 conversation 记录形状与重放校验（`investigationKey`/`messageKey`/`parseConversation`/`loadMessages`，重放容忍已接纳的协调等待；
  - `appendChange` 仅携 role/content 和可选 blocks/responseRef，
  - 物理 index、时间、
  - requestId 与 turnId 由可信调用参数定身份）、
  - 锁定工具集（取绑定的已解析用户工具面，
  - 声明 delegation 时注入协调工具）、
  - 创建批次（含 `active` 检查点登记）、
  - `Investigation` carrier、
  - `coordinationCaller`/
  - `resumeCoordination`（调查的协调 caller 与轮前钩子）、
  - `chainOf`（ToolChain 绑定到调查自己的 conversation 与历史，
  - 传固定并发上限、原期限、
  - 停止/关闭资格、提交闸门、
  - 委派派发与成功 end 的完成门/候选合批交接，
  - 含 deferred end 的 `retainEnd` 与拒绝时 `discardPendingMessages`）。
- `request.ts` — 
  - 无工具直接采样（`sampleDirect`,按输入 `selection` 在该 configuration 选择器上的模型/额度冻结并附 `sources`）与完成合同 `stopText`。
  - `stringMaterial` 在 `execute` 与 configuration 绑定之后拒绝非字符串（`invalid-input`，不冻结）。
  - `directMaterial` 随后只处理字符串：省略是空 content，`canPersist` 失败即 `invalid-json`，合法字符串原样交给 `buildGenerationMessages`；
  - 不再有 `toJSON` 返回 `undefined` 从而丢掉 `content` 的路径。
  - `freeze` 只在内存构造冻结请求，`persist` 才把它登记进额度与 Journal，`replayedFailure` 夹在两者之间:以「除 `frozenAt` 外的全部字段」为语义身份（`sameJson`）找回同一请求的已提交 attempt（`requestAttempts` + `judgedFailure`），最后一个有 attempt 的匹配请求的最后一个 attempt 为判定即重放 `ServiceError(code, details)`。
  - 成功时把本次实际 frozen ref 随文本交给纯 checkpoint helper，原成功批同时采用 request.result、succeeded attempt 和完整逻辑缓存。
  - 模型失败离开本层时以 `ServiceError(code, details)` 带上 `publicDiagnostics` 允许的诊断，使同一条 details 到达 `run_workflow` 的终态映射(`failWith` 再交给 `port.fail(code, details)`)。
  - storage 沿同一 canonical 正文编码，物理缓存仅省 text；
  - save／finish／continuation 保留逻辑条目。
- `round.ts` — 
  - 一次调查模型轮：一次固定原文/采用投影准备、按该输入在该 configuration 选择器上的 `selection` 冻结 answer(前缀仍带自己的完成义务,不被预设替换)、调用共享 compaction 做闭合 step 预算检查与阻塞摘要/采用,再沿原 attempt 派发，工具分支将原 `DispatchResult` 直接传给共享声明生产者；
  - 无工具结果在原 assistant/反馈批保存 text，并只在实际已采用时附独立 blocks/ref，再推进工具循环。
  - `runFrozenRound(port, carrier, chain, position)` 派发压缩在中断前已采用、
  - 尚未派发的 replacement：它不冻结请求、
  - 复用同一对话与 turn，
  - `replaces` 不计新逻辑调用，
  - 仍先按原期限与对话额度收费、
  - 再按该请求自己的 committed attempt 事实（`continuationState`）交付已保存的纯文本结果、
  - 保留已被判定的失败原因,
  - 或把 pending attempt 收成 `stop-unknown` 后从下一序号重发（`compactionAttempted` 使 endpoint 溢出按 `context-budget` 收尾），
  - 结果交回同一 `keep`（纯文本反馈或工具批次）。
  - root workflow、loop、continuation 的 `answerRequests` 只读本 input 与 scoped conversationKey 的原 answer／summary 以定 tool 额度归属;
  - per-conversation `maxModelCalls` 交给共享 `takeModelCall`（轮前、派发前、summary 冻结与每次 attempt 计本对话的 answer／summary／ask 持久 attempt，含 pending／stop-unknown，混合键去重），tool 仍计这些原 turn 与当前 turn 的已提交 calls，调查重建不刷新额度。
  - `runFrozenRound` 的失败分支从 attempt 记录重放 `continuationState.cause` 的 `code` 与 `details`(`port.fail(code, details)`),不重发那次已被判定的 send。
- `run.ts` — 
  - `runWorkflow`：经 `callbackView` 给 advance 独立且无私有 progress 的普通 JSON；
  - 每 phase 正常返回／异常先 close 与有界 drain，再判断原 active 快照／changed 或映射失败；
  - 保存后 detached 调查早返仍失败，不进入下一 phase。
  - 输入取消、关闭及原 loop deadline 同时结束宿主自己的 await 与本 invocation 等待，关闭保留原恢复锚。

上一级：[execution](../README.md) · [TypeScript README](../../../../README.md) · 共同合同：[workflow-channel](../../../../../openspec/specs/workflow-channel/spec.md)、[tool-conversations](../../../../../openspec/specs/tool-conversations/spec.md)