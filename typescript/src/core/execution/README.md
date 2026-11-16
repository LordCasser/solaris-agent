# execution：执行编排

execution 是 session 主工作的选择与启动入口:接纳先提交输入再通知驱动,恢复先重建原状态再请求推进,loop 按时间生成可信输入后经同一接纳与提交边界再推进。四类策略(generation、workflow、interactive、loop)分别定义各自一次执行如何开始、如何结束。

## 架构位置与职责边界

驱动只决定"何时推进",不决定"哪些结果可持久采用"——采用仍归 [session](../../session/README.md) 的提交边界。
- 实际调查和交互 turn 由 [conversation](../conversation/README.md) 推进,模型请求归 [model](../model/README.md),工具归 [tool](../tool/README.md);
- 策略消费 [definitions](../../definitions/README.md) 的声明,而不各自定义另一套作者 API。
- 一次等待返回后继续操作前,须按原对象和 epoch 复查,停止优先;
- 读取和退出观察不调用驱动。

扩展阅读:
- [arch_example/core/execution/README.md](../../../../arch_example/core/execution/README.md);
- 共同合同:[generation-channel](../../../../openspec/specs/generation-channel/spec.md)、[workflow-channel](../../../../openspec/specs/workflow-channel/spec.md)、[interactive-channel](../../../../openspec/specs/interactive-channel/spec.md)、[loop-channel](../../../../openspec/specs/loop-channel/spec.md)。

## 当前能力

已实现 interactive 策略的 turn 推进([interactive/turn.ts](interactive/README.md)),F5 起为「模型请求 ⇄ 工具批次」循环:文本回答收尾 turn,工具批次经 [tool](../tool/README.md) 按冻结的工具批上限执行、原序配对后携带回执继续下一次请求;
- F6 增加 workflow 策略([workflow](workflow/README.md)):宿主 `advance` 每阶段一次,程序创建的隔离调查复用同一工具批次与回执配对,检查点同批提交、恢复从最后 revision 续行;
- F8 增加 loop 策略([loop](loop/README.md)):session 只接纳一个固定外部输入,后续轮由服务在每个固定时间点生成为独立 workflow 输入(每轮重跑 `initial`、检查点从空开始、调查记录带轮序),轮终态与调度推进同批提交;
- generation 的执行驱动仍暂留 [session](../../session/README.md) 层的 [`../../session/generation.ts`](../../session/generation.ts),待回改到本模块。
- session 的主驱动入口是接纳点的 submit/恢复点的 recover:两者按 channel kind 选择策略并守住终态。

generation 在 pending attempt 持久登记之后、发送之前再查一次当前 execute:登记不是发送许可;撤权或无法确认不调用 provider,该 attempt 按同一 id 与 number 记为 failed 且不含 usage,写入被拒(停止或关闭已胜出)则不覆盖那个决定;停止、关闭与期限仍先于这次复核。

策略的模型派发共用 [dispatch.ts](dispatch.ts) 的 `dispatchAttempt`(派发前登记 `pending` attempt → 一次 `runAttempt` → 成功 attempt 或失败/弃流终态落盘)，并显式传原 requestRef 与本次 pending.number，经 Session 的 `attemptObservation` 端口取得同一累计句柄；
- summary 重试同样传真实编号 1/2。
- conversation 策略另给每次发送传可选 `charge`：派发循环在每次 attempt 与外呼之前重读本对话的 channel `maxModelCalls`，因此轮首已计的新 answer、压缩采用后的 replacement 与溢出处再发各只按真实 attempts 复查一次；
- 拒绝在落 attempt 之前抛出，不制造消耗，由载体自己的终态政策收尾。
- `authorizeSources` 是必填的发送窗口：它在登记 `pending` 之前按当前 `read` 复核该冻结请求的完整 `sources`，拒绝/不可确认分别落到策略的 failed/blocked，provider 零调用且不留 pending attempt；
- generation 另在登记后用 `reauthorize` 复核 execute 与该来源集。
- 请求本身仍由各策略冻结(消息组装、执行归属、工具 schema 各自不同),失败到终态的映射与"哪些失败仍算 attempt 事实"由各策略的 `FailurePolicy` 显式声明,不在共享层抹平。
- 已判定的失败在恢复时同样由各策略自己的入口重放:直接采样在 [workflow/request.ts](workflow/request.ts) 的 `sampleDirect` 里找回同一冻结请求已判定的 attempt,用其 `code` 与 `publicDiagnostics` 允许的 `details` 直接失败而不重发、不重新登记;
- 委派 child 在自己的 conversation/turn 上按同一判定收尾(`judgedFailure`),终态只写 `code`,诊断留在 attempt 记录。
- 成功 attempt 的原 `record` 返回 true 后，内部 `DispatchResult` 才携本次实际 requestRef 作为 `responseRef`；
- 压缩后的派发交付 replacement 引用。
- 返回值独立于协议结果，保留原 text、完整 blocks、stop、toolCalls 与计量，剔除协议伪造的 responseRef；
- 未采用的迟到结果仍交给原配对路径，但不带引用。
- 此交接不新增提交批，也不生产消息、终态或缓存，模型事件与 wire 类型保持原合同。

S4 的 [compaction.ts](compaction.ts) 在 interactive 主 turn、workflow 调查、loop 轮调查与委派 child 的 answer 准备下一请求时共享一次阻塞压缩。
- 每轮从 session 结构化 `readContext` 端口一次捕获并授权 records、original、模型 messages 与最近采用范围，并以 required `historySource` 接收实际 snapshot 的五字段来源坐标 `{branchId,head,untilCommit,conversationKey,conversationId}`。
- interactive 主 answer 与 workflow/loop 调查 answer 在原 request 首批前保存独立副本，loop 的 branchId/head 均为 null；
- 坐标是内部来源依据，不作授权结论，core 不导入 session History。
- 冻结输入按 `B=contextTokens-maxOutputTokens`、`H=0` 检查严格 `<B`,满足预算时同步返回并保留原首派发时序,只有摘要路径新增等待。
- 达到预算时消费 records 的闭合 step 边界,保留至少 `max(1,floor(B/4))` 近期原文,沿 context 规则选最老前缀;
- 滚动摘要用已采用块与新增选区正文,引用仍来自原物理选区。
- 摘要沿原 model/wire/output 上限、origin/owner、信号与期限,不带工具;
- summary request 的 pending/terminal 沿原登记入口,ModelError 最多两次 attempt(独立序数 1/2),结构拒绝不修复。
- 进程中断留下的已提交 summary 请求由恢复侧续做:同一个 request 与 compaction 记录、下一次 attempt 序号、原期限,已保存候选只复核后采用;
- 触发门与恢复共读同一 `unfinished` 判定,同一准备位置不会开第二次摘要。
源 answer 的 compactionAttempted、范围 fact 与 summary request 同批起始;
- 合格候选经原 snapshot 的当前来源 read 与当前 execute 复查,替换输入再次满足预算后,adopted fact 与 replacement request 同批提交。
- 原 answer 的私有 contextBudget 和完整五字段 historySource 随 compactionAttempted 标记修订保持原值；
- summary 独立复制原 answer 的来源并附实际 `span.from/span.to` 半开物理 `range`，同 ref 的两次 attempt 复用同一字段；
- replacement 深复制原 answer 来源，不携 summary 的 range。
- 来源沿现有批次保存，不新增授权或 validator，也不进入 wire 或预算。
- summary 由 buildRequest 按自身实际输入独立冻结预算。
- replacement 的 messages 改变后，复用唯一 wire estimator 重估输入，保留 source 原窗口／输出预留／headroom，不沿用 source 输入估值或读取新目录改写依据；
- 预算元数据不改变原触发阈值、选区、资格及 wire payload。
- read/execute 回调前后均复查停止和原期限,execute 回调抛拒绝时也先保留同步重入的停止/到期原因;
- 等待期执行权拒绝或不明不采用、不派发后续 answer,已成功摘要 attempt 的正文与计量保留。
- 提交适配器紧邻原 append 复查原 input、停止与 current branch,拒写不发布有效投影。
- 停止优先于采用与 read 复查,迟到结果不得产生 replacement;
- 已登记的取消摘要 attempt 按其原 ref/number 收束为 stop-unknown。
- 原消息与旧 payload 保留,公开历史仍是原文。
- 本地估算允许发送但 endpoint 返回 `context-overflow` 时回到这同一次机会；
- `compactionAttempted` 已置后再超限以 `context-budget` 收尾，不第二次摘要、不重发同一 payload，失败 attempt 仍记录 provider 的 `context-overflow`。
- 委派 child 的 answer 与 interactive、调查、loop 共用该入口。
- 摘要 attempt 仍计入本对话既有 per-conversation `maxModelCalls`：summary 请求与其 marker 冻结之前、以及每次 attempt 的 pending 之前各复查一次(`CompactionPort.charge`)，用满即 `model-limit`，已冻结未派发或已被拒绝的位置不额外计。
- 输入 selection 固定的 `maxModelCalls` 另把这次 summary request 算进整棵提交树一次；
- replacement（`replaces`）和同 ref 的重试 attempt 不再计一次。
- generation、无 conversation 的直接请求与中断摘要恢复不在此路径。

## 文件

- `compaction.ts` — 
  - `ContextHistory`/
  - `CompactionPort` 结构化消费端口(必填 `authorizeSources` 在每个 summary attempt 的最后宿主回调之后、登记之前复核该请求的完整来源;可选 `charge` 在 summary 冻结前与每次 attempt 前复查本对话 channel `maxModelCalls`，拒绝不写半截位置)与 `compactBeforeDispatch`(summary 继承原 answer 已冻结的 `sources`,
  - replacement 沿原记录):固定原文与采用投影的预算检查、
  - records 闭合切点、
  - 阻塞 summary 的两次有界 attempt(每个 attempt 发送前,即该次派发最后宿主回调后、登记 pending attempt 之前,对同一冻结 History 复核一次当前读取权并按当前 `read` 复核该 summary 请求的完整 `sources`;
  - 可选 `outbound` 只替换协议副本,拒绝沿既有撤权失败路径且 provider 零调用、不登记该次 attempt)、采用前来源 read/当前 execute 复查及原子 replacement 提交；
  - summary 附实际物理 range，source 标记与 replacement 保留原 History 来源，replacement 私有预算保留 source W/O/H 并按实际新输入重估。
  - 本地 `P >= B` 与 endpoint `context-overflow`(`overflow`)共用一次机会，范围含 `child-interactive`/`child-workflow`/`child-loop`；
  - 已标记的请求不再摘要。
  - `followCompaction` 让溢出后的 replacement 接上后续 attempt 记录。
  - 候选不合格或仍超预算保留原 context-budget;
  - 停止、期限、授权与持久拒写沿原 owner。
  - 同一 input 已有一条 `unfinished` 压缩(记录无 `replacement`、源请求仍带 `compactionAttempted` 且是该 input 最新的 answer 请求、summary request 形状自洽)时,触发门不再开第二次摘要:原请求照旧走派发前检查即 `context-budget`。
  - `resumeCompaction(port, history, position, {saved, number})` 承同一机会:已保存候选经 `checkSummary` 复核后直接采用(零重采样),否则以同一 summary 请求的第 `number` 次 attempt(至多两次、沿用原期限与原 execute/来源复核)重发,替换仍按 source 自带的 `contextBudget` 重估;
  - 返回 `SUMMARY_ADOPTED`、`SUMMARY_BUDGET`(候选不合格/两次用尽/替换仍超限,与本轮同码)或 `null`(停止/期限/授权拒绝,零写入)。
  - `unfinishedCompactions`/`savedCandidate`/`frozenModel` 是恢复与触发共读的 records 事实,本层仍不导入 session。
  - `adoptedContinuations(records, requestId)` 读同一 input 在所有对话上已采用、尚未派发且仍是最新 answer 的 replacement(该 input 之后的新 answer 使其退役),位置带上源请求自己的 `conversationKey`;
  - Session 按这个 key 把它交回该对话自己的载体(主 turn、调查或委派 child),可续行性由调用方按载体判断;
  - 形状损坏为 corrupt-session。
  - `continuationState(records, requestRef)` 是各载体共读的续行起点:已保存的纯文本 answer 直接交付(零重采样)、崩溃遗留的 pending attempt 以原身份收成 `stop-unknown`、已被判定失败的 send 保留原码与 attempt 记录保留的诊断(`cause:{code, details?}`,读回时仍过同一 `publicDiagnostics` 闸门,不从已不存在的异常重抄)且不重发,`number` 给出重发序号;
  - 带工具调用的结果不在此重建(参数可能只存在于丢失的进程),按下一序号重发。
- `treeQuota.ts` — 
  - 一次外部提交的共享额度与每个对话自己的 channel 额度。
  - `configuration.limits.maxModelCalls` / `maxToolCalls` 把根采样、调查、child、ask 与摘要请求算在同一棵树上；
  - 计数只读已提交的 request 与 ToolCall，没有第二本账。
  - `commitModelRequest` 把检查和冻结写在同一次同步调用里，`replaces` 与已有 request 的修订不是新的逻辑模型调用，attempt 重试也不另计。
  - `takeModelCall` 读另一本账：某对话的 channel `limits.maxModelCalls` 覆盖它自己跑的 answer、为它采样的 summary 与它发出的 ask，按 attempt 计（pending／stop-unknown 保留，已冻结未派发的 request 不计），作用域是原 submission、该 conversationKey 与调查/loop/child-`<kind>` 这几种自跑轮次；
  - ask 的目标、interactive 主 turn、直接请求、其他对话与祖先 submission 不计，超出抛 `model-limit`（child 收尾为 failed 而输入继续，调查没有自己的外部终态因而使输入失败）。
  - `admitToolBatch` 在整批放不下时返回 `over`，调用方先保存未执行回执再以 `tool-call-limit` 收尾。
  - selection 没有这两个字段时不介入，channel 上的 per-conversation `model-limit` / `tool-limit` 仍然有效。
  - 取消不退还已提交的消耗。
- `dispatch.ts` — 
  - `dispatchAttempt`：四类策略共享的一次模型派发（可选 `charge` 按本对话 channel `maxModelCalls` 复查，
  - 拒绝在该次 attempt 之前抛出、
  - 不落记录也不外呼 → 可选 `check` 授权 → 凭证 → 派发前期限复查 → 可选 `recheck` 复核冻结 History 当前读取权 → 必填 `authorizeSources` 按当前 `read` 复核该冻结请求的完整 `sources`（两者同在该次最后宿主回调之后、登记之前,
  - 拒绝 provider 零调用且不落 attempt）→ `pending` attempt 登记 → 可选 `reauthorize` 复查当前 execute → 一次 `runAttempt`(可选 `outbound` 只替换协议副本) → 成功 attempt 与内部 `DispatchResult`，
  - 仅原 record 实际采用时附真实 responseRef；
  - 失败按 `AttemptAborted`/期限/`ModelError`/`ServiceError`/未分类分类后落盘并交回策略收尾）。
  - conversation 派发可带 `recoverOverflow`：`context-overflow` 先记下 provider code，再只发送一次采用后的 replacement；
  - 机会已用或无法采用则 `context-budget`，不重发原 payload。
  - 无该回调的 generation 仍以 provider code 收尾。
  - `reauthorize` 拒绝时已登记 attempt 记为 failed 且不含 usage,写入被拒则不调用策略终态。
  - 连同 `AttemptDispatch`、`FailurePolicy` 两个端口与 `cancelledAttempt`（弃流 attempt 的 `stop-unknown` 记录）。
  - `FailurePolicy.fail(code, details?)` 把失败原因声明的诊断一并交给策略终态:模型失败的 `details` 随 `code` 一起走到失败的终态记录,再由终态写入处的同一 `publicDiagnostics` 闸门决定是否保留;
  - 期限、额度、溢出等自身判定不传诊断,保持只有 code 的原形。

## 子目录

| 子目录 | 职责 | 状态 |
|---|---|---|
| [interactive](interactive/README.md) | 持续主 conversation 的 turn 推进 | F4 已实现 |
| [workflow](workflow/README.md) | 程序控制的单次流程:检查点、隔离调查、直接请求 | F6 已实现 |
| [loop](loop/README.md) | 固定时间点生成的独立 workflow 轮次 | F8 已实现 |

上一级:[core](../README.md) · [TypeScript README](../../../README.md)
