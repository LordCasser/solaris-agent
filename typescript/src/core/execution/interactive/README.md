# interactive：持续主 conversation 的 turn 推进

interactive 是四类执行策略之一：
- 把一项已纳入的输入推进成主 conversation 的一轮。
- 它每轮一次读取已授权固定 History 的原文、records 与采用投影,冻结并持久化 request（F5 起含冻结的工具 schema）,经共享 [compaction](../compaction.ts) 检查预算并在必要时阻塞摘要及原子采用 replacement,再执行一次有界 answer attempt;
- 结果为纯文本时校验成 assistant 消息收尾，结果携带 toolCalls 时把整批交给 [tool](../../tool/README.md) 按冻结的工具批上限执行、原序回执入库后再发起下一次请求，直到文本收尾、`end` 收束或失败。
- 队列接纳、FIFO 顺序与丢弃决定归 [session/interactive](../../../session/README.md)，本模块只决定这一轮怎么推进、何时算收尾。

## 架构位置与职责边界

位于 [execution](../README.md) 之下、[conversation](../../conversation/README.md) 与 [model](../../model/README.md) 之上：历史事实由 conversation 拥有，模型请求与 attempt 由 model 拥有，工具动作、证据与回执由 tool 拥有，mutable 状态与写入由 [session](../../../session/README.md) 拥有。
- 策略通过 `TurnContext` 这个结构化端口取得它需要的提交能力（`persistRequest`/`recordAttempt`/`stopUnknown`/`settle`，F5 增加工具链 `toolChain` 与模型可见 `tools`），因此 core 不反向导入 session，也不自行追加 Journal。
- 停止优先由提交边界的守卫保证：cancel 先提交时，迟到结果或校验失败只能做有限收尾，工具批次的提交与终态同样被守卫拦下；
- `recordAttempt` 返回是否写入，turn 已收尾时执行层跳过派发，弃流的 attempt 经 `stopUnknown` 收尾为 `stop-unknown`。

本模块通过 `TurnContext.attemptObservation(ref, number)` 将原 answer 或 summary 本次编号的 Session-owned 观测句柄传给 model；停止不再依赖局部返回值或 cause 把观测交回，终态原批由 Session 从快照合并，append 成功后才封存，停止汇总仍限定 canonical input。

与 generation 的差别是本模块不重建 system 消息：
- 前缀在 conversation 中只有物理一份，`buildInteractiveMessages` 只做直线投影，不重复前缀。
- 冻结时把同一 History 快照的 turn 记录和 call 记录交给这次投影:紧邻且工具回执已配齐的 cancelled turn,会在它的最后一条消息与当前 turn 的第一条消息之间多一条 system 停止说明;
- 已提交消息、公开历史和旧调用都不变。
- interactive 没有 `readOutput` 回调——文本回答的正文即 turn output；
- 工具启用时 `end` 的校验后参数对象也是合法的 turn output（不再复制为 assistant 正文）。

## 当前能力

`runTurn(context, signal)` 的推进循环（F4 + F5）。attempt 终态只表达这次调用的协议/结构有效性，本层的完成合同与派发判断只决定 turn 终态，不改写已经收到结果的 attempt：

1. 每轮派发前执行一次 `execute` 三态检查(拒绝 → 该轮 dispatch 失败 `forbidden`,不明 → `authorization-unavailable`;无 attempt 记账,provider 零调用;F12 D4 起随轮执行,不再有轮前的独立 turn 级授权)。
2. 一次 `readContext` 固定并授权原始历史与已采用摘要投影,冻结消息和工具 schema 为 answer。
- 消息投影使用该快照的 turn/call 记录:仅紧邻当前 turn、状态为 cancelled 且工具回执已配齐的上一个 turn,在两段消息之间插入一条不落库的 system 停止说明(turnId、停止 code、按调用记录 `error.code` 计的停止回执数)。
- 并在原 `persistRequest` 首批前独立复制 History 的 `historySource:{branchId,head,untilCommit,conversationKey,conversationId}`。
- `runTurn` 在第一轮之前捕获 `context.tools` 与 `toolChain.definitions`:MCP `refreshMcpTools` 可以替换 session 的注册面供下一轮使用,不能改写本轮已经捕获的 schema 或派发定义。
- 来源采用实际准备快照，不读取回调后的 current 或镜像，不进入 wire 或预算估值。
- 按共享 compaction 的 `B=contextTokens-maxOutputTokens` 检查输入;
- 达到预算时从同快照 records 派生闭合 step 并阻塞摘要,采用前重新检查原来源 read,替换仍须严格 `<B`。
- 无合法范围或候选失败保持 context-budget,停止不采用迟到摘要。
- 最后一次宿主回调(摘要采用或凭证解析)之后、`pending` answer attempt 登记之前,对同一冻结 History 再复核一次当前 read(F12 D4 派发前窗口,复用 compaction 的 recheck 入口;拒绝沿既有撤权失败路径,provider 零调用);
- 随后登记 `pending` answer attempt(返回 false 即 turn 已收尾,不派发)并执行一次有界 attempt,终态保留原 startedAt。
- 本地估算允许发送但 attempt 以 `context-overflow` 失败、且该请求尚未 `compactionAttempted` 时,回到同一次压缩;
- 采用后的替换请求若再超限,或机会已用过、无法采用,turn 按 `context-budget` 收尾,不第二次摘要、不重发原 payload,失败 attempt 仍记录 provider 的 `context-overflow`。
- 溢出后的替换请求是一次新派发,重复该窗口。
3. 结果无 toolCalls：
- 先记 succeeded attempt（结果就是这次调用的事实、带它的观测），再跑 no-tool 完成校验（截断 → `truncated-output`，stop 非 `stop` → 意外工具调用），通过原完成门后以文本为 output/answer 收尾。
- 仅实际 `DispatchResult.responseRef` 存在时，附独立完整有序 blocks 与 ref 的内部 `TurnOutcome.response` 交 Session；
- 完成门延后则丢弃本次候选，下一轮重新派发，不查询最新请求或按正文推断引用。
4. 结果携带 toolCalls：
- 先记 succeeded attempt，再将实际 `DispatchResult`（含仅采用后交付的 responseRef）传给 [tool/batch](../../tool/README.md) `runToolBatch`，由共享声明生产者保存原 text 与完整 blocks；
- 无引用迟到结果仍沿原空正文配对——派发前从该主 conversation 原 turn 的持久 call 身份派生已用 `maxToolCalls`，已接纳的系统、非法、拒绝与未派发位置均计入，同 callRef 的 running/terminal 修订只计一次；
- 批次结束即回到第 2 步（下一请求携带配对回执），恢复续等不归零；
- `end` 单独成批以参数对象收尾 turn；
- `tool-limit`/授权不明等由工具链 settle。
5. 失败按 deadline、ModelError、ServiceError 分类；
- 取消弃流经 `stopUnknown` 收尾为 failed/`stop-unknown`；
- 未知异常继续上抛，由 session 的驱动壳先落盘再内存兜底（`internal-error`）。
- 无工具 channel（`tools` 为空）收到工具调用即 `unexpected-tool-call`（attempt 仍是 succeeded：能否派发是本层的判断），保持 F4 语义。

S6 恢复验收补齐了原有主 turn 驱动在重启时把内存工具计数初始化为0的缺口；计数现在只从既有调用事实派生，不新增持久计数或第二执行所有者。该缺口并非并行分组引入。

S5 主 step 在每轮冻结前及 plain/end 完成门调用 session 提供的主边界钩子,即使未启用 delegation 也调用。
- 有效外部 steer 同批进入原 turn 后放弃旧候选并继续原模型,已过期项不推迟候选;
- `settle` 的 false 返回还覆盖异步完成门之后、真正成功提交之前的新接纳。
- 工具批全部配对后才回到该边界,`end` 配对先持久再检查完成,本模块不 claim 或维护第二份输入队列。
- `deadlineAt` 从原 turn 当前记录读取,纳入后不重置调用额度或改写旧冻结请求。

未实现：普通 answer 自动重试、汇总正文流（delta/partial）。摘要专属的至多两次 attempt 与滚动压缩由共享 compaction 编排,不增加本 turn 的状态或记录 owner。

## 文件

- `turn.ts` — 
  - `TurnContext` 提交端口（含一次固定 `readContext`、该输入已冻结的 `selection`（目录与私有预设表的宿主事实）、停止/当前分支守卫的 `appendContext` 与摘要 attempt sink）,共享 compaction 调用及原 answer 派发;
  - 本地预算与 endpoint `context-overflow` 共用 `followCompaction` 的一次机会。
  - F7 两个可选委派钩子分别是 `beforeRound`（每轮冻结前续行已接纳等待并消费内部消息）和 `readyToFinish`（完成候选前先消费消息并 join 所属 child）；
  - 消费 `TurnOutcome`,由 `runTurn` 的 `freeze`（按 `selection` 取模型/额度/普通工具/`skill:<id>` 与 `main` 预设前缀,并用同一快照的 turn/call 记录投影紧邻停止说明后,返回冻结请求与其 History `recheck`;
  - `TurnContext.tools` 与 `toolChain.definitions` 由 session 用同一份工具名单收窄,未提供的普通工具无法派发）、`send`（派发前每轮 `execute` 检查 + F12 D4 窗口复核）、`accept`、`runTools` 与 `validatedOutput` 完成冻结/授权/派发/工具批次/校验/结算循环;
  - `runTurn(context, signal, resume?)` 的 `resume` 是压缩在中断前已采用的 replacement——它不是新请求,
  - 而是同一 turn 的下一轮:`resumeRound` 先按停止/关闭/原期限判优先序,
  - 再用该请求自己的 committed attempt 事实(`continuationState`)决定直接交付已保存的纯文本结果、
  - 保留已被判定的失败原因(含 attempt 记录保留的诊断,不重抄已消失的异常),
  - 还是先把崩溃遗留的 pending attempt 收成 `stop-unknown` 再从下一序号派发,
  - 派发仍走同一个 `send`(F12 D4 窗口复核、`compactionAttempted` 使 endpoint 溢出按 `context-budget` 收尾而不再摘要),
  - 结果交回同一个 `accept`/
  - `runTools` 与 `TurnContext.settle`;
  - `send` 的失败政策把模型失败的诊断与 code 一起交给 turn 终态,并在写入前过同一 `publicDiagnostics` 闸门。

上一级：[execution](../README.md) · [TypeScript README](../../../../README.md) · 共同合同：[interactive-channel](../../../../../openspec/specs/interactive-channel/spec.md)、[tool-conversations](../../../../../openspec/specs/tool-conversations/spec.md)
