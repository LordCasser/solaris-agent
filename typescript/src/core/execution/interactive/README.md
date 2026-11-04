# interactive：持续主 conversation 的 turn 推进

interactive 是四类执行策略之一：把一项已纳入的输入推进成主 conversation 的一轮。它读取物理历史（初始化前缀 + 已提交消息）组装模型输入，冻结并持久化 request（F5 起含冻结的工具 schema），执行一次有界 attempt；结果为纯文本时校验成 assistant 消息收尾，结果携带 toolCalls 时把整批交给 [tool](../../tool/README.md) 串行执行、回执入库后再发起下一次请求，直到文本收尾、`end` 收束或失败。队列接纳、FIFO 顺序与丢弃决定归 [session/interactive](../../../session/README.md)，本模块只决定这一轮怎么推进、何时算收尾。

## 架构位置与职责边界

位于 [execution](../README.md) 之下、[conversation](../../conversation/README.md) 与 [model](../../model/README.md) 之上：历史事实由 conversation 拥有，模型请求与 attempt 由 model 拥有，工具动作、证据与回执由 tool 拥有，mutable 状态与写入由 [session](../../../session/README.md) 拥有。策略通过 `TurnContext` 这个结构化端口取得它需要的提交能力（`persistRequest`/`recordAttempt`/`stopUnknown`/`settle`，F5 增加工具链 `toolChain` 与模型可见 `tools`），因此 core 不反向导入 session，也不自行追加 Journal。停止优先由提交边界的守卫保证：cancel 先提交时，迟到结果或校验失败只能做有限收尾，工具批次的提交与终态同样被守卫拦下；`recordAttempt` 返回是否写入，turn 已收尾时执行层跳过派发，弃流的 attempt 经 `stopUnknown` 收尾为 `stop-unknown`。

与 generation 的差别是本模块不重建 system 消息：前缀在 conversation 中只有物理一份，`buildInteractiveMessages` 只做直线投影，不重复前缀。interactive 没有 `readOutput` 回调——文本回答的正文即 turn output；工具启用时 `end` 的校验后参数对象也是合法的 turn output（不再复制为 assistant 正文）。

## 当前能力

`runTurn(context, signal)` 的推进循环（F4 + F5）。attempt 终态只表达这次调用的协议/结构有效性，本层的完成合同与派发判断只决定 turn 终态，不改写已经收到结果的 attempt：

1. execute 三态授权一次（拒绝 → failed/`forbidden`，不明 → blocked/`authorization-unavailable`）。
2. 冻结整条历史 + 有效工具 schema 为 request，凭证解析与期限检查后先登记 `pending` attempt（`recordAttempt` 返回 false 即 turn 已收尾，跳过派发）再执行一次有界 attempt（协作取消 + 绝对期限；终态记录沿用登记的 `startedAt`）。
3. 结果无 toolCalls：先记 succeeded attempt（结果就是这次调用的事实、带它的观测），再跑 no-tool 完成校验（截断 → `truncated-output`，stop 非 `stop` → 意外工具调用），通过后以文本为 output/answer 收尾。
4. 结果携带 toolCalls：先记 succeeded attempt，再交 [tool/batch](../../tool/README.md) `runToolBatch`——批次结束即回到第 2 步（下一请求携带配对回执）；`end` 单独成批以参数对象收尾 turn；`tool-limit`/授权不明等由工具链 settle。
5. 失败按 deadline、ModelError、ServiceError 分类；取消弃流经 `stopUnknown` 收尾为 failed/`stop-unknown`；未知异常继续上抛，由 session 的驱动壳先落盘再内存兜底（`internal-error`）。无工具 channel（`tools` 为空）收到工具调用即 `unexpected-tool-call`（attempt 仍是 succeeded：能否派发是本层的判断），保持 F4 语义。

未实现：重试、汇总正文流（delta/partial）、采样与预算、同 turn 多输入。

## 文件

- `turn.ts` — `TurnContext` 提交端口(F7 增加两个可选委派钩子:`beforeRound` 在每轮冻结前续行已接纳等待并消费内部消息,`readyToFinish` 在完成候选前先消费消息并 join 所属 child)、`TurnOutcome` 消费，以及 `runTurn` 的冻结/授权/派发/工具批次/校验/结算循环（`freeze`、`authorize`、`send`、`accept`、`runTools`、`fail`、`failDeadline`、`validatedOutput`）。

上一级：[execution](../README.md) · [TypeScript README](../../../../README.md) · 共同合同：[interactive-channel](../../../../../openspec/specs/interactive-channel/spec.md)、[tool-conversations](../../../../../openspec/specs/tool-conversations/spec.md)
