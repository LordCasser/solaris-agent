# execution：执行编排

execution 是 session 主工作的选择与启动入口:接纳先提交输入再通知驱动,恢复先重建原状态再请求推进,loop 按时间生成可信输入后经同一接纳与提交边界再推进。四类策略(generation、workflow、interactive、loop)分别定义各自一次执行如何开始、如何结束。

## 架构位置与职责边界

驱动只决定"何时推进",不决定"哪些结果可持久采用"——采用仍归 [session](../../session/README.md) 的提交边界。实际调查和交互 turn 由 [conversation](../conversation/README.md) 推进,模型请求归 [model](../model/README.md),工具归 [tool](../tool/README.md);策略消费 [definitions](../../definitions/README.md) 的声明,而不各自定义另一套作者 API。一次等待返回后继续操作前,须按原对象和 epoch 复查,停止优先;读取和退出观察不调用驱动。

扩展阅读:[arch_example/core/execution/README.md](../../../../arch_example/core/execution/README.md);共同合同:[generation-channel](../../../../openspec/specs/generation-channel/spec.md)、[workflow-channel](../../../../openspec/specs/workflow-channel/spec.md)、[interactive-channel](../../../../openspec/specs/interactive-channel/spec.md)、[loop-channel](../../../../openspec/specs/loop-channel/spec.md)。

## 当前能力

已实现 interactive 策略的 turn 推进([interactive/turn.ts](interactive/README.md)),F5 起为「模型请求 ⇄ 工具批次」循环:文本回答收尾 turn,工具批次经 [tool](../tool/README.md) 按冻结的工具批上限执行、原序配对后携带回执继续下一次请求;F6 增加 workflow 策略([workflow](workflow/README.md)):宿主 `advance` 每阶段一次,程序创建的隔离调查复用同一工具批次与回执配对,检查点同批提交、恢复从最后 revision 续行;F8 增加 loop 策略([loop](loop/README.md)):session 只接纳一个固定外部输入,后续轮由服务在每个固定时间点生成为独立 workflow 输入(每轮重跑 `initial`、检查点从空开始、调查记录带轮序),轮终态与调度推进同批提交;generation 的执行驱动仍暂留 [session](../../session/README.md) 层的 `generation.ts`,待回改到本模块。session 的主驱动入口是接纳点的 submit/恢复点的 recover:两者按 channel kind 选择策略并守住终态。

策略的模型派发共用 [dispatch.ts](dispatch.ts) 的 `dispatchAttempt`(派发前登记 `pending` attempt → 一次 `runAttempt` → 成功 attempt 或失败/弃流终态落盘);请求本身仍由各策略冻结(消息组装、执行归属、工具 schema 各自不同),失败到终态的映射与"哪些失败仍算 attempt 事实"由各策略的 `FailurePolicy` 显式声明,不在共享层抹平。

S4 的 [compaction.ts](compaction.ts) 在 interactive 主 turn、workflow 调查与 loop 轮调查准备下一 answer 时共享一次阻塞压缩。每轮从 session 结构化 `readContext` 端口一次捕获并授权 records、original、模型 messages 与最近采用范围;core 不导入 session History。冻结输入按 `B=contextTokens-maxOutputTokens`、`H=0` 检查严格 `<B`,满足预算时同步返回并保留原首派发时序,只有摘要路径新增等待。达到预算时消费 records 的闭合 step 边界,保留至少 `max(1,floor(B/4))` 近期原文,沿 context 规则选最老前缀;滚动摘要用已采用块与新增选区正文,引用仍来自原物理选区。摘要沿原 model/wire/output 上限、origin/owner、信号与期限,不带工具;summary request 的 pending/terminal 沿原登记入口,ModelError 最多两次 attempt(独立序数 1/2),结构拒绝不修复。

源 answer 的 compactionAttempted、范围 fact 与 summary request 同批起始;合格候选经原 snapshot 的当前来源 read 与当前 execute 复查,替换输入再次满足预算后,adopted fact 与 replacement request 同批提交。read/execute 回调前后均复查停止和原期限,execute 回调抛拒绝时也先保留同步重入的停止/到期原因;等待期执行权拒绝或不明不采用、不派发后续 answer,已成功摘要 attempt 的正文与计量保留。提交适配器紧邻原 append 复查原 input、停止与 current branch,拒写不发布有效投影。停止优先于采用与 read 复查,迟到结果不得产生 replacement;已登记的取消摘要 attempt 按其原 ref/number 收束为 stop-unknown。原消息与旧 payload 保留,公开历史仍是原文。generation、direct request、child 压缩和中断摘要恢复不在此增量。

## 文件

- `compaction.ts` — `ContextHistory`/`CompactionPort` 结构化消费端口与 `compactBeforeDispatch`:固定原文与采用投影的预算检查、records 闭合切点、阻塞 summary 的两次有界 attempt、采用前来源 read/当前 execute 复查及原子 replacement 提交。候选不合格或仍超预算保留原 context-budget;停止、期限、授权与持久拒写沿原 owner。
- `dispatch.ts` — `dispatchAttempt`：四类策略共享的一次模型派发（可选 `check` 授权 → 凭证 → 派发前期限复查 → `pending` attempt 登记 → 一次 `runAttempt` → 成功 attempt 与结果；失败按 `AttemptAborted`/期限/`ModelError`/`ServiceError`/未分类分类后落盘并交回策略收尾），连同 `AttemptDispatch`、`FailurePolicy` 两个端口与 `cancelledAttempt`（弃流 attempt 的 `stop-unknown` 记录）。

## 子目录

| 子目录 | 职责 | 状态 |
|---|---|---|
| [interactive](interactive/README.md) | 持续主 conversation 的 turn 推进 | F4 已实现 |
| [workflow](workflow/README.md) | 程序控制的单次流程:检查点、隔离调查、直接请求 | F6 已实现 |
| [loop](loop/README.md) | 固定时间点生成的独立 workflow 轮次 | F8 已实现 |

上一级:[core](../README.md) · [TypeScript README](../../../README.md)
