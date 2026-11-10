# S4：由已提交事实派生 step 闭合并接入压缩

## 目标与停止点

长调查和 loop 轮内的调查通常只有一个长期 running 的 turn。Python 已有共享 `run_round → compact_before_dispatch`，但选区只接收终态 turn，因此同一 turn 已完成的工具轮次无法被压缩；TypeScript/Rust 已有压缩纯规则，尚缺执行接线。本阶段先使同一 conversation 的已闭合 step 成为合法压缩前缀，再逐项接通三语言真实执行。generation 与 workflow 无 conversation 的直接 request 不进入此路径。

不新增持久 StepRecord、StepId、运行态闭合计数、控制器或日志格式。step 身份为 `(conversationKey, assistant 消息物理 index)`，请求的摘要/ask/替换关系只用来解释已有事实，不能凭请求数量制造 step。版本仍为首次正式发布前的0.1.0。

## 事实归属与纯函数接口

记录解释归 `records/closure`；context 继续拥有预算、候选区间选择、摘要校验与替换块投影，execution 负责采样与原子提交，History 固定分支快照及当前来源授权。closure 不读取 Session、不写日志、不授权。

内部入口接收：所选路径固定版本的 records、该版本的物理首插序、目标 conversationKey，以及同一版本已经校验并按物理 index 排序的原始消息。Python dict、TypeScript Map 的迭代序即首插序；Rust 必须显式传 `order`，不能迭代 BTreeMap 假装时间顺序。结果为该消息前缀中所有已闭合 step 的物理排他结束下标，供 `closed_range/closedRange` 选择；遇到第一个未闭合决策后不得越过它选择后续切点。结果仅在本次调用存在，不保存第二索引。

归属按真实写入链解释：冻结的 answer 请求先提交，随后成功 attempt 收尾，再提交 assistant 决策消息。扫描物理首插序时，目标 conversationKey、同 turnId 的最近一个 `purpose=answer` 请求对应随后 assistant 消息；其它 conversation、turn、summary、ask 不覆盖这个关联。一次回答因等待 child 而未提交 assistant 消息时不产生 step，后一次真实 assistant 归最近的 answer。请求的 `replaces` 归回其原请求族；替换只改变 payload，不增加 step。现有实现每个准备位置最多一次压缩，替换请求不再次压缩，不增加任意替换图或新校验框架。

一个 step 可闭合须同时满足：

- assistant 已属于固定快照并能关联同 conversation、同 turn 的 answer 请求。
- 该逻辑请求族没有 pending attempt；后续 step 自己的 pending attempt 不使较早 step 重新开放，summary/ask 的 attempt 不计入回答 step。
- assistant 声明的每个工具调用均有同 turn、同 callRef 的 tool 回执，provider 身份继续对应原声明。Python/Rust 回执原本保存 callId 时核对该值；TypeScript 原编码仅存 callRef，由 `buildInteractiveMessages` 从该 callRef 的原声明映射 provider id，不增加冗余 callId 字段或缺省回退。以 callRef 为身份，不只靠可复用的 provider callId。未配对时无切点，错配回执保留既有 corrupt-session 语义。

闭合无工具回答的结束位置为 assistant.index+1，有工具批为最后一个匹配回执.index+1。物理下标允许分支过滤后的间隙，不重新编号；整个归属与 attempt 查询只读同一快照，兄弟后缀不能使当前前缀闭合。

## context 与执行消费者

context 选区接口以 `closed_ends/closedEnds` 取代原终态 turn 集合。它只在这些边界选择最老前缀，继续使用现有 fixed prefix、近期原文预算及 previous 滚动起点；工具配对与 step 解释不在 context 再实现一份。选区覆盖当前 turn 的旧 step 时，范围内用户原文仍由原替换块逻辑逐字保留；固定指令、未闭合尾部和后续消息不进入摘要。旧冻结请求不改写。

Python 的 `compact_before_dispatch` 从本次已授权 History 的 snapshot/original 调 closure 后选择；不另读 latest。TypeScript/Rust 接线也须先固定并授权原文，再从同版本推导闭合和摘要投影，不能把模型可见 payload（可能省略 index）当物理历史。执行仍保留源 request、compaction 标记/范围/summary 请求同批提交，以及采用事实/replacement 请求同批提交。停止、原期限和来源读取沿现有 owner；不为接线扩展新的公开配置或防护。

## TypeScript/Rust 执行接线的内部边界

TS/Rust 的压缩规则原按密集数组位置生成 span，S3 已使分支消息物理 index 可稀疏。本次 context 调整必须统一 `from/to/fromMessage/toMessage`、summaryReferences、summaryInput 与替换投影为物理下标；数组 slice 只能使用已映射的可见位置，不能将物理下标直接作为数组 offset。TS主conversation的实际日志键仍为 `message:<index>`，其它对话为 `message:<conversationId>:<index>`；闭合归属沿真实键解释，不照译Python的key形状。

新模型请求的历史准备须一次返回固定records（Rust同时带order）、original原始物理消息、messages模型投影及最近采用的compaction。结构是一次准备结果，不是持久对象或新的状态owner。由现有session History入口先捕获路径并授权original，再调用context纯投影；公开messages仍返回原始历史，不显示摘要。execution从同一结果推导closed ends、选区、摘要输入与替换，避免连续读取两次history混合版本。core不反向依赖TS session类型，使用原有TurnContext/WorkflowPort的具体读取端口；Rust沿现有Session内部方法传值，不新增通用trait/controller。

首次执行接线保持Python当前支持范围：interactive主对话、workflow调查、loop轮内调查；generation、无conversation的direct request和child自身压缩不在此增量。child仍可继承原History读取资格，但不因纯闭合解释已支持child就宣称其压缩触发已交付。后续若统一child压缩，复用同一context/execution结果，不另建压缩架构。

摘要投影进入调查/loop后，ask的来源重建也必须固定在原准备版本：冻结ask时将其已授权目标History的物理提交上界保存为请求私有 `historyUntilCommit`（不作为公开API字段），读ask来源从同路径该上界重建records及original，再按该版本adoption解释冻结payload。不能对loop以“没有分支”为由使用latest adoption，也不能依据摘要文本猜采用版本。此字段是本次已有冻结来源保证的直接依赖，不新增计数器或独立快照账本。TS/Rust接线采用相同含义，可按语言既有请求表示冻结；Python先用真实滚动采用后读取旧ask的反例核定并修复，原未压缩ask和分支查询仍需通过。

TS的FrozenRequest在实际执行写入时补私有可选 `summaryFor/replaces/compactionAttempted`（当前Python已有同语义字段），不扩大包公开API或共同schema；records解释器读取已有或将由本消费者写入的事实，不单为测试给其它请求增加字段。摘要按原模型与期限、不带工具；预算采用现有规则、H=0与保留B/4原文，当前没有公开headroom/keepRecent配置，不在本项添加。

摘要等待是新的授权边界。合法候选返回后，先尊重已保存的停止与关闭，再对原固定 snapshot 的 records/original 复查当前来源读取权；不捕获 latest、不依据摘要可见文字缩小授权范围。TS History 提供捕获原 snapshot 的 `recheck()`，Rust `ContextHistory::authorize` 借原 records/order/original 复用同一授权解释，Python 复用原 History `authorize`。采用前同步检查原输入仍可提交；真实 append 拒绝不改变有效投影。summary 和替代 answer 都沿原 attempt、期限和停止机制，不绕过当前执行权。

Rust 执行调查确认 `run_attempt` 原来未检查 contextTokens，不能将此描述为已具备的预算守卫。本次在共享 `execution::dispatch` 补齐声明窗口下 `P < W-O` 的严格门禁，`W <= O` 拒绝派发；无窗口保持原行为。generation 与 direct request 只消费该预算门禁，不进入压缩路径。摘要也走同一门禁，边界等号和无合法选区须验证协议调用为零。

## 增量与验收

1. 三语言记录解释：closure 纯函数及单元测试。必须覆盖 running turn 内配对多 step、未配对不越位、同 provider id 不同 callRef、当前/兄弟 pending、summary/ask、replacement、稀疏 index、首插序与冷重放等价。此项只交付解释接口，不宣称压缩执行已交付。
2. 选区消费：context 改用闭合结束位置，移除旧 turn 判据与重复配对解释；更新对应行为测试，不降低预算、原文保留或滚动选区断言。Python 现有执行入口同步传入真实 closure 结果，新增长调查/loop 实际压缩回归，旧实现须因 context-budget 失败或未采样摘要而红。
3. TypeScript/Rust 阻塞压缩执行及 History 摘要投影按各自既有端口逐项接线；每任务限一个所有者的一项可观察行为，调用方适配和文档随同交付。缺少的恢复摘要、endpoint超限与配置能力须按实际合同和既有实现单独登记，不能以纯规则测试声称已完成。

本项按 Tier3 验证固定快照、原始消息不变、工具配对、取消与迟到摘要、真实拒写及来源撤权。里程碑运行相关入口集成、三语言全量及实际分发产物源码外消费；按用户要求由Opus/Qwen/DeepSeek多模型独立review，父代验收实际diff与证据。D-b循环合并仍须真实复用消费者与差异端口证据，不与本项打包。
