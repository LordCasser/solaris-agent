# Pi Durable：异步上下文压缩的完整协议

研究快照：`9a3ca68bda4db67efc506ec114bffe64635e8569`，研究日期 2026-10-16。本文是只读静态源码、测试断言及 Git 历史分析；未安装、启动或运行上游测试。下列测试是“源码写有这些断言”，不是本轮实测通过。完整输入/模型/工具链、Document/Plan/Task 归属及主从通道见 [运行时与交互通道](runtime-and-channels.md)。

## 1. 先限定实现，不把两个 Pi 混为一谈

这里研究 `packages/durable` 的 `CompactionTask`，不是 `packages/coding-agent` 的 `AgentSession`。Durable 的手动 compact 也可以在会话继续工作时做摘要，返回 `TaskId<CompactionResult>`；完成值可为 `entryId`（阻塞压缩）或 `submissionId`（会话所有的压缩），并不是总返回已经生效的摘要。源码：[Conversation.compact 与结果类型](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/types.ts#L520-L527)、[接口](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/types.ts#L660-L664)。

反例：coding-agent 的 `AgentSession.compact()` 第一条操作是 `await this.abort()`，手动压缩不继续被打断的回合；其自动路径是 `_checkCompaction()` / `_runAutoCompaction()`、`session_before_compact` hook 和 session-manager 分支。不能把它的 hook 名、JSONL session entry、溢出分类或继续策略挪给 Durable。[coding-agent 手动入口](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L2780-L2797)、[自动入口](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/coding-agent/src/core/agent-session.ts#L2977-L3005)。

## 2. 三个层次：历史、有效范围、模型消息

`ContextView` 有 `head`、`entries`、`contributions`、`messages` 四项。原始历史 append-only；压缩追加一个 `head=firstKept` 的 marker，不删除历史记录。

1. `captureContextBounds()` 在 Session 串行线上读取 tail 与该 tail 之前的最新 head marker。指定 `at` 时先验证该 entry 对会话可见。
2. 从 `head.head` 到 tail 扫描，或无 head 时从历史起点扫描。最新 edit 对同一 target 胜出。
3. 有效 entries 是当前 marker 放在最前，再加范围内所有非-head entries。旧 marker 不作为有效 entry，但它携带且仍在范围内的 edits 仍参与归约。
4. omit/replace 决定每条 entry 的 model contribution；assistant 的 error、aborted、deferred 不进入模型历史。
5. 再修正 tool-result 配对、将正确 system baseline 移至前面，形成 provider messages。

因此 `view.entries` 不等于“原样发给 LLM 的消息”，也不是 UI 原始 transcript 的同义词。[捕获与派生](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/context.ts#L13-L158)、[过滤与有效 entries](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/context.ts#L229-L295)。

同 head 的后续读取可以复用 `ContextRange`：只扫新增 entry，保留已闭合的消息段和最后 assistant 起的 open 段；新 edit/head 会触发重新归约。这个内存缓存是优化，默认空闲保留十分钟，不是压缩状态的持久化来源。[增量读取](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/context.ts#L65-L103)、[扩展 range](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/context.ts#L160-L177)、[默认值](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/agent.ts#L53-L54)。

## 3. Token 预算：实测锚点加估计尾部

默认 policy：enabled=true、reserveTokens=16384、keepRecentTokens=20000、backgroundTokens=32768。reserve 是给答案留空间，keepRecent 是压缩后保留原文的近似预算，background 是比阻塞阈值提前触发的距离，三者不可互换。[默认配置](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/agent.ts#L20-L32)。

Durable `estimateContext(view, extra)`：
- 找当前 head marker 之后追加、usage 大于零的最新 assistant。
- 有该锚点：`calculateContextTokens(usage)` 加上它之后 messages 的估计，再加本次尚未提交的 system entries 估计。
- 没有锚点：估计全部消息。
- “之后”按 entry ID，而非墙上时钟；保留区里压缩前 assistant 的 usage 不能描述带新摘要的前缀。

底层 `calculateContextTokens` 使用 `usage.totalTokens || usage.input + usage.output + usage.cacheRead + usage.cacheWrite`。文本估计为 `ceil(chars/3.5)`，每张图当 4800 chars；工具声明估计其 JSON 文本，assistant 工具调用估计 name+arguments；这不是 provider tokenizer，也不是精确安全证明。[Durable 估计](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/compaction.ts#L305-L327)、[pi-ai 估计器](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/utils/estimate.ts#L14-L66)。

generation.prepare 的阈值计算是真实短代码：

```ts
const blocking = contextWindow - policy.reserveTokens;
const background = blocking - policy.backgroundTokens;
const over =
  tokens > blocking ? "blocking" : policy.backgroundTokens > 0 && tokens > background ? "background" : undefined;
```

来源：[generation.ts 322–338](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/generation.ts#L322-L338)。严格 `>`，等于阈值不触发；禁用、contextWindow<=0、没有合法 cut 都不启动。以 contextWindow=128000 代入默认值，background 阈值 78848，blocking 阈值 111616。这里只是公式代入，并非所有模型窗口固定为 128000。

同 generation 一旦 `compacted` 已记录，后续准备及重试不再自动压缩第二次。后台触发还在提交时检查 `LiveDoc.compactions` 是否为空，防止准备期间新手动压缩已经进入。越过阻塞阈值可以另建 generation-owned 压缩，不必等待已有后台任务。压缩后仍超阈值、或 hook 拒绝但 task completed 时，允许发一次模型请求，不做无限压缩循环。[prepare](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/generation.ts#L136-L194)、[对应测试](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/harness-compaction.test.ts#L1104-L1151)。

## 4. 切分点不是任意 token index

`selectCut()` 从尾向前累计各 entry contribution 的估计，达到 keepRecentTokens 后，选该位置或之后第一个合法候选。已有 head marker 的 index 0 不当候选。至少要有一条非空 contribution 被移出保留区，否则不压缩。

合法候选必须以 assistant 或 user 开始，不以 toolResult、system 或 display-only 开始。user 候选还要检查它之后、下一个 assistant 之前是否有前一 assistant 的工具结果；有则不能在这里切。这样避免摘要拿走调用、原文保留结果的悬空配对。一个巨大的末尾工具结果可能迫使其 assistant 一起保留，因此 keepRecentTokens 是近似值，不是硬 cap。[选择算法](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/compaction.ts#L257-L303)、[测试 230–330](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/harness-compaction.test.ts#L230-L330)。

另有模型消息归一化：`orderToolResults()` 把每个 assistant 的结果按 call 顺序紧跟其后；只在下一个 assistant 前找结果，缺失则合成 isError=true、details.reason=`missing_result`，无匹配结果丢弃。它维护请求形状，但不能让未执行的调用“执行成功”。[实现](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/context.ts#L297-L333)。

## 5. select → summarize → retry：固定快照怎样恢复

真实 checkpoint 类型：

```ts
export type CompactionCheckpoint =
  | { phase: "select" }
  | ({ phase: "summarize" } & SummaryRequest)
  | ({ phase: "retry"; until: number } & SummaryRequest);
```

`SummaryRequest` 保存 attempt、model、thinkingLevel、streamOptions、maxTokens、tail、firstKept。[类型](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/compaction.ts#L38-L56)。

完整时序：

1. 创建 `pi.compaction` task 和 LiveDoc status，同一事务写入。generation-owned 表示 blocking；无 owner 且 reason≠manual 表示 background。手动压缩是非 blocking，但不标 background，所以普通 idle wait 会等它，普通会话 abort 会停止它。
2. select 读取 agent、settings、当前 ContextView，计算 cut，向 `beforeCompact` 提供旧 prefix entries/messages、firstKept、reason、instructions。第一个决定胜出：decline 则 completed `{}`；自供 summary 则走相同放置流程。普通 hook throw 由 hook runner 报告并继续，取消异常传播。
3. 未被 hook 替代时，把快照上最大 entry ID 作为 tail，并把 firstKept 与模型请求参数提交为 summarize checkpoint。maxTokens=`min(floor(0.8*reserveTokens), model.maxTokens>0 ? model.maxTokens : Infinity)`。
4. summarize 重新 `context(conversationId, context, {at:tail})`，按 firstKept 找 cut。这是重建已固定 prefix，不是读取“现在的全部历史”。随后发送独立 completeSimple 请求。
5. provider 返回后先 `runtime.signal.throwIfAborted()`，再在单一 gated commit 记 usage、更新 live、决定放置摘要或进入 retry/failed。
6. retry checkpoint 保留同一请求及绝对时间 until，sleep 后 attempt+1 返回 summarize。当前 retry policy 影响是否重试；模型、stream options、边界等仍用已存请求。

实现：[select/summarize/retry](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/compaction.ts#L110-L235)、[创建规则](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/compaction.ts#L237-L255)。

注意快照固定点：只有 select 提交 checkpoint 之后才固定；如果在 select/hook 中断，恢复会重跑 select 和 hook，可能选到新的上下文。请求 options 是 pin，但 summarize 仍按已 pin 的 ModelRef 从当前 models registry 找 model 实现；这不是模型 binary/definition 的持久化快照。

## 6. 摘要模型到底看见什么

不是拿原始 Message[] 直接继续对话，而是两条独立消息：
- system 告知只输出结构化摘要，不继续对话、不回答历史里的问题。
- user 为 `<conversation>…纯文本序列化…</conversation>` 加固定模板与 optional “Additional focus”。

模板要求 Goal、Constraints & Preferences、Progress（Done/In Progress/Blocked）、Key Decisions、Next Steps、Critical Context，明确保留路径、函数名和报错，旧摘要要合并进入新摘要。实际摘要质量仍由模型决定，代码并不逐字段验证上述 Markdown 结构。[完整 prompt 常量](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/compaction.ts#L60-L103)。

序列化保留 `[User]`、`[Assistant]`、工具调用 name(args)、`[Tool result]`；不包含 system message 和 thinking，图片内容也没有转成图像请求。每个工具结果文本截前 2000 字符，并附剩余字符数；因此摘要源本身已是有损表示。摘要请求 cacheRetention=`none`，移除 streamOptions.deferred，不提供 tools，但可带 reasoning level。[选项](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/compaction.ts#L157-L184)、[序列化](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/compaction.ts#L349-L404)。

summaryText 只接受 stopReason=`stop`、无 toolCall、至少一个非空 text；length（不完整）、tool-call、空文本、error/aborted 都不算成功摘要。只有可重试 error 进入 retry；不是所有失败都重试。[检查](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/compaction.ts#L329-L347)。

## 7. 后台尾部保留与提交竞态

摘要 entry 形状为 kind=`pi.compaction`、head=firstKept、model 中一条 user 消息（`<summary>` 包装）、data.reason。它没有把当前全部 messages 替换成摘要：当前 head 后的有效非-head entries 由 context reducer 继续保留，因此 select 时保留的尾部以及摘要期间新增的回复/工具结果都可接在摘要后。

- 阻塞压缩：owner 是 generation，后者持有 run 且 waiting，摘要直接 tx.appendEntry；结果 `entryId`。
- 会话所有的压缩（manual/background）：通过 `admitSubmission(type:'write', requestId:'compaction:'+taskId)`；idle 可直接 append，busy 则进 InboxDoc；结果是 `submissionId`。task completed 可以早于 write placed。
- postTools/final 是应用 queued writes 的安全边界。全部 writes 先按队列顺序放，再放选择的用户输入。普通 postTools 消费 steer，final 还消费 followUp；queued reset 使 postTools 按 final 处理。

源码：[placeSummary](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/compaction.ts#L414-L445)、[admission](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/submissions.ts#L161-L241)、[boundary](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/inbox.ts#L64-L114)。

失效校验的全部关键条件是：

```ts
return typeof entry.head === "number" && boundary.head !== undefined && entry.head < boundary.head;
```

[isStale](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/inbox.ts#L145-L147)。即不能把已切走的旧范围带回来。它不是对快照内容 hash、完整 surface IDs、authority 或模型身份做 CAS：
- 新 summary 切得更远，旧 summary 完成后 stale。
- 旧快照选出的 cut 反而更远，它仍可替换先完成的新 summary。
- 相等 cut 不 stale，后落地 summary 可以替换前一个。
- reset 的 head:self 更靠后，未完成旧摘要通常 stale。

这不是“最新启动者胜出”或“最新完成者无条件胜出”，而是 head 单调前移（相等允许替换）。[相反完成次序测试](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/harness-compaction.test.ts#L598-L644)、[相等切点测试](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/harness-compaction.test.ts#L2144-L2169)。

特别重要的反例：摘要期间，应用对被压缩区的旧 entry 追加 redaction/edit；摘要已经读了旧文本，后续切点校验并不重新检测内容变化。测试明确断言摘要请求仍含旧 u1，而最终上下文不含 REDACTED。原始日志没有被物理篡改，但“编辑覆盖后的模型上下文”语义在这个竞态下丢失。测试使用固定 mock 摘要 SUMMARY，并未证明输出逐字含旧文本或实际泄露；真实摘要可能重新带入旧信息，是机制风险推论。不能声称 Pi 已实现与 Grow 同粒度的摘要重新验证。[反例测试](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/harness-compaction.test.ts#L1861-L1876)。

## 8. 失败、取消、恢复的逐项语义

- 背景失败记录在 LiveDoc.compactionFailure，主 run 已在继续，不自动失败；成功产生摘要时清除该 failure。
- blocking threshold task failed/faulted/orphaned/aborted，generation 以 model_error 失败，不再发原本过大的请求。若 completed 但 decline/no cut，仍允许请求。
- provider 明确 context-overflow 时，若启用且本 generation 未压缩并有 cut，创建 blocking 压缩；其未实际 append 摘要则保留原 overflow 错误失败。成功后同 attempt 再请求；第二次 overflow 失败，不普通 retry。Durable 把 length 当普通 answer，这一点不能照搬 coding-agent 的长度恢复判断。[响应分类](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/generation.ts#L438-L532)。
- 普通 Esc/Conversation.abort 跳过 background task；manual compaction 属 ordinary work，会被取消。显式 abortTask 或 abort({background:true}) 可触达后台任务。已经产生且排队的摘要是 write，withdrawQueuedInputs 不移除它，可以在下一边界或下次输入先落地。[后台测试](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/harness-compaction.test.ts#L951-L975)、[queued writes 保留](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/inbox.ts#L159-L168)。
- close 中止 invocation 但不写 terminal outcome；open 把 running 转回 pending 保留 checkpoint。select 未提交就重选；summarize 中断就重发同范围；retry 恢复绝对 until；已排队 summary 不重新请求，恢复后等待 boundary；已放置 summary 不重做。[scheduler.open](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/scheduler.ts#L294-L336)。
- `runtime.commit` 在 Session 线上重读 task，拒绝 ended invocation、closed harness、非 running、durable abort mark。因此晚到 provider 返回不能越过已提交取消去写 summary。[gated commit](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/scheduler.ts#L1786-L1809)。

恢复测试给出具体断言：

| 场景 | 静态测试证据 |
|---|---|
| 已放置后 reopen | summaryRequests.length=1，entries 和 usage 不变，inspect tasks/submissions 为空（1639–1654） |
| select 中断 | beforeCompact calls=2（1679–1701） |
| summarize 中断 | summaryRequests.length=2，重发 messages 除 timestamp 外相同；只记已答复尝试 usage（1704–1725） |
| retry reopen | checkpoint phase=retry/attempt=1，推进时钟后 completed（1728–1746） |
| 阻塞等待跨 reopen | input done，末三条 entry 为 compaction/system/assistant（1749–1765） |
| summary 已进 inbox | reopen 后对应 submission done（1768–1783） |
| 摘要分类事务存储失败 | Harness failed；无 summary submission、无 usage 增量、task 未 terminal、无 compaction entry（2103–2126） |

[恢复测试组](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/harness-compaction.test.ts#L1639-L1783)、[原子失败测试](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/harness-compaction.test.ts#L2103-L2126)。usage 是本地已提交账本；请求实际被 provider 接受而本地未提交时，恢复会重发，因此这些断言不证明外部计费 exactly-once。

## 9. 历史依据：机制为何变成现在这样

以下来自完整 Git history 的实际 commit message/diff，未移动研究工作树：

1. [ed0d6b91b68b7bd180c19a92f49ee816ab0ef52f，2026-09-30](https://github.com/earendil-works/pi/commit/ed0d6b91b68b7bd180c19a92f49ee816ab0ef52f)：一次引入 manual/background/blocking/overflow；提交说明明确 inbox placement 与 stale rule 仲裁并发摘要，新增 compaction.ts 和 2253 行测试。后台压缩不是从 CLI 的 async 函数推测出来的能力。
2. [15e7bdc14cae38786c4cde24870ffce888e062cd，2026-10-11](https://github.com/earendil-works/pi/commit/15e7bdc14cae38786c4cde24870ffce888e062cd)：移除摘要源中的 thinking。作者报告约 996K/1M 的会话生成 1.38M-token 摘要请求并反复失败；该数字是提交中的故障记录，不是本轮测量。此修复同时触及 coding-agent 与 durable，但不使两个 runtime 相同。
3. [89e5c2c075535e2f427c30fc74720d65b2944ff9，2026-10-11](https://github.com/earendil-works/pi/commit/89e5c2c075535e2f427c30fc74720d65b2944ff9)：旧逻辑阻塞压缩失败仍发模型请求，接近满窗口时重复空 length answer，错误不可见。diff 加入 prepare.threshold outcome 检查与 LiveDoc.compactionFailure。固定 SHA 已含此修复，不能照旧报告说“压缩失败一律继续”。

## 10. 本文结论边界

Pi 的核心承诺是：固定可重建 prefix、边界放置、head 单调性、task/usage/submission 原子提交和阶段恢复；不是摘要信息无损、任意并发 edit 的一致合并、外部请求 exactly-once，也不是对所有权限或模型配置变化重新校验摘要。本文不据此提出 Solaris 设计。
