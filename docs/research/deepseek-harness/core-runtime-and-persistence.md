# DeepSeek Harness：核心运行时、持久化与长期工作

> 审计基准：`deepseek-ai/deepseek-harness@571902028a75c64c1d767f4ae5fd099485f0ddf0`（2026-10-15 获取）。本文基于本地完整 Git 历史、父提交差异、基准实现及测试源码的静态审计；未安装依赖、运行第三方代码或执行测试。文中的“测试覆盖”表示已阅读相应断言，不能当成本次执行通过。性能数字均标明为上游报告，未复测。

## 1. 范围与证据方法

本文研究 agent 的运行与恢复机制，不重复上下文压缩算法、Cordis 框架内部、权限判断及 subagent manager 的专项研究。这里涉及它们时，只分析根循环和其消费者之间的交接。

| 领域 | 检查范围 | 主要结论/案例 |
|---|---|---|
| 模型调用 | provider-neutral 词汇、prepared call、raw replay、流式结算、重试与 timeout | C01–C04、C18 |
| 工具运行 | bounded rolling pool、exclusive barrier、commit 顺序、失败恢复、取消 | C05–C08 |
| Session | append-only log、历史迁移、write ownership、provider teardown、创建/恢复 | C09–C12 |
| UI/SDK 一致性 | live stream 与 durable settlement、序列空间、乐观 steering 回显 | C01、C12–C14 |
| 长期工作 | jobs 生命周期、workflow 投影、goal round 调度 | C15–C17 |

检索包含路径历史与提交信息关键词；随后逐项阅读 `git show SHA -- <实现> <测试>`，核对父 diff，并以 `git merge-base --is-ancestor SHA HEAD` 限定到基准可达历史。可达不等于仍生效，因此还检查基准代码与后续撤回：C02、C15、C16 都有“第一次修法又被调整”的实际链条。大变更提交只能证明该实现首次在本次所查历史中可见，不能凭作者时间、PR 标题或 squash 后的代码推断此前私有开发过程。

## 2. 先建立运行时心智模型

### 2.1 五个不同的事实不能合成一个状态

1. **模型提出工具调用**：完整 `assistant/message` 中已有 tool-call block。
2. **调用进入执行管道**：`tool/call` 已提交，但可能还在 pre-execute，未真正产生外部效果。
3. **工具返回**：body/dispatch 已结束，可能仍等待有序 post-execute 或结果提交。
4. **结果成为日志事实**：`tool/result` 已提交，下个请求可重建配对历史。
5. **相关资源静止**：进程树、子任务、IPC、输出流或 provider cleanup 已完成各自的回收。

这五个阶段解释了许多看似零碎的补丁：不能用 “Promise 已 resolve” 推导 “全部资源释放”，不能用 “Turn 已结束” 推导 “background workflow 已结束”，也不能用 “发出 abort” 推导 “卡住的 read 已退出”。

### 2.2 核心数据通路

`Agent inbox → pre-step 接受输入 → step/start → agent/request / prepareCall → 提交 system/user/request 事实 → deriveMessages + freeze → provider stream → attempt settlement → tool 调度与有序结果 → step/end → turn/end`。

重要分工：

- `llm/llm` 定义消息、block、finish/failure、adapter registry；DeepSeek adapter 和 pi-ai adapter 分别拥有 wire 转换。
- `prepareCall()` 捕获实际 adapter registration、模型能力、默认参数和 retry policy，并给出单次使用的 stream 入口，避免动态设置/HMR 期间“按 A 的能力记录请求，却向 B 的 endpoint 发送”。
- 对根循环生成的请求，模型可见内容必须能够从 Session 日志加已记录请求事实重建；请求冻结防止 middleware 偷改历史。public LLM 接口另允许调用者自负责任的 request-only input，不能把根循环的保证泛化到任意手写调用。
- provider operational failure 被归一成 terminal `finish`；middleware、consumer、日志写入、assembly 和 cleanup 的失败仍以异常暴露。重试只处理它拥有的 provider 失败，不把程序错误伪装成可重试网络错误。
- `llm-retry` 是独立策略执行者，先记录 `llm/retry`，经过可取消 backoff 后记录 `llm/retry-started`。normal 有预算，always 明确无有限次数保证；provider policy 随 prepared call 捕获。
- Session 是模型历史和业务事实的共同来源，但不是所有运行中资源的持久执行引擎。projection、jobs、workflow、goal 各有不同的重启语义。

来源：[架构](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/docs/architecture.md)、[LLM 实现](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm/src/index.ts)、[provider 失败边界的作者决策](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/.agents/notes/implemented/architecture/2026-07-29-terminal-llm-stream-failures.md)、[retry 实现](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm-retry/src/index.ts)。

## 3. 深入案例

### C01. 每 token 一条持久事件，改成每 attempt 一个结算单元

**变更链**：[f99b06eaed81d6fe4fc64d44687450e18ef68a67](https://github.com/deepseek-ai/deepseek-harness/commit/f99b06eaed81d6fe4fc64d44687450e18ef68a67) 引入 format v2 embedded streams；[7e5b72ceee067d91500df0a71aaa415826e57ccf](https://github.com/deepseek-ai/deepseek-harness/commit/7e5b72ceee067d91500df0a71aaa415826e57ccf) 加固取消、settlement failure 与 live/durable 对齐。

**原问题。** 仅物理压缩 JSONL 不改变逻辑事件数。每 token 的 `assistant/chunk` 都让持久化、telemetry、wire、index、client assembler 付一次 envelope/dispatch 成本。反过来，只保存最终成功文本又会失去失败尝试、token 边界、时间、usage 和原生 replay state。

**实现。** v2 删除顶层 chunk 事件。`assistant/message` 保存成功输出或取消时已经展示的可见前缀；无 surface message 的失败/重试/取消保存在 log-only `assistant/attempt`。二者都携带 compact timed stream：同类同 block 的连续 delta 合成 run，但仍保存每个原始 delta 和 timestamp gap，不把 token 边界拼没。live `agent/assistant-stream` 独立提供瞬态增量；先 append 完整 settlement，再发 committed end。UI 用 attempt identity 将瞬态内容替换为该 durable entry。

**父 diff 中的具体加固。** `7e5b72c` 把取消分支的 replay state 加回 interrupted message；若处理原 stream failure 时 settlement append 又失败，抛包含两者的 `AggregateError`。关联历史 settlement 的判断从时间比较改成 `startedAfterSeq`，避免同毫秒/时钟偏差误配。Client 明确产生 `settlement` 结果，不再简单当普通 publish。

**测试证据。** `packages/core/agent-loop/tests/cancel.spec.ts` 新例在 terminal finish frame 到达时同步 cancel，断言 replay state 保留、`interrupted: true`、恢复 Session 不抛异常。`packages/api/session-controller/tests/assistant-stream.host.spec.ts` 与 client transport/session tests 覆盖 reconnect baseline、durable-before-end 和瞬态替换。compact stream tests 检查精确 expansion、恶意/畸形 record 与 detached snapshot。

**取舍及残余风险。** 作者明确接受：硬进程丢失发生在 settlement 前，会丢掉整次在途 stream，live feed 不是 WAL。单个 settlement 仍可很大；保存 compact record 与把它全部展开是两种内存成本，UI 不能为了方便反复展开。迁移会改 sequence，所有同 Session 引用都必须显式重映射，不能把任意旧 chunk 引用替成“差不多对应”的最终 message。

作者动机及替代方案：[embedded-stream 决策](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/.agents/notes/implemented/architecture/2026-09-01-v2-embedded-assistant-streams.md)。现态入口：[stream accumulator](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm/src/assistant-stream.ts)、[client stream fold](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/api/session-controller/src/client/sessions/assistant-stream.ts)。

**可借鉴机制及适用条件。** “用户已经看见”与“已持久结算”是两个不同承诺。attempt settlement 适合希望降低事件基数、同时保留完整已结算尝试证据的系统；若要求硬 crash 前每个已显示 token 都可恢复，还需要另一种 durability 方案。此处是产品 durability 选择，不只是压缩优化。

### C02. 跨 provider 切换时，不能为目标协议修改原始历史

**变更链**：[c3689391511e05eafa40bfa411d1c4314f6591fe](https://github.com/deepseek-ai/deepseek-harness/commit/c3689391511e05eafa40bfa411d1c4314f6591fe) 修空文本导致请求失败；其直接后继 [30aa47281d22ad8fbf5c083fa6d03e90c5c2bd7f](https://github.com/deepseek-ai/deepseek-harness/commit/30aa47281d22ad8fbf5c083fa6d03e90c5c2bd7f) 撤回对源 stream/replay 的过滤，确立 wire-only 过滤。

**原问题。** 某些 provider 发出空 text block；DeepSeek Messages request 不应携带空 assistant text / 全空 assistant message。第一个补丁同时让 pi-ai stream 延迟 text_start、忽略空 delta/空 block 并重排 replay metadata。这可以让目标请求干净，却损伤源 provider 的 block index 与原生 replay 信息。

**最终修法。** pi-ai 再次一对一保留原始事件和 provider block order，`done` 使用原 message 生成 replay state；DeepSeek serializer 才过滤空文本，保留 tool id、thinking signature 对应关系，并在确定 assistant content 非空后才 `flushSystemUpdates()`。所以序列化投影不会污染保存的 canonical history。

**测试证据。** `protocol-roundtrip.spec.ts` 共构造 9 个 A→B→A 组合：Anthropic Messages / OpenAI Responses / OpenAI Completions 相互切换的 6 个有向组合，加 3 个切到 DeepSeek Messages 的组合。用 JSON 保存/加载模拟历史恢复，断言：两组 tool-call/result 一一配对；B 请求不带 A 的签名/加密 reasoning；原 history 字节串不被改；返回 A 后其原生 wire prefix 与切换前相同。也覆盖 Anthropic redacted thinking、Responses encrypted reasoning 和带签名空文本。

**取舍及残余风险。** 保留 provider-native replay 会增加 session payload，并且目标 provider 无法执行的语义只能降级为合法请求表示。测试是本地协议 fixture，不证明所有真实 provider 版本都支持任意协议往返。它验证的是“不破坏可恢复原始证据”，不是跨模型推理等价。

现态：[DeepSeek serializer](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm-deepseek/src/serialize.ts)、[round-trip 回归](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm-pi-ai/tests/protocol-roundtrip.spec.ts)。

**可借鉴机制及适用条件。** canonical history 与 target wire 分层适用于允许会话跨 provider/model 切换的系统。A→B→A 测试能揭示单向兼容测试漏掉的永久信息损失，尤其 reasoning signatures、tool IDs、空 block 与重新加载后的索引。

### C03. 流式工具参数的 O(n²) CPU 会阻塞同进程所有 Session

**提交**：[a0f59aac40eb87c6ae297979102602da91bd68c6](https://github.com/deepseek-ai/deepseek-harness/commit/a0f59aac40eb87c6ae297979102602da91bd68c6)，2026-09-21。

**根因。** 上游 pi-ai 0.85.1 对每个 tool argument delta 都重新 `parseStreamingJson()` 整个累积字符串。参数越长，重复扫描越严重；提交说明记录了多 MB 参数流使 event loop 被拖住，而非只有该 Session 变慢。

**修法。** 对六个上游 adapter 的发行代码打 pin-version patch：保留 raw JSON delta accumulation，但移除每次 delta 的 partial parse，等 `toolcall_end` 再解析。Harness 自己的词汇本来就用 raw argument string，因此不依赖中间半成品 object。

**测试证据。** `tool-argument-streaming.spec.ts` 将 2,048 字符内容切成 7 字符 fragments，分别通过 OpenAI Completions/Responses mock SSE，断言每个 delta 的 `arguments` 保持 `{}`，最终 object 精确等于目标 args。六个 adapter 打 patch，不等于六条真实 provider e2e 都验证过；这条覆盖边界应保留。

**取舍。** 放弃实时结构化 partial-argument 展示，换一次最终 parse；仍保存原始增量供 UI。维护下游 package patch 有升级成本，升级 pi-ai 必须重检所有 affected adapters。该测试证明 parse 时机，不是本次性能 benchmark，也没有消除字符串累积和最终大 JSON 的线性成本。

基准已升级到 pi-ai 1.1.0，并继续携带同类补丁；首次修复针对 0.85.1。现态：[锁定的上游补丁](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/patches/%40earendil-works__pi-ai%401.1.0.patch)、[回归](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm-pi-ai/tests/tool-argument-streaming.spec.ts)。

### C04. timeout 必须拥有等待结果，不能只向 transport 发 abort

**变更链**：[dbb150ff0e589ec5b34a261c201a853affe71a29](https://github.com/deepseek-ai/deepseek-harness/commit/dbb150ff0e589ec5b34a261c201a853affe71a29) → [99670bab728b8cd3803bf02de29c83937abe58f3](https://github.com/deepseek-ai/deepseek-harness/commit/99670bab728b8cd3803bf02de29c83937abe58f3)，2026-10-02。

**原问题。** 某个 Node/undici 版本在 in-flight body read 被 abort 时可能让 read 永不 settle。原 idle watchdog 只 abort signal、等待 iterator 响应，结果 request 超时后 agent 还一直 running。即使 race 超时成功退出，再 `await iterator.return()` 也会排在那个永不完成的 `next()` 后面，把 cleanup 再次卡死。

**修法一。** watchdog 的 `next()` 自己 race demand 与 timeout，抛它拥有的 `TimeoutReason`；DeepSeek、pi-ai adapter 发 abort 后 detached `iterator.return().catch(...)`，不再 await abandoned drain。正常 socket/SDK 释放仍由 abort 的资源拥有方负责。

**修法二。** 第一版使用整个 watchdog lifetime 共享的 pending timeout Promise。每次 `Promise.race` 都挂反应，即使 iterator 先完成也会长期保留 race 结果，导致 StreamChunk 被持有。后继改成每次 demand 独立 promise/listener，在 iterator settle 时移除 listener。

**测试证据。** `timeout.spec.ts` 使用永不 settle 的 iterator，断言 watchdog 自行拒绝。`llm-retry/tests/transport-recovery.spec.ts` 第一请求返回一个永不响应 abort 的 `ReadableStream`，第二请求走真实本地 HTTP/SSE adapter：断言 fetch 2 次、服务端只实际收到正常请求 1 次、durable retry code 为 `TIMEOUT`、最终文本成功。后继把该测试真实 HTTP round trip 的预算从 50 ms 提高到 1,000 ms，避免 coverage 调度成为随机因素。

**数据口径。** 提交作者报告 Node v24.13.0 的 160 次 stress 从 4 次 hang 变 0 次，v24.19.0 原本未复现；又报告 10,000-value probe 中 100 个采样值从全保留变全释放。这是上游局部实测，不是本次复测或长期无泄漏保证。

**残余风险。** 此 watchdog 只在 outstanding demand 期间计时，consumer think time 不算 provider idle。它的 upstream cancellation 仍通过 signal 协作，且 disposal 清 timer 不会主动 settle outstanding demand。不得把修复解读成“任何 abort 都强制同步终止任意底层资源”。放弃 await drain 是对已知 broken transport 的限定容错，不应推广到所有 tool/process cleanup。

现态：[timeout 实现](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/util/timeout/src/index.ts)、[transport 回归](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm-retry/tests/transport-recovery.spec.ts)。

### C05. 并发工具需要有序提交；scheduler 失败也不能留下悬空调用

**核心修复**：[6a6f350b9437cf24e34a34f39ee4dfd107897d0c](https://github.com/deepseek-ai/deepseek-harness/commit/6a6f350b9437cf24e34a34f39ee4dfd107897d0c)，后继边界修复 [8de4e51875d0957fcac4259a0a6a008d3bdffd8c](https://github.com/deepseek-ai/deepseek-harness/commit/8de4e51875d0957fcac4259a0a6a008d3bdffd8c)。

**调度架构。** tool 可提供纯同步 unary `isConcurrencySafe(args)`，仅明确 `true` 才进入 parallel；未知工具、invalid args、classifier 抛错一律 exclusive。连续 parallel calls 使用 rolling pool（基准默认 cap 10），exclusive 为 barrier。只有 dispatch/body 重叠，pre/post middleware、result 与 additional context 按模型顺序提交；pending calls 在开始前重查 live registry，避免替换工具后沿用过期分类。

**原缺陷。** 旧 scheduler 出现内部 failure 时会停止补位并 drain 已开始调用，但直接抛错、随后 step 关闭，留下 `assistant/message` 声明却没有 `tool/result` 的 call。下一轮 provider 可能拒绝不配对历史。关闭后才 crash-repair 又已太晚，因为普通 repair 保留 closed steps。

**修复。** owning step 安装只观察自己的 Session 的 `ToolCallRecovery`，在 catch 中、`step/end` 之前补齐保守结果：

- 已有 `tool/call` 但无结果：`TOOL_OUTCOME_UNKNOWN`；这个标记只证明进入了管道，不证明真正执行过 body。
- 连 `tool/call` 都没有：`TOOL_NOT_STARTED`。
- 已提交的真实结果不动；对已有 tool/call 的 UNKNOWN synthetic result 保留该 call 的 source seq；绝不自动重跑未知外部效果。
- 恢复 append 自己失败时保留原错误及恢复错误，形成 `AggregateError`。

**测试证据。** `tool-calls.spec.ts` 覆盖不同 prepare/finalize failure 点、并发 bodies 先 drain、结果 model order、第一真实结果保留、其它 Session 同 call ID 不串扰、后续 prompt 继续且不重复结果；恢复失败断言 aggregate 的 cause/errors。`resume.spec.ts` 与 `session/tests/repair.spec.ts` 验证同一 tracker 用于 crash/fork。`8de4e51875` 再修一个真实 JS guard bug：当无 pending entry 且 result 的 turn 也缺省时，`entry?.turn === undefined` 会成立，随后 `entry.step` 抛错；改为先判断 `entry !== undefined`。该小提交没有新增测试，不能声称它有独立新增回归。

**取舍。** unary safety 无法证明“两次写不同路径才安全”等关系，宁可少并行。model-order commit 会 head-of-line blocking；全局 provider quota 不由单 step cap 控制。cancel 是停止补位并等待已开始工作，而不是回滚已发生效果。scheduler 故障可能让确实完成但没提交的调用变成 unknown，这是保持真实性的代价。

作者替代方案：[并发工具决策](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/.agents/notes/implemented/feature/2026-07-10-parallel-tool-call-execution.md)。现态：[scheduler](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/tool-calls.ts)、[recovery](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/session/src/repair.ts)。

### C06. 不应把 AbortSignal.reason 原对象直接写入日志

**提交**：[35f3abf1fa76a9de9110fb24cb7f489c2ba0d14e](https://github.com/deepseek-ai/deepseek-harness/commit/35f3abf1fa76a9de9110fb24cb7f489c2ba0d14e)，2026-09-21。

**根因。** Node fetch 会往它收到的 abort reason 对象上加 `stack`。原 loop 又把同一对象作为 `turn/end.reason` 写入 Session：可枚举 stack 变成未声明持久字段，不可枚举属性还可能触发无损 JSON admission 拒绝，导致 Turn 没有 close。

**修法。** `abortedCancelCause()` 只从 loop 自己拥有的信号读取 closed union，复制声明字段：`user/parent/disposed` 只拷贝 kind，hook 额外拷贝 reason 文本。live transport 继续得到它原来的对象，持久层只接受新建的 serializable facts。

**测试证据。** `cancel.spec.ts` 模拟 enumerable undici stack 和 `Error.captureStackTrace()` 产生的 non-enumerable stack，覆盖四种取消原因；取消后再发一次真实 prompt，断言两次 turn ending 正常配对、无 agent error。第二次能启动很关键：只检查第一次返回不足以发现未闭合 Turn。

**取舍。** 日志不保存任意第三方 Error 对象/身份，只存稳定领域字段；如果未来增加 cancel cause，必须更新拷贝和穷尽判断。这个 helper 的信任前提是 `cancel()` 是该信号唯一 aborter，不能复用到任意外部 AbortSignal 而跳过验证。

### C07. 进程退出与 caller control stream 关闭是两个生命周期

**提交**：[838da1d07e0552edeef46917708a1cda38a105be](https://github.com/deepseek-ai/deepseek-harness/commit/838da1d07e0552edeef46917708a1cda38a105be)，2026-09-12。

**根因与修法。** caller-owned control pipe 可以 paused、不 drain。把 Windows runner 的 `close` 当 managed range 静止信号，会混入 stdio/control stream 的生命周期。补丁改成组合 `exit`、private IPC result 和 `disconnect`：只有 runner 已正常 exit 且有 direct outcome 才确认 range 完成；若 exit 先于 IPC result，等待 IPC，不抢先报告基础设施失败。provider 另以 `controlChannels` 集合持有 caller endpoints，process range 结束不提前销毁，provider disposal 最后再清理。

**测试证据。** `control.spec.ts` 启动向 control fd 写 4 KiB 后退出的程序，主动 pause caller endpoint；断言 `done` 正常、control 尚未 destroy、`waitForExit` 能完成，然后 provider disposal 才 destroy endpoint。Windows tests 覆盖 exit/result 不同到达顺序。

**残余风险。** 基准 README 明确：Linux direct SIGKILL 得到确认后，kernel uninterruptible I/O 仍可能让 dispose 无限等待；`graceMs` 并不为这个等待提供独立截止时间。macOS/不具备 user-systemd 的 Linux 使用较弱 PGID/观察回退，逃逸后代不保证回收；SIGKILL/OOM/掉电无法靠 JavaScript cleanup 解决。这些边界不应被“跨平台 managed subprocess”包装掉。

来源：[process 实现](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subprocess/subprocess-local/src/index.ts)、[平台限制](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subprocess/subprocess-local/README.md#known-limitations-and-deferred-work)。

### C08. 可选输出 spill 失败，不应杀掉整个 Host

**提交**：[cfa84ed4e373a2cd8f0068c5169cffeb24e17789](https://github.com/deepseek-ai/deepseek-harness/commit/cfa84ed4e373a2cd8f0068c5169cffeb24e17789)，2026-09-22。

**根因。** 临时清理器删掉进程私有 spill 目录后，`OutputCollector.spillAll()` 在 stream `data` listener 内 `openSync/writeSync` 抛 ENOENT，成为未捕获异常，Desktop Host 整体崩溃。可选恢复文件失败扩大成全应用故障。

**修法。** open/append spill 失败局部 containment：废弃不完整 spill、只报告一次、继续保留 bounded in-memory tail。以 `SpillOptions { maxBytes, dir, onFailure }` 显式提供拥有者和 reporter，不让没有 spill 的 collector 还携带假空目录。

**测试证据。** `spawn.spec.ts` 模拟目录被删 ENOENT、目录路径为文件 ENOTDIR、文件已创建后 ENOSPC；断言 `push()` 不抛，tail bytes 精确、`truncated: true`、spillPath 不再宣称有效、reporter 一次。

**取舍。** 允许失去完整 head/output artifact，但不丢当下可用 tail，不虚构“完整输出已保存”。基准仍不会在私有目录消失后重建，后续 spill 一直降级直到重启；完成的 spill 文件也不会自动清理。logger/reporter 属于另一个可信 callback 合约，补丁没有证明任意恶意 reporter 都被 containment。

现态：[output collector](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subprocess/subprocess-local/src/output.ts)。

### C09. 116 MB 历史 Session 迁移 OOM：问题在整条 API，而非一个 decoder

**变更链**：[a84a8da9e19ee3a2f7530c3114c1164248d23755](https://github.com/deepseek-ai/deepseek-harness/commit/a84a8da9e19ee3a2f7530c3114c1164248d23755) 定义 streaming stages → [46196d6f9592f40b32975ff64e739ed49039307a](https://github.com/deepseek-ai/deepseek-harness/commit/46196d6f9592f40b32975ff64e739ed49039307a) 改 released v0→v2 edges → [ec2f63dbdb896f28ffa5682560b899380649809b](https://github.com/deepseek-ai/deepseek-harness/commit/ec2f63dbdb896f28ffa5682560b899380649809b) 接上 JSONL publication/verification，2026-09-06。

**根因。** whole-artifact API 重叠保留 plaintext Buffer/string、physical rows、展开后的旧事件、迁移后新事件、逐 edge snapshot/deep-freeze 和重新编码结果。样本里 317,540 个 zstd frames 各一次 async decompress；packed chunks 先展开成 9,143,111 个旧 events，再折回 72,784 个 v2 events。只优化解压不能穿过下游 array→array API 消除这些副本。

**父 diff 证明的结构变化。** `SessionFormatMigration.migrate(artifact)` 替成 `createStage()`；stage 逐 `transformEvent` / `transformRun` 同步向 context emit，`finish()` 结算尾部。静态声明 immutable，每个 restore 独立拥有 stage state。chain 反向连接下游 context、正向 finish，不建立中间版本数组；compact run 先交各 stage，真的没人理解时才展开。codec 从整文件 decode 改 row-at-a-time decoder，current writer 按 record 编码。

**端到端补足。** JSONL 复用一个 zstd decoder，外层周期性让出；编码分片、压缩分批写同目录 exclusive temp；完整验证放到受限 Worker，完成后才发布 current successor。现态 process-wide 最多两 verification workers，等待者按顺序获得 permit。当前版本快路径不穿过历史 stages。

**测试证据。** `session-format/tests/chain.spec.ts` / `catalog.spec.ts` 检查相邻唯一完整链、future version 拒绝、stage EOF/cut 一致性、header 验证、compact run fallback、current 快路径。`session-persistence-jsonl/tests/generation.spec.ts` 检查验证/发布完成前不返回、exact thresholds、stream encoder/compressor 失败清理、publication winner 内容一致性、源变更与不完整 zstd；`migration-verifier.spec.ts` 与 built-worker smoke 检查 identity、event count、独立 worker 包装。只测 direct edge 不足以证明跨 v0/v1→current 的 sequence/cut 正确，现态另有 multi-edge publication tests。

**上游测量，不能扩大口径。** 作者记录 Node v24.18.0、116,228,655-byte v0 zstd 文件、16 GB V8 heap、每样本单独进程、三次中位数：旧 whole-artifact migration 在 >72.8 s 后仍未返回并 OOM；streaming stage 加 serial publication 为 6.241 s / peak RSS 2.107 GB / retained heap 477 MB。旧“只读 v0 不迁移”的高性能 reader 为 4.594 s，不能拿它声称 stage 一次迁移比原读取更快；二者工作量不同。current v2 reader 的 1.273 s→1.284 s 表明此组测量快路径大致持平，不是全平台保证。

**不可变历史策略。** 基准选择 numerically highest canonical generation，read open 只在内存得到逻辑 current；write open 编码、校验、exclusive 发布最终 `session.vN.jsonl[.zstd]`，不改旧 inode/bytes，不落每个中间版本，不在新版本坏掉时偷偷回退旧版本。unknown required historical event、无法正确重映射的引用或切穿 attempt 的 fork cut，宁可拒绝迁移。

**代价与风险。** 这不是 constant-memory restore：最终 current events、未决 attempt 和 sequence mapping 仍占内存；完整验证 Worker 也有资源成本。开始 publication 后不接 caller cancellation，必须跑到确定结局，随后 write open 再检查 signal，避免用户取消造成半发布状态。作者也披露 scalar historical `assistant/chunk` 的完整 frozen-v1 payload-member 检查为性能暂缓，不能笼统称“所有历史每字段全严格验证”。

作者根因、替代方案及数据：[migration 决策](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/.agents/notes/implemented/architecture/2026-08-31-released-session-format-migrations.md)。现态：[chain](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/session/session-format/src/chain.ts)、[generation](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/session/session-persistence-jsonl/src/generation.ts)。

### C10. persistence provider 卸载不能先撤掉仍在收尾的 consumer 的写路径

**提交**：[4d9047be2d03710e3e4cfce576bc397389c4be67](https://github.com/deepseek-ai/deepseek-harness/commit/4d9047be2d03710e3e4cfce576bc397389c4be67)，2026-10-09。

**根因。** Session consumer 因 provider 消失被卸载，async teardown 仍会提交最后事件；若 provider 的 event routing/handles 先清理，最终 Turn end 留在内存而不落盘。

**修法。** 将 JSONL plugin 的资源拥有者与内部 service fiber 分开。outer composite effect 先持有 tracker/routing，后持有 service disposer，逆序 unwind 时先撤 service 并等待 dependent consumers，最后撤 event listeners 并 close 全部 handles。tracker close drains live buffer，汇总 close failures。这里的关键不是“多加一次 flush”，而是最后一次 append 的生产者必须活到写路径仍有效的时间点。

**测试证据。** `tests/teardown-loader.e2e.ts` 使用真实 Loader YAML composition，consumer teardown 被 gate 暂停；断言 provider dispose 尚未完成、三条 session routing listener 仍存在。释放 gate 后 consumer 写 turn/end，最后磁盘 JSONL 精确等于 live snapshot、listener 为零、旧 read handle 关闭；重启 provider 后可重新拿 write lease 并读回完整日志。另有 `snapshots/session/persistence-provider-unload` 场景。

**残余边界。** 源码明确只保证“provider removal 触发的 injecting consumer unload”这条依赖顺序；任意 root concurrent disposal 没有因此变成全局有序。这与 C15 的 jobs shutdown 限制不矛盾。插件改为 namespace/function plugin 还引发 import 兼容性跟进，不能只做 unit hand-mount 测试而忽略 Loader normalization。

现态：[plugin owner](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/session/session-persistence-jsonl/src/index.ts)、[real-composition 回归](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/session/session-persistence-jsonl/tests/teardown-loader.e2e.ts)。

### C11. 同名 Session 的串行化要从请求到达开始，不是昂贵准备结束后开始

**提交**：[1b8a55116e57865474d6057fc405de2eabbc8cdb](https://github.com/deepseek-ai/deepseek-harness/commit/1b8a55116e57865474d6057fc405de2eabbc8cdb)，2026-10-09。

**根因。** `session.create` 先 await preset resolve，再进入 named Session queue。后到请求若 preset 较快就抢先执行；请求返回时再读当前 preset，还可能读到下一个请求已经改掉的值。无效 preset 还会掩盖应先报告的目录冲突。

**修法。** named identity 先进入 `inOrder()`，在 queue 内验证 ownership/cwd、resolve preset、claim/create，并在本请求完成时捕获 `{ agent, agentPreset }`。已开始 Turn 或无法重用的 Session 可新建 minted identity；目录/子任务拥有权冲突不因为这种 fallback 被抹掉。

**测试证据。** `session-presets.host.spec.ts` 人为阻塞 first/minimal preset resolve，紧跟 second/default 请求；断言 first 回复 minimal、second 回复 standard、selection 顺序与 arrival 一致。另将不存在 preset 和目录不符同时提交，断言先返回 session/conflict。

**代价。** 同一 identity 的慢 resolve 会挡住后续请求，这是实现 arrival-order 语义的必要代价；独立 identity 不应共用这个锁。反例说明“某处用了 queue”不足以证明全操作 linearizable，必须明确 queue 覆盖哪段准备和结果快照。

### C12. SDK 显式 resume：恢复不能退化为静默新建，也不应自动发输入

**提交**：[0bec9479aea3651479ea52a7569e2717e6c02d76](https://github.com/deepseek-ai/deepseek-harness/commit/0bec9479aea3651479ea52a7569e2717e6c02d76)，2026-10-10。此项是新增能力，不能虚称从未知缺陷修复而来。

**结构。** TS/Python SDK 与 JSON-RPC server 同时增加 explicit resume path。server 要求初始化且未 shutdown，拒绝已 open/opening identity；调用 `ctx.agents.resume`，缺失、损坏或已有 writer 的历史不创建替代 Session。保存原 identity/cwd/history，新的后续模型调用使用本次初始化的 route/settings；resume 本身不发送 prompt、不重播旧 Session notifications。

**并发与验证。** `sessionCreations` 让 resume 中到达的 prompt 加入同一个 opening Promise，duplicate resume 则明确拒绝；shutdown 等 opening 完成后再释放恢复的 Agent。`server/tests/resume.spec.ts` 实际写临时 JSONL 后创建第二个 runtime，检查原 prefix 不变、没有模型调用/旧通知、后续请求同时包含旧记忆与新 prompt；手工加入 open Turn/Step tail 后检查 interrupted closer；同时覆盖 missing/no-backend/invalid ID/duplicate/pending shutdown。Python `test_resume.py` 和 SDK snapshot 覆盖另一端入口。

**限制。** resume 是日志/Agent 恢复，不是恢复原外部进程、output ring 或未经授权的自动 goal continuation；current model override 是显式语义。持久数据演进与 API 返回结构可能分开变化，使用基准 SDK protocol，不能直接复制该首次引入提交的所有返回字段。

现态：[SDK resume 测试](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/sdk/server/tests/resume.spec.ts)、[server](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/sdk/server/src/server.ts)。

### C13. sequence 数字大，不代表 state 更新：先区分序列空间

**提交**：[1b51a1ad2da163c5ab92b7ec18a1b758de033787](https://github.com/deepseek-ai/deepseek-harness/commit/1b51a1ad2da163c5ab92b7ec18a1b758de033787)，2026-09-20。

**问题。** header-only cold listing 从 persisted projection cache 取到的 watermark，与后来 live attached Session 的 baseline/frame 不能无条件比较。旧 `-1` sentinel 虽可保守压低优先级，却丢掉 producer 自己的真实位置，也把“序列空间是什么”塞进数字约定。

**修法。** `SessionProjectionHints` 增加显式 `kind: 'cached' | 'sequenced'`。live registry 用 sequenced，与同连接 baseline/frame 可比；cold cache 用 cached，`asOfSeq` 仍如实是所服务 rows 的最低 watermark，但不能用它压过 connected Session 的权威值。producer 的真实位置和 consumer 的合并权限成为两个字段。

**测试证据。** 提交修改 `session-cold.host.spec.ts`、`session-projections.host.spec.ts`、cache/fixture tests，断言 cached/sequenced tag 和最低 row seq；现态 projection registry 文档说明 `stateVersion` 与 Session format version 是独立维度。更早格式的 sequence 经 migration cardinality 变化，不能因为整数相同就复用 checkpoint。

**取舍。** list hints 可以陈旧但不能错误覆盖 active truth；header-only listing 不读完整 log、不证明缓存可 seed live fold。checkpoint restore 另需 lifecycle identity、format、state version 及尾部验证。schema 显式增加 tag，比用 magic seq 便宜但语义含混更可维护。

来源：[projection cache](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/session/session-projection-cache/src/index.ts)、[registry 合约](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/session/session-projection/README.md)。

### C14. 重连后乐观 steering 回显必须交还给 Host，不能无限挂着

**提交**：[809e0942b9d233b89f0080fa1efb903d897f0ca5](https://github.com/deepseek-ai/deepseek-harness/commit/809e0942b9d233b89f0080fa1efb903d897f0ca5)，2026-09-22。

**根因。** UI 乐观显示 steer 后，Host 已通过 durable inbox splice 确认接受；重连 baseline 可能只含历史尾窗，旧 acceptance/对应消息不在窗口，或恰好已 claim 尚未 admit。只等看到最终 user message，回显会永久残留甚至重复。

**修法。** settlement 保存 receipt `{ seq, index, attachments }`；resync 在 `receipt.seq <= projections.asOfSeq` 时按 observed 成功 retire 乐观 echo，即使正文在窗口外。没有 receipt 的未确认提交不能被一扫而空；附件从 receipt 随 retirement 正确归属，避免错误当失败退回。

**测试证据。** `session-pending-submissions.client.spec.ts` 覆盖 accepted steer 仍 pending、已经移出尾窗、claim 与 admission 之间重连；保留未确认 steer，onRetire exactly once，后续 admission 不重复退休。`apps/web/tests/steering.e2e.ts` 补产品级表现。

**取舍。** 成功 accepted 不等于已经进入模型请求；UI 能取消本地猜测，但仍须从 Host inbox/turn state 展示真实进度。该规则依赖同一 live sequence 空间，不能把 C13 的 cached listing watermark 当这种证据。

### C15. background job 必须有独立生命周期事实，但仍不是 durable executor

**变更链**：[f899e87a1e02d4fb09207bbaa338ff3f56d8dfaf](https://github.com/deepseek-ai/deepseek-harness/commit/f899e87a1e02d4fb09207bbaa338ff3f56d8dfaf) 加 lifecycle journal → [2be7329142fcfc46d55ecf8503f166ff5d29c639](https://github.com/deepseek-ai/deepseek-harness/commit/2be7329142fcfc46d55ecf8503f166ff5d29c639) 同步提交 causal facts → [54c13688a853e78aa907ce175dbd39dd700378d8](https://github.com/deepseek-ai/deepseek-harness/commit/54c13688a853e78aa907ce175dbd39dd700378d8) 统一 job ID/增加 ordered launcher cleanup → [e493fd40dcfa6397e20e0b92b82b203af2699481](https://github.com/deepseek-ai/deepseek-harness/commit/e493fd40dcfa6397e20e0b92b82b203af2699481) 短 UUID → [3d89cded59396be6e4a6fd15986776ede5902047](https://github.com/deepseek-ai/deepseek-harness/commit/3d89cded59396be6e4a6fd15986776ede5902047) 移除 launcher cleanup registry。

**原问题。** tool 返回/`job_output` 获取时间不能重建 background job 的执行区间；模型可能永远不取输出。运行期 ordinal ID 重启后重复，不能充当跨 session history 的唯一配对键。

**最终保留的设计。** registry commit 同步记录 owner Session 的 `job/registered`、`job/settled`，保存 startedAt/finishedAt、kind、label、tool call attribution；之后才触发 hub observers 和 waiters，避免“完成通知在完成事实前”。最终只保留一种 live control + durable pairing JobId，基准为 kind 加去掉横杠 UUID 的前 16 个十六进制字符，live store 内碰撞重试。`producerReported` 只表示 producer 的 done Promise fulfilled，不等于独立证实所有资源都释放；reject/teardown forced bookkeeping 为 false。append 失败被日志报告，不隐藏已经启动的 job，也不阻止 waiters/cleanup。

**被撤回的设计必须单列。** `54c13688` 曾给 CLI 加 `addDisposer`，先 drain resource 再 dispose app；`3d89cded` 删除它，作者理由是重复 Cordis ownership、让 headless 依赖额外 launcher 合约。现态因此明确承认正常 one-shot/signal shutdown 都可能让 writer 先关闭、缺少最后 job settlement。不能引用早期标题“ordered shutdown”来宣称这个问题已最终解决。

**测试证据。** `jobs-local/tests/jobs.spec.ts` 覆盖同步 hub 因果顺序、原始 timestamp、嵌套 call ID、producer reject、forced teardown 后 late completion 不覆盖、append 失败 containment、ID 重启/碰撞行为；SDK snapshots 和 persistent PTC replay 显示 journal 对外表示。它们不等于跨整个 app shutdown 路径有 crash-safe exactly-once journal。

**风险。** 缺 end 只能表示 incomplete，不伪造完成；短随机 ID 的跨重启碰撞没有全局索引保证；执行区间包括等待和 cleanup，不能相加当总 CPU/纯 rollout latency。job output ring 和外部进程仍只在内存/当前系统，journal 不是自动恢复它们的调度器。

作者最终决策：[job lifecycle](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/.agents/notes/implemented/bug-fix/2026-09-30-job-session-lifecycle.md)、[registry 实现](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/jobs/jobs-local/src/index.ts)。

### C16. background workflow 不因启动它的 Step 结束而结束

**变更链**：[a4af361ed79ad3134c45ea442bfb8872513cb5d1](https://github.com/deepseek-ai/deepseek-harness/commit/a4af361ed79ad3134c45ea442bfb8872513cb5d1) → [d3c2b3e642fc16eb99405d336ec34aa4e37e57f7](https://github.com/deepseek-ai/deepseek-harness/commit/d3c2b3e642fc16eb99405d336ec34aa4e37e57f7)，2026-10-03。

**根因。** UI 根据 conversation Location 的 Step/Turn closed 推断 workflow interrupted。background run 本来就要活过该 Step，导致活着的 member 显示 interrupted。

**两次修法。** 第一版给 durable `tool-workflow/run-start` 加 `background: true`，UI 豁免它。后继删除这个新持久字段及配套 schema review，改用已有权威事实：正常 foreground 会在 Step end 前写 run-end；普通 Step/Turn end 不能证明后台生命结束。只有 `turn/end.reason` 为 `interrupted`（crash repair）或 `forked` 的边界，才可在没有 run-end 时推断 interrupted。

**测试证据。** `workflow-run.client.spec.tsx` 在 Step end、甚至 user-aborted Turn 后仍允许 member-start，保持 running，随后 run-end 才 completed；分别验证 interrupted/forked closers 将缺 end 的 run 标为 interrupted。不同 sequence 的 member/phase 仍按 own run identity 关联。

**取舍。** 用明确的生命周期证据消除错误推断，比增加一个以后需要永远兼容的 durable boolean 更小。但若运行时未写 run-end 又没有 crash/fork closer，UI 可能持续 running；这是缺事实问题，不能通过“任何父容器关闭都算完”掩盖。

现态：[workflow UI projection](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/client/ui-workflow-run/src/client/workflow-definition.ts)、[workflow 合约](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/workflow/workflow/README.md)。

### C17. goal 自动续跑必须优先真实进展和人类输入，不能消耗预算来等待

**两个独立修复**：[9a8d21dfe750845856b46f5fe70a2f6bb0d82f77](https://github.com/deepseek-ai/deepseek-harness/commit/9a8d21dfe750845856b46f5fe70a2f6bb0d82f77)（取消后的 stale round），[d99d8afa43ae61b05c948ecf30e5dd114a534ebf](https://github.com/deepseek-ai/deepseek-harness/commit/d99d8afa43ae61b05c948ecf30e5dd114a534ebf)（等待 progressing descendants）。

**第一条故障。** goal round 排在 human work 后，Stop 使用 keepInbox 保留 pending；下一次用户消息却先 claim 到过期 goal round，被 pre-step reject，driver 退出，真正人类消息仍被停放，非要再 send 一次才醒。

**修复与验证。** 在收敛到 idle 时撤出仍 queued 的 reserved round（按 messageId），清 state.attempt；仅对 exact goal id/revision 执行 pause，避免用户 pause→resume 后 stale cancel 再把新 revision 暂停。回归复现 goal→human X→cancel→resume→cancel→human 1，断言 parked round 被删除、人类输入一次 send 即进入请求。

**第二条故障。** 模型遵循 subagent guidance，结束 parent Turn 等委派结果；armed goal driver 把每次 idle 当继续一轮的机会，重复花 rounds 只为说“还在等”。

**修复与验证。** 只有 armed active goal 才通过 optional subagents service `waitForChildren(agent)` 等待 progressing descendants，结束后再次检查 lifecycle/checkpoint，才 reserve round。等待与 plugin unloading Promise race，卸载不能被后代永久拖住。测试检查 wait 中 rounds/model requests 为零、人类新输入优先、goal 暂停后不 reserve、无 goal 不 join、plugin unload 可结束。

**领域分层。** goal service 保存一个 Session 一个 objective、phase/revision/round count；driver 才有调度权。mutation 用 `{id, revision}` compare-and-set。goal 数据跨 resume/fork 还在，但 continuation armed/disarmed 是 process-local，创建新的 Agent edge 会 disarm，须显式 resume 后才继续。round budget 默认 256 是次数限制，不等于金额、token 或时间上限；它也不能解决 stalled external work 的无限等待。

现态：[driver](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/goal/goal-round-driver/src/index.ts)、[goal durable/local 分离](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/goal/goal/README.md)。

### C18. 请求 admission 是真实快照点，不应拿较早 assembly 的运行事实冒充当前状态

**提交**：[9c679b21f491af8fd2fa1ce8a9c9d7819650ee24](https://github.com/deepseek-ai/deepseek-harness/commit/9c679b21f491af8fd2fa1ce8a9c9d7819650ee24)，作者时间为2026-10-05、提交时间为2026-10-06。此处只研究异步 admission 时间点；与[提示词组装专题](prompt-assembly-and-cache.md)是同一修复的交叉观察，不作为汇总中的独立新增 case 重复计数。压缩/系统提示词策略由其他专项展开。

**根因。** prompt assembly 后还有 async pre-step/prepareCall，期间 cwd、权限或 runtime facts 可以改变；若原快照直接进模型，实际工具环境与请求描述不符。

**修法。** actual prepared call 返回后重新读取已接受的 registered runtime context provider，不重跑整个 assembly、工具 schema 和 pre-step。用新 snapshot 替换 accepted message 中 owned runtime-context 的原位置，只 admit 一次；required provider 可恢复，optional suppression 生效。紧接 `signal.throwIfAborted()`，取消发生在 refresh 时不提交 pending user/system。

**测试证据。** loop tests 注入重复旧 snapshot，检查只提交一次当前 snapshot 并保留其接受位置；optional context 在 admission 前被 suppress 后不入日志；provider refresh 时取消，模型请求和 user/system commit 都为零。`working-directory/tests/admission.spec.ts` 在 pre-step 或 prepareCall 改 cwd/策略，断言 request 等于从 Session log 重新 `deriveMessages()` 的值且 frozen，原 Session identity cwd 不被改，当前 working directory 正确，用户输入一次。

**取舍。** 不重装 prompt/tools 保留本 step 的接受结果、避免重复执行 assembly 副作用，但刷新 provider 必须同步且符合其当前事实合约。快照与真正 IO 之间仍有并发变化可能，执行时的权限/路径检查不能被 prompt 文本替代。

## 4. 跨案例的设计判断

### 4.1 跨案例体现的职责不变量

- **请求有明确 admission point。** 先 resolve/bind 实际 provider，再 commit 足以重建请求的事实；取消前半段不得留下“用户已被模型看到”的假记录。
- **失败拥有者明确。** provider failure、scheduler failure、工具业务 failure、logging failure、cleanup failure 分开。适合 retry 的一类失败不应该吃掉另一类。
- **一次调用的证据链完整。** assistant request → dispatch admission → durable outcome → cleanup proof。unknown 是合法且重要的终态，不能用 automatic retry 冒充恢复。
- **每次 async await 都检查事实是否还新。** 资源 identity、revision、goal reference、request receipt、adapter generation 都是防 stale work 的手段。
- **数据必须带自己所属的坐标。** event seq、cache seq、revision、format generation、stateVersion 与 wall time 都不是可相互代换的“版本”。
- **业务状态与继续执行的权力分开。** 保存 active goal 不等于重启后自动获得 continuation 权限；保存 job interval 不等于有能力恢复进程。
- **严格保证必须配套拒绝路径。** migrations、writer lease、future version、unknown required event 都不能靠 best-effort 猜测“看上去能读”。

### 4.2 该架构仍公开承认的空白

| 场景 | 基准实际保证 | 不能推导的保证 |
|---|---|---|
| Assistant live stream | settlement 后保存完整 compact evidence | 硬 crash 前所有已显示 token 都持久 |
| parallel tools | 有界 overlap、有序 commit、cancel drain | 撤销外部效果、per-host 全局限流 |
| `TOOL_OUTCOME_UNKNOWN` | 日志无 dangling tool result，保留不确定性 | tool 一定没运行或可以安全重试 |
| idle deadline | watchdog 能结束自身过期 demand | 任意底层 socket/第三方 promise 已释放 |
| managed process | 平台 owner 范围内追踪和回收 | 逃逸后代、kernel stuck、SIGKILL/OOM 均可优雅终止 |
| migration | 不改历史 generation、验证后发布 | O(1) 内存、任意未知历史可自动升级、可降级 |
| JSONL provider unload | 依赖触发卸载时保留 routing 至 consumer 完成 | 任意 app root teardown 都有跨 fiber 总序 |
| job journal | 注册/settle 因果记录及 timestamp | shutdown 必有 terminal、进程/输出自动恢复 |
| goal rounds | revision fences、human priority、round cap | 金额预算、完成质量证明、无限等待自动化解 |
| UI projection | 按来源/seq/receipt 与 authority 合并 | render 状态就是实际资源仍活着/已释放 |

### 4.3 可借鉴亮点的适用条件

| 机制 | 适用条件 | 必须接受或额外解决的代价 |
|---|---|---|
| attempt-level settlement | 需完整回放已结算流，但 token 事件规模影响日志/UI | 硬 crash 的未结算 prefix 不持久 |
| immutable canonical history + route serializer | 长会话允许跨模型/协议切换 | 原生 replay metadata 存储及跨协议测试成本 |
| model-ordered bounded tool pool | 工具可声明 unary concurrency safety，middleware 需要确定顺序 | 不能表达关系型并发安全，结果 head-of-line blocking |
| unknown outcome 合成结果 | 工具可能产生不可逆外部效果，provider 要求配对历史 | 恢复后需要重新确认真实世界状态，不能自动重试 |
| row/stage streaming migration | 旧日志巨大，跨格式会改变逻辑事件基数 | stage/EOF/引用映射复杂，仍需保留最终数据及部分状态 |
| generation-preserving publication | 已发布数据不可损坏，升级需可审计 | 存储旧 generations、验证 worker 与首开延迟 |
| cached/sequenced hints 分离 | 冷列表缓存与 live state 共存，多 generation/reconnect | 合并规则和来源元数据更复杂 |
| durable goal + process-local activation | 目标跨重启保存，但重启不能自动继续行动 | 恢复后需要显式重新赋予续跑权，round cap 仍非资源预算 |
| real Loader composition teardown tests | 服务可热插拔，consumer cleanup 会写最终事实 | 测试需操控依赖激活、async gate、持久 lease，不能只 mock service |

这些机制揭示了 DSH 已作出的局部设计选择；适用性依赖其他系统对 durability、协议互换、并发安全和自主执行的具体要求，不能由包结构或案例数量直接推出另一系统的组织方案。

## 5. 可复核入口与执行边界

所有 case commit 链接指向完整 SHA；现态代码/作者说明固定到本次基准，避免 main 移动后引用含义变化。上游 `.agents/notes` 是其公开仓库的设计材料；本文引用其中的公开动机与替代方案，并用实际 diff/测试核验，不将声明等同于执行结果。

复核可从以下命令开始（只是阅读，本文没有运行仓库测试）：

```sh
BASE=571902028a75c64c1d767f4ae5fd099485f0ddf0
git merge-base --is-ancestor <case-sha> "$BASE"
git show --format=fuller --stat <case-sha>
git diff <case-sha>^ <case-sha> -- <implementation-path> <test-path>
git log --full-history <case-sha>.."$BASE" -- <implementation-path>
git show "$BASE":<implementation-path>
```

后续若要建立本地“执行通过”的证据，应在单独授权的工程环境运行对应 package focused tests、跨语言 SDK snapshots、Loader composition 与 built-worker checks；provider-real e2e、OS process ownership 及性能数据需要其各自环境。不能用本文静态审计替代这些结果。
