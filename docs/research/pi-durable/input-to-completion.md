# Pi Durable：从官方宿主输入到最终提交、回显的完整执行

## 0. 起点核实：这一版本没有 Durable Enter/TUI 宿主

研究固定在 `earendil-works/pi@9a3ca68bda4db67efc506ec114bffe64635e8569`。只读源码，没有运行上游脚本、测试、模型请求或 shell 工具。下文的“执行”指静态还原，不是本次观测到的运行日志。

必须先纠正一个容易混淆的入口：本 SHA 的 `packages/durable` 是宿主库；`test/examples/26-coding-agent.ts` 是官方可运行的**程序化输入**示例，既没有 `stdin`/readline handler，也没有 Enter 事件。全仓 `Harness.open` 调用方集中在 durable 示例/测试；经典 `packages/coding-agent` 的 InteractiveMode 不调用这个 Harness。因而不能把经典 CLI 的按键链移植到这里。

选定三个互补、但不冒充同一运行的真实资产：

- 主线：[`26-coding-agent.ts:24–81`](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/26-coding-agent.ts#L24-L81)。输入字面量 `Where are we?`；faux provider 预设 `bash({command:"pwd"}) → Done.`；真实 NodeExecutionEnv 执行工具；MemoryStorage。没有 UI stream consumer，最终 `console.log` 工具输出。
- 真实 provider/流式回显：[`16-real-model.ts:18–69`](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/16-real-model.ts#L18-L69)。输入 `Write a long poem`；环境有 OPENAI_API_KEY 才运行，OpenAI `gpt-6-sol`、high thinking、MemoryStorage、LiveDoc watch、stdout；没有 coding tools/env。
- 文件持久化/代码重装：[`31-reload-and-restart.ts:17–90`](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/31-reload-and-restart.ts#L17-L90)。faux + SQLite，演示运行中 v1 工具不中途换成 v2，重开后名称重新绑定 v3；它先等 submission 完成再 close，**不是未完成模型请求的崩溃恢复实验**。真正未完成阶段的恢复证据另列于第 7 节。

以下定位简写 `D/` = `packages/durable/`，`A/` = `packages/ai/`；所有 `路径:行号` 均属于上述 SHA，可用本章固定链接的仓库前缀定位，不指向浮动 main。

## 1. 输入前已经装配了什么

主线从脚本的宿主 setup 开始，而不是把 submit 当黑盒入口：

1. `26:24–37` 创建临时 workspace/app，`defineExtension({name:"coding",sections:[preamble,cwd]})`；`createRegistry()` 自带 GenerationTask、ToolTask、CompactionTask，随后安装 CodingTools 和 Coding。`D/src/tools/index.ts:27–39` 的 CodingTools 实际注册 read/write/edit/bash，**不自动安装**。registry 保存进程内函数；AgentDoc 存名称，不序列化函数。
2. `26:41–49` 的 settings 是带 getter 的对象。parallelTools/maxRetries 改动下次读取生效，不是 open 时复制一次。`26:54` 的 env factory 读取会话 cwd，每次构建新的 NodeExecutionEnv。
3. `26:56–60` 把 faux provider 放进 Models，并预置两轮 pwd/Done 响应。工具是否调用在该脚本中由 faux 脚本决定，不能当作真实模型规划结果。
4. `26:62 → Harness.open`（`D/src/harness/harness.ts:444–470`）：检查调用 context abort；对 registry snapshot 验证三个 builtin tasks；构造 HarnessImpl；await `openTasks`。open 失败会以去掉 caller abort 的 context close 后重抛。
5. `HarnessImpl.constructor:176–219` 继承 SessionImpl，rawStorage 只交给 super，之后 scheduler/submissions/views 都使用带 failure guard 的 storage；scheduler 收到 agent resolver、settings getter、env factory、Models、registry、settleOutcome、withdrawInputs 和 invocation-bound conversation factory。Submissions 注册 commit/close listener，ConversationViews 注册 commit/close listener。
6. `TaskScheduler.open:289–315` 在同一 Session commit 内扫描 live tasks、建立索引，把遗留 running 改为 pending，登记 abandonOnRestart；订阅 registry change→kick 与 commit→observe，触发 reconcile，但**不 dispatch**。resume/submit/wait 才启用调度。
7. `26:63 → harness.root({agent:{model:faux,cwd}})` → `HarnessImpl.#create:346–365`：若 root 已存在立即复用，传入 agent/init 不覆盖它；新 root 创建 hook（365–372）生成 LiveDoc、InboxDoc、UsageDoc、ProviderDoc、AgentDoc，然后 configure，再 init。所有创建/配置处于创建 commit；返回 ConversationImpl 只是轻量 handle。

所有跨模块写都通过同一条 Session 串行线：`SessionImpl.commitWith:225–231 → #enqueue:854–861 → #runCommit:692–742`。它 await callback、`tx.settleSuccess()`、storage.commit，然后 adopt，再 publish；不会在持锁 callback 中启动模型网络流。

## 2. `Where are we?` 如何变成可执行的 durable work

实际入口（`26:72`）：

```ts
await (await root.submit({ type: "input", content: "Where are we?" }, context)).wait(context);
```

调用及状态变换按顺序如下。

### 2.1 handle → admission transaction

`ConversationImpl.submit`（harness:105–107）原样转给 `Submissions.submit(conversationId,draft,context)`（submissions:64–71）。后者先 resume scheduler，再 await Session.commitWith(admitSubmission)，commit 成功后才返回 SubmissionHandle。这里的 `await submit` 表示**已接纳**，不表示模型已回答。

`admitSubmission`（submissions:170–241）先检查 custom input entry kind、按 requestId 查去重；同 requestId/type 返回既有 id，异 type 抛错。主线没有 requestId、会话 idle、inbox 空，因此走尾部分支：

- `appendInput`（inbox:113–124）把 string 转成 `{role:"user",content,timestamp}`，放入 `pi.user` EntryDraft.model。
- `Transaction.#appendEntry`（transaction:360–380）校验 conversation、mint EntryId、copy strict JSON；`head:"self"` 会改成该 entry 的数值 ID；runtime 事务的 entry 可带 byTaskId，宿主提交输入没有 task scope。
- `tx.createSubmission` 创建 `type:input,status:placed,entry` 的 receipt（transaction:429–439）。
- `startRun`（generation:698–710）在相同 tx 中创建 `pi.generation` task，ownership 为 conversation，初始 checkpoint `{phase:"prepare",attempt:1}`；LiveDoc.run 写入 `{taskId,inputs:[submissionId]}`。
- `Transaction.createTask`（transaction:383–426）从 task.definition 取 name/version/initial(input)，将输入/checkpoint/owner/background 等转 JSON，记录 pending task。TaskId、EntryId、SubmissionId 是不同语义的标识，不应互换。

### 2.2 tx → Storage → scheduler/receipt/view 的同一发布点

`Transaction.settleSuccess:675–692` 封 tx、拒绝 callback 结束时仍未 await 完的 Tx 操作，prepare/revoke document drafts，再 assemble storage write batch。`Session.#runCommit:721–740` 用 withoutAbortSignal 调用 Storage.commit：一旦 batch admitted，不让 caller cancellation 中断存储结算。

- 主线 `MemoryStorage.commit:263–265 → prepareCommit().apply()`，先验证、clone/freeze、准备文档动作后应用（memory:268 起）。它只做事务提交和进程内保存；不能宣称主线脚本落到了磁盘。
- SQLite 变体 `SqliteStorage.commit`（storage/sqlite/storage:175–179 起）进入 `db.transaction`；Node adapter `node:137–158` 明确 BEGIN IMMEDIATE / COMMIT / 失败 ROLLBACK。

成功后 `tx.adopt(seq)`（transaction:700 起）交换 committed document state；`Session.#publish:744–778` 生成 CommitPublication `{seq,changes}`。内部 listeners 先同步接收（scheduler 更新索引、submissions 结算 waiters、views 推进 revision），host listeners 随后接收。异步 watch 消费在之后发生，不阻塞 storage commit。storage 不确定失败会 fail Session、关 admission/waits；不会写一个“模型失败”掩盖事务不确定性。adopt 已落盘后失败也 poison Session；callback 自身失败则撤销 staged drafts。

### 2.3 publication → queueMicrotask → reserve → phase

scheduler `#observe:418–496` 从 task changes 更新 live/runnable/ownership 索引；`#kick:1094–1100` 只置 dirty，在 enabled 且非 closing 时 queueMicrotask(`#drain`)。因此 commit listener 不递归提交新事务。

`#drain:1102–1118 → #reserve:1122–1195`：在 Session commit 内检查 wait targets、已有 invocation、completing、owner cancellation；取一次 registry snapshot；按 record.kind/version resolve definition，必要时 migrate；将 pending/waiting 改 running，并在串行线登记 Invocation（taskId/conversationId/AbortController/context/done）。**commit 成功后**才 `#start` 异步执行。reserve 失败会移除临时 invocation 并失败 Session。

`#start:1301–1315 → #run:1318–1341 → #step:1408–1434 → #decide:1344–1383 → definition.phases[checkpoint.phase]`。每一 phase 前在 Session 线上重验 task 状态。run invocation 自己持 AbortController；phase 返回后必须有 durable checkpoint 变化、waiting 或 terminal，否则 faulted。新 phase 会刷新 registry snapshot 和清除 agent cache；运行中的一次 handler 不会热替换到另一段函数。runtime.hooks.each（scheduler:1601–1615）按 phase agent 选中扩展的 task-specific handlers 顺序调用；一般 hook 异常被报告后继续，只有 invocation 已 abort 时重抛。beforeTool 在自己的 wrapper 内把异常转换为 block，因此不是所有 hook 出错都会 fault task。

## 3. prepare/request：真正提交给模型的内容如何得到

### 3.1 AgentDoc、Registry、PromptInput

`GenerationTask.prepare`（generation:129–195）调用 `runtime.agent`。runtime（scheduler:1590–1641）按 phase 懒缓存 agent；Harness.resolveAgent（harness:219–227）读取 committed AgentDoc，对当前 phase registry snapshot 和实时 settings 执行 `resolveAgent`（agent:184–247）。

解析次序有执行含义：选择 extensions → 按扩展顺序合并 tool name/section key（后者覆盖前者）→ wraps → tools enable filter → callers=model/tools → modelTools/deferred filter → instructions section。`agent.tools` 是模型可见集合，`agent.callable` 是工具可嵌套调用集合，不是同一权限面；缺失扩展名字被略过，wrapper 抛错/改名会报告并删除目标（agent:254–314）。

`runtime.context` 从 committed entries 派生 ContextView（context:25–108、140–179）：Session 线捕获 head/tail，线外扫描 immutable entries；head marker 确定活动范围，最新 edit 对 target 做 omit/replace；不把 error/aborted/deferred assistant 送回模型（context:227–233）。首个 baseline system 可移到开头（208–224），tool results 在相邻 assistant 之间按 tool-call 顺序重排，缺失项合成错误结果（295–333）。因此 DB append 顺序不等于最终 Message[] 顺序。beforeRequest 可以临时替换发送消息，但工具 offered 检查仍用 request 保存的原 committed view.messages（generation:220、582–584），不是 hook 返回的新数组；宿主若在 hook 中改 tool declarations，应注意这个边界。

`runtime.env → Harness.buildEnv`（harness:230–235）读当前 AgentDoc.cwd，调用宿主 factory；prepare 中 env 构建错误报告后仍可 render（abort 则抛出）。构造 `PromptInput={conversationId,agent,env,shown,read:runtime}`；`renderSections`（prompt:25–47）await 每个 render，tag 默认包 `<key>…</key>`，undefined 省略，render 错误保留已显示旧文本。

`planSystemEntries`（prompt:64–91）比较 desired 与 replaySections，生成增删 patch；顺序改变先删除再重加；head 后新 baseline 会 omit 被保留的旧 pi.system。tool declaration 变化附着在最后 system entry 的 toolsAdded/toolsRemoved（prompt:99–120），**没有把 execute 函数交给 provider**。

prepare 最后一个 runtime.commit 原子追加 pi.system entries，并持久化 request checkpoint：model ref、thinkingLevel、streamOptions、cutoff、attempt。blocking compaction 则先创建 generation-owned compaction，waiting/allSettled，再回 prepare；background compaction 不挡请求。`runtime.commit → #gated`（scheduler:1787–1809）在 Session 线上重验 invocation 未结束、非 closing、task running、无 durable abort mark，再运行 callback，并 `#commitState` 同批更新 task。这样取消后迟到的结果不能正常落盘。

### 3.2 request → model adapter → HTTP/SSE

`generation.request:196–222` 先 commit：把上次遗留 partial 转成 aborted AssistantEntry，设置 live.generation.attempt；按 pinned model ref 找 model，重建截至 cutoff 的 view；运行 beforeRequest hooks，可替换本次 messages，但不改已存 transcript。options 带 runtime.signal、持久 ProviderDoc.sessionId（provider:26–38）、reasoning 和 pinned streamOptions。

关键实际调用（generation:431）：

```ts
const events = runtime.models.streamSimple(model, { messages: [...messages] }, options);
```

主线由 faux 接收；真实网络链来自官方 16 示例，不能声称 26 发了 OpenAI 请求：

1. `16:27–38` 注册 `openaiProvider()`；`A/src/providers/openai.ts:10–35` 给出 openai ID、API base URL、env API-key auth、model catalog、openAIResponsesApi。
2. `A/src/models.ts:907–914` `Models.streamSimple` normalizeContext，lazyStream 中 requireChatProvider、await applyAuth，把 model+credential/header/options 交 provider.streamSimple。createProvider API dispatch（models:1128–1157）选对应 stream implementation。
3. provider 使用 `A/src/api/openai-responses.lazy.ts:4` 的 lazyApi 加载实际模块，再进入 `A/src/api/openai-responses.ts:267–286` streamSimple 合并基础 options、clamp reasoning，调用 stream（147 起）。stream resolveTranscript；createClient；buildParams（331–407）将 Message[] 经 convertResponsesMessages 变 Responses input，工具经 convertResponsesTools 变 tools；载荷含 model、input、stream:true、store:false、cache key、max_output_tokens/temperature/reasoning 等有条件字段。
4. `openai-responses:204–221` 可运行 onPayload，随后 `retryProviderRequest(() => client.responses.create(params,{signal,timeout,maxRetries:0}).withResponse())`。SDK retries 显式关掉，外层 request helper 可以重试，这与 Harness 的 durable retry phase 是两层机制。
5. `openai-responses:223 → openai-responses-shared:458` 消费 OpenAI SSE：output_text.delta（660 起）追加 text、function_call_arguments.delta/done（680 起）解析工具参数，转换为统一 AssistantMessageEventStream partial/events；最终 done/error 及 usage 回到 Harness。函数调用不是 SSE 到工具的直接 callback，必须先成为 AssistantMessage 再由 classify 持久化并创建 ToolTask。
6. provider catch（openai-responses:242–261）清掉 parser 临时字段，规范化 error/aborted stopReason，push error event/end。Harness `streamResponse:381–446` for-await 事件，忽略 done/error/空 partial，合并并最多每 partialIntervalMs 提交一次 copied partial 到 LiveDoc；finally 清 timer、await 在途 commit，随后才返回 events.result。

这里的 ctx 有三种，不能混为一个对象：Chord Context 承载 abort/lifetime；ContextView 是持久 transcript 的派生视图；pi-ai `{messages}` 是 provider 输入。ToolExecutionApi 又是另外一个仅该 invocation 有效的能力对象。

### 3.3 纯回答的 final settlement 与 stdout

`classify`（generation:448–535）检查 signal，再 afterResponse；stop/length/无 calls 的 toolUse → `answer`（542–567）。onYield 可以给 continuation；answer 的一个 commit 内 appendAssistant+UsageDoc、apply final boundary、endRun、settle inputs `{status:done,answer:entry.id}`、task terminal/completed。若 continuation 且没有选中用户项/reset，则追加 UserEntry、handOver 到新 generation，**原 submission 仍未完成**。如有用户项，先结束旧 inputs，再 startRun 新 inputs。

`endRun`（live:138–147）只有持有 run.taskId 的任务能 settle 该 run.inputs，随后清 generation/tools/nestedTools。Submissions.#observe（submissions:115–120）收到已持久化的 terminal receipt 才 resolve waiter；wait（87–100）在线上 check+register，避免检查到注册之间漏一次 settlement。

真实 16 的回显闭环：`harness.watchDoc(LiveDoc)` → Session.#attachDocument（session:785–819）注册 document incarnation commit listener → CommittedWatch.advance（observation:226–238）入队 exact frame → queueMicrotask/drain（240–276）串行 await listener → `16:47–50` 查 generation.message text → printText → process.stdout.write。结束后 `poem.wait` 返回，stop watch，再从 settled.answer 读取最终 AssistantEntry 补齐最后未被 throttle 提交的文字（16:53–67）。所以 receipt done 不等于每个 partial 都已显示；宿主明确补尾。

## 4. 主线的工具回环：faux 的 pwd 确实落到 Node spawn

继续 26 的同一条输入，前述 Models 派发走 faux，不走 OpenAI；返回的 AssistantMessage 含 bash call 和 stopReason=toolUse。

1. `classify → startToolRound`（generation:574–620）：取**请求 cutoff 的 committed messages**里的 getCurrentTools 得 offered names，而非相信响应中的工具名；再读取 phase agent.tools 和当前 toolExecution。未 offered 的 call 直接写 tool_unavailable result，无 ToolTask；parallel 默认同时建 task，如 settings sequential 或某个工具 executionMode=sequential，则第一项现在创建，其余 callId 存 pending。
2. 同一 commit append tool-calling AssistantEntry+usage，创建 `ToolTask({kind:"model",assistant:entryId,callId})`，ownership `{kind:"task",taskId:generationId}`，设置 LiveDoc.tools slots；generation checkpoint 改 tools，state waiting/on/tool IDs/policy allSettled。它没有在当前 JS 栈直接 execute tool。
3. commit publication→scheduler reserve 该 pi.tool→call handler（tool:123–167）。readCall 从 AssistantEntry 找 callId；resolveTool 从该 phase 的 agent.tools 找实现（tool:203–225）。prepareArguments 修复、validateToolArguments 校验/强制类型（232–247）；beforeTool hooks 串行可改 arguments 或 block，抛错也视为 block；再验证修改后的参数。
4. 执行前 await runtime.commit：slot running，checkpoint `{phase:"execute",arguments:strictJson,replay:tool.replay??"unsafe"}`（tool:154–165）。然后仍在同一 call handler 内 `run`，不是正常调度再次进入 execute phase。execute phase 是恢复入口，这个区别决定 beforeTool 会不会重跑。
5. `run`（tool:263–429）建立受 lifetime 约束的 API：output buffer/diagnostic/details/progress、commit/memo、createTask、conversation、executeTool；runtime.env 读取**这次工具执行时** cwd；await `tool.execute(args,{...api,env},context)`。env 构建或 execute 抛错且非 cancellation，会变 tool_error、task failed；isError=true 的正常返回仍是 task completed。
6. 26 的实现是 `createBashTool.execute`（tools/bash:155–167）：validate timeout → prepareExecution（66–82）从 requireEnv(api).cwd 取得 workspace → runCommand（89–138）await env.exec(command,{cwd,env,inheritEnv,onOutput,spill,window},context)。没有 replay:safe 声明，因此默认 unsafe。
7. `NodeExecutionEnv.exec`（env/node:652–690）把 string 交配置 shell，argv 数组则直接启动；检查 cwd；`node:803–817` 调 Node child_process.spawn(program,args,{cwd,detached,env,stdio})。stdout/stderr 各用 StreamDecoder，data listener（839–857）→emit→options.onOutput→api.output；超过阈值写 spill temp file，backpressure 暂停 streams。abort/timeout 路径（705–710、821–833）killProcessTree；等待子进程、output/spill 清理再返回 Result（859 起）。这是实际 OS side effect 的边界，事务不能与 shell 命令构成原子提交。
8. `runCommand` 把非零 exit 变 isError+exit_code diagnostic，timeout/spawn failure throw；返回 structuredOutput 包 retained tail、exitCode、spillPath。ToolTask 的 finalResult（tool:491–549）汇总 buffer/output/details/diagnostics，运行 afterTool（可改最终结果），截断并验证 structured output。模型只读 output+rendered diagnostics；nested 调用者才读 structuredOutput。
9. `settle`（tool:583–643）先 abort/join 遗留 owned nested calls；一个 runtime commit 内 `appendToolResult`（tool:830–854）生成 role=toolResult、toolCallId/name、content/isError、usage/duration，追加 pi.tool-result、usage、slot done/entry、task terminal。它是模型 transcript entry 与 task outcome 一起发布，而非 execute 返回时直接通知模型。
10. scheduler 看到 ToolTask terminal→解除 generation waiting；generation.tools（generation:245–263）串行情况下再启动下一项；全部结束 → `finishToolRound:626–682`。先 runtime.outcomes，按 slot 收集 result entry IDs，afterTools，再同一 commit apply postTools boundary；正常路径清 slots，将用户 steer ids 加入 run.inputs，createGeneration + handOver。旧 generation terminal/completed，但 submission 仍由新 generation 持有，未结束。
11. 新 generation 从 prepare 再走一遍，context 把 toolResult 放到对应 assistant call 后面；26 的下一 faux response 是 `Done.`，于是进入第 3.3 节 answer/endRun/submission settlement。26 的 wait 返回后 `lastBashOutput`（26:65–70）scan entries，找 ToolResultEntry.model[0].content text，`console.log("bash ran in:",…)`（73）才是该宿主最后可见输出。之后 configure cwd=workspace/app、parallelTools=false，再 submit `And now?` 重走同一链，第二个 pwd 的 cwd 来自更新后的 env factory。

代码钉住 side-effect 前的 durable intent：

```ts
const intent = { phase: "execute", arguments: final, replay: tool.replay ?? "unsafe" } as const;
return { status: "running", checkpoint: intent };
// await commit 后，同一个 call handler：
await run(runtime, task.input, call, tool, final, context);
```

`D/src/harness/tool.ts:163–166`。因此 exactly-once shell execution 不是这里承诺的语义。

## 5. 子任务、子会话和用户消息如何插入，而不绕过主循环

### 5.1 有真实调用方的 foreground subagent 完整支线

官方 [`22-subagent-foreground.ts:39–136`](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/22-subagent-foreground.ts#L39-L136) 是另一宿主实例：输入 `Use the subagent tool to find three prime numbers, then tell me what it said.`；有 key 用 OpenAI，否则 faux scripted parent→child→parent。不能把它说成 26 自带的 subagent。

父输入 submit→generation→toolUse subagent→ToolTask 的前半链不变。区别在工具 execute：

- `22:52–61` api.commit 先 scan ownerTaskId 是否已有 child；否则 tx.createConversation(ownership=当前 ToolTask)，创建 hook 从 owner conversation 的 AgentDoc 拷贝配置（agent:165–172），再移除 Subagent 扩展避免递归委派。child conversation ownership 与 child task ownership 是两种节点；task-owned task 不可 background、必须在 owner conversation（transaction:391–402），task-owned conversation 则可有自己的 transcript。
- await api.details({conversationId:child}) 使父 LiveDoc tool slot 有 child id；再 api.conversation 获取 invocation-bound handle（harness:408–440）。每次 handle 操作和 returned Submission.wait 都 check binding 并绑定 invocation signal，invocation 结束就拒绝；已 admission 的 work 仍 durable。
- `22:66–70` 子 handle.submit({type:input,content:args.task,requestId:`subagent:${api.taskId}`})→相同 Submissions/Session/scheduler/generation 链，child 完成 receipt 后读取其 AssistantEntry 文本，作为父 tool output 返回；父 pi.tool-result commit→父下一 generation→父最终回答→原输入 done。
- replay:safe 配合 owner scan + requestId 防重，保证恢复时重接同一 child/receipt；不是单凭 safe 字符串就有幂等性。
- 观察回流：宿主 attach(root)→watchEvents（events:166–214）通过 ConversationViews.attach 在线上取得 snapshot 和注册 publication callback；`view.advance:196–247` 将 document ops / entry writes 变新的 view，events.translate 转 message/tool/turn events，CommittedWatch 异步交给宿主。`22:117–127` 收到 tool_execution_update.details.conversationId 才 attach child，子事件缩进打印；message_end 打印 assistant 文本，tool_execution_start 打印工具参数。最后 submission.wait+waitForIdle，再一个 event-loop tick 让最后 callback 打印，才 close。

### 5.2 nested tool 和任意 child task

这是工具 API 能力，不是 26 的 pwd 实际走到的分支。`api.executeTool`（tool:360–387）创建 stable key（默认调用序号，显式 key 检查）、commit madeNested memo → `startNestedCall`（tool:673–732）在同一 tx 创建 task-owned pi.tool、NestedCallDoc、live nested slot；相同 key 必须同 tool/arguments 才复用。await task settlement，然后从 caller-scoped NestedCallDoc 取 result；scheduler fault/orphan 没存结果则合成 fallback diagnostic。nested 的 control 不应用到模型轮，也不直接追加 transcript ToolResultEntry；其输出可由父工具转成模型 output。

`api.createTask`（tool:340–352）委托 tx.createTask；unsafe caller 的 task-owned child 默认 abandonOnRestart。scheduler `#commitState:1453–1471` 把有普通 owned live work 的 terminal candidate 暂存为 completing，`#finalize:644–676` 在孩子结束后终结；失败/abort 的 cancellation intent 沿 ownership 树下传，abort handler 底向上执行。不能把父 promise 返回等同于所有 owned work 已终止。

用户消息插入有三处明确机制：外部 submit → Inbox 边界；onYield.continue → UserEntry + handOver；tool control.handoff → ResetEntry `{head:"self",model:[user]}`。三者 owner、receipt 和 head 语义不同。afterResponse/beforeRequest 本身不是通用“插入消息队列”。

## 6. 忙时再输入、withdraw、abort 的连续时序

官方 [`20-inbox.ts:12–72`](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/20-inbox.ts#L12-L72) 提供实际程序化调用方：held faux response 保持 first busy，followUpMode=all，依次输入 `First question`、`A follow-up`、`A steer`、display-only note、`Never mind`，最后 reject 输入 `Now or never`。

1. first submit 原子放 pi.user、placed receipt、run task，模型等待 held。
2. 后续 submit 进入 submissions:198–225 busy 分支：普通 input 默认为 followUp，显式 steer 为 steer；JSON content 和 receipt id 进入 InboxDoc，receipt queued。whenBusy=reject 在创建 receipt 前抛 ConversationBusy。
3. display-only note 是只有 kind/data 的 write，**实际实现会立即 append+done**（submissions:189–197），除非前方已有 queued reset。20 示例尾部注释把 note 描述成 final boundary 才放，和该 SHA 实现不符；应以实现为准，不能照抄注释。
4. `withdrawn.abort()` → Submissions.abort（103–116）在 commit 中把 queued receipt 改 unanswered/aborted 并 removeInboxItem。已 placed 只返回 already_placed，不能用 receipt.abort 停掉正在回答它的 generation。
5. release() 让 first response 完成 → answer 的 final transaction；prepareBoundary 先读 head/inbox，再 applyBoundary（inbox:69–112）：所有 writes 先放，再按原 inbox 顺序放选中的 steers/followUps；默认各一项，followUpMode=all 选所有 followups。first 的 receipt done；新输入一起 startRun，第二 faux response 后相关 receipts 一起 done。
6. 若 busy 时正在 tool round，工具全部结束才 apply postTools：选 steers，followUps 留到 final；queued reset 使 postTools 升级 final，旧 run inputs unanswered/reset；stale head write 则 unanswered/stale。新消息不任意插入正在发送的请求，也不会取消该网络请求后即时重发。

显式停止整个会话是另一条链：Conversation.abort（harness:152–155）resume→scheduler.abortConversation（396–412），同一 commit 遍历 ownership scope、withdraw queued inputs（保留 writes）、写各 live non-background task abortRequested；publication 的 scheduler.#observe（447–450）才 abort 对应 run invocation controller。before phase/commit gate 又会检查 durable mark，避免信号 race。provider signal 或 env child kill 结束在途操作；owned children 先 terminal，fresh abort invocation 执行 GenerationTask.abort（generation:265–293）：poll 时尝试 cancelDeferred、补未启动工具 aborted results、convert partial、endRun unanswered/aborted、task terminal。abortConversation await scope idle；background:true 才跨 background 边界并等 reached tasks。默认 abort 和 idle 都不等同于“所有 background work 都没了”。

取消 caller 的 `.wait(context)` 只撤销等待者，取消宿主 close 则 signal/join invocations 而不写 abort outcome；这两者都不应被 UI 当作持久会话 abort。

## 7. 重启不是重新 submit：从存储 checkpoint 接回原 run

### 7.1 主线/恢复示例的证据边界

26/16 使用 MemoryStorage，进程消失后数据消失。31 使用同一路径 SQLite，但其 first run 已全部完成，重开只演示持久 agent 名称和重新安装代码。13-recovery（`D/test/examples/13-recovery.ts:20–90`）确实关闭未完成 ticker，再打开同一 SQLite、waitForTask 自动 resume，但该 task 是 example.ticker，**不是模型 generation**；memo 在 effect 前写只能避免重复打印，也可能 crash 后尚未打印却有 memo，不能泛化成 exactly-once side effect。

未完成 generation/tool 的更细恢复边界由实现和静态测试资产证实：`harness-generation-recovery.test.ts:41–286`、`harness-tools-recovery.test.ts:109–400`。本次未执行这些测试，下面是静态行为推导，不是测试通过声明。

### 7.2 连续时序

1. request checkpoint 已持久化，stream partial 可能已有 LiveDoc commit；宿主 close → Session close listeners 关闭 watchers/waiters、scheduler seal；Harness.beforeClose（harness:337–339）→scheduler.join（327–330）abort controllers、await invocations；不把所有 tasks 写成 aborted。真实 crash 则没有这段 orderly cleanup，只有最后 commit 边界可依赖。
2. 新宿主自行重建 Models、Registry、env/settings，打开**同一个存储**→Harness.open→scheduler.open：running→pending，保留 checkpoint/memos/LiveDoc/receipts；waiting/completing 重新索引。AgentDoc 存的 names 此时重新绑定当前进程 code，代码函数不在数据库。
3. 此时 paused。宿主 `harness.submission(existingId).wait()`、`waitForTask` 或 resume 才 dispatch；不要再次 submit 无 requestId 的同一句话，否则会新增输入。根会话已存在，root 的初始化参数不重置配置。
4. reserve/phase 根据 checkpoint 恢复：
   - prepare：重新 render/prep；上次未提交的 prompt 不存在。
   - request：不重新 prepare；使用 pinned model/stream options/cutoff；convert committed partial 为 aborted entry，然后**重发**原 request。远端可能已经处理过第一次请求，provider session ID 是缓存/身份键，不是请求幂等保证。beforeRequest 会重新执行。
   - retry：保留 until/attempt，runtime.sleep 等剩余时间，再 prepare；不因重启归零重试预算。
   - poll：保留 DeferredHandle/pollAt，sleep 后 Models.fetchDeferred；不重新发起原 request。deferred 再返回则 pollAt 严格增大（generation:460–483）。缺 provider fetchDeferred 能力由 Models 报错；poll cancel 则由对应 provider 支持决定。官方16普通 OpenAI stream 不是 deferred 的现场示范。
   - tools：已完成子任务 outcome 保留；waiting 针对未终结 IDs，sequential pending calls 继续；finishToolRound 事务若未提交可重跑，不能因旧 generation terminal 就提前结束 submission。
5. ToolTask.call checkpoint 表示还没 intent，恢复会重新 resolve/prepare/validate/beforeTool。execute checkpoint 则仅**存储 replay=safe 且当前实现 replay=safe**才 clear progress 后 run，使用已保存 final arguments，不再 beforeTool；否则写 interrupted 错误结果+failed outcome（tool:168–185），接着 generation 仍可把错误交模型继续。26 的 bash 属 unsafe，不能自动再执行 pwd 以外任意 command。
6. abandonOnRestart tasks 先被标 restart abort；缺 definition 的 restart cleanup 等重新安装；普通缺 definition/version 太旧/migration_failed 的 task 显示 blocked，registry.install→subscribe→kick 可以解阻。用户明确 abort 不可恢复定义任务、且孩子已结束时可 orphan；scheduler fault/orphan 对 generation 经 settleSchedulerOutcome 清 run/settle unanswered，对 tool 清 slot，由 context 合成 missing tool result（live:239–268）。
7. 恢复后的最终 AssistantEntry、UsageDoc、receipt done 与 task outcome 仍使用同一 commit/publication 路径；新 watch 先获取 committed snapshot 再订阅，没有重新广播所有历史 token 的保证。宿主据 receipt.answer 读最终值；必须明确区分“重接状态视图”和“重放原始网络流”。

## 8. 分支清单：按完整链所在位置列出实际出口

此清单补足连续时序，不替代上面的 caller→callee 追踪。

| 分支位置 | 实际条件与结果 | 固定 SHA 证据 |
|---|---|---|
| open | caller 已取消；缺 builtin；openTasks 失败时 close/rethrow | harness:444–470 |
| root | 已存在直接复用；新 root/independent/fork 分别创建，fork agent 按 asOf | harness:341–372；agent:165–172 |
| admission | requestId 同类型复用/异类型报错；custom pi.* input kind 拒绝 | submissions:151–180 |
| admission | display-only immediate；busy reject；steer/followUp/write queue；idle stale write | submissions:181–241 |
| storage | callback/draft assembly失败撤回；backend/adoption失败 poison Session；no writes不发 publication | session:692–778 |
| scheduler | waiting/owned live阻塞；owner cancellation；missing_task/task_too_old/migration_failed；热替换可接手或保留旧定义报告 | scheduler:1122–1237、1344–1383 |
| phase | handler throw→fault；正常返回无 durable progress→fault；terminal 有 owned work→completing | scheduler:1359–1370、1438–1471 |
| agent | extension选集/名称覆盖/wrap失败；model offered vs tools callable vs deferred | agent:184–314 |
| prompt/context | section异常保留旧值；head baseline；patch顺序变动；omit/replace；missing tool results合成 | prompt:25–158；context:140–233、295–333 |
| generation prepare | no_model；blocking/background threshold；compaction失败阻断或无有效cut跳过 | generation:129–195、330–377 |
| provider/classify | deferred poll；stop/length/空toolUse answer；有效toolUse；overflow单次compaction；retryable error backoff；不可重试 model_error | generation:448–535 |
| tools | offered不含直接错误；parallel/sequential；tool重新解析已不可用；参数修复/验证失败；beforeTool block/throw/改参 | generation:574–620；tool:123–166 |
| execution | output progress节流/截断/spill；env/execute throw failed；isError正常返回 completed；structuredOutput违约 model/nested不同处理 | tool:263–549；tools/bash:89–138 |
| tool round | addTools；全slot terminate；最后 handoff胜出；queued reset；postTools steer继续同run | generation:626–682 |
| final | onYield continuation优先条件；用户队列启动新run；原receipt done/aborted/model_error/reset等 | generation:542–567；live:138–147 |
| nested/child | stable key复用/参数冲突；owned task不得background；父结果completing等待孩子；failFast仅owned且禁止wait cycle | tool:340–387、666–719；scheduler:1453–1555 |
| abort/restart | receipt withdraw仅queued；conversation abort持久mark与树传播；close不写outcome；safe双重判定/unsafe interrupted | submissions:100–113；scheduler:327–412；tool:168–199 |
| observations | frame overflow用snapshot替换；listener error终止watch不回滚commit；cancel/stop/retire/session_failed | observation:193–285；events:166–214 |

## 9. 四条完整时序的读法

- **纯回答（16，真实 provider）**：程序字面量输入 → root.submit → admission tx(user+receipt+generation+run) → storage/adopt/publish → scheduler microtask/reserve → prepare(agent/sections/tools/context+request checkpoint) → request(beforeRequest+provider session) → Models/auth/OpenAI Responses HTTP/SSE → committed partial watch→stdout → classify/afterResponse/onYield → answer transaction → receipt waiter → final entry补尾→close。
- **工具回环（26，faux+真实 shell）**：`Where are we?` → 同 admission/prepare/request → faux bash call → assistant+tool child tasks+waiting commit → reserve pi.tool → validate/beforeTool → intent commit → env factory→Node spawn pwd→stdout→api.output→progress commit → afterTool/result/terminal commit → generation afterTools/postTools→新generation → faux Done → answer/receipt → scan ToolResultEntry→console.log。
- **忙时输入/取消（20与公共 abort API）**：held first request → later input queued/steer、display note immediate、reject分支 → queued receipt.abort 原子withdraw → first final boundary选用户并startRun → next response结算；若 conversation.abort，则 mark→signal→子任务清理→abort handler→unanswered→idle，不是再 submit 或简单 abort wait promise。
- **重启恢复（SQLite能力+静态恢复测试）**：已有 admission/request/intent commit → close/crash → 同storage新Harness+新registry/models → running→pending且paused → existing receipt.wait/resume →按checkpoint重发/轮询/等待工具/unsafe interrupted →正常后半链commit→watch snapshot/receipt.answer→最终结算。31已完成重开、13 ticker恢复与 generation恢复测试的证据强度各自标明，未混成一个虚构现场。

核心不变量是：用户输入的 receipt、运行控制 LiveDoc.run、阶段 checkpoint、可见 transcript 和外部 side effect 是不同层。Session 事务统一前四者的提交顺序；Scheduler 让 checkpoint 变成 invocation；provider/Node env 执行外部效果；最终通过 committed publication 回到 waiter 和宿主输出。每一次跨层都能指出谁拥有它、是否 await、在哪个 commit 才生效，才能解释忙时输入、取消和恢复为什么走不同出口。

## 固定 SHA 源码引用索引

下列链接对应正文缩写路径；点击进入关键调用范围，可在同文件继续查看其余已标行号。所有链接固定同一 SHA。

- [packages/durable/src/harness/harness.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/harness.ts#L93-L168)
- [packages/durable/src/harness/submissions.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/submissions.ts#L64-L241)
- [packages/durable/src/harness/scheduler.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/scheduler.ts#L1094-L1471)
- [packages/durable/src/harness/generation.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/generation.ts#L118-L715)
- [packages/durable/src/harness/agent.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/agent.ts#L165-L314)
- [packages/durable/src/harness/registry.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/registry.ts#L10-L114)
- [packages/durable/src/harness/prompt.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/prompt.ts#L25-L158)
- [packages/durable/src/harness/context.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/context.ts#L140-L333)
- [packages/durable/src/harness/provider.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/provider.ts#L12-L39)
- [packages/durable/src/harness/tool.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/tool.ts#L113-L200)
- [packages/durable/src/harness/inbox.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/inbox.ts#L52-L168)
- [packages/durable/src/harness/live.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/live.ts#L145-L268)
- [packages/durable/src/harness/view.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/view.ts#L86-L247)
- [packages/durable/src/harness/events.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/events.ts#L166-L214)
- [packages/durable/src/session/session.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/session/session.ts#L692-L819)
- [packages/durable/src/session/transaction.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/session/transaction.ts#L345-L456)
- [packages/durable/src/session/observation.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/session/observation.ts#L157-L285)
- [packages/durable/src/storage/memory.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/storage/memory.ts#L263-L310)
- [packages/durable/src/storage/sqlite/storage.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/storage/sqlite/storage.ts#L175-L225)
- [packages/durable/src/storage/sqlite/node.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/storage/sqlite/node.ts#L130-L158)
- [packages/durable/src/tools/index.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/tools/index.ts#L27-L39)
- [packages/durable/src/tools/bash.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/tools/bash.ts#L66-L168)
- [packages/durable/src/env/node.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/env/node.ts#L652-L900)
- [packages/ai/src/models.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/models.ts#L907-L957)
- [packages/ai/src/providers/openai.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/providers/openai.ts#L10-L35)
- [packages/ai/src/api/openai-responses.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/api/openai-responses.ts#L147-L286)
- [packages/ai/src/api/openai-responses-shared.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/api/openai-responses-shared.ts#L458-L740)
- [packages/durable/test/examples/13-recovery.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/13-recovery.ts#L20-L90)
- [packages/durable/test/harness-generation-recovery.test.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/harness-generation-recovery.test.ts#L41-L286)
- [packages/durable/test/harness-tools-recovery.test.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/harness-tools-recovery.test.ts#L109-L400)
- [packages/ai/src/api/openai-responses.lazy.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/ai/src/api/openai-responses.lazy.ts#L1-L4)
