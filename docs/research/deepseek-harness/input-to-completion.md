# DeepSeek Harness：从 Web 输入到完成的执行解剖

基线：`571902028a75c64c1d767f4ae5fd099485f0ddf0`。以下是固定源码的静态调用链，不是一次真实模型运行记录；没有安装、启动上游、发起模型请求或运行测试。例子中的文字/文件名用来固定数据流，不声称模型必然选该工具。主入口选择已实现的 Web 普通会话 composer，默认 `standard` preset、未设 `DSH_TOOLS_MODE` 且没有 scoped tool-mode 覆盖时的 native 工具模式；不把 automation-only ACP 当用户 UI。环境变量、用户设置和其他 preset 会改变装配，本篇逐项标出分叉。

阅读时区分四种完成：本地编辑器提交；Host 接受 inbox；某次模型 attempt/step/turn 完成；日志真正落盘。它们既不同步，也不是同一 Promise。

## 同一输入的身份与载荷变化

|位置|实际载荷|身份用途和owner|
|---|---|---|
|composer|draft string + DraftAttachmentId[] + queue/steer|SessionInputShell拥有attempt与当前编辑器；draft可继续变化|
|本地echo|pendingSubmissions{text,attachments,placement,requestId}|Client Session mint SessionRequestId，echo纯live|
|Remote参数|SessionPromptRequest{requestId,sessionId,mode,content,clientTimeZone}|requestId贯穿业务去重；SessionId寻址已有Session|
|HTTP envelope|client-request{rpcId,method,payload}|Connection独立mint RpcId并要求server echo；不是消息id|
|inbox|UserMessage{id,content,source:{kind:user,rpcId:requestId,...}}|message.id是队列occurrence；source.rpcId实际上装业务requestId|
|日志与surface|agent/inbox/spliced、user/message等SessionEvent{type,seq,time,data,surfaceOp?}|Session分配整数seq；splice非模型内容，user/message经surface进入模型|
|模型请求|GenerateOptions{provider,model,messages,tools,toolHistory,sessionId,signal,...}|prepared call绑定adapter/config；signal保持实时；messages是冻结快照|
|provider wire|Messages JSON{model,stream,messages,tools,input_schema,max_tokens,...}|tool_use.id由模型call带来；HTTP stream不是Session日志流|
|工具结果|ToolResultMessage{toolCallId,content,isError} + meta + sourceEventSeqs|call id配对模型工具；sourceEventSeqs配对日志事件；meta供UI|
|UI输出|assistant/live-chunk / durable assistant message / view nodes|attemptId+index+revision管live连续性；seq管日志；node key管呈现身份|

## 1. 输入前：这个可见会话的 owner 是怎么来的

用户从 workspace 新建/复用空会话，`WorkspaceNavigation.createInWorkspace` 调 `sessions.create(request)`（navigation.ts:198–245）；Client SessionManager 的 `create` 调 `remote.session.create(payload)`（manager.ts:508–523）。Host `SessionCommands.create` 先限制 workspaceId/cwd 二选一、解析 Workspace，然后 `await agents.createSession({cwd, agentPreset, reusable})`；成功后再 await `workspace.attachSession`，最终才返回 sessionId。Workspace attach 失败会明确说“Session 已创建但挂载失败”，不是假装整个创建回滚。[创建][create]

默认 preset 的真实来源是 `web-app/cordis.patch.yml:579–586` 的 registry default=`standard`；base 全局 tool-fs 在 Web patch:496–497 被禁用，`standard.patch.yml:27–28` 在 Agent scope 重新装入 tool-fs。因而 Web 的工具不是“base 装了就全局都有”。`ApiSessionAgents.composeAgent` resolve preset 后构造 setup：先 installSelection(agent)，再 `await presets.mount(agentCtx,resolvedId)`。[preset选择][compose] [standard装配][standard]

`ctx.agents.create/resume` 是 AgentRegistry→已注册 AgentFactory 的委托，不是 UI 直接 new。具体 AgentLoop 在 `setupAndPublish` 创建 ReactLoopAgent 及其 Cordis scope，await 上述 setup、提交 setupCommit、await 保存 unpublished suffix，之后才 `sessions.enter`、`agents.enter`、`sessions.announce`、await `agents.announce`。此处 Session 日志 owner、Agent identity 与插件 scope 一起发布；setup 未完成的 Agent 不应被普通路由看到。创建/恢复调用者 fiber、factory 和 Agent scope 都参与 teardown，不靠一个全局 Map 当生命周期管理器。[factory发布][factory]

冷会话不是每次 prompt 重建：`resolveAgent` 先查 live registry；否则以 sessionId→Promise Map 合并并发 resume。resume 先取 persistence write handle，再读日志，计算 interruptedTurnClosers，append 缺失 tool error/step-end/turn-end，构建 Session seed，重新运行 preset setup，最后发布。普通 Session API 拒绝 subagent-owned identity，不能靠 id 绕过 child manager 的 ownership。[冷恢复][resume] [恢复修复][repair]

## 2. 第一条普通文本：从真实按钮一直走进 inbox

假设用户在已经显示的空会话输入“请解释这个项目”，点击发送。

1. **React→输入 facade。** `InputBar.tsx:341` 在非空、未禁用、machine不忙、上传完成时调用 `keyboard.submit(primarySubmitMode,'click')`。Enter 的另一已实现入口是 editor/keymap 的 KEY_ENTER_COMMAND，经 view-binding 的 submit handler；两者汇入 `SessionInputShell.submit`，不是程序化 `ConversationService.send(text)`。facade 捕获本次 draft、mode、attachments 和 attempt；machine 派发异步 sink effect，普通发送脱离当前 editor，使用户能继续输入。命令认领是此处的分支，普通文字继续 defaultSink。[真实输入][input] [状态机][machine]
2. **facade→InputHub→Conversation。** `InputHub.shellFor` 在 retained Session binding 上构造一份 shell；defaultSink 闭包绑定该 session，最终 `conversation.sendSession(session,text,attachmentIds,mode,signal)`。引用 chip 会先经 serializeReference 变成模型文本；失败恢复的是该 detached attempt 的 draft，不覆盖后来新输入。没有 attachments 的纯文本也经过同一路径。[hub][hub] [facade异步发送][facade]
3. **Conversation→Client Session。** sendSession 首先 resolve draft attachments、核验 ready upload receipts，然后同步 `session.beginSubmission`，创建 requestId 和本地 echo；await nextPaint 让 echo 先画出来，再 Promise.all 序列化图片/receipt，构造 `PromptContentPart[]`（附件在前，非空 text 在后），await session.prompt。serialization 失败调用 submission.abandon；Host error 返回 error。附件资源额外等 retirement observed，而非仅看 RPC accepted。[发送数据转换][send]
4. **Client Session→连接层。** beginSubmission 的 pendingSubmissions 只在浏览器内；根据当前 running 和 mode 标为 transcript/queued/steering。prompt 发 `{requestId,sessionId,mode,content,clientTimeZone}`。普通 root 用 remote.session.prompt，child address 用 remote.subagents.prompt，后者显式拒绝 file parts。失败写 snapshot.promptError；成功将 blankBit 清除。此时并未等待模型回答。[Client admission][client]
5. **连接层→Host RPC→业务方法。** createWebConnectionRpc 自己另造 transport rpcId，把 typed call 编成 `{type:'client-request',rpcId,method:endpoint,payload}`，POST document-relative `${channel}/${endpoint}`。这个 rpcId 与用户消息 requestId 不是同一个 identity。响应必须是 server-response、rpcId 匹配；HTTP error 与业务 RemoteResult 分层。Host Connection rpcFetchHandler 验 envelope→调用 interceptor；Gateway 在 `/api` 安装 interceptor，将 endpoint/payload 转为 Remote invocation，校验精确参数和 descriptor，先 access 再 receiver lookup，解析参数并追加 cancellation signal，通过带 invocation 的 Cordis Service view `Reflect.apply` 到业务方法。不是直接把 JSON 任意字段当函数名执行。[HTTP客户端][rpc] [HTTP接收][rpc-host] [Gateway][gateway]
6. **@Remote prompt→admission→Agent。** `SessionController.prompt` 首先 throwIfAborted、验证内容非空/时区，构造 `MessageSource{kind:'user',rpcId:request.requestId,clientTimeZone?,principal?}`；`commands.prompt` await resolveAgent，然后以 requestId 去重；可选 image capability 检查、file receipt 解析、await attachments.admitPromptContent 把临时输入转成 durable引用，createUserMessage；await 后再次核对 registry 中仍是同一个 Agent。绑定 file receipts，在同步段调用 steer 或 followup，再 commit binding。返回 `{accepted:true}` 只说明入队，未等待 turn；images admission 在同 Agent 上串行，纯文本不走该 image chain。[Host prompt][host-prompt] [入队提交][admission]
7. **Agent→日志化 inbox→driver。** followup→send(next-turn,true)，steer→send(next-step,true)。`ReactLoopInbox.splice` 正规化位置并拒绝重复 pending id，`session.append('agent/inbox/spliced',...)` 后发 live通知；inbox 是 log projection，不是只在内存的普通数组。send 才 wakeDriver；idle 时建立 running phase、AbortController、activityDone，并在 `agents.withInitiator(this,()=>kick())` 中启动 Promise。RPC不 join 此 driver。已有 driver时只接受队列，maintenance/aborted activity 的 wake 会 latch。[Inbox][inbox] [wake][loop-send]

**关键取舍：** 乐观 echo 保障输入延迟，requestId 关联 Host admission 与浏览器 echo retirement；transport rpcId 只关联一次 RPC。日志化 inbox 支持重建，但 session.append 返回并不意味着 fsync，因此 accepted 不是可靠跨进程 exactly-once 承诺。

## 3. 第一模型请求：逐个 await，而不是“把聊天数组交给 LLM”

driver 先 append turn/start，再 `preStep('next-turn')`。claim 会先取全部 next-step，再取一个 next-turn；它通过新的 inbox splice 记录移除，发 inbox/claimed，然后 await systemPrompt.assemble。assembly完成后跑 agent/pre-step waterfall；终端处理把 context sections 投影成 runtime-context user message。checkpoint、compaction等插件在此 await，拒绝可返回 reject→blocked turn，不会调用模型。[turn与pre-step][turn]

进入 step 后 append step/start，执行 prepareRequest：以 Agent options 的 provider/model和同route明确持久 reasoning effort组成 seedConfig；await agent/request waterfall；要求 provider/model 非空；await llm.prepareCall。它绑定本次 adapter registration、model info、defaults与一次性 stream closure，而不是到真正 HTTP 才随意重新挑模型。NO_ADAPTER 只允许中间件可能服务未注册route的特殊退路，终端仍需adapter。[请求准备][prepare] [绑定adapter][llm-prepare]

接着刷新 runtime context，project systemPrompt；先 append system/message，再在 firstAttempt append claimed user/messages；重试不重复消费第一批用户输入。buildRequest canonicalize config/tools，按 initial/resume/change/series写 request/header；记录 request/context；工具schema增删额外写 developer/message(tool-addition/removal)。最后从 Session surface deriveMessages、冻结 message/array/header，附 toolHistory、sessionId和仍然实时的 AbortSignal。因此发往模型的输入可从日志还原，UI显示列表并不是模型历史的权威副本。[request构造][build]

### Context meter 在这条链的实际位置

TokenMeter构造时注册 tokenUsage/contextPressure/contextBreakdown projections；消费者首次 measure 时折叠日志，随后 session/event 仅对已有state eager sync。measure是O(surface)的route-aware计价：canonical request header相同、usage不低于完整heuristic anchor才复用provider usage，加signed surface delta，否则完整估算。它不是在 composer 按字符数决定能否发送。[meter][meter]

standard preset 在 compaction isolate 装 compaction-basic/tool-result-pruner。compaction-basic 的 agent/pre-step hook await pressure compact；agent/request-error 对context overflow修复并允许同step重建request。首次还没有routed header时pressure可能无可用预算；巨大新输入也不能由旧历史压缩绝对保证成功。摘要/replace交易和stale快照检查见 [context-and-compaction.md](context-and-compaction.md)，本篇仅跟它挡在哪次请求之前：当前Agent要等它完成，其他Agent不必等，不能写成同Agent后台边生成边压缩。

## 4. provider 端确实发出了什么，以及 chunk 如何回来

本支选择产品已配置可用的 DeepSeek provider，未假设没有账号配置也能调用。registerDeepSeekProvider在 `llm-deepseek/src/host.ts:55` 调 `ctx.llm.registerAdapter([provider],adapter)`；prepareCall绑定的是 DeepSeekAdapter.prepareCall 获取的 connection。provider id可来自API-key/account装配；pi-ai是另外分支，不把它们等同。

prepared.stream→LlmRuntime.streamWithRegistration→llm/stream middleware→adapterStream。session-checkpoint-policy 的 llm/stream listener 用 async generator先 await sessions.flush(session)，才构造downstream stream，失败则不发HTTP。这与“先记录request/header”合起来才给出请求前耐久屏障。[checkpoint][checkpoint]

adapterStream执行provider边界投影：普通files变execution-world handle text；不支持图片的route投影为文本；tool updates按model capability映射。它不修改Session原始记录。DeepSeekAdapter.request依次 prepareImages→resolveAuth→RequestFiles/prepareFileIds→serialize→prepareRequestExtensions，再 fetch `${messagesApiRoot(baseURL)}/messages`，POST JSON，`redirect:'error'`，`accept:text/event-stream`，auth和版本/beta headers。messagesApiRoot确保 `/v1` 不重复。本地consumer abort、调用signal和idle watchdog共管生命周期。[通用投影][projection] [实际HTTP][http]

serialize的真实映射包括：assistant tool-call→tool_use（arguments JSON→input）；tool result→user role里的tool_result（tool_use_id/is_error）；相邻同role合并；system updates按model的in-history能力放到preceding user之后；developer工具增删变tool_addition/tool_removal；tools.parameters→input_schema；reasoningEffort→thinking/output_config.effort；maxTokens→max_tokens。它校验重复call id、未知结果、缺失紧邻结果，非法历史直接失败。[wire转换][serialize]

fetch非2xx先读body、providerErrorDetail，可能经RequestFiles.retry做文件引用修复；否则LlmError携带HTTP事实。成功响应的ReadableStream经parseSse（处理SSE事件）→translate；content block start/delta/stop转block-start、text/reasoning/tool-call-delta、block-end，message stop才产生usage/finish和native replayState。`end_turn/stop_sequence`映射stop，tool_use映射tool-calls，max_tokens独立保留。Loop逐chunk for-await推给 AssistantStreamAttempt；每个live frame经agent/assistant-stream发出，此时尚无完整assistant/message日志。[SSE][sse] [stream转换][translate] [loop消费][step]

纯回答流正常结束后，live.settle用session.append('assistant/message',content/source/usage/stream,{surfaceOp:'append'})关联最终durable seq；无tool-call返回completed。先在 step 的 finally 中写 step/end；若当前已满足结束条件且 next-step 为空，再 await agent/turn-stopping serial hook。hook 返回后重新检查 next-step，只有仍为空才退出 step 循环，最后在 turn 的 finally 写 turn/end；否则继续下一 step。driver 随后回 idle 或继续下一 queued turn。[精确结算顺序](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/agent.ts#L356-L397)。`finish` chunk不是整个用户会话销毁，也不代表落盘完成。

## 5. 工具分支：模型要求 read README.md，确实读到文件再回模型

工具模式前提有实码：Web patch:32–38允许DSH_TOOLS_MODE覆盖，Tools Config/constructor（index.ts:812/855）默认native，standard未覆盖；PTC模式只有run_code可直接调用，直接read会在policy前被拒绝，不能套用本节direct read调用。

第二个连续例子从上文同一输入链进入，只把文本换为“读 README.md 再总结”。模型输出 `{type:'tool-call',id,name:'read',arguments:'{"file_path":"README.md"}'}`。以下追踪以这项输出实际出现为条件。

assistant/message先完整落入Session。executeToolCalls解析arguments（空串→{}，非法JSON保留raw供后续校验），从withInitiator获取exact Agent，形成ToolExecutionInput；按照 live executionMode分exclusive barrier或bounded rolling parallel pool。每项开始先append tool/call，再await scheduler.prepare；不同tool body可以重叠，但pre-policy、post-finalize及tool/result落日志按模型顺序。read注册isConcurrencySafe=true；安全分类在启动前重评估，不凭“读工具”名字猜并发。[scheduler][tools]

prepareExecution先查visible definition并捕获finalizer/projector，再detached/freeze args（即使arguments getter引起注册变化，也不能改变本次已捕获的finalizer），跑 tools/pre-execute waterfall；ask进入serviceAsk，deny/cancel/guard形成错误结果，不调用body。dispatch再跑tools/execute waterfall，其中checkpoint先flush工具调用日志；terminal dispatchToolBody临调用重新resolveExecution(name,agent,parent)，fuse取消信号，await tool.execute。注册失效或重载后不会盲用旧body；finalizer仍按启动时捕获的定义处理。[gate与runner][runner]

read定义来自standard preset的 tool-fs.apply→applyReadTool→ctx.tools.register(defineTool)。schema叫`read`，不是`read_file`。body parseReadArgs，await sessionResolveOptions取执行cwd，ctx.fs.resolve(rawPath,cwd)→stat，拒绝不存在/非regular file；small file调用fs.readText，大文件或size未知走streamText。Web base provider是fs-sandbox，继承LocalFileSystem且read未覆写，其读权限事实不能误写成shell内核隔离。[read注册/执行][read] [路径][read-target]

LocalFileSystem.readText→fsio.readWholeText→statRegularFile→readFileAbortable→Node `fs/promises.readFile(path,{signal})`；检查NUL样本、fatal UTF-8 decode。流式分支createReadStream+TextDecoder逐chunk解码；之后tool层buildWindow实施offset/limit/maxLineLength/maxBytes，形成 `{path,offset,lines:[{number,text}],totalLines}`，emit fs/observed(target,present version,exec)供后续mutation guard，再return。[真实文件IO][fsio]

ToolRegistry用output.render将结构结果变带path/type/content包络的model text；presentationMeta另外保存line window/lang。ordered finalize/postExecute→appendToolResult用同callId生成ToolResultMessage，并在tool/result记录meta与sourceEventSeqs:[callSeq]。额外contexts通过next-step inbox进入下一步；普通read不conclude turn，step返回null，所以第二step即使没有新用户输入仍执行。下一次deriveMessages含assistant tool-call和tool result，serialize变紧邻的tool_use/tool_result，新HTTP回答才读到文件内容。最终纯文本结束再走第4节turn-stopping/end。[结果落日志][tool-result]

同一tool/result也经第6节回到浏览器：read-row注册 `tool.call.toolview` key=`read`，ReadRow/read-family-row构造ReadCardModel，ToolRow:270渲染ReadBlock；持久meta使刷新后仍有行号卡片，异常/旧meta不合格式退generic。可视卡片不是模型输入，model文本和UI meta的ownership被有意分开。

## 6. 从Host回到用户屏幕，和旁边那条真正落盘链

浏览器Session.doOpen创建SessionEventStream，并open历史/follow；Host SessionHistory.follow在读取opening snapshot之前注册session/event与可选agent/assistant-stream监听，放Deque，再取snapshot与assistant baseline cut，yield snapshot后依序yield events/frames，避免读快照期间漏事件。durable seq要求连续；assistant frames另有revision/ordinal，不冒充日志cursor。[Host follow][follow]

Client transport先reconcile连续journal；Session.acceptEventChange的replace安装history/projections/baseline，append交assistantStream.acceptDurable，assistant-stream交acceptFrame。publishAssistantEntry收到settlement时eventSource.settleAssistant(attemptId,entry)替换临时展示，publish追加live event，rebaseline安排microtask restart，notifier发布更新。pending user echo由含同requestId的inbox/message观察退休，而不是收到RPC response就无条件删掉。[Client回流][ui-return]

成功stream的durable记录与临时显示并不是“谁先到就覆盖谁”：ClientAssistantStream.acceptDurable先暂存活跃attempt对应日志，acceptFrame的end核对eventType/seq后释放；成功assistant/message保留retainedAttempt到匹配step/end才retire，interrupted/assistant-attempt走立即settlement。缺pending/index或revision不连贯触发rebaseline。临时chunk变成assistant/live-chunk，展示排序用durableCursor与下个整数之间的分数seq；它不是持久SessionSeq，不能拿去当恢复cursor。[attempt对账][attempt]

实际组件接线是 UiConversation.binding(source)校验ISessions binding，new BoundConversation(owner.eventSource,new ConversationNodeAssembler(...))；BoundConversation订阅feed，append进入assembler.append，settle-assistant进入assembler.settleAssistant按attemptId移除临时matches并插入settlement。ui-chat.apply调用registerConversationNodes/registerChatNodeRenderers；assistantDefinition匹配step/start、assistant/live-chunk、assistant/message、llm/retry，按animation-frame合并delta、最终更新立即发布。注册的chat view用ChatSnapshotBuilder生成节点；ChatFlow→ChatNodeSeat→renderSlot('conversation.chat.node',{entryKey:routedNode.kind})，assistant-step的注册接收端是AssistantNodeView→AssistantMarkdown→text block的MarkdownText。至此文本真正出现在React UI，而不是停在“发了事件”。[feed装配][assembly] [assistant聚合][assistant-node] [组件注册][renderers] [显示文本][markdown]

运行按钮状态另有一条明确回程：Loop setPhase→agent/status→Host SessionController发api-session/status（index.ts:204–205）→Client remote.$on（client/index.ts:118–119）→SessionManager.handleSessionStatus→Session.handleRunning→snapshot通知。它是live状态；历史turn/end与当前Agent是否running不能当同一字段。

旁路持久化：Session.append分配seq、更新surface并发session/event，JSONL storage.install监听按session id找到writer，enqueueLive克隆event、启动bounded batch timer；drainBuffered以串行mutation chain批量persistContiguous，检查write ownership/连续seq。实际appendLines先编码JSONL/压缩批次，open(path,'a')，await writeFile、await handle.sync；失败尝试truncate回旧size再sync，失败batch留buffer，下一次flush可重试并显式失败。[存储队列][storage] [fsync][fsync]

因此UI可以在fsync前看见turn/end。请求前/tool body前的checkpoint会await drain+flush；正常最后回答的tail则依后台batch或handle.close收尾，不要把UI完成等同“最后turn/end已耐久化”。Agent dispose要先收driver/关闭scope、再close handle、最后detach registries；active root shutdown仍有上游文档明确的最终事件风险，不能用“有JSONL”推导任何故障都零丢失。

## 7. 第二输入、steer与取消：连续而非三个机制名

- **正在第一HTTP streaming时普通第二输入。** 再走第2节，得到独立requestId/echo。Host followup追加next-turn；当前stream继续。第一turn完成后turn看到pending，换AbortController、step=0，下一turn claim一个next-turn。两条普通输入不是合成一个无界批次。
- **同一时刻选择steer。** Host steer仅append next-step并wake，不调用abort。当前HTTP/tool先收尾，在下一preStep claim所有next-step，日志化后才进入新request。即使旧step已判断completed，next-step非空也使turn继续。因此Client prompt的“steer interrupts”注释应按“介入下一step”理解，不能当token级打断。[精确行为][loop-send]
- **点击Stop。** Client Session.cancel→remote.session.cancel→Host commands.cancel，要求exact live普通Agent，调用agent.cancel({kind:'user'},{keepInbox:true})。Loop只abort当前activity，保留待办；HTTP AbortSignal传至fetch；取消期间已收到的文本可settle为interrupted assistant/message，无可保留块则assistant/attempt；工具scheduler停止补充、drain已启动calls，为未启动calls补synthetic error。finally关step/turn，停止显示并不代表外部副作用回滚。取消后新waking输入被send强制归next-turn并latch，等旧activity收敛后才重启。[取消入口][cancel] [取消settlement][step]
- **取消RPC admission本身。** prompt的signal在入口检查，之后commands.prompt不把它当整个turn signal。浏览器停止等待HTTP不能自动推断Host没接收；accepted requestId去重/echo reconciliation解决的边界与AbortController控制turn的边界不同。

## 8. child消息插入这条主线的哪个位置

standard preset装tool-subagent/provider spawn/fork与tool-subagent-control。父模型tool call同样先走第5节gate/runner；manager持有activation、parent ownership与local child AgentHandle，child有独立Session/driver/request，不是共享父messages数组。

对已经建立的local continuable child，模型sendMessage(sender,targetId,content,signal)先要求sender是registry exact live实例。parent→child经过holdOwnership与childId lock：resident activation可直接submitAdmitted，不resident则coldResume，closing要等dispose再重试；入队delivery='steer'，所以重新汇入child的next-step→preStep→新request链。child→parent要求resident local activation和exact live direct parent，createAgentMessage后sendWaking(parent,...,'steer')，汇入父的同一inbox机制；只凭历史parentSession不能向失联父亲投递。[child入口][child] [实际投递][delivery]

sendMessage返回accepted message id，不等child答复。activation.result是另一个结果Promise，终态/partial error由manager收集，再通过工具结果或对应消息路径给父；dispose完成也不是result本身。若父已不存在，sendToParent报PARENT_UNAVAILABLE，没有durable离线parent mailbox。本篇详细跟踪local message投递和汇入loop；首次spawn/fork的seed/policy组合、外部一次性ACP provider独立流程见 [authority-and-subagents.md](authority-and-subagents.md)，不能从本地continuable推导外部也支持继续发消息。

## 9. 异常与恢复的连续序列

**模型故障**：adapter HTTP/parse错误→LlmRuntime终端failure chunk（middleware自身throw仍是throw）→loop settle assistant/attempt→await agent/request-error waterfall→retry action则同step重新prepare/config/header/surface并dispatch；没有retry则LlmError→ToolCallRecovery补遗漏results（如有）→step/end→turn/end{error}→UI durable错误与stream retirement。失败attempt的临时文本不随意当成功assistant history。pressure overflow的修复是该retry点的一名插件，普通transport retry是另一名；次数/等待由其policy，不是loop无条件重试。

**工具故障**：read不存在/UTF8失败→FsError→dispatchToolBody捕获为ToolExecutionResult.isError→post/finalize→有callId的tool/result→下一step模型可解释/改用路径。registry/scheduler基础设施故障则drain已起calls、step recovery补保守结果后向turn抛出；不能把所有错误都说成“模型会自动修好”。

**重连**：Client follow断开后以history snapshot/cursor/assistant baseline重建；durable seq gap触发修复/rebaseline。frame只在进程内，不能从日志重放逐token节奏；完整assistant/message/attempt才是终态依据。

**进程重启**：persistence读物理有效日志→AgentLoop.resume取write ownership→interruptedTurnClosers合成未闭合工具/step/turn→Session fold inbox/surface→重新mount preset→published Agent接受新的prompt。恢复不是续用崩溃HTTP socket或承诺重放已发生工具副作用；已claim但尚未形成model-visible user/message的边界尤其应按日志事实检查，不能给exactly-once标签。

## 10. 分支覆盖账本与静态测试

|遇到的分支|本篇覆盖|其余证据/界限|
|---|---|---|
|Web普通文本、click/Enter、local echo、RPC|详细跟踪|slash command认领/引用serializer只标入口，未逐命令展开|
|创建/空会话复用、live/cold resume、preset|详细跟踪发布和恢复|preset编辑/reload具体生命周期见 cordis-lifecycle-and-reload.md|
|标准DeepSeek Messages route|详细到POST/SSE与wire映射|账号认证刷新、Files retry每个分支、pi-ai providers未逐个展开|
|纯回答/tool回环/read文件|详细到Node readFile及最终日志|write/edit/shell/PTY/远程FS/MCP/PTC nested dispatch未逐工具展开|
|gate ask/deny/guard/checkpoint|详细到具体stage|审批UI/规则优先级/OS sandbox见 approval-and-sandbox.md|
|context计价/自动压缩/overflow retry|详细跟踪调用位置和等待|完整预算/快照提交专题见 context-and-compaction.md|
|queued第二输入/steer/Stop|详细连续时序|maintenance取消/队列edit/remove特殊交错未穷举|
|local child消息回主loop|详细投递|spawn/fork seed与外部ACP见 authority-and-subagents.md|
|follow snapshot/live/durable、JSONL fsync|详细跟踪|多peer remote授权/UI所有card、磁盘全部故障矩阵未穷举|

可复核的静态测试入口：`apps/web/tests/replay-round-trip.e2e.ts`（浏览器真实组合回放）、`apps/web/tests/new-session-refused.e2e.ts`（首发拒绝）、`apps/web/tests/bash-abort-row.e2e.ts`（取消展示）、`packages/api/session-controller/tests/agent.host.spec.ts`（resume并发/ownership）、`packages/core/agent-loop/tests/request-freeze.spec.ts`（冻结request与实时signal）、`packages/compaction/compaction-basic/tests/manual-compaction.spec.ts`（维护 admission）、`packages/fs/tool-fs/tests/`（read结果/边界）、`packages/llm/llm-deepseek/tests/`（wire/SSE/取消）。这里仅检查源码存在与断言范围，不报告执行通过。

主线呈现的核心取舍是：输入低延迟与durable acceptance分层；可信插件可扩展流程但必须显式next；请求由日志surface重建而非UI缓存；adapter准备绑定一次请求但tool body在执行时重查注册；工具执行可并行而结果严格按模型顺序；live token与durable assistant settlement分离；进程内明确owner加崩溃修复，而非冒充跨进程可靠消息系统。这些都在上述箭头上产生了可观察行为，不只是架构口号。

## 固定SHA源码锚点

[create]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/api/session-controller/src/commands.ts#L105-L149
[compose]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/api/session-controller/src/agent.ts#L387-L399
[standard]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/bundle/web-app/presets/standard.patch.yml#L1-L40
[factory]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/index.ts#L603-L662
[resume]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/api/session-controller/src/agent.ts#L213-L250
[repair]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/index.ts#L843-L925
[input]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/client/ui-conversation/src/client/skeleton/InputBar.tsx#L330-L345
[machine]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/client/ui-conversation/src/client/input/machine.ts#L128-L224
[hub]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/client/ui-conversation/src/client/input/hub.ts#L100-L140
[facade]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/client/ui-conversation/src/client/input/facade.ts#L680-L790
[send]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/client/ui-conversation/src/client/service.ts#L229-L289
[client]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/api/session-controller/src/client/sessions/session.ts#L228-L314
[rpc]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/client/connection/src/client/rpc.ts#L34-L78
[rpc-host]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/client/connection/src/rpc-host.ts#L306-L345
[gateway]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/api/gateway/src/index.ts#L754-L858
[host-prompt]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/api/session-controller/src/index.ts#L461-L485
[admission]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/api/session-controller/src/commands.ts#L319-L362
[inbox]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/inbox.ts#L103-L113
[loop-send]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/agent.ts#L154-L234
[turn]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/agent.ts#L267-L397
[prepare]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/agent.ts#L563-L612
[llm-prepare]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm/src/index.ts#L956-L1013
[build]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/agent.ts#L615-L703
[meter]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/token-meter/src/index.ts#L110-L190
[checkpoint]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/session/session-checkpoint-policy/src/index.ts#L29-L82
[projection]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm/src/index.ts#L1064-L1130
[http]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm-deepseek/src/adapter.ts#L50-L176
[serialize]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm-deepseek/src/serialize.ts#L57-L169
[sse]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm-deepseek/src/sse.ts#L1-L28
[translate]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/llm-deepseek/src/translate.ts#L90-L164
[step]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/agent.ts#L400-L559
[tools]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/tool-calls.ts#L60-L180
[runner]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/index.ts#L1497-L1667
[read]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/tool-fs/src/read.ts#L68-L209
[read-target]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/tool-fs/src/read-target.ts#L19-L34
[fsio]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/fs/fs-local/src/fsio.ts#L385-L518
[tool-result]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/tool-calls.ts#L269-L290
[follow]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/api/session-controller/src/history.ts#L120-L233
[ui-return]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/api/session-controller/src/client/sessions/session.ts#L615-L732
[storage]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/session/session-persistence-jsonl/src/storage.ts#L268-L325
[fsync]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/session/session-persistence-jsonl/src/index.ts#L1406-L1445
[cancel]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/api/session-controller/src/commands.ts#L493-L510
[child]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/manager.ts#L543-L573
[delivery]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/manager.ts#L1230-L1315
[attempt]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/api/session-controller/src/client/sessions/assistant-stream.ts#L100-L221
[assembly]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/client/ui-conversation/src/client/conversation/assembly.ts#L247-L265
[assistant-node]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/client/ui-chat/src/client/conversation-nodes/assistant.ts#L293-L373
[renderers]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/client/ui-chat/src/client/chat/register-node-renderers.ts#L45-L70
[markdown]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/client/ui-chat/src/client/chat/AssistantMarkdown.tsx#L70-L100
