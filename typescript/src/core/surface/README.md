# surface：从事实派生的只读视图

surface 在读取时从已提交记录和必要的本地活动摘要派生调用方可见的视图:活动与工具事实、流式预览、进度和用量聚合。它不自己追加持久事件,不拥有执行任务,也不等同于完整 transcript。

## 架构位置与职责边界

读取范围与授权由 [session](../../session/README.md) 的读取边界协调:已保存的模型/工具/结果事实是持久事实,delta 预览是本地临时事实;
- 一项读取可能在准备后失权,尚未写出的事件不能交付,而 session 终态不随之改变。
- 只拿到活动权限不代表能读取工具参数或附件正文,正文读取仍走独立 scope;
- 慢消费者超出有界队列时结束观察,不把缓冲内容当作必须补发的持久队列。

目录名 `surface` 是三层模型中的用户侧视图口径(即 arch_example 的 `core/surface`);历史文档中的 `projection` 名称不再使用。

扩展阅读:
- [arch_example/core/surface/README.md](../../../../arch_example/core/surface/README.md);
- 共同合同:[session-service](../../../../openspec/specs/session-service/spec.md)、[interactive-channel](../../../../openspec/specs/interactive-channel/spec.md)。

## 当前能力

- **完整响应纯投影**：
  - `responseView` 只从固定全物理 records/seq 内所选原 request.result 复制 `{sessionId,requestRef,commitSeq,model,text,stop,blocks}`，复用 `usageOwner` 核原归属；
  - 保留有序空块、相邻块和空 reasoning，每项均独立复制。
  - 非法引用、缺 request 或 absent/null result 为 response-not-found/404；
  - 已知 metadata/owner/model/result 损坏为 corrupt-session/503。
  - 预算、attempt、historySource 与当前模型目录不参与正文推导；
  - 不进行 I/O、授权或执行，公开 Session.response 已接原模型和冻结准备材料的当前读取资格。
- **原请求预算纯投影**：
  - `contextBudgetView` 接固定全物理 records/seq 与非空 opaque requestRef，只读取该 request 原 model、contextBudget 和 maxOutputTokens。
  - 复用 `usageScope.usageOwner` 核对原 input/main turn/child/调查/summary 归属，不聚合 attempts、不展开正文，不依赖当前模型或工具目录。
  - contextBudget 缺省/null、各字段缺省/null 为未知；
  - 已知 W/O 必须为正安全整数、E/H 为非负安全整数，原 O 与 basis O 同知必须一致，basis O 未知仅可用原 maxOutputTokens。
  - 四项全知时 remaining=max(0,W-E-O-H)，否则 null，不重估或补写。
  - Session 只以空 sources、无 model/tool 的当前 metadata read 包围投影；
  - `ContextBudgetView` 仅 type export。
- **输入进度纯投影**：
  - `inputView` 读取目标原 input、interactive 绑定的 canonical 主 turn 和普通 `runtime.drivingInputs`，终态与持久 blocked 优先，未绑定 queued 保持 accepted/queued，其余无本地驱动为 blocked。
  - 真实驱动时 interactive 为 conversation、workflow/loop 为 workflow；
  - generation 只按原直接 answer 的权威 attempt 或明确 completed result 区分 accepted/generating/validating，协议完成不等同业务完成。
  - 只克隆调用方选定的原 `workflow.progress` 为 details，支持 null/false/0；
  - 不读 input.content、消息正文或 checkpoint 私有材料。
  - 原版本与 interactive 原 node head 由 Session 提供；
  - 本函数不依赖 Session/Journal/时钟/授权，公开 find/list 已复用原版本捕获与当前材料资格，input watch 另项接线。
- **输入终态投影**:
  - `submissionView` 由 input 记录或 turn 记录得出 `Submission.wait()` 结果,五种投影各自保留原语义——`{status:'completed',output}` 带业务结果、`{status:'failed',code}` 带失败码、`{status:'cancelled'}` 不附业务正文、`{status:'blocked',code}` 表示授权无法确认的检查点(与 failed 区分)、`{status:'discarded',code}` 表示从未纳入任何 turn 的输入(没有回答,原因码来自前序停止或期限)。
  - `failed` 另在 `code` 旁发布记录保留的可选 `details`(独立克隆)与按 code 派生的 `retryable`;
  - 两者都没有时省略键,不改写成嵌套 `error`。
  - `completed`/`cancelled`/`blocked`/`discarded` 不带这两个字段:blocked 是检查点、discarded 是输入从未运行、cancelled 是决定。
- **session 摘要**:
  - `sessionView` 得出 `Session.view()` 最小摘要(sessionId/channel/kind/status/createdAt + `capabilities`);
  - interactive 的 kind 为 `interactive`。
  - interactive/workflow 另有 `branch:{branchId,head}|null` 与 `active`;
  - 它们只由 current branch 自己接纳的 inputs 和绑定的主 turns 派生,空分支为 `status:'open'`/`active:false`,无 current 时 `branch:null`。
  - generation/loop 不带这两个字段,loop 原有 `loop.active` 保持。
  - `capabilities` 对每一种 kind 都在,只声明由 kind 决定、与当前状态无关的开关(design-f9 六节):`{rewind: REWIND_KINDS.includes(kind)}`,interactive/workflow 为 true、generation/loop 为 false——**从未分叉过的 session 也声明 rewind**。
  - F8 起可附一个 `loop` 段(`LoopSection`:`status`/`active`/`rounds`/`anchorAt`/`intervalMs`/`nextAt`,停止或阻塞时另有 `stoppedAt`/`blocked`;首次接纳前停止省略锚点与时点),只有持有调度的 loop session 才附——其他 kind 的视图形状不变。
  - 该段只承载已提交的调度事实,不含轮内正文。
  - close-contract-gaps C 起可附 `implementation` 段(`ImplementationView`:`{boundHash, availableHash, compatible}`,compatible 即 bound==available),由 session 层传入;
  - 有绑定快照的 session 恒附,旧日志(无 binding 记录)不带该键,不虚构绑定。
- **turn 投影**:`turnView` 把 turn 记录投影为结果,running 返回 null(尚无结果),blocked 保留检查点语义;`completed` 的 `output` 为文本回答或 end 收束后的参数对象。interactive 输入的终态归 turn,于是同一个 `failed` 投影也由这里发布记录上的 `details` 与派生的 `retryable`。
- **公开历史分页**:
  - `messageView`/`messagePage` 从物理历史投影一页公开消息——前缀系统消息不返回,`index` 是物理身份,`turnId` 是产生该消息的 turn(前缀先于任何 turn 写入,故没有),`cursor` 是下一页的物理起点;
  - 消息只读、不可改序。
  - 已接纳 assistant 消息按原序保留其 text/reasoning `blocks`,与 `Session.response()` 同一完整正文,逐块独立复制;
  - 原消息没有 blocks 时不补伪造块。
  - tool 回执的公开字段集恒为 `{index, role, content, turnId, callRef, callId, name, isError}`:`callId` 由 `messageViews` 按物理顺序从同一快照里更早的 assistant `toolCalls` 取出,按 `callRef` 匹配已提交的 `id`;
  - 不用 `callRef` 顶替,读不到声明则为 corrupt-session,不在读取时编造。
  - 回执不带 `createdAt`/`requestId`。
  - 回执仍只呈现有界 content,不暴露存储的证据原值(证据只能经 artifact 引用与 `read_artifact` 受权分页读取)。
  - user/assistant 字段集不变;
  - assistant 消息按提交原样透传可选 `responseRef`(与 `Session.response()` 同一引用)与工具声明批 `toolCalls`(每项 `callRef`/`id`/`name`/`arguments` 与存储逐字段一致,整体独立复制;声明批未采用时 content 为空串),两者缺失时不输出键。
- **活动快照**
  - (F11-2,`sessionActivity`):固定 records、commitSeq 和本地普通运行摘要得到 `{sessionId, commitSeq, conversations, requests}`；
  - 仅存在合法预览时追加 `partials`，输入阶段留给后续 progress。
  - 真实 main、程序调查根与 child 各有 conversation 行：根 `parentConversationId:null/generation:0`，child 沿冻结 parent/generation，程序根额外给出真实不透明 `investigationRef`。
  - main 从已 included inputs 中选择开放主 turn，否则最近纳入的主 turn；
  - 没有 turn 为 idle/null，不把 child turn 当成主 turn。
  - 持久 completed/failed/cancelled 优先且 activity 为 idle，blocked 保留检查点状态并按实际活动展示；
  - 未终结 turn 仅在 `activeTurns` 中为 working，否则 blocked，活动按真实 model→tool→waiting，普通工具必须在 `activeToolCalls` 中，协调等待只检查 inline prepared 的 wait/mode 标记：observe 的 wait:true 和 message 的 ask 表示 waiting；
  - send 在持久 running 且本地实际 call 活跃时为 tool，缺少本地活动时为 waiting，活动 model 始终优先。
  - `modelCalls` 计当前 turn 全 purpose 的唯一 attempt，`toolCalls` 计同 turn 唯一 callRef，`lastEventAt` 只选原保存时间，无则 null。
  - `requests` 为 `{requestRef, origin, purpose, status, conversationId}`，直接请求归属 null；
  - 成功 attempt/已接纳 completed result 优先，原 owner 停止后未完成请求 cancelled，最高编号 failed/pending 决定其余状态，无 attempt 为 pending；
  - pending 仅在原 input/turn 未 completed/failed/cancelled/discarded 且请求在 `activeRequests` 中时为 running，否则 unknown；
  - request 状态沿用原 owner 收尾判据，预览投影不再使用它（见下）。
  - attempt 身份与混键裁决复用 [records](../../records/README.md)，summary 源链必须存在、无循环且冻结 owner 一致。
  - 恢复换根 id/turn 后仍从原 opening metadata 和冻结 child parent 核对旧 request 的真实 id，不拿 latest 根替代或制造历史 conversation 行。
  - loop 只显示 active 或最近已纳入一轮。
  - 可选第四参数按真实 conversationId 精确返回一行及其 requests，空串 400 invalid-activity-scope，不存在/历史/逻辑 key 为 404 conversation-not-found。
  - runtime `partials` 已由持有进程决定保留资格，本层只核原 attempt 身份（该 ref 最后一条 attempt 记录编号匹配）与提交身份绑定——runtime 显式携带且不匹配的 conversationId/turnId 丢弃，输出提交的 conversationId/turnId；
  - 不生产预览、不信任运行态状态覆盖，也不要求 pending/running、dispatch active 或 owner 未收尾（保留窗口的已收尾请求照常交付）。
  - 投影不读消息正文、模型 payload、工具参数或 artifact。
- **工具事实分页**
  - (`toolFacts(records, commitSeq, options)`):仅解释调用方已固定路径内的原归属，不读取 Session、Journal 或 artifact，不授权、不写入。
  - `options.scope` 必须有非空 `requestId`，且恰选真实 `conversationId` 或实际程序根 `investigationRef`；
  - 形状错误为 invalid-fact-scope/400，未知或跨输入目标为 investigation-forbidden/403。
  - interactive 从原 input.turnId→turn.requestId 取 canonical 输入，已 included 的共享 steer 读取同一树；
  - main 精确该 turn，child 沿冻结 parent 核对该原 turn/canonical 输入并保留自身 turn。
  - queued/discarded 不产生范围。
  - workflow/loop 只接受无 parent 程序根的实际 journal key，包含同原输入该逻辑根与冻结后代；
  - local key、child key、conversationId 都不能替代根引用。
  - 恢复换 root id/turn 后，旧 call 从冻结 request.owner、原 opening metadata 和 child.parent 还原真实 conversationId，不改标为 latest root。
  - 合法零 call 根返回空页，不能用过滤空页掩盖非法范围。
  返回 `{untilCommit, items, nextCursor:number|null}`；
- 偏移 cursor 默认0，limit 默认50、范围1–100，范围错误为 invalid-fact-range/400，按 callRef UTF-8 字节序稳定分页。
- 每项含 `{callRef,name,status,turnId,conversationId,investigationRef?,code?,details?,prepared?,evidence?}`;
- `details` 复制 call 上的非空对象,缺席、`null` 或 `{}` 省略,非对象为 corrupt-session；
- 程序页回显原 scope root。
- 仅在 call 为 succeeded、保存了合法 evidence，且同 conversation/turn/callRef/name 的原 assistant 声明与后续成功 tool 回执配对这三个条件同时满足时为 completed，TS 回执没有 provider id；
- 孤立 evidence 或未配对 succeeded 为 unknown，错配身份为 corrupt-session/503。
- running/dispatchStarted:false 为 not-executed，其余 running 仅当普通 runtime.activeToolCalls 列出实际 ref 时为 running，否则 unknown；
- result-unknown/stop-unknown 为 unknown，cancelled 独立呈现，普通 failed 与 not-executed 保留。
  prepared 的 null/缺失表示未 parse，不发布；
- 原 writer `serialize` 的规范 JSON 在8192字节内复制为 `{value}`，超界或 `forceRefs:true` 改为 `{ref:{callRef,field:'arguments',bytes,sha256}}`。
- 原 preparedRef marker 沿用地址。
- evidence 始终为引用，inline 原值仅用同一纯 serialize/digest 计算 UTF-8 地址；
- 不解析 rawArguments 或读取 artifact。
- 损坏 marker、digest、bytes 或不可序列化值均为 corrupt-session/503。
- 公共 opaque token、完整 page 字节预算、原 branch/fixed prefix 与 continuation 继承例外均由 Session 后续接线；
- 纯函数不新增继承策略。
- Session 可由 page.items 的 callRef 回到同一 records 的原 `call:<ref>` 做 producer 授权，`factScope.selectFactCalls` 也返回相同原 call 对象与真实 conversationId。
- **工具事件游标**
  - (`toolEventCursor(records, commitSeq, options?)`):固定 records 上的纯惰性工具 metadata 游标,每次 `next()` 才解释一项,空集或最后一项交付后 `remaining` 立即为 0,不预取下一项、不生成完整事件数组;
  - 不接 Session/watch、不授权、不读 artifact、不解析或序列化工具正文。
  - `ToolEvent` 恰为 `{type:'tool',sessionId,commitSeq,conversationId,turnId,callRef,name,status,startedAt,finishedAt,argsDigest}` 十一字段。
  - 范围复用 `activity.visibleTurnBindings` 得到的原 turn→canonical 输入/真实 CID 与 activity 同一 loop 可见轮,先全局核对 request/input/turn/child parent/恢复根绑定,再按真实 conversation 与调用方 scope 筛选——空筛选不会掩盖非法身份。
  - 无 `callRefs` 时按 records 中 `call:` 首插顺序;
  - 给出 refs 时按所给原序选现有 call、去重并忽略未知 ref,不合成删除事件。
  - 空串 `conversationId` 为 invalid-activity-scope/400,未知/历史/逻辑 conversation 同 activity 为 conversation-not-found/404,非法 callRefs 形状为 invalid-input/400。
  - 状态复用 facts 的声明/回执配对与实际活跃判据:succeeded 需 shallow 合法 evidence、原 assistant 声明与后续成功回执同 CID/turn/callRef/name/index,孤立 evidence 或未配对 succeeded 为 unknown,running 依 `dispatchStarted`/`activeToolCalls`,result-unknown/stop-unknown 为 unknown,cancelled 为 cancelled;
  - evidence 只核容器形状,不序列化或解引用正文。
  - `argsDigest` 优先原 `argsDigest`(严格64位小写 hex,非法为 corrupt-session/503),否则对已保存 `rawArguments` 字符串直接做 UTF-8 SHA-256;
  - writer 的 `argumentsRef`/`bytes` marker 形状与缺 raw/null 均为 null,不解析业务参数。
  - 时间只回显原保存的严格 ISO 值,缺省为 null、非法为 corrupt-session,不取时钟。
  - 通知32项预算、逐项授权和 watch 接线仍由 Session 后续交付。
- **用量聚合**
  - (F11-1,`usageView`):`{scope, snapshot, totals, byModel, byOrigin, byPurpose}`。
  - `totals` 为 `{attempts, incompleteAttempts, tokens, cache}`,`tokens` 的五个计量各为 `{observed, reportedAttempts, finalAttempts}`,`total` 只在 input/output 都最终已知时为二者之和,分项永不并入;
  - `cache` 给出 eligibleAttempts/eligibleInputTokens/hitTokens/hitRate/attemptCoverage/inputCoverage/nonReadInputTokens,未知缓存不稀释命中率,显式零命中是完整观测。
  - 空范围为已知零,有 attempt 但某字段从未上报时 `observed` 为 null——缺失保留未知,不补零。
  - 求和超出安全整数为 usage-overflow 503。
  - 同一 attempt 违反确认约束(最终分项大于最终总量、确认了没有值的字段、未知/负数/非整数计量)时**整次读**按 corrupt-session 拒绝:丢弃或标记该 attempt 都会悄悄改变调用方读到的总量。
  - `byModel`/`byOrigin`/`byPurpose` 把**同一批** attempt 分别按冻结 model、执行类 `origin`、采样角色 `purpose` 完整分区,每组沿用相同统计值,按 key 字节序升序;
  - 三个维度互不相加,各自求和等于 `totals`。
  - 三个维度的 key 都是请求冻结的原值(E3 写入面已落地,见 [core/model](../model/README.md)):model 不用 wire 响应名,origin/purpose 不从邻近记录猜——request 缺这些字段即整次读 corrupt-session,因为无法归因的 attempt 落不进任何分区。
  - attempt 身份按 `(requestRef, number)` 取自 journal 键:新键 `attempt:<ref>:<number>` 的序数必须与记录 `number` 一致(不符 → corrupt-session),旧无后缀键的序数只取记录值;
  - 同一 request 的多条 attempt 各自成为一行、各自聚合(重试不会覆盖第一条),同一身份的新旧键混存按 [records](../../records/README.md) 的裁决只计一次。
  - 范围由同一物理快照内的 input、主 turn、冻结 request.owner 和 child.parent 解析，`UsageQuery` 只接受 requestId 与须同时绑定它的 investigationRef；
  - 可选字段为 undefined 时视为省略，非空字符串按原字符精确定位（不 trim），空串或非法类型仍拒绝；
  - 未知参数为 invalid-usage-scope，未知输入/非实际程序调查根为 usage-scope-not-found。
  - 共享 turn 的已纳入 steer 成员包含该 turn 与 canonical owner 的监督后代，queued/discarded 返回空；
  - workflow/loop 按原 submissionId，调查仅接受真实无 parent 根的原 key，并含冻结父关系下的后代、summary 与发送方 ask。
  - 范围内直接选择唯一 attempt 集合，不追加 child 小计；
  - session 范围消费全部物理分支，rewind 不减账。

`views` 之外的投影只接收投影所需字段与一份固定记录快照,不反向依赖 session 记录类型,不做 I/O、不 await、不授权、不写。
- **记录层缺口**中两项状态不同:①冻结请求的执行归属**已由 E3 写入面闭合**——[core/model/request.ts](../model/README.md) 现随请求冻结 `origin`(执行类)、`purpose`(采样角色)与 `owner`(业务输入 `{submissionId, turnId?, conversationKey?}`),`usageView` 因此发布 `byOrigin`/`byPurpose` 双维分组(见上);
- `activity.requests` 同样读取冻结的 origin/purpose 与实际 conversationId。
- usage 的 owner 范围解析现由 `usageScope.ts` 在同一物理 records 上执行，实际计量请求的 input/turn/conversation 与 summaryFor 引用损坏整次返回 corrupt-session；
- 调查根的历史重建通过原开口消息身份 metadata 验证，不按 latest root id/turn 重绑旧消耗。
- ②attempt 记录的 `finalFields` 缺口**已由 A13 写入面闭合**:[core/model/attempt.ts](../model/README.md) 的成功 attempt 记录现在与 `usage` 同批持久协议确认的字段集合,本层仍只按合同读取该字段、绝不推断(`finalAttempts`/`total`/`incompleteAttempts`/`cache` 由此按实际确认生效;
- 没有确认的记录依旧读作未知,而非补零)。
- 读取边界 `checkedAttempt` 是本层唯一的 finalFields 形状判据:非数组、元素越出五字段集合、确认没有观测值的字段或违反跨字段约束,一律整次读 corrupt-session 503。

完整 transcript/export 仍为后续能力。
- Session 已接完整 response、context 数字预算、find/list 原输入、值分片、工具事实页、usage/activity 固定读取（activity 含真实 partials 投影）、session/conversation 已提交活动观察（含真实 delta 唤醒）、input 状态/消息观察与真实预览；
- workflow/loop 的 initial 和显式 save 已生产业务进度。
- 工具 metadata 纯惰性游标由 `toolEvents.ts` 提供。
- surface 只消费调用方固定的路径，HTTP/SSE 归宿主适配。


## 文件

- `response.ts`：内部 `ResponseView`、`responseScope` 与 `responseView`，原 request canonical result 的严格字段验证及完整有序正文独立复制，不接 Session 或材料读取。
- `context.ts`：`ContextBudgetView` 与 `contextScope`/`contextBudgetView`，原冻结预算数值、未知语义、输出预留一致性和余量纯投影；仅复用原 usageOwner 归属，不读 payload/attempt/材料。
- `views.ts`:
  - `SubmissionResult`(completed/failed/cancelled/blocked/discarded)/`SessionView`(含 interactive/workflow 的可选 `branch`/`active`、可选 `loop` 与 close-contract-gaps C 的可选 `implementation` 三元组)/`LoopSection`/`ImplementationView`/`MessageView`(assistant 可选有序 `blocks`、可选 `responseRef` 与 `toolCalls`;
  - tool 回执固定八字段,含由同快照声明派生的 `callId`)/`MessagePage` 类型,`submissionView`、`sessionView`、`turnView`、`messageView`、`messageViews` 与 `messagePage` 投影,以及 `retryable` 的唯一派生函数 `modelRetryable`。

### **公开重试分类**:

- `modelRetryable(code)` 是本表唯一所有者(`retryable` 不落盘,读时派生,词表调整不会让历史记录与当前分类产生两套结论)。
- 它只回答「以同一请求再发一次是否可能得到不同结果」:`transport`/`rate-limit`/`incomplete-stream` → `true`;
- `model-error`/`model-auth`/`invalid-request`/`invalid-stream`/`invalid-usage`/`context-overflow`/`context-budget`/`model-output-too-large`/`model-stream-too-large`/`unsupported-finish-reason`/`protocol-closed` → `false`;
- 其余 code(期限、额度耗尽、恢复结果未知、工具参数/执行失败、授权、存储、会话损坏、宿主异常)返回 `undefined`,公开面因此不写该键。
- 它不表示终态可原地恢复、远端副作用可重做或 SDK 已自动重试。
- 防漂移由 `test/failure-diagnostics.test.ts` 守住:它从 [llm](../../llm/protocol.ts) 的 token 表和源码里的字面 `ModelError(...)` 枚举协议层全部码,要求每个码得到与协议层一致的布尔值。
- `inputs.ts`：`InputStatus`/`InputView`/`InputViewOptions` 类型与内部 `inputView(records, commitSeq, requestId, options)`；只解释原输入/主 turn 身份、驱动、终态和已提交业务进度，复用 records 的 attempt 混键裁决，不加入包根导出。
- `activity.ts`:
  - `RequestStage`/`ActivityConversation`/`ActivityRequest`/`ActivityPreview`/`ActivityRuntime`/`ActivityView` 内部类型与 `sessionActivity(records, commitSeq, runtime?, conversationId?)` 纯投影；
  - `ActivityRuntime` 仅接 readonly `activeRequests`、`activeToolCalls`、`activeTurns` 字符串列表与 `partials` 普通值列表，供后续 Session 固定提交边界时接线，不加入包根 index。
  - 模块自行解释真实主/根/child 身份、冻结 owner 与 summary 源、当前 turn 的唯一计数和时间、恢复及 conversation scope；
  - attempt 键经 [records/attempt.ts](../../records/attempt.ts) 解析，记录损坏 corrupt-session、运行态摘要形状错误 invalid-input。
  - 内部另导出 `TurnBinding` 与 `visibleTurnBindings(records)`：读取真实 sessionId、每个原 turn 的 canonical 输入与真实 CID（main 用 turn.requestId，程序/child 用已核对的冻结 owner），并给出 activity 同一 loop 轮的可见 CID；
  - 仅供其它 surface 投影复用原身份，不加入包根 index。
- `toolEvents.ts`：
  - `ToolEvent`/`ToolEventOptions`/`ToolEventCursor` 类型与内部 `toolEventCursor(records, commitSeq, options?)`；
  - 固定 records 上的惰性十一字段工具事件游标、精确 `remaining`、原 call 首插或所给 refs 顺序、真实 conversation 与 loop 可见轮筛选。
  - 复用 `activity.visibleTurnBindings` 的原身份与 `facts` 的声明/回执配对、活跃状态和 shallow evidence 判据，argsDigest/时间只读已保存值，不读 artifact、不解析参数、不序列化正文，不加入包根 index。
- `facts.ts`:
  - `ToolFactStatus`/`FactField`/`FactValueRef`/`FactPrepared`/`ToolFact`/`ToolFactPage`/`FactsRuntime`/`ToolFactOptions` 类型，重导出 `FactScope`；
  - `toolFacts` 与 `DEFAULT_LIMIT`/`MAX_LIMIT`，原声明/回执配对、公开状态、偏移分页及 prepared/evidence 有界引用。
- `factScope.ts`:
  - `FactScope`/`ScopedFactCall`、`factScope` 参数复制校验及 `selectFactCalls`；
  - 仅为工具事实解释原 input/canonical turn、冻结 request.owner、程序根、历史 opening metadata 与 parent 后代归属，返回 UTF-8 callRef 顺序的原 call 及真实 conversationId。
- `usageScope.ts`:`UsageQuery`/`UsageScope`，参数校验与复制、实际计量请求的 owner/input/turn/conversation/summaryFor 验证，按物理身份和冻结父关系解析输入、程序调查及监督后代；历史调查 id/turn 使用原开口消息 metadata 核对，不读 content，不依赖 Session。
- `usage.ts`:`UsageMetric`/`UsageTokens`/`UsageCache`/`UsageTotals`/`UsageModelGroup`/`UsageOriginGroup`/`UsagePurposeGroup`/`UsageView` 类型与 `usageView` 聚合(逐 attempt 的计量确认、`(requestRef, number)` 键身份与混键裁决、model/origin/purpose 三个维度的分区与覆盖率、冲突整次拒绝)。

usage 的局部 scope 解释在 `usageScope.ts`；context 仅复用它的原 request owner 校验，不引入 usage 聚合或通用 query 层，其它投影各自保留最小读取与校验。

上一级:[core](../README.md) · [TypeScript README](../../../README.md)
