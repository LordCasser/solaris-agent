# surface：从事实派生的只读视图

surface 在读取时从已提交记录和必要的本地活动摘要派生调用方可见的视图:活动与工具事实、流式预览、进度和用量聚合。它不自己追加持久事件,不拥有执行任务,也不等同于完整 transcript。

## 架构位置与职责边界

读取范围与授权由 [session](../../session/README.md) 的读取边界协调:已保存的模型/工具/结果事实是持久事实,delta 预览是本地临时事实;一项读取可能在准备后失权,尚未写出的事件不能交付,而 session 终态不随之改变。只拿到活动权限不代表能读取工具参数或附件正文,正文读取仍走独立 scope;慢消费者超出有界队列时结束观察,不把缓冲内容当作必须补发的持久队列。

目录名 `surface` 是三层模型中的用户侧视图口径(即 arch_example 的 `core/surface`);历史文档中的 `projection` 名称不再使用。

扩展阅读:[arch_example/core/surface/README.md](../../../../arch_example/core/surface/README.md);共同合同:[session-service](../../../../openspec/specs/session-service/spec.md)、[interactive-channel](../../../../openspec/specs/interactive-channel/spec.md)。

## 当前能力

- **输入终态投影**:`submissionView` 由 input 记录或 turn 记录得出 `Submission.wait()` 结果,五种投影各自保留原语义——`{status:'completed',output}` 带业务结果、`{status:'failed',code}` 带失败码、`{status:'cancelled'}` 不附业务正文、`{status:'blocked',code}` 表示授权无法确认的检查点(与 failed 区分)、`{status:'discarded',code}` 表示从未纳入任何 turn 的输入(没有回答,原因码来自前序停止或期限)。
- **session 摘要**:`sessionView` 得出 `Session.view()` 最小摘要(sessionId/channel/kind/status/createdAt + `capabilities`);interactive 的 kind 为 `interactive`。`capabilities` 对每一种 kind 都在,只声明由 kind 决定、与当前状态无关的开关(design-f9 六节):`{rewind: REWIND_KINDS.includes(kind)}`,interactive/workflow 为 true、generation/loop 为 false——**从未分叉过的 session 也声明 rewind**。F8 起可附一个 `loop` 段(`LoopSection`:`status`/`active`/`rounds`/`anchorAt`/`intervalMs`/`nextAt`,停止或阻塞时另有 `stoppedAt`/`blocked`),只有持有调度的 loop session 才附——其他 kind 的视图形状不变。该段只承载已提交的调度事实,不含轮内正文。
- **turn 投影**:`turnView` 把 turn 记录投影为结果,running 返回 null(尚无结果),blocked 保留检查点语义;`completed` 的 `output` 为文本回答或 end 收束后的参数对象。
- **公开历史分页**:`messageView`/`messagePage` 从物理历史投影一页公开消息——前缀系统消息不返回,`index` 是物理身份,`turnId` 是产生该消息的 turn(前缀先于任何 turn 写入,故没有),`cursor` 是下一页的物理起点;消息只读、不可改序。tool 回执按有界 content 呈现,附 `name`/`callRef`/`isError`,不暴露存储的证据原值(证据只能经 artifact 引用与 `read_artifact` 受权分页读取);带 toolCalls 的 assistant 消息按普通 assistant 呈现(content 为空串)。
- **活动快照**(F11-1,`sessionActivity`):一次固定提交边界上的 `{sessionId, commitSeq, inputs, requests, partials}`。`inputs` 每项是 `{requestId, status, turnId?}`——已接纳输入直接读 input 记录的状态(generation/workflow/loop 的 accepted/completed/failed/cancelled/blocked);interactive 的 input 记录只保存投递态(queued/included/discarded),`included` 的阶段由它启动的 turn 给出:running 读作 `accepted`(与其他 channel 的已接纳输入同词),终态沿用 turn 的状态,blocked 因此按检查点呈现。`requests` 每项是 `{requestRef, status}`:无 attempt 为 `pending`,attempt 已成功/失败即 `completed`/`failed`,未结算的 attempt 只在运行时摘要 `activeRequests` 列出该请求时为 `running`,否则为 `unknown`(孤儿派发不猜成 running 或 failed)。`partials` 只交付仍绑定**pending** attempt 的预览,每项 `{requestRef, attempt, conversationId, turnId, blocks}`;retry/取消/失败/close 后以及指向本边界外请求或 attempt 的预览一律丢弃,内容原样复制、不重复正文或 chunk 序号。attempt 键按 `attempt:<requestRef>:<number>` 解析(旧无后缀键的序数只取记录 `number`);同一请求可持有多条 attempt,`requests` 状态取序数最高者,预览仍按 `(requestRef, attempt)` 的 pending 身份绑定;同一身份的新旧键混存按 [records](../../records/README.md) 的裁决只留权威一条。运行时摘要只取本投影消费的两段(`activeRequests`/`partials`),就绪与阻塞状态属于 `sessionView` 的 session 摘要。
- **工具事实分页**(F11-1,`toolFacts`):`{untilCommit, items, nextCursor?}` 的有界页——默认 50、上限 100,`cursor` 是固定快照内有序事实的偏移。每项为 `{callRef, name, status, turnId, conversationId?, investigationRef?, code?, prepared?, evidence?}`:状态用公开事实词表(not-executed/running/completed/failed/cancelled/unknown,存储的 `running` 只在运行时摘要列出该派发时为 running,停止原因 `cancelled` 不作为业务失败);`prepared` 按写入时的有界形态原样发布(内联 `{value}` 或 `{preparedRef, bytes}` 标记转成的 `{ref}`);`evidence` 永不内联,只给 `{ref:{callRef, field:'evidence', bytes, sha256}}`(内联值按写入方规范字节现算,artifact 值沿用其内容地址),这就是后续受权分片读取的入口。`conversationId` 由记录自带的 turn 归属解析(主对话取 `conversation` 记录 + interactive turn 记录,调查与 child 取各自会话记录);`investigationRef` 是调查会话记录的 journal key,只在按它限定读取时回显。`scope` 可按 `requestId`/`conversationId`/`investigationRef` 缩小页面,未知键或空值按 invalid-input 拒绝——被静默忽略的过滤会放大读取。**归属核对与材料授权不在本层**:调用方固定快照、按 scope 过滤,并在读取前后检查当前授权。
- **用量聚合**(F11-1,`usageView`):`{scope, snapshot, totals, byModel, byOrigin, byPurpose}`。`totals` 为 `{attempts, incompleteAttempts, tokens, cache}`,`tokens` 的五个计量各为 `{observed, reportedAttempts, finalAttempts}`,`total` 只在 input/output 都最终已知时为二者之和,分项永不并入;`cache` 给出 eligibleAttempts/eligibleInputTokens/hitTokens/hitRate/attemptCoverage/inputCoverage/nonReadInputTokens,未知缓存不稀释命中率,显式零命中是完整观测。空范围为已知零,有 attempt 但某字段从未上报时 `observed` 为 null——缺失保留未知,不补零。求和超出安全整数为 usage-overflow 503。同一 attempt 违反确认约束(最终分项大于最终总量、确认了没有值的字段、未知/负数/非整数计量)时**整次读**按 corrupt-session 拒绝:丢弃或标记该 attempt 都会悄悄改变调用方读到的总量。`byModel`/`byOrigin`/`byPurpose` 把**同一批** attempt 分别按冻结 model、执行类 `origin`、采样角色 `purpose` 完整分区,每组沿用相同统计值,按 key 字节序升序;三个维度互不相加,各自求和等于 `totals`。三个维度的 key 都是请求冻结的原值(E3 写入面已落地,见 [core/model](../model/README.md)):model 不用 wire 响应名,origin/purpose 不从邻近记录猜——request 缺这些字段即整次读 corrupt-session,因为无法归因的 attempt 落不进任何分区。attempt 身份按 `(requestRef, number)` 取自 journal 键:新键 `attempt:<ref>:<number>` 的序数必须与记录 `number` 一致(不符 → corrupt-session),旧无后缀键的序数只取记录值;同一 request 的多条 attempt 各自成为一行、各自聚合(重试不会覆盖第一条),同一身份的新旧键混存按 [records](../../records/README.md) 的裁决只计一次。仍按调用方传入的固定快照聚合:按 `owner` 解析输入/调查范围与 branch 过滤属于读路径接线(F11-2/F9-3),不在本层。

`views` 之外的三份投影只接收投影所需字段与一份固定记录快照,不反向依赖 session 记录类型,不做 I/O、不 await、不授权、不写。**记录层缺口**中两项状态不同:①冻结请求的执行归属**已由 E3 写入面闭合**——[core/model/request.ts](../model/README.md) 现随请求冻结 `origin`(执行类)、`purpose`(采样角色)与 `owner`(业务输入 `{submissionId, turnId?, conversationKey?}`),`usageView` 因此发布 `byOrigin`/`byPurpose` 双维分组(见上);但按 `owner` 解析输入/调查范围与 `activity.requests` 的 purpose/conversationId 仍**未接线**(读路径接线属 F11-2/F9-3,范围解析还要先固定 snapshot 的 inputs/turns/conversations 索引,本层目前只按调用方传入的快照聚合)。②attempt 记录的 `finalFields` 缺口**已由 A13 写入面闭合**:[core/model/attempt.ts](../model/README.md) 的成功 attempt 记录现在与 `usage` 同批持久协议确认的字段集合,本层仍只按合同读取该字段、绝不推断(`finalAttempts`/`total`/`incompleteAttempts`/`cache` 由此按实际确认生效;没有确认的记录依旧读作未知,而非补零)。读取边界 `checkedAttempt` 是本层唯一的 finalFields 形状判据:非数组、元素越出五字段集合、确认没有观测值的字段或违反跨字段约束,一律整次读 corrupt-session 503。

未实现(F11-2 及以后):session 公开方法接线(`Session.activity()`/`toolFacts()`/`usage()`)与 watch 的 AsyncGenerator、progress/preview/工具事件的独立读取入口、观察流与 SSE、完整 transcript/export、branch/head 固定边界过滤(调用方传入过滤后快照)。


## 文件

- `views.ts`:`SubmissionResult`(completed/failed/cancelled/blocked/discarded)/`SessionView`(含可选 `loop`)/`LoopSection`/`MessageView`/`MessagePage` 类型,`submissionView`、`sessionView`、`turnView`、`messageView` 与 `messagePage` 投影。
- `activity.ts`:`InputStage`/`RequestStage`/`ActivityInput`/`ActivityRequest`/`ActivityPreview`/`ActivityRuntime`/`SessionActivity` 类型与 `sessionActivity` 投影(input 阶段、冻结请求状态、绑定 pending attempt 的预览),以及本投影自己的记录读取与形状校验(attempt 键经 [records/attempt.ts](../../records/attempt.ts) 解析,记录损坏 corrupt-session、运行时摘要形状错误 invalid-input)。
- `facts.ts`:`ToolFactStatus`/`FactField`/`FactValueRef`/`FactPrepared`/`ToolFact`/`ToolFactPage`/`FactScope`/`FactsRuntime`/`ToolFactOptions` 类型,`toolFacts` 分页投影与 `DEFAULT_LIMIT`/`MAX_LIMIT`,以及 turn→conversation 归属解析和 prepared/evidence 引用化。
- `usage.ts`:`UsageMetric`/`UsageTokens`/`UsageCache`/`UsageTotals`/`UsageModelGroup`/`UsageOriginGroup`/`UsagePurposeGroup`/`UsageView` 类型与 `usageView` 聚合(逐 attempt 的计量确认、`(requestRef, number)` 键身份与混键裁决、model/origin/purpose 三个维度的分区与覆盖率、冲突整次拒绝)。

三份投影各自带一份最小的记录读取与校验(Python 的同层共用 `snapshot.py`;本轮写入面限定三个新文件,故不新增共享模块)。第二个消费者出现时再把重复的读取原语(身份、按类索引)收回一个模块。

上一级:[core](../README.md) · [TypeScript README](../../../README.md)
