# surface:已提交事实的只读视图

## 用途:

从提交记录和必要的本地活动摘要派生 SDK 调用方可读的 activity/facts/progress/preview/tool 事件与用量聚合视图。

## 架构位置与职责边界:

- 三层模型中的 surface——timeline 的用户侧投影(区别于 context 的 LLM 投影);读取时派生、不追加持久事件、不拥有执行任务。
  - 读范围和授权由 session 协调。
  - 职责详情见 [arch_example/core/surface](../../../../../arch_example/core/surface/README.md)。

## 当前功能(F1-F5+F8、F11-1):

- `submission_view(record, turn=None)`:终态结果 → `Submission.wait()` 投影:turn 拥有终态时由它给出 completed → `{status, output}`(interactive 的 end 收束时 output 为校验后的 end 参数),
  - cancelled → `{status}`,
  - failed/blocked → `{status, code}`(blocked 表示当前授权无法确认的检查点);
  - 无 turn 的记录(排队输入的 discarded、generation/workflow/loop 自己的 input 记录)按自身投递态投影,discarded → `{status, code}`(code 为原原因)。
  - `failed` 另有可选的 `details`(原样复制记录的失败诊断,没有就不写)与 `retryable`(按 `code` 派生的布尔,见下一项),二者与 `code` 并列而不嵌套 `error`;只有 `failed` 带它们——`blocked` 是检查点、`discarded` 是输入从未执行的级联、`cancelled` 是决定。
  - 它是回放终态记录的唯一读取点:缺 requestId/status 或该状态必需的 output/code 时按 corrupt-session 503 收尾,不抛裸 KeyError;`details` 不是 JSON 值同样是损坏记录。
- `model_retryable(code)`:`retryable` 的唯一派生所有者(数据表在本模块内,不落盘、不在别处重写)。
  - 只有模型协议判定写该字段:`transport`/`rate-limit`/`incomplete-stream` → `true`(前两者没拿到可用答复,`incomplete-stream` 是已开始的流在产出结果前中断,重发同一请求仍有意义),
  - `model-error`/
  - `model-auth`/`invalid-request`/
  - `invalid-stream`/`context-overflow`/
  - `context-budget`/`model-output-too-large`/
  - `model-stream-too-large`/`protocol-closed`/
  - `invalid-usage`/`unsupported-finish-reason`/
  - `unsupported-capability`(缺省传输未安装,同一进程重发仍失败) →
  - `false`;
  - 其余 code(期限、额度耗尽、恢复结果未知、工具参数/执行失败、授权、存储、会话损坏、宿主异常)返回 None,公开面因此不写该键。
  - 它只回答"再发同一请求是否有意义",不表示终态可原地恢复、远端副作用可重做或 SDK 已自动重试。
  - 防漂移由 `tests/test_retryable_table.py` 守住:它从 [llm](../../llm/README.md) 的词表与源码里的字面 `ModelError(...)` 枚举协议层全部码,要求每个码在本表得到与协议层一致的布尔值且不返回 None;
  - 确实不该公开的码须显式列入该测试的 `_NOT_DERIVED` 并写明理由(当前为空)。
- `input_view(records, commit_seq, *, request_id, content_version, runtime=None, workflow=None, history_head=None)`：F11 纯 InputView，
  - 消费 Session 已选原输入路径、原 init 版本、原 interactive boundary node、原轮 checkpoint 与 canonical `driving_inputs` 字符串列表；
  - 不读取 Journal 或执行回调。
  - 终态和持久 blocked 优先，queued 保持 accepted/queued，其余冷开开放工作为 blocked；
  - 真实 interactive 为 working/conversation，
  - workflow/loop 为 working/workflow，
  - generation 按权威 answer attempt 区分 accepted/generating/validating，
  - 真实 writer 在 read_output 前保存的 succeeded attempt 同样构成 validating。
  - 共享 steer 保留自身身份，驱动和停止沿绑定原 turn 的 canonical input 解释；delivery 仅公开 queued/included/discarded。
  - 只复制已提交 output/error 与显式 workflow.progress 为独立 details，不展开正文、saved 或候选。
  - 缺原身份、版本、interactive head 或损坏绑定为 corrupt-session/503，坏 runtime 为 invalid-input/400；未知 request 返回 None。
  - Session find/list 及业务 progress 的 initial／显式 save 写入已接线，当前材料资格与版本选择由 [session](../../session/README.md) 协调。
  - input 的 snapshot/progress/message/result 观察流已由 Session.watch 交付，本投影不持有流。
- `session_view(sessionId, channel, kind, status, createdAt, loop?)`:Session.view() 最小摘要(sessionId/channel/kind/status/createdAt;status 由 session 选取开放 turn、待启动队列或最近主 turn 终态);
  - loop session 另带调用方给定的 `loop` 调度段(running/waiting/stopped/blocked、active、轮计数、anchorAt/intervalMs/nextAt、stoppedAt/blocked),不含轮次正文。
- `history_page(records, *, cursor, limit)` / `message_page(messages, cursor, limit)`:纯消息分页。
  - 前者只接受完整线性物理 records(`conversation:main` 缺失或与 count/物理消息不一致 → corrupt-session 503);后者按消息自带的物理 `index` 筛选,因此也可分页稀疏的分支原消息列表。
  - 两者只返回 `{messages,nextCursor}`,cursor/nextCursor 为整数或 None,默认 limit=50、范围 1–200,非法边界为 invalid-input。
  - 0 号前缀不返回,tool 只带有界投影文本和原调用引用,证据原值、child/调查正文不进主消息页。
  - SDK 的固定分支解析、当前来源授权、五字段响应及字符串游标归 [session/history](../../session/history.py),它校验全物理消息后传可见原文给 `message_page`;不把稀疏 records 送入连续 `read_messages`。
  - 纯投影签名与独立测试保持不变。
  - Session.watch 的 input 分支已用 `message_page` 逐条交付主 turn 公开消息；本函数不持有观察。
- `session_activity(records, commit_seq, *, runtime=None, conversation_id=None)`(F11 activity 纯投影):固定提交边界返回 `{sessionId,commitSeq,conversations,requests}`，仅存在合法本地预览时追加 `partials`；
  - 输入阶段由已接线的 InputView 独立表达。
  - 真实主 conversation 选择固定路径上开放主 turn，否则最近已纳入主 turn；程序调查根和 child 使用自身 turn，根额外给出原不透明 `investigationRef`，child 保留创建时 parentConversationId/generation。
  - 终态优先、blocked 保留；开放 turn 仅在 `active_turns` 中为 working，否则 blocked；activity 由实际本地 model→tool→waiting 决定，终态/无 turn 为 idle。
  - modelCalls 按当前 turn 全 purposes 的唯一 attempt 计数，toolCalls 按同 turn 唯一 callRef 计数，lastEventAt 只取原已保存时间（含 attempt.finishedAt），无时间为 null。
  - requests 保留 origin/purpose，
  - 成功/result 优先 completed，
  - owner 停止为 cancelled，
  - 最新 failed attempt 为 failed，
  - 无 attempt 为 pending，
  - 当前 pending 仅在原 owner 未收尾且列于 `active_requests` 时为 running，
  - 否则 unknown；
  - partials 仅保留同一真实 running 请求的当前 pending attempt，孤儿 unknown 不交付预览；
  - 直接请求 conversationId=null。
  - 恢复换生命周期后，旧请求沿冻结 owner 与原 opening-message turn metadata/child.parent 保留真实旧 conversationId，不借 latest 根重绑；不为旧请求合成历史 conversation 行。
  - loop 仅展示 active 原输入轮，否则最近已接纳原输入轮。
  - conversation scope 仅保留该真实行及其 requests，未知为 conversation-not-found/404，非法空 scope 为 invalid-activity-scope/400。
  - runtime 只含普通 `active_requests`/`active_tool_calls`/`active_turns` 身份列表及 `partials`；
  - partials 保留资格归持有进程（runtime 列表只含其决定保留的草稿——消费退出未采用与已采用未写消息两个窗口均有效），
  - 投影核对原 attempt 身份（latest attempt number 一致）与未失效 owner 身份（可选 conversationId/turnId 一致），
  - 不再要求 pending/running 或 dispatch active。
  - 纯投影不展开正文、工具参数/结果或 artifact；Session 的固定边界采集、当前授权与 session/conversation 已提交 activity watch 已接线；工具 metadata 的 watch 接线另项交付。
- `iter_tool_events(records, commit_seq, *, runtime=None, conversation_id=None, call_refs=None)`：内部纯工具 metadata generator，
  - 逐项返回固定11字段 `{type:"tool",sessionId,commitSeq,conversationId,turnId,callRef,name,status,startedAt,finishedAt,argsDigest}`；
  - 由 Session watch 在活动项之后消费。
  - 初始按原 call 首插顺序，显式 tuple/list refs 按传入通知原序首次去重，只选存在且当前 scope 可见的 calls；不缓存跨通知结果、不合成删除事件、不预建完整事件数组。
  - 复用 activity 冻结 owner/turn/opening/parent 身份与 loop active/最近原轮可见规则，只交付可见真实 CID，主 CID 可以包含历史主 turn；旧 root 同 key 恢复为新 CID 不改写旧 call 身份，也不为旧 CID造可见行。
  - 非法 scope 为 invalid-activity-scope/400，未知真实 CID 为 conversation-not-found/404，矛盾 call/input/turn/owner 为 corrupt-session/503，合法无 calls 为空。
  - status 复用 facts 唯一状态及声明/回执配对规则，仅校验 evidence 容器形状，不复制、序列化、哈希或读取 evidence/prepared 正文。
  - argsDigest 优先合法原存64位小写 SHA-256，否则只哈希原 rawArguments 字符串的 UTF-8；原 canonical argumentsRef/bytes 标记串未保存独立 raw 摘要时返回 null，不用 artifact 地址或标记文本冒充原摘要，不解析业务参数。
  - raw 缺失/null/非字符串无摘要，坏 Unicode 或显式坏 digest 为 corrupt-session。
  - startedAt/finishedAt 只取同名已保存 ISO 瞬时值，缺失/null 为 null，已知非法值拒绝；无时钟或推断。
  - 每项都是独立普通标量字典；全局身份闭包可提前拒绝，后项字段按推进惰性验证。
- `tool_facts(records, commit_seq, *, scope, runtime=None, cursor=0, limit=50, force_refs=False)`(F11 pure facts):固定路径上按原输入返回 `{untilCommit,items,nextCursor}`，
  - 内部 cursor/nextCursor 为整数或 None，
  - limit 为 1–100，
  - 非法边界为 invalid-fact-range/400。
  - scope 只接受 canonical JSON `{requestId,conversationId}` 或 `{requestId,investigationRef}`，缺失、空值、额外键为 invalid-fact-scope/400。
  - interactive 主会话精确取该输入已纳入的原 turn，child 精确取自身 turn 且冻结父链必须回到同 canonical input 的原主 turn；共享 turn 的 steer 与 canonical input 读取同树，未绑定 queued/discarded 不产生会话范围。
  - workflow/loop 只接受真实无 parent 的程序根引用并包含同原输入的冻结后代；未知、跨输入、别名或错误种类 scope 为 investigation-forbidden/403，不用空页掩盖。
  - 恢复以原 request.owner 的逻辑 key 和 opening-message/冻结 parent metadata 保留旧 conversationId，每项带真实 conversationId，程序项另带 scope 的原 investigationRef；当前真实空根可以返回空页。
  - callRef 按 UTF-8 字节排序；running 显式未派发为 not-executed，有本地 actual 才 running，否则 unknown；result-unknown/stop-unknown 为 unknown，明确取消为 cancelled，普通失败为 failed。
  - completed 必须 succeeded 收尾、有效已保存 evidence 与原 assistant 声明、同 callRef/turn/name/provider id 的成功 tool 回执配对三条件齐备；缺证据为 unknown，evidence 单独不能补成成功；身份或引用损坏为 corrupt-session/503。
  - prepared=None 不公开，原规范 JSON 不超过8192字节内联独立副本，超界或 force_refs=True 只给引用，已有 preparedRef 保留地址；
  - 失败或拒绝在 `code` 之外仅当 `error.details` 为非空对象时复制可选 `details`，空对象与缺省都不写出，非对象为 corrupt-session；
  - evidence 始终为 `{ref:{callRef,field,bytes,sha256}}`，内联原值使用 writer 的 serialize 字节计算 digest，artifact marker 不读正文。
  - runtime 的 active_tool_calls 为字符串列表。
  - 纯投影只限制项数，不实现整页预算；Session 已负责原 branch capture、continuation 固定继承前缀、当前授权、绑定不透明游标及包含实际 token 的整页预算。
  - 消费者按返回 callRef 从同一 fixed records 取 `call:<callRef>` 的原 producer/prepared，再由原来源与授权协调层处理，不借最新执行定义重建归属。
- `response_view(records, commit_seq, request_ref)`：只从选中原 request.result 复制完整 `{sessionId,requestRef,commitSeq,model,text,stop,blocks}`，复用 snapshot 的身份、请求索引和冻结 owner 闭包；
  - 缺请求或未采用 result 为 response-not-found/404，已知 canonical 内容、模型或归属损坏为 corrupt-session/503。
  - 严格核对 text/stop/blocks 及普通 text blocks 顺序拼接，保留空块、相邻块与 reasoning 顺序并复制 blocks；不读 attempt、预览、historySource 或预算，不承担 Session 当前材料授权。
- `context_budget(records, commit_seq, request_ref)`：原冻结 request 的数值预算投影，返回身份/模型及窗口、输入估值、输出预留、headroom 与剩余量；
  - 只核所选 request 的 input/turn/conversation/parent/summary 归属闭包，不以 attempt 存在为条件、不遍历 attempt、不读取正文/材料或当前模型目录。
  - 依据缺失/null 保持未知，输出预留可从原 maxOutputTokens 取得；已知值须为安全整数，W/O 正数、E/H 非负，两个已知输出预留必须一致，损坏为 corrupt-session。
  - 剩余量只在四值已知时取差额与0的较大值。
- `usage_view(records, commitSeq, *, request_id=None, investigation_ref=None)`(F11):按原始 attempt 逐字段确认的用量聚合(observed/finalAttempts;`byModel`、`byOrigin` 与 `byPurpose` 三个分组各自分区同一批 attempt,均合计到 totals);
  - 冲突记录整次读按 corrupt-session 拒绝。
  - 输入范围以已纳入主 turn 的 canonical submission 补齐不同 child turn；多个主 turn 成员可重叠，queued/discarded 且无 turn 为空。
  - 调查范围仅接受绑定输入、无 parent 的 `conversation:investigation:` 根，沿冻结 `parent.conversationKey` 包含逻辑后代与发送方 ask/原请求 summary；
  - 恢复以同 scoped key 重建 root 的 conversationId/turnId 时，旧 root/child 的原费用继续保留，不能用 latest conversationId 重绑旧父关系。
  - main/child/key 别名不会扩张范围。
  - 有 attempt 的请求会核对原 input/turn/conversation 及 parent 引用闭包；summary 的完整 owner 必须与被服务请求一致，损坏不变成较小统计。
  - 冻结请求自身携带两轴归属 `origin`(执行类:generation/interactive-turn/investigation/loop-round/child-`<kind>`)与 `purpose`(采样角色:answer/summary/ask)以及 `owner`(A16/PV),
  - 真实 session 的整会话读取与按 input/调查范围读取因此走通;
  - 缺归属字段(含空串/错类型)的记录按 corrupt-session 整次拒(0.1.0 无旧卷迁移承诺)。

以上投影都不 async、不 I/O、不读 session、不授权;读范围与当前读取权由 session 协调。

- 未实现:preview 的独立读取入口、完整 transcript/export。
  - session/conversation 的已提交 activity 与工具 metadata 观察、input snapshot/progress/message/result 与真实 preview delta/partials 均已由 Session 接线，
  - 工具项由活动项后的惰性游标逐项交付，
  - activity 读取与事件显式携真实 partials（空数组清除旧值）。
  - 观察缓冲归 Session：32 条待交付预算含已提交通知与预览唤醒；耗尽以 slow-observer 结束并携带 lastCommitSeq（已交付提交边界，未交付则为起始 until_commit）；续订不重放，从当前快照继续，缺口用 activity、消息分页、工具事实与 InputView 补齐。
  - Session find/list、工具事实/值分页、initial/save 业务进度和请求预算 metadata 读取已接线，投影仍不拥有 I/O 或授权。

## 文件

- `__init__.py`:包入口,再导出 `response_view`/`context_budget`/`input_view`/`submission_view`/`session_view`/`message_page`/`session_activity`/`iter_tool_events`/`tool_facts`/`usage_view`。
  - `history_page` 本轮只在 `views` 模块内可达,不进包入口;F11-2 收敛分页公开名时一并处理(投影层按仓库规则不作为公共 API)。
- `snapshot.py`:一份 records 快照的读取原语(身份、按类索引、`owner` 的 summary 链解析、运行时摘要),是投影层内唯一按 journal 键前缀索引事实类的位置。
  - `owner(requests, request)` 沿 `summaryFor` 回溯一个冻结请求的业务归属(输入/turn/conversation),与执行类 `origin` 字段无关——归属沿摘要链承继,执行类从不承继。
  - `checked_owner`/`checked_conversation` 共用原 usage 的纯归属闭包校验，供 usage、context 与 response 使用；恢复后 latest 根生命周期可变，仍按原 owner 与冻结 parent key 核对，不要求旧 conversationId 等于新根 ID。
  - `requests`/`attempts`/`turns` 以键为身份:`request:<requestRef>`、`attempt:<requestRef>:<number>`(在最后一个 `:` 处切 ordinal)与 `turn:<turnId>`;
  - 值内同名字段出现且与键分歧即 corrupt-session(turn 的 `turnId` 必须与键一致)。
  - 旧 `attempt:<requestRef>` 键继续可读(ordinal 取记录值);同一 `(ref, number)` 的两种键形态只计一次——新键优先、被取代的 pending 形态不计、两终态形态值不同则 corrupt。
  - 主 conversation 的键与物理顺序规则由 [conversation](../conversation/README.md) 持有(`RECORD_KEY`/`read_messages`),`views.py` 从那里读取而不自行编码键规则。
- `response.py`:原 request.result 的严格 canonical 完整响应纯投影与独立 blocks 副本，不读取预算或 attempt 正文。
- `context.py`:冻结请求的纯数值预算解释与已知值校验，复用 snapshot 原 owner 闭包，不估算或读取正文。
- `inputs.py`:原输入 InputView 的身份/绑定、状态与 phase、停止归属和独立业务 details；仅消费调用方已固定的普通值。
- `views.py`:submission 终态投影(含可选 `details` 与 `retryable`)、模型失败重试分类的唯一派生函数、session 摘要投影、消息物理分页(快照历史 → 有界页)。
- `activity.py`:活动快照投影；`usage.py`:用量聚合，均保持各自冻结的读取行为。
- `fact_scope.py`:仅为本项 facts 解析原输入 canonical turn、真实 conversation 与冻结程序树/恢复身份；返回原 call、真实 conversationId 和程序根，不读取 usage、不选择分支、不授权。
- `facts.py`:工具事实状态、原 assistant/tool 配对与有界参数/证据引用分页；共享纯状态与 evidence 容器形状校验供 metadata 复用，事实值输出仍完整验证/序列化原 inline evidence；只消费已选路径的 records 和本地 actual call 身份列表。
- `tool_events.py`:固定 records/runtime 的惰性11字段工具 metadata 及内部标量选择游标（`remaining` 供 watch 在空组/末项立即释放整条通知）；复用 activity 身份/loop 可见范围及 facts 状态，不承担 capture、授权、通知、I/O 或正文处理。

## 共同合同:

- [根 openspec](../../../../../openspec/) ·
  - [session-service](../../../../../openspec/specs/session-service/spec.md) ·
  - [interactive-channel](../../../../../openspec/specs/interactive-channel/spec.md) ·
  - [usage-statistics](../../../../../openspec/specs/usage-statistics/spec.md)
