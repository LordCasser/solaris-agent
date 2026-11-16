# core/surface：从事实派生的只读视图

`surface/` 在读取时从提交记录派生 submission 终态、session 摘要、主 conversation 消息分页，以及固定快照上的纯 usage 统计、activity 活动、有界工具 facts、原请求 numeric context budget、完整 response 与 `InputView`，是三层模型中 timeline 的用户侧投影。

## 架构位置与职责边界

职责参照 [arch_example/core/surface](../../../../arch_example/core/surface/README.md)。关键边界来自该文档：

- surface 不追加持久事件、不拥有执行任务，也不等同于完整 transcript。完整 transcript/export 是未来诊断视图，不能从现有文件名推断已交付。
- 公共边界由 session 的 activity/events、tool facts、response、context budget 等分资源读取构成，每种资源有独立 scope 和授权；读取授权在建立范围和交付时都要检查。
- 只拿到 activity 权限不代表能读取工具参数或附件；正文读取仍走独立 scope。

父模块声明在 [../surface.rs](../surface.rs)，上层职责见 [core/README.md](../README.md)。`arch_example` 在本目录列出的 progress、preview 生产当前 Rust 树未设对应文件；`tool_event` 已由 [`tool_events.rs`](tool_events.rs) 落地。

## 当前功能

F1 的最小投影、F3 的停止/检查点形态，加 F4 的消息分页、F5 的 tool 消息呈现、F8 的 loop 调度段与 F11 的纯 usage/activity/facts 投影：

- `submission_view(record, turn)`：一条已收尾事实 → `Submission::wait()` 结果。
  - 输入绑定了 turn 时以 turn 为终态源（D2：终态唯一在 turn，输入只报投递态）；`completed` 带 `output`，`cancelled` 不带 code，`failed`/`blocked`/`discarded` 各带稳定 code——blocked 是可恢复检查点，discarded 是被级联丢弃的排队输入。
  - `failed` 另有可选的 `details`（原样复制记录里的失败诊断，没有就不写）与按 `code` 派生的 `retryable`（见下一项），二者与 `code` 并列而不嵌套 `error`；只有 `failed` 带它们——`blocked` 是检查点、`discarded` 是输入从未执行的级联、`cancelled` 是决定。
  - 冷重放与驱动器落盘失败的最后兜底都走这一个投影，同一失败因此在所有路径上形状一致。
- `model_retryable(code)`：公开重试分类的唯一所有者（表在本模块内，不落盘、不在别处重写）。只有模型协议判定写该字段：
  - `transport`/`rate-limit`（从未拿到可用答复）与 `incomplete-stream`（流在产出结果前中断）为 true；
  - `context-overflow`、`context-budget`、`model-auth`、`invalid-request`、`invalid-stream`、`invalid-usage`、`unsupported-finish-reason`、`protocol-closed`、`model-error`、`model-output-too-large`、`model-stream-too-large` 为 false；
  - 其余 code（期限、模型/工具额度、恢复结果未知、工具参数与执行失败、授权、存储、会话损坏、`internal-error`）返回 `None`，公开面因此不写该键。
  - 它只回答「再发同一请求是否有意义」，不表示终态可原地恢复、远端副作用可重做或 SDK 已自动重试。
  - 防漂移由 `views.rs` 的枚举测试守住：它从 [llm/chat_completions.rs](../../llm/chat_completions.rs) 的源码里收集每个字面 `model_error("…", <bool>)` / `Error::model(…)`，要求本表对每个码给出同一个布尔值且不返回 `None`；
  - 表里不由协议层产出的码（`context-budget` 是派发前预算、`protocol-closed` 是共享词表）在测试里显式列出，避免「表比协议宽」被当成覆盖。
- `session_view(..., status, schedule)`：`Session::view()` 摘要（`sessionId`/channel/kind/status/createdAt + `capabilities`）；status 由 session 推导（interactive 是开放 turn → 队列 → 最近 turn 终态），缺省为 open。
  - `capabilities` 对每种 kind 都在，只含 `{rewind}`：interactive/workflow 为 true，generation/loop 为 false，按 kind 而不是按是否已有分支记录。
  - `schedule` 由调用方给出时附上 `session.loop` 段，其他 kind 的形状不变。
- `loop_view(record)`：loop 调度段只投影调度事实——`status`（running/waiting/stopped/blocked）、`active`（是否仍有未收尾的轮）、`rounds`、`anchorAt`、`intervalMs`、`nextAt`，停止与受阻时追加 `stoppedAt`/`blocked`。
  - `rounds` 为 0 时只投影 `{status,active,rounds,stoppedAt}`，不补锚点。
  - 固定输入的 `requestId` 与任何一轮的正文都不进入投影，因此调度读取权不泄露材料内容。
- `message_page(messages, cursor, limit)`：按物理下标分页公开消息。
  - 0 号 system 前缀是会话私有事实，不返回；`cursor` 被夹到至少 1，`limit` 必须 ≥1（否则 `invalid-input`），`nextCursor` 只在还有更多公开消息时给出。
  - 公开角色为 user/assistant/tool（F5）：tool 条目携带的是**有界投影文本**与配对字段（`callRef`/callId/name/isError），不是原始证据值。
  - 消息条目原样携带 `index`/`role`/`content`/`turnId`，因此调用方可以按稳定身份与路径顺序合并分页。

- `usage_view(records, order, commit_seq, request_id, investigation_ref)`：从同一完整物理快照选择唯一原 attempt（复用 [records/attempt](../../records/attempt.rs) 的混键裁决），输出 `{scope,snapshot,totals,byModel,byOrigin,byPurpose}`。
  - session 包含全部物理分支；input 包含原 owner 及已纳入主 turn 的 canonical owner 后代；程序调查只接受指定 input 的真实无 parent 根记录键，并沿冻结 parent 关系纳入后代。
  - summary 必须与源请求的完整 owner（`submissionId`、`turnId`、`conversationKey`）一致，沿源请求归属；这部分 request/owner 解释现由同目录 `request.rs` 等价复用，usage 的 rows 和 `investigation_members` 调用口径不变；ask 按发送方归属，分组仍用各请求冻结身份。
  - 引用的 turn 必须属于冻结 submission，child 的固定 turn/输入必须一致；调查恢复可替换同 key 的生命周期 id/turn，旧请求仍按冻结 owner 计入，旧 child 沿冻结 parent 的 `conversationKey`/turn 追链，不拿旧 parent 的生命周期 id 与当前根强等。
  - 五项计量区分未知、临时和最终确认；缓存比率由最终样本合计计算，安全整数合计溢出为 `usage-overflow`，身份或计量损坏为 `corrupt-session`。
  - 本纯模块不读取 Session、Journal、正文或当前模型目录，不做 I/O、授权、async 或业务恢复；公开读取与快照/授权由 Session 接线负责。

- `context_budget_view(records, commit_seq, request_ref)`：纯原请求数值 DTO `{sessionId,requestRef,commitSeq,model,contextTokens,estimatedInputTokens,reservedOutputTokens,headroomTokens,remainingInputTokens}`。
  - 只定位该 request 并用共享 `request.rs` 核对原 input/turn/conversation/summary 完整归属，不扫描 attempt 或调用 usage 聚合。
  - basis 缺省/null 或字段缺省/null 为未知，原合法 `maxOutputTokens` 可回退 O；两份 O 已知须一致，非法原 O 不被 basis 遮蔽。
  - W/O 是正安全整数，E/H 是非负安全整数，JSON 1/1.0/1e0 按 usage 同数值规则等价；已知非法为 `corrupt-session`。
  - 只有 W/E/O/H 全知才输出 max(0,W-E-O-H)，不从 usage/messages/current catalog 重估或补值。
  - 公开 `Session::context` 捕获完整物理记录/seq/owner，空引用先400，其余在基础 metadata read 后定位、交付前再次基础 read；来源空且无 model/tool，不读取正文或 artifact，不调用时钟、业务、模型、凭证或 recover，不写日志。
  - 真实证据见 [`tests/session_context.rs`](../../../tests/session_context.rs)。
  - 本视图只给数值，不返回 response/preview 正文；公开正文是 `Session::response`，预览材料授权在 `Session::watch` 与 [`session/request_material.rs`](../../session/request_material.rs) 的 `authorize_preview`。

- `response_view(records, commit_seq, reference)`：从调用方固定的完整物理快照投影原 request.result，返回精确七字段 `{sessionId,requestRef,commitSeq,model,text,stop,blocks}`。
  - 复用 `request.rs` 的原 key/ref 与 input/turn/conversation/summary 归属核对，保留恢复调查的旧 owner；model 保留原非空完整 key。
  - 空引用、缺 request 或原 result absent/null 为 `response-not-found/404`，已知请求、身份或结果损坏为 `corrupt-session/503`。
  - result 与各 block 均要求精确字段，stop 只允许 stop/tools/length，blocks 保留空块、相邻及交错 text/reasoning 的原顺序，所有 text 块顺序拼接须等于 text；输出是独立 JSON 值。
  - 不读取 attempt、预算、冻结 payload、历史或当前模型目录，不依赖 Session/storage codec，不执行 I/O、时钟、授权或写入。
  - 纯层行为及实际 `build_request`/原结果采用结构见模块内测试。
  - 公开 reader 是 `Session::response`（[`session/response.rs`](../../session/response.rs)）：空引用在授权前返回 `response-not-found`/404，其余先固定快照再做基础 read，然后调用本函数。

- `activity_view(records, order, commit_seq, runtime, conversation_id)`：消费已选分支路径的固定 records/order、提交序号和同边界普通 `ActivityRuntime` 值，返回 `{sessionId,commitSeq,conversations,requests}`；
  - 请求项仅含 `requestRef/origin/purpose/status/conversationId`。
  - 主 conversation 选择已纳入的开放 turn，否则最近已纳入 turn，排队输入不造 turn；程序根调查携真实不透明 `investigationRef`，child 保留冻结 parent 身份。
  - loop 只显示持久 active 轮，空闲取最近接纳轮；workflow 保留所选路径全部调查。
  - turn 原终态优先，blocked 保留，未终结 turn 仅在真实本地 driver 活跃时显示 working；activity 按真实本地 model→tool→waiting 派生，终态 idle；observe 的 inline wait:true 与 message 的 ask 属协调等待，send 在持久 running 且原 call 当前活跃时按 tool，缺少实际活动时 waiting，活动 model 优先。
  - `modelCalls` 复用唯一 attempt 裁决并含全部 purpose，`toolCalls` 计同 turn 唯一 `callRef`，`lastEventAt` 只取原时间字段按瞬时比较的最大值。
  - 冻结 owner/summaryFor 读取规则与 usage 一致，恢复同 key 换生命周期时，旧 request 从原开口消息键/turn 或冻结 child.parent 找回真实 `conversationId`，不能借最新根身份或自造历史行；无法找回、歧义或引用矛盾报 `corrupt-session`。
  - conversation scope 只取精确真实行和其请求，空 scope 为400，未知为404。
  - 本模块不生产 preview；仅已有合法 runtime partial 才追加 `partials`（无预览缺省该键，观察流事件由 Session 显式补空数组清除旧值），保留资格归持有进程——纯投影只核原 attempt 身份（最新编号 attempt 与 partial 序号一致）与未失效 owner 的已提交身份，仅当运行摘要显式携带且与已提交不一致的 `conversationId`/turnId 被滤除；
  - 不以 pending/running、dispatch 活性或 owner 生命周期为必要条件，消费退出未采用、已采用未写消息两个窗口都沿原身份可读。
  - 请求仅在原 owner input/turn 为 cancelled/discarded 或存在适用的原停止决定时映射 cancelled（已成功 attempt/result 仍优先 completed），普通 completed/failed owner 保留 attempt 结局。
  - Session 负责捕获边界、来源授权、保留裁决及读取交付，本模块无 I/O、授权、async、新持久事实或恢复。

- `tool_facts(records, order, commit_seq, scope, runtime, cursor, limit, force_refs)`：`crate-private` 纯函数，调用方给定原 branch/head 路径的固定快照、提交边界和普通 `FactsRuntime.active_tool_calls` 集合。
  - `FactScope` 必填原 `requestId`，互斥选择真实 `conversationId` 或程序根 `investigationRef`。
  - interactive 从 input.turnId → turn.requestId 找 canonical 输入，主范围只取原 turn，child 沿冻结 parent 链属于该主 turn，返回其自身 turn；共享 turn 的 steer 使用同一输入树。
  - workflow/loop 仅接受同 canonical 输入实际无 parent 的程序根记录键，并纳入其冻结后代，不使用当前 workflow 注册表、轮次或 id/local-key 别名。
  - 调查恢复换 id/turn 时从原冻结 request.owner 的 key/turn 与开口 message 键/turn 或 child.parent 还原真实旧 `conversationId`；缺失或矛盾身份不缩成空页。
  - 结果为 `{untilCommit,items,nextCursor}`，内部 cursor 为普通非负 offset 或 null，limit 为1–100，默认值由调用方提供。
  - items 按 `callRef` UTF-8 字节序，保留真实 turn/conversation 与程序根 `investigationRef`；
  - 只有原调用保留非 null 的合法 evidence（内联 `{value:null/false/0/空值}` 也算证据），且同 conversation/turn/callRef/name、原 assistant.id 与 tool.callId 一致的非错误回执配对成功，才能将 succeeded 映射 completed；
  - 缺失或顶层 null evidence 为 unknown，畸形 evidence 仍为 `corrupt-session`/503。
  - running 未派发为 `not-executed`，真实本地 actual call 为 running，其余为 unknown；
  - 同一所选 turn 的 assistant `toolCalls` 里还没有 `call:` 记录的调用，按声明的 `callRef`/name/turn 补成不含 prepared/evidence/code 的 `not-executed`，这是读取投影、不回写记录，已有 call 记录的项不走这条补齐；
  - failed 按 error.code 将 cancelled 映射为 cancelled、`result-unknown`/stop-unknown 映射为 unknown，其余保持 failed；
  - `not-executed` 保持原值，非 native 词表的 stored cancelled/system 为 `corrupt-session`/503。
  - error.details 为非空 object 时复制到 item.details；缺省、null 与 `{}` 省略，非对象为 `corrupt-session`/503。
  - prepared 非 null 时规范 JSON ≤8192 字节独立内联，超限或 `force_refs` 为内容地址引用，`preparedRef` 保留原地址；evidence 始终引用化。
  - 内联值复用 writer 的纯 serialize/digest，不读 artifact、`rawArguments` 或消息 content。
  - 非法 scope/range 为400，未知/跨输入/兄弟范围为 `investigation-forbidden`/403，损坏元数据或引用为 `corrupt-session`/503。
  - Session 后续负责原 branch/continuation 固定前缀、当前授权、公开 opaque cursor、完整页预算及值读取；pure 层不设置继承策略、不做 I/O 或写入。

- `input_view(records, order, commit_seq, request_id, content_version, runtime, workflow, history_head)`：`crate-private` 纯 `InputView`，
  - 消费 Session 选择的原输入路径、原版本、字符串 `historyHead`、原轮 workflow 及同边界 `InputRuntime.driving_inputs`。
  - 原 input/绑定主 turn 终态与持久 blocked 优先，shared steer 保留自身 `requestId` 并按 canonical 输入判定驱动与停止；queued/discarded 独立解释 delivery，内部 `next-step` 不透传。
  - 无真实 driver 的开放输入为 blocked；generation 复用权威 attempt 选择，原 direct answer 的完整 succeeded attempt 或 result 才进入 validating，业务 completed 才返回 output。
  - 仅复制获准公开字段与 workflow.progress（含 null/false/0），不读取正文或私有 checkpoint，不拥有 I/O、授权、时钟或恢复。
  - 合同见 [F11 inputs 设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-inputs.md)。
  - 公开 `Session::find_input`、`list_inputs` 与 `watch` 已接线；业务 progress 的显式 save 在 [session](../../session/README.md)。

- `judged(records, order, request_id, turn, conversation)` 与 `verdict_of(attempt)`：恢复要重放的那个判定——一条已提交 attempt 是不是某输入自己那条 answer 采样上的失败。
  - `judged` 复用 [records/attempt](../../records/attempt.rs) 的混键裁决与 [request.rs](request.rs) 的冻结 `owner` 链（只解析归属，不核对引用记录的现状），
  - 按 `purpose`（`answer` 或缺省）与 owner 的 `submissionId`/turnId/conversationKey 收窄到输入自己，
  - 并且只让**最后一条匹配请求的最后一条 attempt** 说话：更早的失败是被这一轮越过的历史，
  - `pending` 是一次被打断的发送。
  - `verdict_of` 只认 `failed` + 非空 `code`（`stop-unknown` 是停止决定对未确认发送的收尾，不是判定），诊断原样取记录上的 `details`（再过一次 `public_diagnostics`，持久过的值原样通过）。
  - 它不派发、不重新推导原因、不做 I/O 或授权；身份读不出来就是 `corrupt-session`。
  - 恢复因此可以照记录重放同一份 `code` 与诊断，见 [session/README.md](../../session/README.md) 的重放段。

- `tool_events::ToolEventCursor::prepare(records, order, commit_seq, active_tool_calls, conversation_id, call_refs)`：观察流一条通知的惰性工具 metadata 选择与逐项解释。
  - turn→owner binding 从冻结 request owner 建（main turn 取 turn.requestId 为 canonical 输入，其余取 owner.submissionId；恢复换生命周期后被替换轮次的调用仍按原 binding 校验），`visible` 沿 [`activity.rs`](activity.rs) 同一轮次过滤只约束选择。
  - 身份损伤（call 键/ref 不一致、turn 无 binding、`requestId` 非 canonical）在构造期即 `corrupt-session`，不存在投递后才暴露。
  - 初始选择 `None` 按原 call 首插序遍历可见调用；`call_refs` 按通知原序首次去重、未知忽略、不合成删除事件。
  - 每项交付时才解释 status（复用 [`facts.rs`](facts.rs) 的 `call_status` 配对/活性规则）、saved 时间（缺失为 null，不补时钟）与 `argsDigest`（保存摘要严格复用、内联原串 SHA-256、`argumentsRef` 标记为 null，不读附件、不解析参数、不序列化正文）。
  - 事件为精确 11 字段 `{type,sessionId,commitSeq,conversationId,turnId,callRef,name,status,startedAt,finishedAt,argsDigest}`。
  - 本模块不持有 Session、不做 I/O 或授权；Session 逐项当前 read 与组额度见 `session/watch.rs`。
  - 构造期选择与 digest/身份损伤单测在模块内。

- preview 生产不在本模块，仍由持有句柄的 Session（`capture_runtime`）生成；本模块只做身份绑定投影。
- activity、input 状态/消息与真实预览（delta/partials）事件观察已由 Session 固定原路径/原 owner 与同边界运行摘要，逐项当前 read 授权后交付（接线见 [session/watch.rs](../../session/watch.rs)）。
- 整个 loop 的完成百分比不在投影面：`session.loop` 只说明调度在等什么，单轮观察结束不等于 loop 停止。

## 文件

文件 | 当前功能

- [`context.rs`](context.rs)
  - 选定原 request 的纯数值预算投影、安全整数/未知/输出预留一致性校验及无正文/attempt依赖测试；公开锁外授权由 `session/context.rs` 承担。
- [`response.rs`](response.rs)
  - 原 request.result 的纯七字段完整响应投影、精确结果/blocks 校验与模块内行为测试；复用 request/owner，不拥有公开 reader 或材料授权。
- [`request.rs`](request.rs)
  - 从 usage 等价迁移的原 request key/ref、完整 Owner、summary 链、input/turn/conversation 与恢复调查归属解释；`owner` 在解析之外核对被引用记录，`resolved` 只解析冻结归属（恢复读判定用）；usage/context/response 共用，activity 原算法保持。
- [`activity.rs`](activity.rs)
  - 固定选定 records 与普通本地摘要的纯活动快照、冻结 owner/历史生命周期身份、scope、实际 attempt/call 计数及模块内测试；`visible_bindings` 向 [`tool_events.rs`](tool_events.rs) 开放同一 `request-owner` binding 与轮次过滤规则。
  - 共同语义见 [session-service](../../../../openspec/specs/session-service/spec.md)，本增量边界见 [F11 设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-surface.md)。
- [`fact_scope.rs`](fact_scope.rs)
  - `FactScope` 与原 canonical 输入、精确真实 conversation／程序根冻结树选择、恢复前生命周期身份解释；不拥有公开游标、授权或分支继承策略。
- [`facts.rs`](facts.rs)
  - 有界纯工具事实页、声明/回执身份配对、实际工具运行摘要、native failed 错误码状态归一化（`call_status` 由 [`tool_events.rs`](tool_events.rs) 共用）、参数与证据内容地址引用，以及模块内范围/状态/边界/纯度测试；
  - 合同见 [tool-conversations](../../../../openspec/specs/tool-conversations/spec.md) 和 [F11 facts 设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-tool-facts.md)。
- [`tool_events.rs`](tool_events.rs)
  - 观察流一条通知的惰性工具 metadata 游标：
  - `request-owner` binding、activity 同规则轮次过滤与构造期身份校验、`changed-ids` 原序去重、逐项 status/saved 时间/argsDigest（保存摘要、原串 SHA-256、引用标记 null）解释及模块内选择/损伤单测；不持有 Session、不读附件、不解析参数。
- [`inputs.rs`](inputs.rs)
  - 原输入固定路径上的纯 `InputView`、普通 canonical driver 摘要、原终态与投递状态、generation 协议/业务完成区分及模块内行为测试；不提供公开 Session 入口。
- [`views.rs`](views.rs)
  - `submission_view` 终态投影（失败终态含可选 `details` 与派生的 `retryable`）、`model_retryable` 重试分类的唯一派生表（含与协议层字面码比对的枚举测试）、`session_view` 摘要投影、`loop_view` 调度段投影、`message_page` 物理下标分页与 `DEFAULT_LIMIT`（含自检）。
- [`verdict.rs`](verdict.rs)
  - 恢复重放的判定读取（`judged`/`verdict_of`）：
  - 输入自己那条 answer 采样、最后一条匹配请求的最后一条 attempt、`stop-unknown` 之外的失败判据与记录上那份诊断，含归属/采样角色/最后一条 attempt 的模块内测试；不提供公开入口，不做 I/O 或授权。
- [`usage.rs`](usage.rs)
  - 固定物理 records 的 scope 选择、五项 usage/缓存覆盖聚合、三维冻结身份分组与纯函数单元测试；
  - 共同语义见 [usage-statistics](../../../../openspec/specs/usage-statistics/spec.md)，本增量边界见 [F11 设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-surface.md)。

`usage.rs` 是单文件叶模块，没有子目录；父模块在 [../surface.rs](../surface.rs) 中以 `mod usage;` 声明。

## 共同合同

- [根 openspec](../../../../openspec/) · [interactive-channel](../../../../openspec/specs/interactive-channel/spec.md)（重连与跨输入补历史） · [loop-channel](../../../../openspec/specs/loop-channel/spec.md)（每轮可查询的进度）

[上一级](../README.md)