# surface:已提交事实的只读视图

**用途**:从提交记录和必要的本地活动摘要派生 SDK 调用方可读的 activity/facts/progress/preview/tool 事件与用量聚合视图。

**架构位置与职责边界**:三层模型中的 surface——timeline 的用户侧投影(区别于 context 的 LLM 投影);读取时派生、不追加持久事件、不拥有执行任务。读范围和授权由 session 协调。职责详情见 [arch_example/core/surface](../../../../../arch_example/core/surface/README.md)。

**当前功能**(F1-F5+F8、F11-1):

- `submission_view(record, turn=None)`:终态结果 → `Submission.wait()` 投影:turn 拥有终态时由它给出 completed → `{status, output}`(interactive 的 end 收束时 output 为校验后的 end 参数),cancelled → `{status}`,failed/blocked → `{status, code}`(blocked 表示当前授权无法确认的检查点);无 turn 的记录(排队输入的 discarded、generation/workflow/loop 自己的 input 记录)按自身投递态投影,discarded → `{status, code}`(code 为原原因)。它是回放终态记录的唯一读取点:缺 requestId/status 或该状态必需的 output/code 时按 corrupt-session 503 收尾,不抛裸 KeyError。
- `session_view(sessionId, channel, kind, status, createdAt, loop?)`:Session.view() 最小摘要(sessionId/channel/kind/status/createdAt;status 由 session 选取开放 turn、待启动队列或最近主 turn 终态);loop session 另带调用方给定的 `loop` 调度段(running/waiting/stopped/blocked、active、轮计数、anchorAt/intervalMs/nextAt、stoppedAt/blocked),不含轮次正文。
- `history_page(records, *, cursor, limit)` / `message_page(messages, cursor, limit)`:纯消息分页。前者只接受完整线性物理 records(`conversation:main` 缺失或与 count/物理消息不一致 → corrupt-session 503);后者按消息自带的物理 `index` 筛选,因此也可分页稀疏的分支原消息列表。两者只返回 `{messages,nextCursor}`,cursor/nextCursor 为整数或 None,默认 limit=50、范围 1–200,非法边界为 invalid-input。0 号前缀不返回,tool 只带有界投影文本和原调用引用,证据原值、child/调查正文不进主消息页。SDK 的固定分支解析、当前来源授权、五字段响应及字符串游标归 [session/history](../../session/history.py),它校验全物理消息后传可见原文给 `message_page`;不把稀疏 records 送入连续 `read_messages`。纯投影签名与独立测试保持不变。watch 尚未接线。
- `session_activity(records, commitSeq, *, runtime?)`(F11-1):一次固定提交边界上的活动快照——每个已提交 input 的投递阶段、每个冻结请求的两条归属轴(`origin` 执行类与 `purpose` 采样角色)/提交状态(请求指向 turn 时按 turn 状态,否则按 input 状态)/真实 conversation、仍绑定 pending attempt 的 preview;运行时摘要只区分在途(`running`)与孤儿(`unknown`)。
- `tool_facts(records, commitSeq, *, scope, runtime, cursor, limit)`(F11-1):已提交工具调用的有界分页事实——身份、公开状态、写入时有界参数(原样或引用化)、结果**引用**(callRef/field/bytes/sha256),原值不内联;limit 上限 100。
- `usage_view(records, commitSeq, *, requestId, investigationRef)`(F11-1):按原始 attempt 逐字段确认的用量聚合(observed/finalAttempts;`byModel`、`byOrigin` 与 `byPurpose` 三个分组各自分区同一批 attempt,均合计到 totals);冲突记录整次读按 corrupt-session 拒绝。冻结请求自身携带两轴归属 `origin`(执行类:generation/interactive-turn/investigation/loop-round/child-`<kind>`)与 `purpose`(采样角色:answer/summary/ask)以及 `owner`(A16/PV),真实 session 的整会话读取与按 input/调查范围读取因此走通;缺归属字段(含空串/错类型)的记录按 corrupt-session 整次拒(0.1.0 无旧卷迁移承诺)。

以上投影都不 async、不 I/O、不读 session、不授权;读范围与当前读取权由 session 协调。

未实现:progress/preview/工具事件的独立读取入口、完整 transcript/export、观察流与 session 侧分页接线(F11-2)。

**文件**

- `__init__.py`:包入口,再导出 `submission_view`/`session_view`/`message_page`/`session_activity`/`tool_facts`/`usage_view`。`history_page` 本轮只在 `views` 模块内可达,不进包入口;F11-2 收敛分页公开名时一并处理(投影层按仓库规则不作为公共 API)。
- `snapshot.py`:一份 records 快照的读取原语(身份、按类索引、`owner` 的 summary 链解析、运行时摘要),是投影层内唯一按 journal 键前缀索引事实类的位置。`owner(requests, request)` 沿 `summaryFor` 回溯一个冻结请求的业务归属(输入/turn/conversation),与执行类 `origin` 字段无关——归属沿摘要链承继,执行类从不承继。`requests`/`attempts`/`turns` 以键为身份:`request:<requestRef>`、`attempt:<requestRef>:<number>`(在最后一个 `:` 处切 ordinal)与 `turn:<turnId>`;值内同名字段出现且与键分歧即 corrupt-session(turn 的 `turnId` 必须与键一致)。旧 `attempt:<requestRef>` 键继续可读(ordinal 取记录值);同一 `(ref, number)` 的两种键形态只计一次——新键优先、被取代的 pending 形态不计、两终态形态值不同则 corrupt。主 conversation 的键与物理顺序规则由 [conversation](../conversation/README.md) 持有(`RECORD_KEY`/`read_messages`),`views.py` 从那里读取而不自行编码键规则。
- `views.py`:submission 终态投影、session 摘要投影、消息物理分页(快照历史 → 有界页)。
- `activity.py`:活动快照投影;`facts.py`:工具事实分页;`usage.py`:用量聚合。

**共同合同**:[根 openspec](../../../../../openspec/) · [session-service](../../../../../openspec/specs/session-service/spec.md) · [interactive-channel](../../../../../openspec/specs/interactive-channel/spec.md) · [usage-statistics](../../../../../openspec/specs/usage-statistics/spec.md)
