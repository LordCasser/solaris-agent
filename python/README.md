# Python 语言包

## 用途:

solaris-agent monorepo 的 Python 原生实现分包,交付进程内 agent SDK(`solaris_agent`)。

## 架构位置与职责边界:

- 与 `typescript/`、`rust/` 并列的三语言原生实现之一,消费根 [openspec](../openspec/) 共同合同;对外 HTTP 路由、认证、部署归使用方,SDK 只提供进程内 API([目标结构示例](../arch_example/README.md))。
  - 旧实现(含全部代码、测试与文档)已于 2026-11-02 整体存档至 [`archive/python_old/`](../archive/python_old/),本目录按 arch_example 目标十目录结构(无 http/skill/proposals/adapters)从零重建。
  - 版本遵循仓库规则:`0.1.0` 是首个正式发布基线;后续正式发布时三语言包统一递增,schema 仅在共同结构或语义变化时独立递增。

## 当前功能:

- F1 generation 最小闭环 + F2 持久化与恢复 + F3 错误与停止 + F4 interactive + F5 工具 + F6 workflow + F7 委派 + F8 loop 已落地——`define_generation_channel` /
  - `define_interactive_channel` / `define_workflow_channel` /
  - `define_loop_channel` / `define_tool` →
  - `create_agent_server(registered_tools?)` →
  - `create_session` →
  - `session.submit` →
  - 上下文组装 →
  - 模型调用(interactive 为多轮工具循环;workflow 为检查点阶段循环+隔离调查;loop 为每轮一次这样的 workflow 输入)→
  - JSONL 持久化(每批 write+flush+fsync)→
  - `Submission.wait()` 终态;
  - 协议可注入(fake/ChatCompletions)。
  - F2:装配即卷锁(锁文件+fcntl,单写者,冲突 volume-already-open 409;锁持有至显式 `close()` 或进程退出,不随 GC 释放)、
  - `create_session` 惰性冷加载重放(已终态 input 跨进程返回原结果不重跑、同 requestId 幂等持久;按 `(channel, session_id)` 登记,重开核对持久 record 的 channel 与 owner principal,错放 corrupt-session、他人 forbidden 403)、
  - `AgentServer.recover()` 显式恢复(workflow session 以检查点为锚续行,blocked 检查点按 kind 续行,其余未终态 input 以 result-unknown 失败收尾)、
  - 损坏分级(无换行尾行先按完整批次判据补换行保留,解析失败才截断尾修;中间坏行 corrupt-session 503)、
  - journal 写故障 faulted 后拒绝一切后续 append(storage-failed)、
  - `AgentServer.close()` 关闭全部 session 与卷锁(closed 后 create_session → server-closed 503)。
  - F3:`session.cancel()` 持久停止决定(`stop` 记录 + cancelled 终态同批提交)并协作取消在途 attempt,停止优先(迟到结果/异常不得覆盖 cancelled,已提交终态不被回退);
  - channel `limits.timeoutMs` 在 submit 起算绝对期限,派发前与等待时到期即 failed/deadline;
  - 错误码集中登记(`util/codes.py` + errors/README),授权三态 false→forbidden 403、不明→authorization-unavailable 503 并落 blocked 检查点(`wait()` 返回 `{status:blocked,code}`);
  - `AgentServer.close()` 改为 async,先取消并等待在途任务结算再关 Journal 与卷锁。
  - **S1(取消目标与停稳等待)**:`session.cancel(turn_id=...)` 只换目标解析——按 turnId 找到主 conversation 绑定的输入后走完全相同的停止批(停止决定、turn cancelled 终态、排队处置、未配对调用闭合、child 级联);
  - 未知或非主对话的 turnId 为 `nothing-to-cancel` 409,已终结目标只读返回原终态(取消回执丢失可重试而不波及之后的 turn)。
  - `await session.when_idle()` 以 `branches.open_work` 这一与 rewind/safe-points 同源的忙时判据判定停稳:归零即返回,否则等待活动提交任务的驱动结算后重数;
  - 不再有任何活动任务(如 blocked 检查点、孤儿 pending attempt)即视为停稳,入口不写记录、不派发、不恢复、不建第二状态所有者。
  - **S2-a(取消的 `scope`/`queue` 两参数)**:`session.cancel(turn_id=None, *, scope=None, queue=None)` 参数化既有停止批而不新增停止路径,
  - `cancel_choices` 做取值规范化与按 kind 缺省补全(未知取值 `invalid-input` 400,复用既有码)——`scope`(`current-turn`/`session`)只在有未来触发可停时可见:loop 的 `session` 额外把 `_loop_stop()` 放进停止批、
  - `current-turn` 改带本轮自己的调度修订让下一固定点照常触发,
  - 其他 kind 两值等价,
  - 缺省 loop=`session` 而其他 kind=`current-turn`;
  - 等待中的 loop 没有当前轮,`current-turn` 因此 `nothing-to-cancel` 409,`session` 仍只写调度停止。
  - `queue`(`discard`/`preserve`)管 next-turn 排队输入:缺省不写字段(旧 `stop` 记录天然按 discard 读),
  - `preserve` 把 `"queue": "preserve"` 写进 `stop` 记录并跳过停止批的丢弃级联,
  - `stage_discards` 因此多一个 `keep` 排除形参(供 S2-b 的同批新输入)。
  - **保留即须推进**:`cancel` 收尾后无条件 `interactive.pump(self)`,且顺序不可与 `_record_stop_unknown()` 交换(后者按"全局最新 pending attempt"判定,先推进会让新 turn 刚登记的 pending 被误标 stop-unknown);
  - 恢复与迟到收尾读同一字段决定是否丢弃(`close_turn` 的 `_stop_preserves_queue`),`recover()` 关闭被打断 turn 后也 pump 一次,覆盖"崩溃在停止批之后、pump 之前"的窗口;
  - 无 stop 决定的业务失败仍按缺省丢弃队列。
  - 测试见 `tests/test_s2.py`(6 项),含崩溃重开后的保留与推进。
  - **S2-b(事务化打断并发送)**:`session.interrupt_and_send(*, request_id, content, turn_id=None, scope=None, queue=None, branch_id=None)` 把「新输入的 queued 接纳」与「停止决定」组装进**同一批再 append 一次**(合同见根 spec「事务化打断并发送」),
  - 原子性直接来自单批落盘(Journal 每批整行落盘或整行失败),
  - 故"已取消但新指令未进入"在日志里不可表达、本入口没有回滚逻辑。
  - `request_id` 兼作全 session 幂等键:每次先保留 cancel 授权,命中后再核对当前 read,通过才返回原 `Submission` 且不再停别的 turn;本次非法 branch/content/turn 不覆盖旧 ID。
  - 空闲(无目标/目标无 turn/turn 已闭合)退化为纯接纳并走 `submit`,不写无目标的 `stop` 记录。
  - 丢弃级联排除本批新接纳的输入:`stage_admission` 产出的记录尚不在投影里,`keep=(request_id,)`/`pending=(admitted,)` 把它显式交给级联再排除,故级联只覆盖**决定之前**排队的输入(测试断言先排队的兄弟被丢弃、新输入不出现 discarded)。
  - 容量按本批留下的队列判——`preserve` 包括原队列与本次新输入，`discard` 释放普通 followUp，但保留的 steer 仍须与新输入一起复查；超限不停止旧 turn、不接纳新输入。
  - 提交后与 `cancel` 走同一收尾链(有界 join → stop-unknown → 最后 pump),新输入在此被推进为下一轮。
  - 测试并入 `tests/test_s2.py`(共 10 项:成功路径的单批断言、`invalid-input`/`queue-full` 零批次、重放不停后一个 turn、空闲退化)。
  - **F4(interactive)**:`define_interactive_channel` 声明主 conversation(每输入接纳起算期限、可选 `maxQueuedInputs` 队列容量,instructions 冻结为前缀消息),
  - session 首建批次写入主 conversation 与 0 号前缀消息(guard 围栏+指令,context 组装前缀仅一次),
  - 被纳入的输入在其启动批次建 turn(running;终态只写在 turn 上,输入只保留投递态);
  - followUp FIFO 队列——活动 turn 未终态时新输入持久排队(不延长原期限)、turn 终态后先把过期队首保存为 discarded/deadline（不建 turn、不追加用户消息、不派发模型），再按原期限启动下一有效项；
  - 停止后推进与显式恢复遵循同一规则、声明容量超限 queue-full 429;
  - 主 turn 失败/取消在同一批次按 queue 选择处置后续 followUp，未 claim steer 同批退回 next-turn（原原因及期限保留；
  - blocked 头仍保留队列）,assistant 消息与终态同批入历史且下一轮请求按序携带全部已提交消息;
  - `session.messages(*, branch_id=None, head=None, cursor=None, limit=50, until_commit=None)` 按固定路径分页公开 turn 原消息(前缀不返回,字符串 `nextCursor` 固定分支/head/物理上界),
  - `view()` 报告 kind=interactive 与活动状态;
  - 重启后 recover 以 result-unknown 关闭被打断 turn，按原停止选择处置 followUp，未 claim steer 同批退回 next-turn,被打断 turn 已提交时 recover 直接续跑队首(需在宿主事件循环内调用)。
  - F5(工具,interactive 主 turn 与 F6 调查共用;generation 仍无工具):`define_tool`(保留名 end/read_artifact 拒绝;parameters/parse/execute/toModel/sources/replay 声明)→
  - server 级 `registered_tools` 注册 + channel `tools=[...]` 上限(装配取交集,未注册名 invalid-channel);
  - 带工具的对话每轮请求冻结用户工具 + 注入系统工具(read_artifact/end)的 schema;
  - 模型 toolCalls →
  - assistant toolCalls 消息先入历史 →
  - 批次校验(end 独占:混合批整批 not-executed/invalid-batch)→
  - 缺省逐 call 串行(S6 显式有界分组见下文):execute/read 逐次授权(false→
  - not-executed/forbidden 零外部调用;不明→
  - blocked)→
  - rawArguments 持久(running)→
  - parse+schema 校验(失败→
  - failed/invalid-arguments 不派发)→
  - execute 回调 →
  - 证据(≤8KB 内联,超限写 session 级 `<sessionId>.artifacts/<sha256>.json` 记 `{artifactRef,bytes}`)→
  - toModel(证据副本)/有界 JSON 文本投影(UTF-8 8KB 上限+截断标记)→
  - call 终态与 tool 消息同批配对,
  - 下一轮请求按序携带;
  - turn 内 `limits.maxToolCalls` 上限(超出→failed/tool-limit);
  - read_artifact 系统工具按 artifactRef+offset/limit 有界读取(action=read 授权);
  - end 单独成批经参数校验后以 end 参数为完成候选;
  - 失败/取消/恢复时未配对调用同批闭合(未派发→not-executed,running→failed 携原因),历史始终保持配对。
  - F6(workflow,第三类 channel):`define_workflow_channel(name, version, execute, initial, advance, read_output?)`——`execute.configurations[name]={model,instructions,sampling?,tools?,end?}`(装配时每配置独立解析 provider/model/工具名单;`end` 为调查完成候选 JSON Schema),
  - `initial(content?)` 解析输入为工作流 state,
  - `advance(checkpoint, ctx)` 每阶段一次驱动,
  - `read_output(output, state)` 终验;
  - submit 即建持久检查点(`workflow` 记录 `{state, saved{}, investigations{}, requests{}}`,接纳与首版同批),
  - 宿主经 `WorkflowContext`(包根导出)推进:`ctx.save(value)` 阶段结果入 `saved` 并落新检查点 revision,
  - `ctx.finish(output)` 终验通过→input completed(异常→failed/invalid-output),
  - `ctx.request(key, configuration, material?)` 无工具直接采样(文本按稳定 key 缓存进检查点,同 key 找回不重采样),
  - `ctx.investigate(key, configuration, material?)` 创建/复用隔离调查 conversation(系统前缀自动声明 end 完成义务;工具循环复用 F5 全链路含 end 独占/证据/配对;调查成功只能来自按配置 schema 校验的有效 end 候选,普通文本停止以运行时反馈纠正后继续;创建/终态与检查点 `investigations` 登记同批),
  - `ctx.tool_facts/read_tool_value` 按 callRef 读取已提交调用事实与证据原值(前置 read 授权);
  - 稳定 key 跨阶段找回已完成请求/调查;
  - 恢复以检查点为锚——被打断调查以 result-unknown 收尾(未配对调用同批闭合)后 advance 从最后检查点续行;
  - 取消/失败与调查收束同批且停止决定优先;
  - advance 无保存无完成→failed/workflow-no-progress,宿主异常→failed/internal-error,授权不明→blocked 检查点;
  - 调查的 turn/工具消息不进入公开消息面(`session.messages()` 仍为 interactive 专属)。
  - **F7(委派,core/conversation/delegation)**:channel 以 `delegation={"maxGeneration","maxChildren","targets":{name→conversation 配置(必须带 end schema)}}` 声明受监督子对话目标(装配逐 target 解析 provider/model/工具;interactive 主 turn、workflow 调查与委派 child 的请求工具面按对话代数注入 `conversation_create/observe/cancel/message` 四个保留系统工具,深度达标即隐藏 create,四个名字与 end/read_artifact 同为保留名)——`conversation_create` 同 turn 同稳定 key 幂等找回(换 target/material →
  - delegation-key-conflict),
  - child 为隔离 conversation(记录 `conversation:child:<父turnId>:<key>` 携带 parent 链/代数/status,前缀含 end 义务与自身/父级 conversationId,开口即 material)并与创建回执**原子提交**,
  - 随即独立任务驱动(完成只能来自按 target end schema 校验的 end 候选,复用 F5 工具链与 F6 调查循环,父输入期限);
  - `conversation_observe` 返回有界活动摘要(身份/代数/状态/活动/计数,不返回历史),
  - wait=true 持久接纳后在串行边界做**等待环检测**(隐式父⇒子 join 边 + 已接纳 observe 显式边,成环 → failed/wait-deadlock 工具回执不崩会话)并挂起原调用至任一目标终态(wait-any,无新模型请求;期限到期 → turn deadline);
  - `conversation_message` ask=目标闭合边界快照+固定指令+问题的一次**无工具采样**(目标模型、发送方计量,answer 沿原调用回执)、send=以 callRef 为稳定身份的收件接纳(accepted 回执与 inbox 记录同批,不推进目标执行,接纳提交后只唤醒 observe 等待者),
  - 目标每轮前按序消费为标记发送方的内部 user 消息,
  - 收束时未消费消息显式 discarded;
  - create/send/ask 交付材料经当前 read 授权复核(拒绝 → conversation-forbidden);
  - `conversation_cancel` 仅停直接 child 并级联后代(调用闭合/turn 关闭/inbox 丢弃/只取消该子树的任务,同 turn 兄弟照常驱动);
  - 父对话成功提交前先消费已接纳消息再等待全部 children 终态(消息到达即由下一轮重判,end 可被推迟且回执照常配对);
  - 恢复按挂起点区分——挂起在已接纳 observe 等待上的主 turn/调查/child 从原 ToolCall**续等**(子树递归),其余中断点以 result-unknown 收束并级联。
  - **P1 修复批(Python,2026-11-02,`tests/test_p1_fixes.py` 12 项回归)**:①已保存停止决定命名其停下的 input,重启后 recover 沿停止决定真实收尾为 cancelled(不再谎报成功或让 `wait()` 挂死),停止之后接纳的输入不受影响;
  - ②回放 input/视图形状校验(缺 requestId/status/output/code)按 corrupt-session 503 收尾而非裸 KeyError;
  - ③attempt 改为派发前登记 pending、终态以同一 journal id 补全(崩溃不再留下无痕调用,取消/关闭的迟到结果不得补成成功);
  - ④驱动任务兜底把 ServiceError、未预期异常及 `Exception` 之外的主机回调失败都写成持久终态(internal-error,落盘失败仍发布同一 code;进程级信号落盘后继续上抛);
  - ⑤session/server `close()` 在非 ServiceError 失败后仍关 Journal 并释放卷锁(try/finally);
  - ⑥取消/关闭等待驱动任务结算带上界(输入期限 + 60s 固定宽限,无期限用固定宽限),超时不再等待并把被放弃 attempt 记为 failed/stop-unknown(close 仍保留 accepted 可恢复检查点);
  - ⑦generation `limits` 校验错误码改 invalid-limits;
  - ⑧最小上下文预算:目录模型声明 `contextTokens` 时按 wire 输入 UTF-8 字节/3 加输出预留判定,超限派发前 failed/context-budget,`maxOutputTokens` 取 sampling 与目录上限的较小值。
  - **P0 第二批修复(Python,2026-11-02,`tests/test_p0b.py` 9 项回归+变异验证)**:①轮内停止优先——模型结果交回时前置复查输入是否已 settled(interactive `_after_result` 与 workflow 调查 `drive`),
  - 已停止/终态即整体丢弃迟到结果(零外部执行),
  - 已入史的 toolCalls 以收束原因等价闭合(not-executed/cancelled);
  - `commit_candidate` 对非 active 调查条目拒绝改写,迟到 end 不得把已取消调查覆盖为 completed;
  - 主 turn 开跑前经 `stage_stranded_closures` 闭合挂在已闭合 turn 下仍 running 的调用(含取消后才提交的 toolCalls),重启后下一轮前同样闭合,wire 历史配对不变量恢复可救。
  - ②授权-执行一致——逐 call 执行链改为 parse+schema 先(prepared 快照随 raw 事实持久)→授权(看到 prepared 值)→执行(同一份快照);parse 失败仍先于授权不派发;授权不明时该调用即闭合 not-executed 并配对(不再留 running 悬空)。
  - ③参数唯一持久——rawArguments 序列化 >64KB 时 assistant 消息、call 记录与 attempt toolCalls 统一替换为 `{"argumentsRef":sha256,"bytes":N}` 标记串(内容寻址 artifact,复用 evidence 机制,read_artifact 可分片读回),
  - prepared 超限同样引用化(`{preparedRef,bytes}`);
  - 派发前预检:原文 UTF-8 >1MiB 或 parse 扩展后序列化 >1MiB → not-executed/tool-arguments-too-large(不写超限参数文件、不派发);
  - 200KB/490KB(含引号逃逸)/520KB 参数场景全部完成且每批 ≤1MiB。
  - **P1 第二批修复(Python,2026-11-03,`tests/test_p1b.py` 18 项回归;逐项变异验证)**:①read_artifact 批级单次授权——一次读取只发一次 action=`read`(tool=该调用自己的 prepared 参数),
  - 授权不明使该调用 not-executed 并整 turn blocked(不再误译为 failed),
  - sources 取产生该证据的工具所声明的来源;
  - ②证据读取按来源授权,workflow `ctx.tool_facts`/`read_tool_value` 的 access 带 tool+sources,并**绑定本 submission 归属**(call 与其 turn 的 requestId 必须等于本次输入,跨调查/跨输入 → `invalid-workflow-call` 且不发起授权);
  - ③read_artifact 分片始终前进——offset 落在多字节字符中间时向前对齐字符起点,剩余预算装不下一个完整字符则 `invalid-arguments`,不返回空成功分页;
  - ④workflow `save`/`finish` 提交前复查停止、期限与当前执行授权(不明 → blocked),已生效决定不被阶段或最终成功越过;
  - ⑤直接 request 的成功 attempt 与稳定 key 缓存同批提交,崩溃窗口不再重采样;
  - ⑥内联证据被 `to_model` 放大超限时先物化 artifact 再在截断标记里给出可读的 artifactRef;
  - ⑦end 终态补 `evidence`(结构化候选值,可经 `read_tool_value` 读回),interactive 的 end 参数经该 channel 声明的 `read_output` 校验(无声明时至少要求 JSON 对象);
  - ⑧call 记录的 `error` 补 `message`(与回执文本同句,design-f5 形状);
  - ⑨workflow channel 可选 `limits.maxModelCalls`/`maxToolCalls` 限定单个调查的模型轮与工具调用数(超出 → 输入 failed/`model-limit`|`tool-limit`;遗漏 end 的纠正循环与被禁 end 的循环因此有界)。
  - **P0 第三批修复(Python,2026-11-03,`tests/test_p0c.py` 8 项回归+逐项变异验证;Rust F5-F7 review 证实的 Python 同族缺陷)**:①授权窗口内的逐 call settled 复查——第二轮只把复查放在"进 batch 之前",
  - 一次批次里前一个调用停在宿主 `execute` 上时,
  - 另一任务可落盘停止决定并闭合本 turn 未配对调用;
  - 共享链现在在每个调用授权返回后、真正派发前再读一次输入是否已 settled,已收束即按收束原因闭合为 not-executed(零外部动作、不改写已闭合记录、不重复配对回执),用户工具/`read_artifact`/standalone end/委派路由四个派发点同样覆盖;
  - 委派调用因此不再在停止后建立带驱动任务的 child(否则留下父输入已收束而 child 仍 working 的孤儿树,冷重放按 working 归属核对判 corrupt-session)。
  - ②`open_running` 幂等守卫——已非 running 的 call 不被迟到批次改回 running,`commit` 同样不改写、不重复配对;迟到批次自己的调用随后由 `close_late_result` 按收束原因闭合成 not-executed 并恰配一条回执(wire 保持可配对)。
  - ③`child.close` working 守卫——模型侧 `conversation_cancel` 或会话停止收束子树后,child 自己的迟到 end 不把 cancelled 改写成 completed、不发布候选;
  - carrier 自身终态门(见本段末「局部取消与迟到结果」)再把它挡在工具批次之前,按 child 自己的收束原因闭合成 not-executed。
  - ④已收束输入的迟到结果闭合——共享单轮此前对带 `qualify` 的载体(invocation 调查与其 child)在 attempt 未被采用时直接返回,迟到结果永远到不了 carrier 自己的已收束分支;
  - 现在按 `_record_attempt` 未采用的三条事实区分:关闭中仍抛取消;
  - 输入已 settled 时把不带 `responseRef` 的结果交给 handle;
  - 输入仍 running 且载体带 `qualify`(调查/invocation child)时照旧直接返回,结果不进入 handle 或任何 correction,由其撤权方决定后续;
  - 输入仍 running 且载体无 `qualify`(interactive 主 turn)时保留既有行为——未采用的纯文本仍按旧形状完成 turn、不猜 `responseRef`、请求不记 `result`。
  - main turn 与调查丢弃已收束输入的迟到结果并按收束原因闭合已入史调用;
  - 委派 child 的 `handle` 在进 batch 前分流(`_discard_late`):迟到 assistant toolCalls 先入史(保持配对),每个未启动调用按该 input 的收束原因(停止 → cancelled)闭合为 not-executed 并恰一条回执,`end` 不执行完成动作、不发布候选、已提交终态与 turn 不改写。
  - **F8(loop,`tests/test_loop.py` 14 项)**:`define_loop_channel(name, version, interval_ms, execute, initial, advance, read_output?, delegation?, limits?)` 声明固定间隔 loop——`execute` 复用 workflow 配置形态,
  - `initial(content?)` 每轮把固定输入解析为该轮 state,
  - `advance`/`read_output`/`delegation` 同 workflow,
  - `limits` 接受 `timeoutMs`(本轮期限)、`maxModelCalls`/`maxToolCalls`(单轮调查预算)及 S6 宿主 `maxConcurrentTools`(其他键 invalid-limits)。
  - 创建 session 只保存锁定配置(可安全重开),首次外部提交同批写该轮 input(`source:"external"`/`scheduledAt`/轮序)+首版检查点+调度记录并立即执行首轮(不经定时器);第二个外部 requestId input-limit,`loop-` 前缀为服务保留(外部提交 invalid-request-id)。
  - 后续轮由服务按固定时点生成(`requestId="loop-"+时点毫秒`):复用原正文、每轮重跑 `initial`、检查点从空开始(saved/requests/investigations 皆空,另带 `round` 与 `schedule{source,scheduledAt,deadlineAt?}`),
  - 调查 conversation 记录键带轮序(`conversation:investigation:r<轮序>:<稳定key>`)——轮间不继承历史、缓存与候选。
  - 节拍:时点=anchorAt+整数倍 intervalMs,同一时点最多接纳一次,`nextAt` 只前进,**下一轮严格晚于本轮收尾瞬时的第一个固定点**(10:00 起、1h、11:20 收尾 → 12:00,不补跑 11:00、不挪到 11:30),运行中唤醒跨多点只取最近已到点,空闲恢复跳过全部已到点;
  - 定时器为进程内 asyncio(`util.time.call_later`,可注入时钟)且由持久调度派生,重启后 `recover()` 依调度状态与当前时间重算重装并续行被打断的轮次。
  - 轮次终态与调度推进**同批提交**;单轮失败/到期只等下一时点(不就地重试),轮内 `initial` 失败或 `execute` 授权不明落调度阻塞且不在回调里重试。
  - `cancel()` 同批停未来触发+收尾当前轮(级联其调查/children),等待中的 loop 只写停止;`view()["loop"]` 投影调度状态(running/waiting/stopped/blocked、active、轮计数、nextAt、stoppedAt/blocked),轮次结果仍走 `Submission.wait()`。
  - 未实现:blocked 调度的显式 resume、观察(见各模块 README 的"当前功能");read_artifact 的固定材料附件与跨 conversation 引用交付随相应能力实施。
  - **F9-1(记录层,`records/timeline.py`)**:timeline 分支的记录形状、
  - 校验与派生索引已落地——`node`/`branch`/`point`/`current` 四类记录的构造与修订 helpers(frozen 分支拒绝推进 head)、
  - 从 node 事实与入参事实判定安全点的纯函数(`point_kind`、`safe_point`,turn 状态与委派收尾关系作入参,不读 session)、
  - `checked_timeline(records)` 冷重放形状+关系校验(corrupt-session 503)与索引(`chain` 祖先链、`visible` 分支+head 的节点链与物理提交窗口,兄弟分支节点不进入该范围);
  - 无 timeline 记录的既有线性 session 索引为空,`visible` 取线性默认(`current` 为 null、全部提交可见),不虚构 main 分支。
  - safePoints 查询与 rewind 命令已在 session 层落地;分支 History 与同快照摘要投影见下方 S3 说明,显式续行见下方 S3 workflow continuation。
  - **F10-1(压缩纯规则层,`core/context/compaction.py`,见 [context](src/solaris_agent/core/context/README.md))**:只做"规则与记录"这一半,
  - 不含触发与提交接线——`input_budget`/`fits` 做 §8.5 预算算术(B=W-O-H;配置非法 → invalid-limits,估值 `P < B` 严格小于才算可派发)、
  - `closed_range` 从同一消息快照、
  - `keepRecentTokens` 与records派生的闭合step结束位置选择最老合法前缀(running turn中的旧step可选;不重做配对解释;滚动压缩保持同一起点、终点只延后;无合法切点返回 None)、
  - `summary_references`/`summary_input` 构造摘要请求(指令资产 `core/prompts/compaction/summary.md` 逐字节拷入 arch_example,选区外对象不可引用)、
  - `check_summary` 采用前五类校验(非正常结束/带工具调用/五节结构不合格/空章节/引用越出选区)各返回结构化拒绝而非抛异常,
  - 按设计不进入模型修复循环、`new_compaction`/`adopted`/`checked_compactions` 定义记录形状与重放校验(滚动记录须同起点且终点严格更晚,已采用不得二次采用)。
  - 选区与校验均为纯函数:输入快照、无 I/O、无副作用,不产生任何写记录,压缩**不改前驱、不删原消息**(timeline-branches spec)。
  - 触发时机、摘要模型调用、采用提交与恢复续做属 F10-2,读路径替换块投影属 F9-3。
  - **F10-2a(压缩触发与采用提交,`core/execution/compaction.py`,见 [execution](src/solaris_agent/core/execution/README.md))**:把规则层接进执行链——每次模型派发前(`core/execution/round.py` 一处,interactive 主 turn、workflow 调查与 loop 轮次共用)`compact_before_dispatch` 先按 §8.5 判定:`P < B` 直接派发不写记录;
  - `P >= B` 且 `purpose` 属于会话轮次(interactive-turn/investigation/loop-round)且该准备位置未带 `compactionAttempted` 时,用 `closed_range`(传入records从本次固定History推导的闭合step结束位置,保留尾部按 `B/4`)选最老闭合区间。
  - 无合法选区、摘要请求自身超预算、摘要两次尝试都失败、候选被 `check_summary` 拒绝、或替换后重估仍超预算 → 一律放弃压缩,原冻结请求照旧派发并由既有派发前检查落 `context-budget`,主流程不失败。
  - 选区、标记与摘要请求记录(`request:<源>` 带 `compactionAttempted`、`compaction:<源>`、`request:<摘要>`,摘要记录 `summaryFor` 指向源请求)**同批**经既有 `journal.append` + `_apply_batch` 提交,
  - 发生在采样之前,
  - 故同一准备位置只压缩一次、摘要请求自身不再进入触发;
  - 采用时同批写 `compaction:<源>` 的 `replacement` 与新冻结请求(`replaces` 指向源、继承 `compactionAttempted`),`adopted` 的二次采用拒绝因此由记录层保证。
  - 替换块 = 保留前缀 + 一份带来源说明的摘要块 + 保留尾部;摘要块内按原顺序保留覆盖范围里用户输入的原文并标注 `[ref:message:<conversation>:<index>]` 与来源 turn,避免模型丢失用户约束(§8.5「摘要不承担逐字保留职责」)。
  - 摘要沿用源请求的模型、采样上限与期限,不带工具。
  - 读路径按同快照采用记录投影替换块已在 S3 落地;恢复续做被打断的摘要(F10-2b)、手动/提前压缩与 surface 暴露仍未实现。
  - S4已把闭合边界改为records派生的step，调查与loop同一running turn也可压缩；执行前后资格与恢复限制见下方S4说明。
  - **F11-1(surface 纯投影层,`core/surface/`,见 [surface](src/solaris_agent/core/surface/README.md))**:activity/facts/usage 三个快照投影 + 本轮收尾的公开消息分页投影 `views.history_page(records, *, cursor, limit)`(过渡名:从一份固定 records 快照取主 conversation 物理历史再交给 `views.message_page` 分页,分页规则只有一份;快照缺 `conversation:main` 或其 count/消息记录不一致 →
  - corrupt-session 503 而非空页;
  - 0 号前缀不返回、tool 回执只带有界投影文本、child/调查消息不进入主公开页;
  - `limit` 缺省 50、**上限 200**——这是 A 批登记的 Python 落后项之一,Python 此前无上限,TS 在 session 层有 `MAX_PAGE=200`;
  - 非法 cursor/limit 沿用 Python 现行 `invalid-input` 并在读取快照前拒绝,与 TS 的 `invalid-limit`/`invalid-cursor` 码差异属跨语言分页形状统一事项,留给根合同一次收敛)。
  - 全部投影不 async、不 I/O、不读 session、不授权;`session.messages` 已改接 session History(同一纯 `message_page` 继续按整数物理 index 分页,SDK 使用字符串固定快照游标),watch 接线仍属 F11-2。
  - 单测见 `tests/test_surface_message_page.py`(18 项)。
  - **A13-Python(计量确认写入面,`core/model/attempt.py`)**:成功 attempt 记录持久化 `finalFields`——`run_attempt` 把 wire 的 usage 事件折叠成累计快照(`usage` 按字段覆盖、省略保留;`finalFields` 取并集、同名只计一次、缺省或空集合不写且不清除既有确认),
  - `succeeded_attempt` 与 `usage` 写入同一记录同一批;
  - 确认只来自协议事件,result 正文/stop 与 HTTP 成功不推断。
  - 既有 `core/surface/usage.py` 投影因此能读到最终确认(`finalAttempts`/`tokens.total`/`cache` 生效,未改其代码);测试见 `tests/test_attempt_final_fields.py`(13 项)。
  - **A15-Python(失败 attempt 保留已观测计量)**:失败/取消/截断的 attempt 仍计入 spend——观测快照改由 `run_attempt` 持有(而非 `_consume` 的局部),
  - 流提前结束时已报告字段随终止异常传给调用方(错误对象类型与字段不变),
  - `failed_attempt(code, started_at, cause)` 取回后按与成功路径同一规则折叠(`usage` 按字段覆盖、`finalFields` 并集;有观测才写 `usage` 键,`finalFields` 非空才写——失败不新增确认也不撤回事件已确认的字段);
  - `stopped_unknown_attempt` 原样透传 pending 记录已有的 usage/finalFields。
  - `core/execution` 的 generation/round/workflow-context 三处失败终态把 cause 传给 `failed_attempt`(控制流不变)。
  - 投影侧无需改动:失败 attempt 的已报告值照常计入 observed(临时值口径),`incompleteAttempts` 仍按 input/output 未最终确认计数。
  - 已知缺口(未接线,待 owner 释放):`core/conversation/delegation/message.py` 的 ask 采样与 `session._record_stop_unknown` 的 cancelled/stop-unknown 路径仍不携带观测;
  - 另 `build_request` 当时未写归属字段,真实 session 的 records 走 `usage.usage_view` 曾在按归属分组处报 corrupt-session(键身份链已由 A13-P1-P 修复,见下;归属字段由 A16 补齐,字段形态由 PV 收敛为两轴)。
  - **A16-Python(冻结请求记录写入执行归属)**:root usage-statistics「冻结请求携带执行归属」落地——`core/model/request.build_request` 新增必填归属字段并写入冻结记录,
  - 取值由 `core/execution/generation.request_attribution(kind, record, conversation?)` 与各调用点共同给出(两轴形态见下条 PV-Python):`request_attribution` 判定执行类 `origin`(通道 kind 自身的值 generation/interactive-turn/investigation/loop-round,委派 child 对话取 `child-<kind>`)与 `owner`(发起采样的业务输入 requestId,采样在某 turn/conversation 内进行时附带该 turn 与 conversation 记录键;直接采样:generation 输入、workflow 阶段不附带),
  - 调用点声明本次的采样角色 `purpose`。
  - 真实 session 的 `usage_view`(整会话与 input/investigation 范围)与 `session_activity` 因此全部可读——A13-P1-P 的 strict xfail 已翻正为普通通过测试。
  - 缺失归属字段的记录按既有读取规则整次拒为 corrupt-session:0.1.0 不做旧卷迁移,`snapshot._groups`/`_owner` 的损坏语义保持不变;测试见 `tests/test_attempt_failed_usage.py`(17 项)。
  - **PV-Python(冻结请求归属字段对齐两轴终稿,2026-11-04 用户裁定 design §5.3)**:原先的单字段 `purpose=执行类` 拆成两条正交字段——`origin`(执行类,即原 `request_attribution` 产物改名)与 `purpose`(采样角色 `answer`/`summary`/`ask`),
  - `owner` 形态不变;
  - `build_request` 因此收 `origin`+`purpose`+`owner` 三个参数,各执行调用点显式声明角色:主回答采样 `answer`(generation、共享单轮 `round`、workflow 直接采样)、压缩摘要 `summary`、委派 ask `ask`。
  - 顺带修两处违约:委派 ask 此前按渠道 kind 取执行类作 `purpose`(违 conversation-delegation:120 的 `purpose=ask`),
  - 压缩摘要此前复制源请求 `purpose`(摘要与主回答不可区分)——现在 ask 的 origin 仍是发送方轮的 `interactive-turn` 而 purpose 为 `ask`;
  - 摘要请求 purpose 为 `summary` 且 origin/owner 承源请求(`summaryFor`/`replaces` 字段保留,压缩触发门禁改读 `origin`)。
  - 读侧对齐:usage 由单维 `byPurpose` 变为 `byModel`/`byOrigin`/`byPurpose` 三维(三者各自分区同一批 attempt 并合计到 totals);
  - activity 的 request 项同时投影 `origin` 与 `purpose`;
  - `snapshot.origin(...)`(实际返回 owner 的 summary 链解析器)更名为 `snapshot.owner(...)`,以免与新的 `origin` 字段同词异义,归属承继链语义不变。
  - 测试见 `tests/test_request_attribution.py`(9 项)、`tests/test_compaction_trigger.py`(摘要归属 1 项)、`tests/test_recovery.py`(重开后可读 1 项)。
  - **A13-P1-P(snapshot 键身份,`core/surface/snapshot.py`)**:`requests()` 与 `attempts()` 改以 journal 键为身份,
  - 不再读取值内可能不存在的 `requestRef`——request 键为 `request:<requestRef>`(值内 `requestRef` 可缺;出现且与键分歧 → corrupt-session),
  - attempt 键为 `attempt:<requestRef>:<number>`(在**最后一个 `:`** 处切 ordinal,键 number 与记录 `number` 不符 → corrupt-session;number 限正整数安全整数)。
  - 旧 `attempt:<requestRef>` 键继续可读,ordinal 取记录值。
  - 混键裁决按 `(ref, number)` 分组:同身份只计一次,新键优先;被新键取代的旧 pending 形态不计;两终态形态值不同 → corrupt-session(值相同幂等通过)。
  - 规则集中在 `parse_attempt_key`/`_attempt_number`/`_authoritative`;activity/usage 的消费面无需改代码(preview 仍按 `(ref, number)` 绑定,usage 仍按 ref 关联冻结请求)。
  - 修前真实 generation session 的 `requests` 索引读不存在的 `value.requestRef`,activity/usage 均在索引处 corrupt;
  - 修后键身份链与 totals 走通(`usage._rows`/`_aggregate`),全会话 `usage_view` 当时仍待 A16 补归属字段——失败点已收窄到 `usage.py` 的按归属分组与 `activity.py` 的 request 归属校验,strict xfail 钉住(A16 落地即 XPASS 转红,现已翻正)。
  - 测试见 `tests/test_snapshot_key_identity.py`(22 项,含翻正后的真实 generation 端到端读取)。
  - **A13-P1-Python 写侧(attempt 写键切到 `(ref, number)`)**:`session/session.py` 的两处写点(`_record_attempt` 与 workflow 直接采样的 `_commit_sample`)改为唯一构造点 `attempt_key(reference, attempt)` 生成 `attempt:<requestRef>:<number>`,
  - number 取自记录自身(现由 `core/model` 硬编码 1);
  - 调用方签名不变。
  - pending 与其终态(含 `_record_stop_unknown` 的 stop-unknown 修订)因此同 id 覆盖,重试的第二次尝试换 id 而不静默覆盖前一次。
  - 读点排查:snapshot 的 `parse_attempt_key`/`attempts`(含 activity/usage 全部消费面)已按 `(ref, number)` 身份读取;
  - `_pending_attempt` 与 `branches._source` 只按 `attempt:` 前缀 + 记录 `status` 判定,前缀不变故无需改动;
  - `Session.restore` 不索引 attempt 记录。
  - 真实 generation 会话落盘的键形确认为 `attempt:<uuid>:1`。
  - 测试:两写点键形与 number 一致性(generation、workflow 直接采样)、
  - pending→stop-unknown 同键覆盖、
  - 编号键重开后可读并经 snapshot/usage 读出(`tests/test_generation.py`、`test_workflow.py`、`test_recovery.py` 各 1 项;3/3 在还原旧键形时转红)。
  - **A8-Python(definitions/baseUrl 取值集,`definitions/provider.py`)**:向根 [model-catalog](../openspec/specs/model-catalog/spec.md)「baseUrl 的可观察取值集合」收敛(2026-11-03 裁决,三语言以 TS 口径为共同合同)。
  - `_http_url` 在原有判定(非字符串、`http`/`https`、可解析、有 authority、端口 0-65535)之外补上三类声明期拒绝,
  - 全部以 `invalid-provider-url`(400)落地,
  - 码名与 TS/Rust 一致无需改码表:①任何 U+0000–U+0020 控制字符或空格(此前 `http://h `、`http://h\x1f`、首尾 tab/换行被接受——`urlsplit` 会静默吞掉首部空白与任意位置的 tab/换行,而协议层以原始串组合地址);
  - ②query 与 fragment,含空的(`https://h/v1?`、`https://h/v1#`、`http://h?#`——此前空 query/fragment 被接受);
  - ③userinfo,含空 user(`http://@h/`——`urlsplit` 的 `username` 为空串,旧判定 `url.username or ...` 因此漏过)。
  - 实现用原始串上的 `?`/`#` 与 netloc 的 `@` 判定,而非解析结果:被 `urlsplit` 修复过的空 query/fragment/userinfo 在解析结果里已无法与「从未声明」区分。
  - 合法地址原样保留供 `llm/chat_completions.py` 的 `urljoin` 组合;`llm/` 未改动。
  - **A8-P2 兜底子句(Python,2026-11-03)**:根合同同句后半段「含 RFC 3986 不允许的字符或转义(反斜杠、U+007F、U+0080–U+009F、非断空格、非法百分号转义等,以原始串判定)」此前未落地,Python 因此比 TS 多接受一类地址。
  - 运行期实测:反斜杠 authority(`http://h\evil/v1`)与 C1 控制符(`http://h\x80/v1`、`http://h\x9f/v1`)被 `yarl` 判 `InvalidUrlClientError`;
  - 反斜杠落在路径(`http://h/v1\`)、U+007F、NBSP、非法百分号转义则带着非法字符进 DNS;
  - 两者都被 `llm/chat_completions.py` 的 `except Exception` 兜成可重试 `transport`,把声明缺陷报成网络故障。
  - `_http_url` 新增两个原始串守卫:`_ILLEGAL_CHARACTER`(反斜杠、U+007F、U+0080–U+009F、U+00A0)与 `_ILLEGAL_PERCENT_ESCAPE`(`%` 后须跟两位十六进制,故 `%zz`、末尾裸 `%`、`%2` 一律拒绝)。
  - 合法转义(`%20`/`%41`/`%2F` 大小写皆可)原样放行,不解码不重写——判定的是转义形式而非解读值,`http://h%41/v1` 不会被当成 `http://ha/v1` 通过。
  - 测试并入 `tests/test_provider_baseurl.py`(22 项含 90 子测试,新增 `IllegalCharacterTests` 7 项)。
  - **F8.5a-1(投递层统一,`core/conversation/inbox.py`)**:人的输入与机器投递不再各写一套"定位→授权→接纳→登记→唤醒",两条路径改走同一套五段机制。
  - `deliver(target, locate, accept, authorize?)` 跑前四段并返回待提交批次、接纳记录与唤醒决定(`wakes`:next-turn 请求推进、next-step 只登记),
  - **不提交**——每种记录形态必须落进本来就承载其事实的那一批(人的输入是 `input:<requestId>` 的接纳批次,机器投递是 `conversation_message` 的调用回执批次);
  - `claim(batch, conversation, marks, entries)` 跑第五段,把一次确定集合的追加与标记同批写入,空集合不提交。
  - 接线后语义零变化:`session.submit` 作为 next-turn 投递(受理段不新增授权检查点,create 仍在 `create_session`、execute 仍在每轮派发,故 blocked 头保留队列原地等待),
  - `conversation_message` send 作为 next-step 投递(保留材料 read 检查、只登记不推进目标、接纳提交后另唤醒 observe 等待者、形态仍是 `inbox:<messageId>`),
  - `promote` 在 turn 启动这个 claim 边界经共享 `claim` 同批释放输入/turn 修订与用户消息。
  - **记录形态仍分两种,不合并**:人的输入是公开业务事实(进 view/messages),内部投递是协调材料(不进公开投影)。
  - `deliver` 的定位参数不含 branchId(本轮无分支语义,签名留作可扩展),F8.5b 的 cancel scope/queue 与 F9-3 continuation 在此之上扩展。
  - 测试见 `tests/test_delivery.py`(6 项:两路径同经 `deliver` 的证据、两种形态仍不同、接纳后/消费后崩溃的续消费与不重复、快照期间新 send 留给下次、promote 经共享 claim);
  - 八处变异(两路径各自绕开 deliver、promote 绕开 claim、claim 提交空集合、claim 丢掉持久标记)逐项转红。
  - **(A14 已按用户裁定回滚:wire 层不做跨字段/重报拒绝,仅形状归一与累计折叠;原条款自根 usage-statistics 删除)**

## 局部取消与迟到结果(Python,`tests/test_local_cancel_late_tool.py`):

- `conversation_cancel` 只把目标 child 的 conversation 记录写成 cancelled,而接纳它的父输入仍在 running,所以 `_input_settled` 看不见这次局部停止;只按输入收束分流时,吞掉协作取消的协议仍交付的那一轮会进入 `run_batch` 派发工具并记成 succeeded。
  - `child.drive` 的 handle 因此在进 batch 前先读 child 自己的 conversation status(`_own_close_code`):非 working 即走与输入已收束相同的有限收尾——带 toolCalls 时先 `commit_assistant` 入史,
  - 再由 `close_late_result` 把每个调用闭合成 not-executed 并恰配一条回执,
  - 原因优先取该 child 终态自己的 code(局部取消 → cancelled,无 code 时取它自己的状态);
  - `end` 因此不执行完成动作、不发布候选,迟到的普通工具调用零外部执行;
  - 纯文本迟到结果只闭合既有未配对调用。
  - child 记录只前进消息计数,状态/原因/turn 一律不变。
  - 工作流调查用同一条门读检查点条目自己的 status(`_own_close_code`:非 active 即有限收尾),不再只靠输入是否已收束;主 turn 保持既有行为。
  - 未被取消的 child 的迟到结果仍按既有路径执行并记 succeeded。

## S5 steer（已验收）：

- `await session.submit(request_id=..., content=..., mode="steer", branch_id=None)` 与缺省 followUp 共用接纳所有者。
  - 主 turn 正在运行或 blocked 时，steer 先持久为未绑定 next-step；空闲时沿普通 next-turn 启动。
  - 完整工具批配对后及最终候选提交前，全部有效 steer 按接纳序一次进入原 turn，共享结果、原工具额度及只收紧的期限；候选被推迟后继续原驱动。
  - 未纳入项在失败/取消批中退回 next-turn，普通 followUp 继续服从 queue 选择；FIFO、原期限和冷开只读保持。
  - 接纳、claim、终态处置及恢复的实现和当前验证范围见[session](src/solaris_agent/session/README.md)与[阶段台账](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md)。

## S7 并行调查：

- 宿主在同一 `advance` 用 `asyncio.gather` 等待不同稳定 key 的 `ctx.investigate`，各项保持独立 conversation、turn、冻结请求与额度，候选从最新检查点合并自身 key。
  - 同 key 在途调用拒绝，`save`/`finish` 等本次调查全部返回后再提交，最终回调后复核资格。
  - 退出先撤销原 Context，再有限取消本次调用和原 input 后代；模型实际 stream、投影物化及结果采用都消费原资格，迟到工作不能进入下一阶段。
  - 调查 child 在创建批提交成功后才登记、完整镜像并启动。
  - 停止按原 input 结算全部 pending attempts；root、loop 和 continuation 恢复按原 input/scoped key 延续真实 answer attempts 与各 turn 的工具消耗。
  - 当前跨语言阶段证据见[台账](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md)，实现见[workflow](src/solaris_agent/core/execution/workflow/README.md)。

## F11 原生读取与观察（已验收）：

- 提供固定快照的 `session.usage()`、`activity()`、工具事实/完整值分片、`find_input()`／`list_inputs()`、原请求预算 `context()` 和完整响应 `response()`；workflow/loop 的业务 progress 随 initial／显式 save 原批保存。
  - `response(request_ref)` 保留原有序 text/reasoning blocks，并复核原模型、实际历史材料和当前读取权，不依赖新部署目录或触发执行；完整响应已沿原消息、终态、缓存和后续冻结历史引用保存。
  - `session.watch(*, request_id=None, conversation_id=None)` 提供 session/conversation 的已提交 snapshot/activity 与工具 metadata 事件、原 input 固定 snapshot／progress／result 与主 turn 消息事件，
  - 以及真实内容预览——模型增量流按 attempt 折入本地 observation，
  - session/input 观察交付 delta 与 partials（已采用未写消息期间保留草稿、消息提交清除、迟到流不复活），
  - 逐项复核原模型与原材料当前读取权；
  - 活动事件的 partials 为真实投影，interactive 状态事件的 `partial` 反映当前持有。
  - 三语言全量、源码外分发消费与交叉独立复核已通过，F11 以独立提交保存；证据见[台账](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md)，API与边界见[Session](src/solaris_agent/session/README.md)。

## F12 授权动作面与恢复三分流：

- 宿主授权动作词汇表固化为 `{create, submit, read, execute, cancel, rewind}`，
  - close-contract-gaps B 起新增 `delete`（仅 `delete_session` 使用），
  - close-contract-gaps C 起新增 `configure`（仅 `rebind_session` 使用，
  - 以 session 绑定 principal 裁决）（已登记根 [session-service](../openspec/specs/session-service/spec.md) 合同）。
  - 新 ID 接纳在幂等查找与格式校验之后、
  - 任何宿主 staging 回调与业务校验之前过一次 `submit` 门——普通 `submit`／`steer`、
  - `continue_workflow` 新 ID 与忙时 `interrupt_and_send` 的新输入共用同一门位：拒绝 → forbidden/403、
  - 不可确认 → authorization-unavailable/503，
  - 零追加、零宿主回调，
  - 多错误输入的错误优先级固化为「格式→授权→业务」；
  - replay 保持既有 `read`，`interrupt_and_send` 的空闲退化双记 `submit` 为固化序列。
  - `when_idle()` 入口一次 `read` 三态门，等待保持零写入。
  - `recover()` 三段式：优先序 1-3 的已保存决定收尾（result-unknown 闭合、停止决定收尾、到期处置）在任何裁决下执行，入口 `execute` 门只裁决续行——拒绝/不可确认在收尾后抛错、零续行，可续行工作保持中断态待再次调用。
  - 模型派发前对同一冻结 History 复核一次材料当前读取权（复用压缩采用前复查机制）：拒绝沿既有撤权路径、不可确认落 blocked，provider 零调用，压缩轮恰一次窗口语义。
  - 验收见 [test_auth_surface.py](tests/test_auth_surface.py) 与 [test_dispatch_material_window.py](tests/test_dispatch_material_window.py)，
  - 门位详见[Session](src/solaris_agent/session/README.md)。

- `watch` 的初 snapshot 固定在调用 `watch()` 的注册边界，首次迭代及之后每项均重新检查当前 metadata read；interactive/workflow 固定当时 branch，rewind 后仍投影旧路径。
  - conversation 范围须使用 activity 返回的真实 `conversationId`；generation/loop 不造 branch，loop session 观察可跨轮，指定旧 conversation 不会绑到下一轮。
  - 每个成功提交批先产生一项 activity，再按该批 changed IDs 原序交付可见工具 metadata；初 snapshot 后按原 call 首插序交付当前工具。
  - 同组全部使用原 commitSeq、固定路径与普通 runtime，不预建工具事件数组，不比较跨通知缓存或合成删除事件；每个 activity/tool 各自双 metadata read，无 model/tool、sources 为空。
  - 工具只带身份、status、原保存时间和 argsDigest，不携参数/证据正文、不读附件；缺时间/原参数摘要保持 null。
  - 同一观察只允许一个未完成 `anext`。
  - 最多32条通知（含 initial、排队和整组尚未交付完的当前通知），空组或最后工具实际交付后立即释放该条额度；
  - 超限以 `slow-observer`/503 结束，details 含 constraint=`observation` 与已交付 `lastCommitSeq`（续订不重放，缺口用 activity、消息分页、工具事实和 InputView 补齐）；
  - 拒绝、授权不明、主体变化及 Session开始close均清空并关流。
  - 当前事实快照仍随 scope 大小变化，32项不是整个对象的固定字节上限。
  - 宿主处理 HTTP/SSE 与空闲认证心跳，SDK不建轮询或认证计时器。

## MCP 双路工具注册与重连刷新（close-contract-gaps A，Python 先行）：

- `define_mcp_tools(command, env?, name_prefix="mcp_")` 冻结 MCP 工具源声明（`McpToolSource`，惰性——不启动进程不连接；
  - 声明期即要求可选 `mcp` 依赖组，未安装报 `unsupported-capability` 携 `pip install "solaris-agent[mcp]"`）。
  - 宿主在装配前 `await source.connect()`（stdio 传输→握手→分页 tools/list，连接与已列工具存在 source 上；已存连接时重复 connect 幂等返回同一连接，失败为 `invalid-channel` 且不留半连接，缺依赖为 `unsupported-capability` 并给出安装提示）。
  - `create_agent_server(..., mcp_sources=[...])` 保持同步：以已连接源列出的工具名解析注册面并与 channel 声明求交；未连接的源以 `invalid-channel` 拒绝（details 指明该源）且不建 session。
  - 每个 MCP tool 转换为与本地 `define_tool` 同一形状的注册面：name=`f"{prefix}{mcp名}"`（保留名/重名沿既有拒绝）、parameters 取 `inputSchema` 的 0.1.0 子集（任何深度的超集关键字如 `$schema`/`oneOf` → `invalid-channel` 逐字段报，
  - 不猜测性映射）、parse 恒等缺省（prepared 即校验后 JSON object）、execute=连接会话上的 `call_tool`（text 内容项拼接为返回值，
  - MCP error→`tool-failed`，
  - 非 text→`invalid-tool-result`）、sources=`["mcp:<启动命令>:<工具名>"]`、replay=`"unsafe"`；
  - MCP 工具与本机工具走同一参数验证、prepared 授权、预算、执行登记、证据持久化、配对与恢复路径，不旁路任何边界。
  - `await server.refresh_mcp_tools(source)` 为显式刷新：重连重列后整体替换该源的注册面并按「声明名单 ∩ 新注册面」重解析各 channel/配置/delegation 面，返回 `{"added","removed"}` 排序 diff；
  - 候选面完整校验通过才切换（断连→沿旧面抛 `invalid-channel` 不半更新），live session 下一模型轮用新面、正在驱动的 turn 沿轮首与冻结 specs 同源捕获的工具面执行、已冻结请求不被静默改参；
  - 未刷新时注册面保持原状，对已消失工具的调用落既有 `tool-not-allowed`，对断连后未刷新的调用由其执行结果如实表达失败。
  - `close()` 在 session 收尾后逐个关闭 MCP 连接。
  - 依赖边界：`mcp` 为可选依赖组（`pyproject.toml` 的 `[project.optional-dependencies] mcp = ["mcp>=2.3.0,<2.4"]`，用户指定 2.3.0；
  - 本仓库 venv 实装 2.3.0，Python 3.15 无冲突），核心依赖零增；
  - 所有 `mcp` import 都在 `core/tool/mcp.py` 内，未装依赖时 `define_mcp_tools` 与 `source.connect()` 报明确错误、本地工具的同步装配不受影响。
  - 测试见 [test_mcp_tools.py](tests/test_mcp_tools.py)（16 项，mcp 2.3.0 官方内存 transport + 真实低层 Server/ClientSession，仅替换 stdio seam）；
  - 实现落点见 [server](src/solaris_agent/server/README.md)、[core/tool](src/solaris_agent/core/tool/README.md) 与 [definitions](src/solaris_agent/definitions/README.md)。
  - 装配保持同步：连接生命周期在 `source.connect()`，注册面与 live session 换面在 server。

## 会话管理面（close-contract-gaps B，Python 先行）：

- `create_session(channel, session_id, principal, metadata=None)` 携带可选 JSON object metadata——非 object 在持久化前拒绝 `invalid-metadata`/400，合法值与 session 身份、归属同批原子保存在初始 record；
  - 幂等重试返回原 session 与首存 metadata（重试参数不覆盖）。
  - `open_session(channel, session_id, principal)` 只打开已存在 session（入口先过当前 `read` 三态门），缺失/未初始化/已移除一律 `session-not-found`/404 且不新建任何文件；打开不派发、不恢复，待恢复工作等待显式 `recover()`。
  - `list_sessions(channel, principal)` 为授权只读列举：registry 与磁盘冷日志合并为按 sessionId 排序的有界全集（条款未规定分页），每个交付项逐项复核当前 `read`（拒绝/不明停止交付该条），其他 principal 的 session 不出现；列举不注册、不恢复、不调度、不创建。
  - `delete_session(channel, session_id)` 以 session 绑定 principal 检查新 `delete` 动作，忙碌（`branches.open_work` 同源判据 + loop 调度仍持未来触发）拒绝 `session-busy`/409 且不隐式取消；
  - 检查与删除在同一同步段完成，先提交 `deleted` 墓碑并移出可见集合，再关闭 Journal 并删除 journal 文件与 `<sessionId>.artifacts/`——清理中断的残件经墓碑对 list/open/recover/同 ID create 保持无效（同 ID create 先补完清理再建全新对象）。
  - `view()`/list 项附带已保存 metadata。
  - 测试见 [test_session_management.py](tests/test_session_management.py)（12 项），实现与边界见 [server](src/solaris_agent/server/README.md)。

## 实现指纹与显式 rebind（close-contract-gaps C，Python 先行）：

- 装配期为每个 channel 计算全局实现标识 availableHash——输入集是该 channel 声明冻结面中影响执行与恢复的部分（instructions、解析后的目录模型身份、声明工具名（排序去重；
  - conversation 的 `tools` 保留省略 `None`/显式 `[]`/名单三态，省略与显式空得到不同哈希；
  - 注册面刷新不改该标识）、影响恢复的 limits 子集 `maxModelCalls`/`maxToolCalls`、sampling、workflow/loop 各 configuration、delegation、loop intervalMs；
  - provider 传输字段、凭证、回调、其他 channel 声明与接纳期/snapshot 化 limits 不入哈希），canonical JSON → sha256，同声明跨重启逐字节稳定。
  - `create_session` 初始批原子首存 `binding` 记录（boundHash=创建时 availableHash）；`view()`/list 项对有绑定 session 恒附 `implementation:{boundHash, availableHash, compatible}`。
  - 检测到漂移（bound≠available，换部署冷开）时 session 保持可查询、允许通用取消，`recover()` 的 settle 段照常按共享停止顺序收尾后，实现门在 execute 门之前以 `implementation-incompatible`/409 拒绝续行（不自动用新实现恢复；rebind 后解除）。
  - `rebind_session(channel, session_id, expected_head, implementation_hash)` 为显式接受入口：以 session 绑定 principal 过新 `configure` 三态门；
  - 非 interactive 直接 `unsupported-capability`/400（workflow checkpoint 不隐式迁移）；
  - 分支头（整对 `{branchId, head}` 对已提交 current）或部署标识不匹配各返回 409（`stale-branch`/`implementation-mismatch`）；
  - 静止判据复用 delete 的 open-work 源，忙碌 `session-busy`/409 不隐式取消——全部检查与提交共用一个无 await 串行段。
  - 成功追加新绑定快照（初始记录经 Journal versions 保留）、已绑定当前部署的同参重复幂等零追加；rebind 不动分支头与任何既有 input/历史/冻结 request/结果/检查点，只有其后新接纳的输入用新绑定；冷 session 可不经 open 直接 rebind（不进 registry）。
  - 无 `binding` 记录的旧日志保持原行为（无 implementation 视图段、无恢复门）。
  - 「重置默认选择为当前宿主默认」属配置/技能任务,当前无输入级选择。
  - 测试见 [test_session_rebind.py](tests/test_session_rebind.py)（13 项），实现与边界见 [server](src/solaris_agent/server/README.md) 与 [session](src/solaris_agent/session/README.md)。

```python
watch = session.watch()  # 或 conversation_id=activity_row["conversationId"]
try:
    async for event in watch:
        consume_event(event)  # snapshot/activity 后可有 tool；活动项 partials 当前为 []
        if observation_done():
            break
finally:
    await watch.aclose()
```

- `request_id` 与 `conversation_id` 互斥。
  - input观察复用find的原birth branch、终态historyHead及旧loop checkpoint；每项当前材料资格重新检查，内部缓存修订不制造progress，terminal先snapshot/progress再同seq result并关闭，blocked保持开放。
  - 当前组临时材料按saved UTF-8 bytes计量，多callRef共享同一artifact的raw与decoded对象；超过1MiB以slow-observer结束。
  - 完整证据与后续消息／preview边界见[观察设计](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-watch.md)。

Python `async for` 的 break 本身不保证关闭观察，必须显式 finally/aclose；取消 pending `anext` 也会注销。观察退出只释放自己的缓冲和等待，不取消、恢复或重做业务。

## S6 普通工具批：

- interactive、workflow、loop 可用宿主 `limits={"maxConcurrentTools": 2}` 显式启用有界分组，缺省1保持原串行。
  - 上限随原 session 固定，child 沿 channel 读取；普通组只重叠外部等待，系统调用保持串行边界，prepared 与派发事实先持久，回执按模型原序保存。
  - 已接纳 observe 恢复后先补原等待回执，再闭合后方未派发项，配齐原批才进入下一模型。
  - 实现与停止/恢复边界见 [tool 模块](src/solaris_agent/core/tool/README.md)，阶段验收见[根矩阵](../docs/implementation-matrix.md)。

## S4 闭合 step 压缩：

- records 从同一固定快照派生已闭合的 assistant/工具轮，context 按实际物理 index 选前缀；interactive 主轮、workflow 与 loop 调查可在 turn 尚未结束时摘要较早轮次。
  - start 标记/范围/summary 请求及 adoption/replacement 分别同批提交，模型输入采用摘要，公开历史和旧请求保留原文。
  - ask 保存准备提交上界，后续滚动采用及冷开均按原版本复核原 prepared 来源。
  - 当前 H=0、近期原文预算 B/4；本地 `P>=B` 与 endpoint `context-overflow` 共用这一机会。
  - 中断摘要接 D5 恢复：崩溃/取消/关闭后 `recover()` 沿用原 summary 请求与压缩记录，已保存候选只校验后采用，否则按同一下一次 attempt（至多两次、原期限）重发；手动压缩与配置化保留预算仍未提供。
  - 运行门与阶段证据见[execution](src/solaris_agent/core/execution/README.md)及[根矩阵](../docs/implementation-matrix.md)。

## S3 History([session](src/solaris_agent/session/README.md)):

- 公开 `messages` 精确返回 `{messages,nextCursor,branchId,head,untilCommit}`,字符串游标用标准库 JSON/base64URL 绑定 session/channel/种类/conversation/分支/head/物理上界/下一物理 index,切换、追加和冷开后续页仍固定。
  - `history.snapshot(session, branch_id=None, head=None, until_commit=None)` 由全日志 checked timeline 取祖先 seq 集合,交给 Journal 的历史版本 snapshot;不向存储引入 branch。
  - 模型 `Session._history()` 与隔离调查/child 共享读取规则,按目标 conversation 取原始消息并只采用同快照已采用摘要;公开页仍原文。
  - 全物理高水位与连续校验保留,分支消息稀疏 index 不重排;压缩范围/引用/保留输入用真实物理 index,滚动摘要只输出一块并保留原输入一次。
  - 每页和模型准备重新 read,按所选路径可见 callRef/实际 child 引用核对 prepared 工具资源(包括失败但已准备的调用),兄弟撤权不混入,共享前缀撤权拒绝或由原 driver blocked。
  - 六项真实 API 定向验收见 [test_branch_history.py](tests/test_branch_history.py);普通输入、显式 workflow 续行与控制入口见下方说明,HTTP 仍由后项接线。

## S3 rewind 目标授权:

- `session.rewind(*, operation_id, point_id, expected_head)` 在原独立 rewind 操作权之外,从完整 timeline 找到包含目标 node 的真实分支,经 History snapshot 固定 `head=point.nodeId`、祖先 seqs 与本次物理上界。
  - interactive 复核主 conversation,workflow 复核该 checkpoint 调查原 conversationKey 的实际来源闭包,空调查仍 session read;原 preparedRef/sources 与缓存身份不改写,不混入 A4 或兄弟来源。
  - 同参回执重试也先复核原目标当前读取权,通过才返原回执且不切换后来 current。
  - 授权回调同步重入后,最终提交段重新 checked timeline、operationId、完整 branch/head 与 open work,仍只写原四项控制事实。
  - 三项真实 API 与 deny/unknown、重入竞争验证见 [test_rewind_authority.py](tests/test_rewind_authority.py)。

## S3 普通分支接纳([session](src/solaris_agent/session/README.md)):

- `await session.submit(*, request_id, content, branch_id=None)` 在原无 `await` 的最终提交段绑定 interactive/workflow 的 current;
  - 非空显式目标必须等于 current,否则 `stale-branch` 409,类型或空值错误为 `invalid-branch-id` 400。
  - accepted 与 queued 输入持久化原 `branchId`,晋升与终态修订保留,消息不增加分支标记。
  - 旧 requestId 全 session 幂等,当前 read 权成立时先返回原 Submission 与原结果,不重新检查 branch/content 或追加记录。
  - workflow 普通 content 只在真实初建 branch 接纳一次:按 `baseHead` 的无 parent root 与 `createdSeq == root.seq` 判定,
  - root 第二个新 ID 仍为 `input-limit`,
  - 所有 rewind 分支普通 content 均为 `invalid-input` 且不调用 initial;
  - 显式续行由下方 `continue_workflow` 入口接纳。
  - generation/loop 显式 branch 为 `unsupported-capability` 400,省略时保留原接纳与调度。
  - 定向验收见 [test_branch_admission.py](tests/test_branch_admission.py)(5 项,含 initial/时钟回调同步重入的最终幂等、名额与 branch 复核)。

## S3 当前分支会话摘要([session](src/solaris_agent/session/README.md)):

- `Session.view()` 对 interactive/workflow 从已提交 current 返回独立 `branch:{branchId,head}` 与布尔 `active`,并只按该 branch 首插顺序的本地 inputs/turns 推导 status。
  - 空分支为 `open/false`,不会展示祖先已完成结果;running/blocked turn 或 queued/accepted 本地输入为 active,本地终态为 inactive。
  - 派生不读写 Journal、不恢复或调度执行;取消终态后尚在收尾的任务仍由原 `when_idle()` 负责。
  - 没有已提交 current 时 branch 为 null;generation/loop 顶层形状不变,loop 保留 `loop.active`。
  - 真实 API 验收见 [test_branch_view.py](tests/test_branch_view.py)(2 项),纯派生在 [branch_view.py](src/solaris_agent/session/branch_view.py)。

## S3 branch interrupt:

- `await session.interrupt_and_send(*, request_id, content, turn_id=None, scope=None, queue=None, branch_id=None)` 复用原一次 append 的接纳+停止组合。
  - 全 session 旧 ID 在当前 cancel/read 权成立时返回原 handle,优先于本次 branch/content/turn 校验,不追加也不再次停止。
  - 新 ID 在 cancel 宿主授权前捕获显式 branch 或原 current,授权后及两批 staging 完成后的最终 append 前复核 current;过时目标为 `stale-branch`,不转向新分支。
  - 精确主 turn 必须属于捕获 branch,否则 `nothing-to-cancel`;新 queued input 保存原 branchId,同批 discard 排除它。
  - 无开放目标(含匹配的已终态 turn)走 `submit(branch_id=捕获目标)` 接纳新输入且不写 stop;workflow fork 普通 content 仍 `invalid-input`,generation/loop 默认降级不变,显式 branch `unsupported-capability`,旧 ID 仍优先 read。
  - 定向 Tier 3 验证见 [test_branch_interrupt.py](tests/test_branch_interrupt.py)(3 项),句柄登记继续位于 append 与 mirror 之间。

## S3 workflow continuation:

- `await session.continue_workflow(*, request_id, branch_id)` 仅在实际 rewind 已选中的空新分支接纳一次。
  - 它经统一 next-turn 投递层从 baseHead 的 History snapshot 继承原正文、解析 state、saved、已采用 request/调查,同批持久新 input 与 checkpoint,执行直接推进 advance,不重跑 initial/旧缓存。
  - 旧 ID 在当前 read 权下始终返回原 Submission 与终态;新调查使用 UUID scope,旧 conversationKey/call/requestId 保持原身份。
  - 继承工具事实只允许固定前缀,每次按 producer 原 prepared/sources 重授权,兄弟 A4 不可寻址。
  - 已完成调查候选的缓存命中也在交付时复用原 conversation 的 History 闭包；接纳时的 read 不替代该检查，拒绝沿既有路径 failed/forbidden、未知为 blocked/authorization-unavailable，且不重采样。
  - 空新分支 query/recover 零调用,接纳后冷恢复只驱动新 submission,scope/acceptedAt 与同稳定调查的原 attempt/call 额度保持;
  - 当前 workflow 可声明 `limits.timeoutMs`（输入期限，显式续行按新接纳时刻重算）、`maxModelCalls`/`maxToolCalls` 与 S6 宿主 `maxConcurrentTools`；不新增 maxTransitions。
  - 真实入口验证见 [test_workflow_continuation.py](tests/test_workflow_continuation.py)(6 项),实现归 [session/continuation.py](src/solaris_agent/session/continuation.py)。

## 公开句柄边界:

- `create_session`/`open_session` 返回的就是 `Session` 本身,
  - `submit` 返回 `Submission`,
  - `advance` 收到 `WorkflowContext`——因此宿主可触达的名字就是支持面:`Session` 的 `submit`/
  - `continue_workflow`/`interrupt_and_send`/
  - `cancel`/`recover`/
  - `close`/`when_idle`/
  - `view`/`messages`/
  - `find_input`/`list_inputs`/
  - `response`/`context`/
  - `usage`/`activity`/
  - `watch`/`tool_facts`/
  - `read_tool_value`/`safe_points`/
  - `rewind`/`configure`/
  - `configuration`/`rebind`,
  - `Submission` 的 `wait`,
  - 以及 `WorkflowContext` 的 `finish`/`save`/`request`/`investigate`/`tool_facts`/`read_tool_value`。
  - 驱动器内部入口(接纳/提交/终态发布/调用资格)一律单下划线前缀:`_append`/`_apply_batch`/`_journal`/`_fail_input`/`_commit_workflow`/`_history` 等,
  - `Submission` 的 `_attach`/`_finish`/`_reopen`/`_cancel`/`_join`,
  - `WorkflowContext` 的 `_revoke`;
  - 不保留公开别名。
  - 宿主"帮忙收尾"或打日志时不会绕过授权、停止决定与终态守卫。
  - 验证见 [test_public_surface.py](tests/test_public_surface.py),边界说明见 [session](src/solaris_agent/session/README.md)。

## 默认 Chat Completions 传输:

- 真实发送依赖可选的 `aiohttp`,不在核心 `dependencies` 里。
  - 安装是 `pip install "solaris-agent[aiohttp]"`(`aiohttp` extra,`aiohttp>=3.9`)。
  - 缺这个包时,默认协议在调用传输前失败为 `unsupported-capability`(不可重试),`details` 恰为 `{"capability": "chat-completions", "install"}`,`install` 就是上面这条命令,而不是 `internal-error`。
  - 只注入自定义 protocol、不走默认传输的宿主不必安装。

## 文件与目录

- `pyproject.toml`:setuptools 最小构建配置(src 布局,核心零运行时依赖,`dev` 组含 pytest,`mcp` 组为 MCP 工具源可选依赖(`mcp>=2.3.0,<2.4`,随用随装),`aiohttp` 组为默认 Chat Completions 传输的可选依赖(`aiohttp>=3.9`),prompts 资产随包分发)。
- `src/`:源码根,见 [src/README.md](src/README.md)。
- `tests/`:测试目录,见 [tests/README.md](tests/README.md)。
- `examples/`:HTTP/SSE 参考交付层(标准库包装原生 API,不在包分发面内),见 [examples/README.md](examples/README.md)。
- `.venv/`:沿用存档前原虚拟环境(绝对路径未变,可直接使用)。

## 共同合同:

- [根 openspec](../openspec/) ·
  - [多语言 SDK 边界](../openspec/specs/multilanguage-sdk/spec.md) ·
  - [generation-channel](../openspec/specs/generation-channel/spec.md) ·
  - [interactive-channel](../openspec/specs/interactive-channel/spec.md) ·
  - [workflow-channel](../openspec/specs/workflow-channel/spec.md) ·
  - [loop-channel](../openspec/specs/loop-channel/spec.md) ·
  - [conversation-delegation](../openspec/specs/conversation-delegation/spec.md)
