# Rust 语言包

## 用途:

`solaris-agent` monorepo 的 Rust 原生实现分包,交付进程内 agent SDK(lib 包 `solaris-agent`)。

## 架构位置与职责边界:

- 与 `../typescript/`、`../python/` 并列的三语言原生实现之一,消费根 [openspec](../openspec/) 共同合同;对外 HTTP 路由、认证、部署归使用方,SDK 只提供进程内 API([目标结构示例](../arch_example/README.md))。
- 模块树按 `arch_example` 的职责位置映射,不含该设计材料中的 `proposals`、HTTP 适配和 skill 目录。
- 旧实现整体存档于 [`../archive/rust_old/`](../archive/rust_old/),只读参考,不再维护。
- 版本遵循仓库规则:`0.1.0` 是首个正式发布基线;后续正式发布时三语言包统一递增,schema 仅在共同结构或语义变化时独立递增。

### MCP 工具（feature `mcp`，默认关闭）：

- 锁定 rmcp 3.9.0。
- `define_mcp_tools` 只冻结 stdio 启动声明；宿主显式 `connect` 后，`ServerOptions.mcp_sources` 与本地 `registered_tools` 一起装配。
- `AgentServer::refresh_mcp_tools` 重连并整体替换该来源的注册面，失败保留旧面。
- feature 关闭时声明返回 `unsupported-capability`，本地工具路径不编译客户端。
- stdio 是唯一生产传输；替换传输与依赖钩子是 crate 私有的测试缝（`pub(crate)`，进程级槽），因此端到端用例与被测入口同在 crate 内：验证见 [src/core/tool/mcp_tests.rs](src/core/tool/mcp_tests.rs)（`--features mcp`）。

## 当前功能:

- F1 generation 最小闭环、F2 持久化/恢复、F3 错误与停止、F4 interactive、F5 工具、F6 workflow、F7 委派、F8 loop 已落地——
- `define_generation_channel`/`define_interactive_channel` → `AgentServer::create`(装配即取得数据卷所有权) → `create_session`(内存命中合并,否则惰性冷加载) → `Session::submit` → 围栏组装 → 模型调用 → JSONL 持久化 → `Submission::wait()` 终态;
- 协议可注入(fake/ChatCompletions)。
- F2:Journal 打开即冷重放(逐行解析 + `version`/`seq` 连续 + 形状校验重建 `records`),损坏分级为残缺尾字节截断尾修、完整区域坏行 `corrupt-session` 503 且不改文件;
- 每批 append `write_all`+`sync_all` 后才递增 seq,`close()` 后追加 `session-closed`;
- `create_session` 在空日志(seq==0)时新建、已有日志时 `Session::restore`(已收尾 input 返回原结果不重跑,未收尾 input 挂起);
- `AgentServer::recover()` 把被打断的未收尾 input 以 `result-unknown` 失败收尾且幂等；
- blocked 检查点不是失败，停止或到期先收尾，放行后按 kind 显式续行。
- 卷锁用 `std::fs::File::try_lock`(Rust 1.89 起稳定,Unix 为 `flock`)独占 `.solaris-agent.lock`,冲突拒绝 `volume-already-open` 409 + `storage-owner` 详情;owner 正常关闭或进程异常退出都由 OS 释放,锁文件保留。
- F3 错误与停止——授权三态 `Decision`(Allow/Deny/Unknown;Unknown 不判失败,执行时落 blocked 检查点)、
- `Session::cancel(CancelOptions)`(持久停止决定与 cancelled 终态同一批提交,`scope`/`queue` 两个正交参数见下条 S2-a;协作取消在途等待点后丢弃流,已收尾守卫使迟到写入成为空操作,先提交的终态原样返回)、
- 期限(channel `timeout_ms` 在 submit 起算并持久 `deadlineAt`,派发前与等待期检查,到期为 failed/`deadline`,期限优先于撤权与授权不明)、
- blocked 可显式取消、`AgentServer::close()`/`Session::close()` 先取消并等待全部在途执行结算再关 Journal(关闭不是业务取消,可恢复检查点保留)。
- F4 interactive——`Session`/`ServerOptions` 持统一 `Channel`(`Generation`/`Interactive`/`Workflow`);
- interactive 首建批次写入主 conversation 记录与 0 号前缀消息(围栏 + 声明指令),`submit` 空闲时立即开始(accepted + 用户消息)、忙时持久排队为 queued(声明 `max_queued_inputs` 满时 `queue-full` 429),每次只启动队首一条并保留输入自己的接纳期限;
- assistant 消息与终态同批入史后自动提升下一项,主 turn 失败或取消按原 queue 选择处置 `followUp`（discarded + 原因；preserve 保留），未 claim steer 同批退回 `next-turn`,blocked 头保留队列;
- `stop` 记录点名输入,重启后不波及之后的输入;
- `recover()` 以 `result-unknown` 关闭被打断 turn，按原停止选择处置 `followUp`，未 claim steer 同批退回 `next-turn`;
- `messages(cursor, limit)` 按物理下标分页(user/assistant/tool 公开)且不返回 0 号私有前缀;
- `view()` kind 为 `interactive`、status 取当前活动项。
- F5 工具(interactive 独有)——
- `define_tool` 冻结宿主声明(保留名 `end`/`read_artifact` 与四个 `conversation_*` 委派系统工具名拒绝注册;parse/execute/toModel 回调只留内存),
- `ServerOptions.registered_tools` 是 server 级注册,
- channel `tools` 名单与之求交(未注册名 `invalid-channel`),
- workflow/loop 命名配置与委派目标的 `tools` 另有三态:省略继承可继承面(workflow/loop 是整个注册面,interactive 目标以 channel 面为上限)、`[]` 无用户工具、显式名单求交,
- 刷新时省略位置跟随注册面增删而实现哈希只取声明名;
- 声明了工具的 channel 请求冻结用户工具 + 注入系统工具 `read_artifact`/`end` 的 schema,未声明的请求不带工具(模型伪调 → `unexpected-tool-call`)。
- turn 按"模型轮次→工具批"循环:模型 `toolCalls` 事实先入史(>64KB 原文引用化),批内缺省按模型顺序**串行**执行(S6 显式有界分组见下文),每个调用的链路固定——
- parse/schema 校验(0.1.0 子集 `type/required/properties/items/enum`;失败 → failed/`invalid-arguments` 不派发)
- → prepared 快照与原文持久(各 >64KB 引用化为 `argumentsRef`/`preparedRef` artifact 标记,全文唯一存放处是内容寻址 artifact;序列化 >1MiB 在派发前以 `not-executed`/`tool-arguments-too-large` 拒绝)
- → 授权(Deny → `not-executed`/`forbidden` 零外部调用;Unknown → `not-executed`/`authorization-unavailable` 后整 turn blocked;授权看到的是 **prepared 值**,与执行同一份)
- → 派发前复查停止决定(已落盘的停止让调用按收束原因闭合、不执行)
- → execute → 证据(≤8KB 内联 `{value}`;超限写 session 级 `<sessionId>.artifacts/<sha256>.json` 内容寻址 artifact 并记 `{artifactRef,bytes}`)
- → `toModel`/有界投影(UTF-8 8KB 上限 + 截断标记,切点回退字符边界;内联证据的投影超限时先把同一值物化为 artifact,标记携带可读引用)
- → call 终态与 tool 回执同批配对(`{role:'tool',callRef,callId,name,content,isError}`),下一轮按历史顺序携带;
- `end` 独占(混合批整批 `not-executed`/`invalid-batch`;单独成批经参数校验后作为 turn output 完成,候选保存为调用证据可读回),
- `read_artifact` 按 `artifactRef`+offset/limit 有界读取(1..8192 字节,授权带产出工具声明的 sources、引用解析有界于本对话自己的产出、分片对齐字符边界且装不下一个完整字符即报错),
- `max_tool_calls` 每 turn 上限(超出 → failed/`tool-limit`);
- 取消/恢复/失败批次同批闭合未配对调用(未派发 → `not-executed`、running → failed+原因),下一个 turn 复用对话前扫清已收束 turn 下残留的 running 调用,输入已收尾后到达的模型结果被丢弃且其批次已提交的调用按收束原因闭合,重启重放按词表校验 call 记录并核对所属 turn。
- F6 workflow——`define_workflow_channel` 冻结命名采样配置(`model`/`instructions`/`sampling`/`tools`/`end`)、调查限额(`maxModelCalls`/`maxToolCalls`,缺省不限)与 `initial`/`advance`/`read_output` 回调;
- workflow 输入与首个检查点(`state`/`saved`/`investigations`/`requests`)同批接纳,
- 执行策略逐阶段把检查点副本与公开句柄 `WorkflowContext` 交给 `advance`:`save`/`finish` 提交前复查停止、期限与执行授权(撤权 → `forbidden`),
- `request` 做无工具直接采样、按稳定 key 把正文与成功 attempt **同批**缓存进检查点、
- `investigate` 按稳定 key 创建/复用一条隔离 conversation 并跑完整 F5 工具链(系统前缀 = 围栏 + 配置指令 + 自动声明的 end 完成义务,`end` 用配置声明的候选 schema 且候选保存为调用证据可读回;
- 普通文本停顿把原正文与运行时反馈同批入史后沿原调查继续;
- 声明了 `maxModelCalls` 的调查按同 submission、同 scoped 稳定调查历次 answer attempt 计费，含 pending/stop-unknown，恢复新 turn 不刷新；
- 超出 → `model-limit`)、
- `tool_facts`/`read_tool_value` 按 `callRef` 先核对归属再逐次 read 授权读已提交调用与完整证据(内联或 artifact;授权的 `tool`+`sources` 见下条 A10);
- 每轮请求按命名的配置采样(含该配置的 provider、模型条目与工具),工具批提交进调查自己的对话,因此调查历史不进入公开消息面;
- 失败/停止/cancel 同批闭合活动调查、调查 turn 与未配对调用(call 记录按 `failed`/`not-executed` + 原因配对),恢复以检查点为锚——被打断的调查以 `result-unknown` 闭合后从最后 revision 重入 `advance`,已保存的停止决定优先,已收尾输入重启后不重跑,`advance` 未提交任何进度时以 `workflow-no-progress` 失败;
- `records/checkpoint.rs` 承接检查点记录语义。
- F7 委派——channel 以 `delegation` 声明受监督 child 目标与边界(`define_delegation`;四个 `conversation_*` 系统工具名与 `end`/`read_artifact` 同为保留名,宿主注册即 `reserved-tool-name`),
- 系统工具 `conversation_create`/`conversation_observe`/`conversation_cancel`/`conversation_message` 承担创建、
- 观察等待、取消与 ask/send 通信:child 是独立 conversation(turn/记录/系统前缀/开口材料与创建回执同批原子提交,独立驱动任务跑完整工具链,完成只能经 `end` 候选且 `working` 守卫拒绝迟到的完成;嵌套创建按执行方 turn 归属),
- `conversation_observe` 的阻塞等待把原调用持久接纳为 running 后注册唤醒通知挂起(无新模型请求/任务),
- 任一目标终结或已提交的收件事实唤醒并重读提交事实（本等待所属 turn 的可投递消息优先于目标终态）,
- 接纳前按依赖图(隐式父⇒子 join 边 + 显式等待边)做环检测,成环
- → failed/`wait-deadlock`;
- `ask` 用目标闭合快照 + 固定指令做一次无工具采样(归发送方输入计量),`send` 把收件事实随回执同批落盘、通知挂起的 observe 重读这条已提交事实，并在目标下一个安全边界消费;
- `conversation_cancel` 级联闭合本 turn 直接 child 子树(未配对调用闭合、turn 关闭、cancelled 记录、pending 收件丢弃同批)后协作取消各驱动任务;
- 父级成功提交前 join 本 turn 全部 child(有已接纳消息则推迟完成候选);
- 停止与失败同批级联闭合;`conversation_create` 在授权返回后复查输入是否已收束,已收束即闭合为 `not-executed` 携收束原因、不创建 child 也不派发驱动任务(否则留下父输入已终态而 child 仍 working 的孤儿树,冷重放判 `corrupt-session`);
- 恢复续等已接纳的等待,其余中断点以 `result-unknown` 收束并级联后代。
- 语义与执行链见 [src/core/conversation/delegation/README.md](src/core/conversation/delegation/README.md)。
- F8 loop——`define_loop_channel` 声明固定间隔(`interval_ms`,正安全整数毫秒)、沿用 workflow 的命名配置与 `initial`/`advance`/`read_output` 回调,以及**单轮**限额(`timeout_ms`/`max_model_calls`/`max_tool_calls`);
- 排队、插入、打断、手动压缩这类别的 channel 的声明在类型上不可表达,因此不会被静默忽略。
- 一个 loop session 只接纳一条外部输入:首次接纳把 input、该轮首个检查点(`state`/`saved`/`investigations`/`requests` + `round` + 可信 `schedule`)与调度起点(`anchorAt` = 接纳时刻、`nextAt` = 锚点 + 一个间隔)同批保存,提交后立即执行。
- 之后每一轮由服务在固定时点上自己接纳,`requestId` 是 `"loop-" + 时点毫秒`(同一时点最多接纳一次;外部提交声称该前缀是 `invalid-request-id`),重跑 `initial` 得到空检查点,输入带 `scheduledAt`/`source: "schedule"`/轮序;
- 调查对话按 `conversation:investigation:r<轮序>:<key>` 记在本轮命名空间下,因此轮与轮之间不继承历史、缓存或候选(同名 key 不命中前一轮)。
- 调度算术(`next_after` 严格晚于收尾时刻、`later` 让 `nextAt` 只前进、迟到唤醒只取最近已到点)在 `records/loop.rs`,并且是 `session/loop.rs` 里那一个进程内定时器的唯一来源——运行中/已停止/已受阻不装,等待不占模型或工具许可。
- 轮终态与它留下的调度 revision 同批提交:单轮普通失败或到期只等下一个时点、不就地重试整个流程;`initial` 失败或授权不明保存 `loop.blocked` 且不在回调里重试。
- `cancel` 按 `scope` 决定未来触发是否同批结束(`session` 结束、`current-turn` 只停本轮,见下条 S2-a)并让本轮 cancelled(调查与未配对调用同批收束、`stoppedAt` 落盘、唤醒被撤);只是等待时没有轮可收尾:`scope=session` 只保存调度结束事实,`scope=current-turn` 没有可停之轮而按 `nothing-to-cancel` 409 拒绝。
- `close()` 撤销唤醒;`recover()` 先续行被打断的轮(不重新接纳同一时点、不重跑 `initial`),否则跳过所有已到点只保留未来那一个,重复 resume 不改变正常等待也不重复注册唤醒。
- `view()` 附 `session.loop` 调度段(`status`/`active`/`rounds`/`anchorAt`/`intervalMs`/`nextAt`,停止与受阻时追加 `stoppedAt`/`blocked`),不流出任何一轮正文,读取也不创建下一轮。
- 持久时间戳、期限判断与唤醒读 `util/time.rs` 的可注入时间来源(`Clock::new` + `use_clock`,crate 根公开),因此固定节拍与期限竞争可确定验证。
- 语义见 [src/session/loop.rs](src/session/loop.rs)、[src/core/execution/loop/README.md](src/core/execution/loop/README.md) 与 [根 loop-channel 合同](../openspec/specs/loop-channel/spec.md);
- 跨语言对齐(workflow 与 loop 委派):`WorkflowChannel` 与 `LoopChannel` 都可声明 `delegation` 并通过与 interactive 同一套校验与装配;
- 装配出的绑定交给 session,workflow 调查与 loop 每轮调查因此是委派树的**第 0 代父级**——
- 工具面注入 `conversation_*`(按 `maxGeneration` 裁剪)、child 的归属/稳定 key 锚在各调查自己的 turn 上、`end` 候选在 child 收尾后才提交(有已接纳消息则推迟)、失败/取消/恢复在同一批里级联收束调查子树,恢复按 TS 语义以 `result-unknown` 收束后从检查点重建调查;
- loop 轮经 `as_workflow()` 投影走同一条 workflow 委派链,轮的调度/期限/停止语义不变。
- 未声明委派的 workflow 与 loop 行为不变(17 项 F6 测试零修改)。
- `close()` 立起 `closing` 闸门使结算中的执行不再写新事实(与 TS 的 `closing` 同义),检查点保持可恢复。
- 验证见 [tests/workflow_delegation.rs](tests/workflow_delegation.rs)(七场景)、[tests/workflow_delegation_decl.rs](tests/workflow_delegation_decl.rs)(声明与装配,含 loop 同形同码)与 [tests/loop.rs](tests/loop.rs) 的委派组(轮内监督/停止级联/冷恢复收养/未声明回归)。
- 观察流已由 `Session::watch` 交付（[`src/session/watch.rs`](src/session/watch.rs)），S4 阻塞压缩与来源投影见下文及各模块 README。
- 接口风格遵循 Rust 惯例,与 Python 侧同名能力语义一致;
- crate 根公开导出面恰为服务入口、channel/工具工厂与错误三类(另含其签名需要的类型,
- 新增 `ToolDefinition`/`Parse`/`Execute`/`ToModel`/`Replay`/`define_tool`/`WorkflowChannel`/`WorkflowConfiguration`/`Initial`/`Advance`/`ValidateOutput`/`WorkflowContext`/`Delegation`/`define_delegation`,
- F8 再加 `LoopChannel`/`define_loop_channel` 与时间来源注入点 `Clock`/`use_clock`,
- S2-a 再加取消参数 `CancelOptions`/`CancelScope`/`QueueChoice`，
- D3 再加 `InstructionPresets`（声明期私有指令正文的脱敏容器，随 channel 声明一起提交）；
- S2-b 的 `interrupt_and_send` 是 `Session` 上的入口,不需要新的公开类型)。

### F12 授权动作面与恢复三分流：

- 动作词汇表固化为 `{create, submit, read, execute, cancel, rewind}`。
- 新 ID 的接纳在格式校验之后、任何宿主 staging 回调与业务校验之前过一次 `submit` 门（普通 `submit`、`steer`、`continue_workflow` 与忙时 `interrupt_and_send` 的新输入共用同一门位；
- deny→`forbidden` 403、unknown→`authorization-unavailable` 503，零追加、零宿主回调，多错误输入的错误优先级固化为"格式→授权→业务"，replay 路径保持 `read`）；
- `when_idle` 入口一次 `read` 三态，等待保持零写入；
- `recover()` 三分流——收尾段（优先序 1-3）在任何裁决下执行，`execute` 门只裁决续行（deny/unknown 零重驱动、零复活、零队首提升）；
- 主 turn 与调查轮在最后一次宿主回调之后、attempt 登记之前对同一冻结 History 复核一次材料当前读取权，并同步复核冻结请求自己的整份 `sources`（不只 `skill:`；ask 另对冻结目标 History 复核），拒绝沿既有 failed 路径、不明映射 blocked、provider 零调用；
- generation 在登记后、最后 execute 回调之后再查一次请求来源，direct request 在登记后到发送前的停止/期限/拒权先按原 attempt 身份写终态再传播，被拒派发不留 pending。
- 验证见 [`tests/auth_surface.rs`](tests/auth_surface.rs) 与 [`tests/source_window_final.rs`](tests/source_window_final.rs)。

### 原请求完整响应读取（F11）：

- `Session::response(&str) -> Result<Value>` 返回固定物理快照的 `{sessionId,requestRef,commitSeq,model,text,stop,blocks}`，仅取原 `request.result`。
- 原 committed owner、基础 read、完整原 model key 和实际材料 producer 均在锁外检查并于交付前重查；从原 `historySource`/不可变 Journal versions 还原 answer、summary、replacement 和 ask 准备窗口，冷开后不要求原模型或工具仍在当前目录。
- 空引用及 absent/null result 为 `response-not-found`/404，必要来源缺失为 `authorization-unavailable`/503，已知损坏为 `corrupt-session`/503；拒绝/Unknown/关闭不交付。
- 读取不调用执行/业务/时钟/凭证、不恢复、不写日志。
- 实现边界与错误次序见 [session](src/session/README.md)，公开受控验证见 [session_response.rs](tests/session_response.rs)。

### P0 持久不变量修复(与 Python P0 批同构,53 tests):

- ①卷所有权绑定显式 close 语义——锁在 `VolumeLock` 内、所有权即生存期,Rust 的 `AgentServer::close(self)` 按值消费服务,因此"关闭后仍可 `create_session`"在类型层面不存在,不需要运行期 `closed` 标志,卷在 close / drop / panic 展开 / 进程退出时都被 OS 释放;
- ②journal 写失败置 faulted——`write_all`/`sync_all` 失败后每次 `append` 都拒绝 `storage-failed`,坏写不占 seq、不提交记录;
- ③尾行缺 `\n` 时先按完整批次判据(JSON + `version`/`seq`/`changes` 形状)解析,成立即补终止符并保留该批(已提交终态不丢弃、不重跑),否则才截断;
- ④registry key 改为 `(channel, sessionId)`,并把 `owner`(`{namespace,id}`,对齐 Python 字段形态)随 session 初始化记录持久化——channel 不符是 `corrupt-session` 503,归属不符是 `forbidden` 403 且不泄露存在性。
- 回归见 [tests/p0_regressions.rs](tests/p0_regressions.rs) 十条与 [src/storage/journal.rs](src/storage/journal.rs) 的内联单元测试(写失败注入)。

### F5 修复批(P0/P1+B,与 Python 对应修复同形,178 tests):

- ①授权看 prepared——执行链改为 parse/schema 先行、授权与执行用同一份 prepared 值,解析失败停在授权之前;
- ②调查 `commit_candidate` 前置检查点条目 `active` 守卫,迟到的 end 不覆盖已收尾的调查;
- ③停止窗口——派发前(授权通过后)复查 settled、`open_running` 不改写已闭合调用、迟到模型结果丢弃且其批次已提交的调用按收束原因闭合(`close_late_result`)、turn 复用前扫清残留 running 调用(`stage_stranded_closures`);
- ④child `commit_completed` 前置 `working` 守卫;
- ⑤参数唯一持久——>64KB 原文/快照引用化为 artifact 标记、>1MiB 派发前 `tool-arguments-too-large`;
- P1:`read_artifact` 带产出工具 sources 与归属绑定、
- 分片字符边界、save/finish 复查停止/期限/授权、
- workflow 直接请求 attempt 与稳定 key 缓存同批、
- 内联放大投影物化可读 artifact、end 候选保存为证据、
- call error 带 message、`WorkflowChannel` 声明 `maxModelCalls`/`maxToolCalls`(B1)、
- 全部模型派发前登记 pending attempt 并以 `stop-unknown` 收尾被放弃者(B4)。
- 回归见 [tests/f5_regressions.rs](tests/f5_regressions.rs) 十九条(含 M1/M2 迟到结果路径负控)。

### F8 loop 已落地

- (本次 F7b 第一增量交付后,`cargo test` 实测全量 224 = 90 单元 + 134 集成,其中 `tests/workflow_delegation_decl.rs` 八场景属 F7b;
- F8 交付时登记的 215 = 90 单元 + 125 集成是当时的验收记录,其集成数已被后续任务在本语言内新增的用例抬高,含 `tests/loop.rs` 十七场景 = Python 十四对齐 + 同批持久性、定时接纳授权、执行中 blocked 三条本语言补强):固定节拍与每轮独立语义按根 [loop-channel](../openspec/specs/loop-channel/spec.md) 合同实现,
- 行为与 Python F8/TS F8 对齐;
- 十四项变异中十三项被杀——`next_after` 去掉 `+1`、成功/失败/blocked 三路终态不带调度 revision、清不掉 `active`、轮命名空间被抹平、`close` 不撤唤醒、恢复不跳过已到点、迟到唤醒取最早点、提前到达仍接纳、去掉定时接纳前的 execute 复查、受阻改称在回调里重试。
- 唯一存活项是 `terminal_changes` 的 `stoppedAt` 早退守卫:停止批同一批里已把 `active` 清掉,该分支按构造不可达(等价变异),保留它与 Python 行为基准一致。
- 时间来源注入点(`Clock`/`use_clock`)同时服务 F3 的期限判断:F5 修复批所述 `timeout_ms` 语义不变,loop 的 `timeout_ms` 是**单轮**从该轮接纳起算。

### 跨语言对齐 A10

- (workflow 事实读取的授权主体,273 tests = 129 单元 + 144 集成):
  - `WorkflowContext::tool_facts`/`read_tool_value` 原先只发起一次不带资源主体的 `check("read")`,宿主看不到"谁在读什么"。
  - 现在两个入口按 Python `_owned_call`/`_facts_tool`/`check_tool` 与 TS `ownedCall`/`ownTurn`/`checkTool` 的同一合同执行:①**先核对归属**——
  - call 记录与它所属的 turn 记录都必须点名本输入的 `requestId`,否则 `invalid-workflow-call` 且**不发起任何授权问询**(探测不到"存在但无权",其 prepared 参数与证据值不外泄);
  - ②**再发起带主体的 read 授权**——
  - 复用逐次派发那一个 `core/tool/dispatch::authorize`,
  - 描述带 `tool={name, arguments: prepared}` 与 `sources`,
  - 来源由新增的只读访问器 `Session::declared_sources(name)` 按本 session 全部可派发工具面(channel 用户工具 + 每个 workflow/loop 命名配置 + 每个委派目标)解析,
  - 因为调查用的配置工具可能不在主 channel 声明里;
  - ③错误码与 Python/TS 一致(归属不符 `invalid-workflow-call` 400、宿主拒绝 `forbidden` 403、授权不明 `authorization-unavailable` 503)。
  - 归属判据取自 Python 而非 TS 的 `checkpoint-investigations` 形状:Rust(与 Python)的委派 child turn 携带父输入的 `requestId`,因此父句柄读到的是本 submission 工作树内(含自己 child)的调用;
  - TS 的 workflow 调查不写 `turn:` 记录,其归属解析沿 child 父链包含本输入工作树(孙级断言在案)——该口径差异已在后续交付收敛:三语言 `tool_facts`/read_tool_value 对本提交树(含自己 child 与调查)的调用可读、越界拒 `invalid-workflow-call`;
  - 内部是否写 `turn:` 记录属各语言编码自由,不构成公开行为差异。
  - 既有 270 项(129 单元 + 141 集成)断言零修改保持绿;新增回归见 [tests/workflow_fact_access.rs](tests/workflow_fact_access.rs)(三场景,四项变异分别杀回"回到裸 read 授权"、"授权先于归属"、"sources 只按 channel 面解析"、"不核对所属 turn")。
  - 观察面(F11)经同一判据暴露 facts 时复用 `owned_call` 的核对形状与 `declared_sources` + `dispatch::authorize` 这一对,不另建第二份来源解析。

### F9-1 timeline 记录层已落地

- (280 tests = 137 单元 + 143 集成):
  - `records/timeline/` 承接分支记录的四形状与派生索引,纯函数、无 I/O、不 async——rewind 命令与读路径调用它,它不反向依赖 session。
  - 四类记录出生即固定,构造器即不变量守卫:`new_node`(`parent.seq < seq`、`depth = parent.depth + 1`、根在 1)、`new_branch`(`createdSeq` 为正)、`with_head`(冻结分支拒绝任何 revision)、`freeze`、`new_point`(只收四类 kind)、`new_current`,
  - `point_kind` 从 channel 与位置派生词汇。
  - 跨记录关系由 `checked_timeline` 在冷重放时校验(node 的 parent 存在且更旧、branch 两端存在且分叉点在自己路径上、point 点名存在的 node、current 点名未冻结且 head 对齐的分支),任何偏离都是 `corrupt-session` 503;
  - 写过 node/branch/point 却缺 `current` 同样是损坏,因为线性默认会把整份日志当成可见、悄悄给调用方看一条没人选过的路径。
  - 一条时间线记录都没写过的 session 索引为没有分支(`current` 保持 `None`),读取是线性默认、**不虚构 `main`**。
  - 派生索引 `chain` 给出根在前的祖先链(长度上界把环变成报告的损坏而非无尽的走),`visible` 给出一次读取能看见的历史:**归属判据是祖先链各 node 的 `seq` 集合**,`baseSeq`/`untilSeq` 只是粗界。
  - 反例已由 `index.rs` 的 `a4_stays_out_of_because_the_seq_set_excludes_it` 固定:A 沿 n1..n4(seq 1..4)走,B 在 n3 分叉(seq 5)再产生 B4(seq 6),B 的连续窗口 `[1, 6]` 会错含 A4(seq 4),seq 集合 `{1, 2, 3, 6}` 才把它排除——F9-2/F9-3 的读路径必须判定 `seqs`,不得只用窗口上下界。
  - 未知 branch 或不在该分支路径上的 head 返回 `Ok(None)`,由读层报自己的公开错误而不当作损坏。
  - 本层不执行 rewind、不做 `safePoints` 的收尾判定、不接纳 continuation(见 F9-2/F9-3)。
  - 记录层测试按本目录惯例留在文件内 `#[cfg(test)] mod tests`(`records` 是私有模块,独立 crate 的 `tests/*.rs` 看不到):40 项覆盖形状违规各路径、祖先链、frozen、重放、A4 反例、无分支默认与 current 缺失;
  - 十二项变异全杀("父序号改为 `>`"、"根深度改 0"、
  - 重放时"父序号/深度只校验其一"、"current 缺失时不报损坏"、
  - "seq 集合换成连续窗口"、"无分支时虚构 `main`"、
  - "冻结分支接受 revision"、"point kind 放开词汇"、
  - "chain 去掉长度上界"(此条表现为用例挂死、被超时终止,而其余为断言变红)、
  - "`baseHead` 不校验在路径上"、"`createdSeq` 夹逼删掉"、"point 不校验 node 存在"),
  - 变异在 `/tmp` 副本上原地改源码后重跑定向用例完成,工作树文件未承载变异。
  - `branch.rs` 另含 `OpenWork`/`safe_point`/`has_open_work` 的纯判定(七类未闭合来源 + `closing` 各自挡住 point),供 F9-2a 的 `safePoints` 直接接线。
  - F9-2b 已把 rewind 写入构造器接到 `Session::rewind`（[`src/session/branch.rs`](src/session/branch.rs)）；`records/timeline.rs` 不再保留覆盖这些构造器的 `#![allow(dead_code, unused_imports)]`。

### S5 steer（已验收）：

- `Session::steer(request_id, content)` / `steer_on_branch(request_id, content, branch_id)` 复用普通 submit 的接纳所有者。
- 运行或 blocked 主 turn 下只接纳未绑定 `next-step`，空闲沿普通 `next-turn` 启动；原工具批配齐及最终成功提交前，在同一 `SessionState` 锁内按原接纳序 claim，存在有效输入则延后旧候选并继续原 turn。
- 成员共享结果、原额度及最早原期限，end 回执先于新增用户消息分配编号。
- 未 claim 项在原失败/取消批中退回 `next-turn`，不随普通 `followUp` 的 discard 丢弃；cold open 不执行，显式 recover 沿原事实收尾并推进。
- 实现与当前验收范围见[session](src/session/README.md)及[阶段台账](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md)。

### S7 并行调查：

- 宿主在一次 `advance` 用 `tokio::join!` 或现有 future 组合等待不同稳定 key 的 `WorkflowContext::investigate`。
- 每项有独立 conversation、turn、冻结请求和额度，Session 串行合并最新检查点。
- 同 key 在途由共享 invocation gate 与 RAII guard 拒绝；`save`/`finish` 与登记共用 gate→`SessionState` 锁序，宿主回调留在锁外，成功 append 后才完整采用。
- 退出先关闭原资格，再有限回收原 input 后代；panic、future drop 与迟到模型／工具结果不能改写后续阶段。
- 取消结算原 input 全部权威 pending attempts，关闭覆盖本 session，恢复不刷新原 scoped key 额度。
- 实现见[workflow](src/core/execution/workflow/README.md)，当前跨语言阶段证据见[台账](../openspec/changes/archive/2026-11-10-rewrite-native-sdks/tasks.md)。

### S6 普通工具批：

- interactive、workflow、loop 的宿主声明可设 `max_concurrent_tools: Some(2)`，缺省或1保持原串行。
- 上限随原 session 固定，child 沿 channel 读取；组内 future 归原 driver，系统调用保持串行边界，prepared 与派发事实先持久，回执按模型原序保存。
- 已接纳 observe 恢复后先补原等待回执，再闭合后方未派发项，配齐原批才进入下一模型。
- 实现与停止/恢复边界见 [tool 模块](src/core/tool/README.md)，阶段验收见[根矩阵](../docs/implementation-matrix.md)。

### S4 闭合 step 与阻塞压缩：

- `records/closure.rs` 从同一快照及 Journal 首插序派生物理结束位置，`context::closed_range` 只选择边界与近期原文预算，不重复解释 turn 或工具配对。
- interactive 主轮、workflow 与 loop 调查在 answer pending 前通过 `execution/compaction.rs` 阻塞采样无工具摘要，最多两个编号 attempt；开始三事实与采用/replacement 两事实分别同批持久。
- 合法候选须在原期限、停止/closing 与当前 read/execute 权复核后采用，仍按严格 `P < W-O` 派发；同一派发预算门也用于 generation/direct，但不为它们开启压缩。
- 模型投影保留单个滚动摘要块和近期原文，公开消息与旧冻结请求不改写。
- ask 记录私有 `historyUntilCommit`，来源按原路径上界重建；公开 `LoopChannel` 已有与 workflow 同形的可选 `delegation`（[`src/definitions/loop_channel.rs`](src/definitions/loop_channel.rs)）。
- 文件内测试的线性 loop 绑定只证明内部来源路径。
- 当前H=0、原文保留预算B/4。
- 本地预算与 endpoint `context-overflow` 共用一次压缩机会，调查与委派 child 同路；中断摘要接 D5 恢复（`Session::recover` 沿用原 summary 请求与压缩记录，已保存候选只复核后采用，否则按同一下一 attempt 序号至多两次、原期限重发），配置化 `headroom`/`keepRecent` 仍未交付。
- 阶段验收见[根矩阵](../docs/implementation-matrix.md)。

- **F10-1 规则基础**（首次交付315 tests = 171单元 + 144集成）：
  - `core/context/compaction.rs` 持有预算、选区、候选校验、记录与投影纯函数，触发、采样和采用提交由 `core/execution/compaction.rs` 承担。
  - **本层承担**:①`input_budget`/`fits`——`B = W - O - H`,窗口与输出预留必须为正、余量必须仍为正(留不下输入即 `invalid-limits` 400),估值等于预算不算可派发(严格 `P < B`);
  - ②`closed_range`——消费同一 records 快照解释器提供的闭合 step 物理结束位置，不以整个 turn 终态作前提，也不重做工具配对,保留尾部仍要估到 `keep_recent`(复用 `llm` 的 `estimate_input_tokens`,F10-1 是它第一个调用方),滚动压缩接续上一条记录的起点、只把终点往后延,没有合法切点返回 `None` 由调用方报自己的预算错误;
  - ③`summary_references`/`summary_input`——可引用集合只含选区内的消息记录 id、turn id、调用引用与 provider 调用 id 加所属 conversation,有序去重,摘要请求只装被替代的一段并用 `include_str!` 的固定指令资产作 system 消息;
  - ④`check_summary`——正常结束、不带工具调用、五节按顺序恰好齐备、每节正文非空、引用不越出选区,不合格返回结构化 `Refusal`(五个稳定原因词),不进入模型修复循环;
  - ⑤记录层——`compaction_key`/`new_compaction`/`adopted`/`checked_compactions`:形状为 `source`/`summary`/`historyId`/`fromMessage`/`toMessage`/`from`/`to` 加可选 `historyRef`/`previous`/`replacement`,
  - 采用只发生一次,冷重放校验日志键与被替代 request 一致、消息身份与下标一致、滚动记录同原点且终点严格后移,
  - 任何偏离是 `corrupt-session` 503。
  - **本层不承担**触发、模型调用或持久采用；S4 已将其接入 execution，History 消费本层投影。
  - 中断摘要的恢复续做归 execution 的 `resume_interrupted`（本层只提供 `checked_compactions` 与候选校验），不在本层实现；不删除原消息、不改写前驱提交(`timeline-branches` 明文)。
  - 三十四项测试按本目录惯例留在文件内 `#[cfg(test)] mod tests`(`context` 是私有模块,`tests/*.rs` 看不到 `pub(crate)` 项,同 `records/timeline`),
  - 对齐 `python/tests/test_compaction_rules.py` 逐场景,
  - 另加 Rust 侧两条越界/标识边界(越界区间报 `corrupt-session` 而不是 panic、紧贴词字符的 UUID 不算引用);
  - 既有 281 项断言零修改保持绿。
  - 二十四项变异二十三项被杀(预算三项、选区九项、参考引用一项、采用校验六项、重放三项、采用一次),唯一存活项是把 `summary_references` 的收集顺序反转——等价变异,有序性由返回类型 `BTreeSet` 保证。
  - 变异在 `/tmp/mut-f10r3` 隔离副本上完成,每条 `timeout 30`,工作树未承载变异。
  - 已知跨语言差异一处:五节标题按整行匹配,`#` 前缀与标题分处两行不算标题(比 Python/TS 正则里可跨行的 `\s*` 更严,方向是拒绝而非接纳)。

### A8-Rust `baseUrl` 收敛(327 tests = 171 单元 + 156 集成):

- `definitions/provider.rs` 的 `http_url` 按根合同「`baseUrl` 的可观察取值集合」在声明期以 `invalid-provider-url`(400,三语言同码)拒绝非字符串、不可解析、非 http(s)、userinfo/query/fragment(含空的)、缺 authority、端口越界或非数字、U+0000–U+0020、以及 RFC 3986 不允许的字符与转义;
- **判定落在原始串上**(`illegal_character`/`illegal_percent_escape`/`raw_authority`),解析只决定原始串看不出的部分(端口、IPv6 字面量、解析器拒绝的 host)。
- 原因是 `url` crate 与 WHATWG 同为修复型解析器:`http:/example` 被提升出 host `example`、
- `http://@h/` 的 `username`/`password` 都是空串、
- `\` 被读成分隔符、DEL/C1/NBSP 被百分号编码、
- host 位置的 U+200B–U+200E 与 U+FEFF 被**直接丢弃**(`https://h\u{200b}x/v1` 到 host `hx`)——
- 经其中任一种修复进来的地址,协议层组合出的都不是部署写的那个。
- 反例正是本项修复的起点:`http://h ` 与 `http://h\u{1f}` 解析成功,而 `llm/chat_completions.rs` 在原始串上补 `/` 再解析时抛 `IdnaError`,旧实现对这两个取值放行。
- host 位置的非 ASCII 字符(IDN)按合同**保持可接受**(`https://münchen.example/v1` 照常装配,按原始串原样交给协议层),不采用"限定 host 为 ASCII"这类正向允许集收敛。
- 协议层核对(只读):`binding.provider` 是 `validate_provider` 返回的原样副本,`llm/` 里没有声明期守卫,`Url::parse`/`join` 失败映射 `invalid-request`(不可重试)的分支在声明期拦截后对合同违例不可达。
- 既有 315 项断言零修改保持绿,新增 12 项见 [tests/provider_baseurl.rs](tests/provider_baseurl.rs);
- 十二项变异全杀(逐步摘除 C0/query-fragment/空 authority/userinfo/百分号/零宽/反斜杠/NBSP 守卫、百分号守卫恒假、摘除 scheme 形状检查、按原始串收窄 ASCII、摘除解析步骤),变异在 `/tmp/mut-a8rust` 隔离副本上完成,每条 `timeout 30`,工作树未承载变异。
- 同一测试文件对旧 `http_url` 跑出 6/12 红,构成回归证据。

### F9-2b rewind 命令已落地(349 tests = 172 单元 + 177 集成):

- `src/session/branch.rs` 的 `Session::rewind(operation_id, point_id, expected_branch, expected_head)` 保持原 `rewind` 授权，在短锁内固定目标 point 的 History，锁外复核当前 read 与原工具资源；
- 最终重新取锁并 checked timeline，复核幂等回执、完整 `expectedHead` 与忙态后，在一次 `journal.append` 里完成切换——冻结原分支、写下新分支(`head` 与 `baseHead` 都是截点 node、`createdSeq` 为本提交)、更新 `current`、写入回执,共四条记录一批提交,提交确认后才返回。
- **只准备起点**:不写 node、不重构对话、不接纳输入、不派发模型或工具、不复活旧 input(根 timeline 合同「分支准备与执行接纳分离」)。
- `expectedHead` 的 `{branchId, head}` **整体**比较:从 A3 建出的空 B 仍以 A3 为 head,只比 head 会让旧 A 复活,因此 `branchId` 不同即 `stale-branch` 409。
- 忙时判据**复用 F9-2a 已交付的 `open_work_of`**(不重写、不复制取数),七类未闭合工作一律 `rewind-busy` 409 且不隐式取消或等待:`blocked` 检查点与关闭都不是业务收尾。
- `operationId` 是 session 内唯一幂等键,回执落在 `rewind:<operationId>`:同 ID 同参返回**原回执**(`created=false`,不再次切换、不回退新分支 head、不切走之后的 current),同 ID 换任一参数 `rewind-id-conflict` 409;两个不同操作竞争同一 `expectedHead` 至多一个成功。
- 未知点 `rewind-point-not-found` 404,generation/loop 按 kind `unsupported-capability` 400(capabilities 段与 view 的 `branch` 归独立小任务,不在本次)。
- **记录层的一处必要修正**:交付的 F9-1 校验原本要求 `createdSeq <= head.seq`,而 spec 明文「B 的 head 仍为 A3」使 `createdSeq > head.seq` 合法且必然——该夹逼拒绝了合同要求的形状(隔离副本实测返回 `corrupt-session`)。
- 按裁决删除的是**这一条过度校验**,保留 `base.seq <= createdSeq`(创建提交不早于基点)与"分叉点在自己路径上",`createdSeq` 仍是创建提交序号(F9-3 的 `untilCommit >= 创建提交` 基准依赖它);
- `branch_violations_are_corruption` 的 "created late" 用例固化的正是该错误判据,已换成正向用例 `a_creation_commit_may_be_later_than_the_head_it_inherits`(同时断言 `createdSeq < baseHead.seq` 仍报损坏)。
- 测试 5 项表驱动([tests/timeline_rewind.rs](tests/timeline_rewind.rs)):一次提交的完整回执与四条记录、只准备起点(零采样/零接纳/读取跟随新 current/路径止于截点)、幂等三态与同 head 竞争、七种忙源 + `blocked` + 关闭各一条、写入中断两形态(批次前不发布 / 批次后重开还原同一分支与回执且无半个冻结);
- 六项变异全杀(忙时判据、整体比较、冲突分支、冻结省略、回执不落盘、`baseHead` 错指)。
- 基线 343 全绿且既有断言零修改(唯一改动是本裁决推翻的那一条)。
- **另两语言需同步**:Python 已验收的 `records/timeline.py:173` 与 TS `records/timeline.ts:217` 有同一条 clamp(代码注释都写着契约条款),Python 的 F9-2 另有为绕开它把 `createdSeq` 取成截点 seq 的妥协,须按"创建提交"语义收敛。
- :`Session::safe_points(branch, cursor, limit)` 是查询层入口,
- 过当前 `read` 授权后在**一次锁内**取固定快照(`checked_timeline` 解析重放记录、`visible` 给出该分支根在前的路径、日志 `seq` 给出 `untilCommit`、`open_work_of` 从同一份已提交记录取运行态计数),
- 锁外交给 `records/timeline/branch.rs` 的纯判定 `safe_point(point_id, node_id, kind, &OpenWork)` 逐个 node 出点,
- 返回 `{items:[{pointId,nodeId,kind}], branch, untilCommit, cursor?}`;
- 分页沿用有界列表规则(默认 50、1–200、`cursor` 只前进)。
- 七项排除条件对应 `design-f9` 二节与 spec 的忙时词表:未配对调用(`call:` `running`,或 `attempt:` `pending` 且仍有活输入拥有它——活输入守卫见 E5b 段)、排队输入、未终结输入(含 `blocked`——它不是业务收尾)、未收尾 child、待消费的收件箱消息、活动 loop 调度、关闭已开始;任一非零即不给点。
- `open_work_of(state, closing)` 是线性取数(沿 journal 记录逐条归类,不沿委派树或 node 链递归;E5b 起另加一次活输入预扫,与 Python `open_work` 先求 `_live_dispatch` 再归类同形),并作为 F9-2b 的 rewind 忙时拒绝的同一组计数交付,查询与命令因此同判据。
- kind 判据按 channel(`interactive`/`workflow` 支持,generation/loop 拒 `unsupported-capability` 400,先于授权,不按"是否已有分支记录");
- 未知分支 `invalid-branch-id` 400、越界游标 `invalid-cursor` 400、坏 limit `invalid-input` 400,时间线记录偏离合同是 `corrupt-session` 503 而非空页。
- 零副作用:不追加日志、不恢复、不派发执行、不切换 `current`(测试按日志字节与 `current` 记录断言)。
- crate 根公开面不变(方法挂在已导出的 `Session` 上,不新增导出类型)。
- 既有断言零修改保持绿,交付时全量实测 343 = 171 单元 + 172 集成(本次新增 16 项集成场景见 [tests/timeline_safe_points.rs](tests/timeline_safe_points.rs),另有 8 项单元覆盖纯判定与取数:`records/timeline/branch.rs` 三项、`session/read.rs` 五项)。
- 十九项变异全杀(摘除 `OpenWork` 七个计数中任一项的判定、把 `blocked`/`queued` 当收尾、摘除 `closing` 与查询侧的 `closing()` 接线、让 `safe_point` 无视工作事实、摘除 kind 门与 `read` 授权、放开 limit/cursor 上界、伪造 `untilCommit` 与 `branch`、绕过分支路径过滤与路径顺序、把损坏降级成空页),
- 变异在 `/tmp/mut-f92a` 隔离副本上逐条 `timeout` 上界运行并按校验和还原,工作树未承载变异。
- rewind 命令（`Session::rewind`）、
- capabilities 的 `rewind` 位（interactive/workflow 为 true，[`src/core/surface/views.rs`](src/core/surface/views.rs)）与读路径按 `visible.seqs` 过滤（[`src/session/history.rs`](src/session/history.rs) 用 seq 集合做 Journal snapshot）均已落地。

### S1-Rust turn 级取消与停稳等待

- (374 tests = 179 单元 + 195 集成):
  - 两个入口都是接线,不是新的停止语义。
  - `Session::cancel_turn(turn, options)` 只换目标解析——
  - 归属判据是"有输入绑定这条 turn"([src/session/interactive/coord.rs](src/session/interactive/coord.rs) 的 `turn_target`),因为委派 child 与调查的 turn 同样记在 `state.turns` 里且 `requestId` 是父输入的 `requestId`,按 turn 表解析会把父输入当目标;
  - 解析不出输入的(未知 id、child、调查、非 interactive)统一为既有的 `nothing-to-cancel` 409(不新增错误码),已收尾目标经 `settled_cancel` 只读返回原终态,因此丢失回执可以重试。
  - 两个入口在解析之后共用 `stop_target`,批量提交之后的行为只可能相同——停止批(`stage_cancel` + `commit_stop`)内部零改动。
  - `Session::when_idle()` 是 `open_work_of` 的第三个消费者(与 rewind/safePoints 同一判据,`closing` 传 `self.closing()`):归零即返回,否则 join 仍登记为 `DRIVING` 的驱动任务后重数(新增 `Submission::is_driving`;句柄存在不等于有任务,取消/关闭后句柄留在 `state.submissions` 里供重试复用);
  - 第二出口是"计数非零但已无驱动任务"——blocked 检查点、已开始的关闭与孤儿 pending attempt 都是无人会再收尾的已提交事实。
  - **等待形态与 `cancel`/`close` 同族:直接 `join()`,
  - 不加 `stop_wait` 式上界**(Rust 的取消保证来自 `core/execution.rs::dispatch` 的 `tokio::select!` 取消分支,一到即丢弃流;上界在 Python/TS 是替代这一保证的手段,这里重复只会让"等过界返回"与"真停稳"无法区分),
  - 每轮 `yield_now()` 让出一次,
  - 循环不占住 worker 且调用方仍可 abort。
  - 核实结论:既有的 `cancel`(`stop.rs`:56)与 `close`(`stop.rs`:264 起)都无界 `join()`,本入口与之一致。
  - 零写入:不追加 journal、不派发模型或工具、不恢复、不建持久 idle 事实或等待方清单。
  - 新增 6 项集成测试见 [tests/s1.rs](tests/s1.rs)(六场景对齐 `python/tests/test_s1.py`);
  - 三项变异在 `/tmp` 副本上逐条验证并还原:①`turnId` 取消绕停止批 → 测试①②双红;
  - ②摘掉 `when_idle` 第二出口 → 测试⑥红(且暴露了循环不让出的死锁形态,已在实现里加 `yield_now`);
  - ③`turn_target` 不核主对话归属 → 测试③红(用 delegation 现场产生的真实 child turn)。
  - 既有 368 项断言零修改保持绿,交付时全量实测 374。
  - 未覆盖:关闭窗口(`closing`)只有等价形态(测试⑥的 blocked 检查点)验证其计入口径,`begin_close` 是 crate 私有而 `AgentServer::close` 按值消费服务,公开入口无法把"关闭已开始"与"关闭已结束"分开观察;`whenIdle` 未接 HTTP 路由(本 crate 无 HTTP 层,S1-TS 侧另行接线)。
  - 文档同步 [src/session/README.md](src/session/README.md)(停止优先 + 两条新条目 + 文件表)、[src/session/interactive/README.md](src/session/interactive/README.md)(turn 级目标与文件表)、本文的文件清单与 [tests/README.md](tests/README.md)。

### S2-a-Rust 取消的 `scope`/`queue` 两个正交参数

- (380 tests = 179 单元 + 201 集成):
  - 停止批被**参数化**而不是被替换。
  - `Session::cancel(options)`/`cancel_turn(turn, options)` 收一个 `CancelOptions<'_>`(`scope: Option<CancelScope>`、`queue: Option<QueueChoice>`，S3 新增的 `branch_id` 见下；crate 根公开并实现 Clone/Copy/Default),
  - 纯函数 `resolve_cancel(kind, options)` 按 kind 补齐缺省——
  - `scope` 缺省 loop = `Session`、其余 = `CurrentTurn`(loop 的会话级取消一直覆盖未来触发,其余 kind 只有"当前轮"这一种可能的读法),`queue` 一律缺省 `Discard`,所以 `CancelOptions::default()` 就是现行语义。
  - **未知取值在类型上不可表达**,Python/TS 的 `invalid-input` 由枚举代替,没有一处运行期校验。
  - 三条硬约束的落点:①`queue` 持久化并被恢复读取——
  - 只有 `preserve` 才写 `"queue": "preserve"`(`interactive/batch.rs` 的 `PRESERVE`,缺省不写字段因此旧记录天然按 discard 读、零迁移),
  - 读侧只有 [`state.rs`](src/session/state.rs) 的 `stop_preserves_queue` 一处,
  - `coord.rs::close_turn` 的 failed/cancelled 级联据此决定是否 `stage_discards`,
  - 而**豁免以 `stopped_turn(...)` 命中为前提**——
  - 纯业务失败没有决定可读,仍按缺省丢弃(这一半由场景③的反方向钉住);
  - `recover` 的 `fail_input` 之后同样补一次提升,否则崩溃在提升之前时保留的队首无人推进。
  - ②保留后推进队首:`stop_target` 在 `record_stop_unknown()` **之后**调 `pump()`,顺序负载——写账取 journal 首插序里最新的一条 attempt,先提升会让新 turn 自己的 attempt 顶到最前,被停那条从此留在 pending 无人收尾;`discard` 时队列已空、`pump` 对非 interactive 自身返回 `Ok(false)`,所以两处都不按选择分支。
  - ③`scope` 只在有未来触发处可观察:`workflow::stage_cancel` 内分流——`Session` 带 `loop::stop_changes`(调度 `stopped`),`CurrentTurn` 带该轮的 `loop::terminal_changes`(调度照常走向下一时点);
  - 等待中的 loop 走 `stop_idle_loop(scope)`,`session` 保持"只保存调度结束事实",`current-turn` 没有它可以停的轮,按既有的 `nothing-to-cancel` 409 拒绝。
  - 新增 6 项集成场景见 [tests/s2.rs](tests/s2.rs)(对齐 `python/tests/test_s2.py` 六场景):①preserve 写在停止决定里且排队输入不进停止批、不被任何收尾路径丢弃、由提升跑完;
  - ②保留的队首在停止返回内已启动且写账的是被放弃那条自己的 pending 前身;
  - ③两条崩溃形态(`running`/`cancelled`)都按决定的选择收尾,反方向(纯业务失败)仍按缺省丢弃;
  - ④`current-turn` 停本轮而调度仍 waiting、下一时点照常接纳,等待中 loop 的 `current-turn` 拒绝;
  - ⑤显式 discard 不写字段且不推进队列;
  - ⑥`session` scope 结束未来触发且停止后不再接纳新轮。
  - 既有 374 项断言零修改保持绿(唯一改动是 27 处既有 `cancel()`/`cancel_turn()` 调用点补 `CancelOptions::default()`、2 处 `batch.rs` 单元夹具补 `QueueChoice::Discard`)。
  - 变异 5 项在 `/tmp` 隔离副本上逐条 `timeout` 上界运行并按校验和还原,工作树零变异:①preserve 仍丢弃 → 场景①②双红;
  - ②去掉 `stop_target` 的 pump → 场景①②双红(测得的失败形态是"队首不启动",已把两处等待改成有界 `timeout` 使失败表现为断言而不是挂死);
  - ③`close_turn` 不读 `stop.queue` → 场景③红;
  - ④`workflow::stage_cancel` 忽略 scope → 场景④红;
  - ⑤`stop_idle_loop` 的 scope 守卫摘除 → 场景④后半红。
  - **语言差异登记(非本项引入)**:Rust 的取消在等待点丢弃流(`dispatch` 的 `tokio::select!`),所以 Python 场景①"provider 吞掉取消仍交出迟到结果"这条路径在 Rust 不可达——被停的那次 attempt 只留 `pending` 并由 `record_stop_unknown` 写账,场景①因此断言"停止批 + 终态 + 不被丢弃 + 提升跑完",场景②断言写账。
  - 文档同步 [src/session/README.md](src/session/README.md)(停止优先改写 + 三条新条目 + 文件表)与本文的文件清单。
  - **S2-b-Rust 事务化打断并发送(384 tests = 179 单元 + 205 集成)**:`Session::interrupt_and_send(request_id, content, options, turn)` 把「新输入的 queued 接纳」与「停止决定」组装进**同一批**再 `journal.append` 一次(根合同 `session-service`「事务化打断并发送」)。
  - 原子性直接由 Journal 的既有语义给出——每批整行落盘或整行失败——所以「turn 已停但指令没进来」在日志里不可表达,本入口因此**没有回滚逻辑**;只有分两次提交的调用方才需要撤销第一次。
  - 为此把停止批的组装与提交拆开:[`src/session/stop.rs`](src/session/stop.rs) 的 `commit_stop` 变成 `stage_stop`(锁内组装,不 append)+ `apply_stop`(append + 镜像 + 发布),`cancel`/`cancel_turn` 复用同两段且行为零变化(380 项既有断言零修改为证)。
  - **在途约束**:①组装与 append 在同一把锁内且中间无 `await`(Rust 版原子性的直接来源);
  - ②`pump()` 必须排在 `record_stop_unknown()` 之后(S2-a 已在此处留注释:先提升会让新 turn 的 attempt 顶到 journal 首插序最前,被停那条永远留在 pending),两条入口共用 `abandon(submission, view)` 收尾以保证这一点;
  - ③`stage_discards` 的 `keep` 只影响本批,`coord.rs::close_turn` 的纯业务失败路径仍恒按缺省丢弃;
  - ④授权顺序是 `check("cancel")` → 幂等 → `validate_input` → 解析 → 空闲退化,注释已写明理由——被拒绝的停止不得静默降级为一次纯接纳。
  - **幂等键**= 新输入 `requestId`:命中即返回原 `Arc<Submission>` 且不再停第二个 turn(首次已保存过决定,第二次停止会打到此刻恰好开放的那个)。
  - **空闲退化**:没有目标、目标没有 turn、或目标的 turn 已闭合(`has_open_turn` 读 turn 自身的 `OPEN_TURNS`)都表示没有可打断的东西,一律 `return self.submit(...)` 走现成路径,**不写没有目标的 stop 记录**(该记录会声称一次未发生的停止,并让迟到结果守卫反过来拒掉新输入自己的结果)。
  - **丢弃级联排除新输入**:`admission(..., active=false)` 的接纳记录此时还不在投影里,所以由调用方把它作为 `pending` 显式交给级联、并用 `keep` 再排除该 id——级联覆盖的只是**决定之前**排队的输入,而"这次不得丢弃谁"由知道自己在接纳什么的调用方一次说清。
  - **容量**按本批留下的队列判：`preserve` 计保留队列与新输入，`discard` 只释放普通 `followUp`，存活 steer 仍和新输入一起计数；超限拒绝整个事务，不写停止或接纳事实。
  - `admission` 的 `active` 由调用方给出,不再从 `state.active` 二推:`state.active` 只是运行期镜像,冷重放不重建它。
  - 新增 4 项场景见 [tests/s2.rs](tests/s2.rs):①新输入与停止决定同批(该批含 `input:x`=queued、`input:r2`=discarded、旧 turn cancelled,`input:x` 全日志从未 discarded,最终 completed);
  - ②三种被拒形态(空内容 `invalid-input`、`preserve` 超 `max_queued_inputs` 的 `queue-full`、已被接纳的键撤权后重放 `forbidden`)全部零写入且不动旧 turn;
  - ③幂等重放返回同一指针、零新增批次、`stop` 仍只有一条、后来那个 turn 仍 running;
  - ④空闲退化的两种形态(无任何输入 / 上一轮已收尾)都无 `stop` 记录、直接开 turn 并完成,首开批次即接纳批。
  - 变异 7 项在 `/tmp` 隔离副本逐条 `timeout` 上界运行、工作树零变异:①丢弃不排除新输入 → 场景①③②红;②拆成两次 append → 场景①红;③幂等命中仍继续停 → 场景③红;④去掉 pump → 场景①②③④红;⑤去掉开放 turn 退化判据 → 场景④红;⑥交换批内接纳与停止的**顺序** → **绿(等价变异)**,一批是一行、镜像按 id 分派,顺序不改变投影;⑦幂等短路挪到授权之前 → 场景②红。

### A13-R1 attempt 键切换

- (A13-P1 裁决修正,351 tests = 172 单元 + 179 集成):
  - 两个写点(`session/stop.rs` 的 `record_attempt` 与 `session/handle.rs` 的 `commit_sample`)把 attempt 日志键由 `attempt:<reference>` 切到 `attempt:<reference>:<number>`,
  - 序号取记录自身的 `number`(构造器本就带 `{number:1}`;重试循环未实现,序号是前向合同,`A13-P1 裁决修正` = spec `usage-statistics` 要求重试按 number 聚合、journal 后写覆盖下无序号键会静默少计)。
  - pending 登记与终态补全因此仍是同一个日志 id(两写点的同批语义不变);调用方签名不变,键由 (reference, attempt.number) 在写点构造。
  - 既有读点零实现改动即相容:`record_stop_unknown`(`session/stop.rs`)按 `attempt:` 前缀找最新 pending 记录并在**原 id** 记 `stop-unknown`,
  - `open_work_of`(`session/read.rs`)按前缀 + `pending` 状态计数(F9-2a `safePoints` 与 F9-2b rewind 的忙时判据共用),
  - 两者都不解析键内 ref,带序号的键形状下判据不变;
  - `record_stop_unknown` 对 legacy 无序号键同样成立。
  - 该变更本身未做 surface 读侧。
  - 读侧合同现由 [`src/records/attempt.rs`](src/records/attempt.rs) 的 `select_attempts` 实现：键经 `rsplit_once(':')` 取引用与序号，后缀与记录 `number` 不符即 `corrupt-session`；`Session::usage` 复用这一裁决。
  - 既有 349 项测试判据零修改保持绿,唯一数据改动是按裁决把三处合成夹具的 attempt 键换成新形状(`tests/timeline_safe_points.rs`、`tests/timeline_rewind.rs` 与 `session/read.rs` 内联计数夹具);
  - 新增 2 项集成断言见 [tests/interactive.rs](tests/interactive.rs):`attempt_records_are_keyed_by_reference_and_number`(键形态:键含序号且键尾序号==记录 `number`、
  - pending 与终态共键、与同名 `request:` 记录同 reference)与 `reopened_session_keeps_the_attempt_identity`(重开路径:重放恢复后同一尝试仍共一条键身份,重启后的新尝试各自成键、不裂键)。

### A16-Rust 冻结请求执行归属(355 tests = 173 单元 + 182 集成):

- 根合同 `usage-statistics`「冻结请求携带执行归属」此前在 Rust 侧是欠账——`core/model/request.rs` 冻结的记录只有 `model`/`wireModel`/`maxOutputTokens`/`messages`/`frozenAt`(+ 可选 `tools`),归属链 attempt→request 缺一环。
- 现在每条冻结请求都写三个正交字段:`origin` 是哪类执行发起本次采样(`interactive-turn`/`investigation`/`generation`/`loop-round`,委派 child 自身份发起时为 `child-<kind>`)、
- `purpose` 是本次采样的角色(`answer` 主回答、`ask` `conversation_message` 的一次问答)、
- `owner` 是发起该请求的业务输入(`submissionId` 必有,在 conversation 内采样时附带该对话的 `turnId` 与 `conversationKey`)。
- 取值口径只有一处实现:`core/execution.rs` 的 `attribution(session, Carrier, request_id, purpose)`,`Carrier::Direct` 表示任何 conversation 之外、`Carrier::Conversation(target, turn)` 表示某条 conversation 内;四个 owner 键因此不可能各站点各写一套。
- **排查到的全部构造点**五大类、六个站点:`build_request` 只由 `prepare`(`execution.rs`,服务 generation / interactive / workflow 调查 / workflow 直接请求 / 委派 child 五处)与 `delegation/message.rs::ask` 直接调用;
- workflow 直接请求(`workflow/context.rs::sample`)与 generation 是 `Carrier::Direct`(无 turn、无 conversation 键),
- interactive 主 turn 与 workflow 调查轮是 `Carrier::Conversation`(本对话的 turn + 记录键),
- child 是 `Carrier::Conversation(Target::Child)` 且 `origin` 取 `child-<channel kind>`,
- ask 用发送方 conversation 的 turn 与 `conversation:main` 且角色记 `ask`。
- S4 摘要请求已由 `Purpose::Summary` 表达，沿原 answer 的 origin/owner 派发；用途词表为 `answer`/`ask`/`summary`。
- **当时只动写侧**。
- 读侧 usage 归因与活动视图现已接上：`Session::usage`（[`src/session/usage.rs`](src/session/usage.rs)，`byOrigin`/`byPurpose`）与 `Session::activity`。
- 请求记录的冷重放本就没有形状校验层(journal 只校验批次外壳),因此没有需要同步的字段集合。
- 既有 351 项断言零修改保持绿;
- 新增 3 项表驱动集成测试见 [tests/request_attribution.rs](tests/request_attribution.rs)(直接采样三类各一条 `owner` 只有 `submissionId`、conversation 内采样点名自己的 turn 与记录键且两条输入互不串入、child 与 ask 归发起方而 child 带 `child-` 前缀与自己的对话键),
- 另加 1 项 `request.rs` 单元覆盖三轴原样落盘。
- 文档同步见 [src/core/model/README.md](src/core/model/README.md) 与 [src/core/execution/README.md](src/core/execution/README.md)。

### E5a-Rust 最新 pending attempt 选取序修正

- (359 tests = 177 单元 + 182 集成):
  - 根 E5 参照语义(以 Python `session.py` 的 `_pending_attempt` 为准——`reversed(journal.records)` 沿插入序逆序,TS `session.ts` 的 `[...keys()].reverse()` 等价,均不改 journal 文件格式)是「插入序逆序下第一条 attempt 记录,它已结算即无 pending」,选取与键的字典序无关;
  - 此前 Rust `record_stop_unknown` 沿 `BTreeMap.iter().rev()` 取字典序最大 attempt 键,而 `attempt:<requestRef>:<number>` 的 `requestRef` 是 uuid、字典序与接纳序无关,多个 pending attempt 共存时会选错对象。
  - journal 侧因此新增 `order` 首插键序:重放与提交两点统一走 `upsert`(新 id 追加、覆盖原位保留,重放序即文件序,与 Python dict / TS Map 的插入序逐位一致),`order()` 访问器公开;既有 `.records()` 读取方全部按键取值或全量时间线检查,无迭代序依赖,该增量不改变任何既有行为。
  - `session/stop.rs` 把选取抽成 `latest_pending_attempt(&Journal)`:沿 `order` 逆序跳过非 `attempt:` 键、第一条 attempt 已结算即 `None`(不回溯更早的 attempt);字典序会选错的反例——先接纳字典序最大的 reference、后接纳较小者——旧实现选中前者,新实现选中最后接纳者。
  - 既有 355 项测试判据零修改保持绿(A16-Rust 交付计数含其在途归属增量);
  - 新增 4 项单元表驱动见 `session/stop.rs` 内联 `tests`(字典序反例 + 冷重放重建 `order` 与实时追加同选取、最新 attempt 已结算不回溯、同 reference 序号推进取最新接纳序号、键覆写不改首插位),
  - 文档同步 [src/storage/README.md](src/storage/README.md) 与 [src/session/README.md](src/session/README.md)(后者无失实语句,未改动)。

### E5b-Rust `open_work_of` 活输入守卫

- (362 tests = 178 单元 + 184 集成):
  - F9-2 交付时记录的共同判据在 Rust 侧是欠账——`session/read.rs` 的 `open_work_of` 只按 `attempt:` 前缀数 `pending`,不看是否还有输入拥有那次派发,于是"停止后留存的 pending attempt"(本地收尾已保存的孤儿事实)会被永久计数,`rewind` 永久 `rewind-busy`,被取消过的 session 从此不可分叉。
  - 现在照 Python `session/branches.py` 的 `_live_dispatch` 与 TS `session/timeline.ts` 的 `pendingAttempts` 同形补齐:新增 `LIVE_INPUTS = ["accepted", "queued", "blocked"]`(与 Python `_LIVE_INPUTS` 同集合)与 `live_dispatch(state)`——
  - 先线性求活输入,`pending` attempt 仅在有活输入时计入 `unpaired_calls`。
  - **归属照抄 Python 的全局判定**,不逐条按 `requestRef`/owner 关联:活输入本身已抬高 `unsettled_inputs`,所以"有活输入"与"某条 attempt 被它拥有"是同一条件。
  - `blocked` 留在活集合内(可恢复检查点仍可被显式取消),`completed`/`failed`/`cancelled`/`discarded` 不算。
  - 实测反例:把守卫摘掉后 `an_orphan_pending_attempt_leaves_the_timeline_foldable` 与单元 `a_pending_attempt_is_in_flight_only_while_a_live_input_owns_it` 双红(点被扣光),装回即全绿,守卫双向可验。
  - 测试 ≤4 项:单元表驱动原"在途模型调用"一行改写成"活输入拥有的 pending"(同时抬高 `unsettled_inputs` 与 `unpaired_calls`,与两种参照实现同一行同形)并新增孤儿/活/blocked/已取消四行表;
  - 两项集成新增孤儿反例([tests/timeline_safe_points.rs](tests/timeline_safe_points.rs) 的 `an_orphan_pending_attempt_does_not_keep_the_timeline_busy`、
  - [tests/timeline_rewind.rs](tests/timeline_rewind.rs) 的 `an_orphan_pending_attempt_leaves_the_timeline_foldable`),
  - 后者两行对照(活输入拥有 → `rewind-busy`;孤儿 → 点全在且 `rewind` 成功),
  - 两侧都在冷重开后断言,因此重开判据一致有实证。
  - 既有断言零失败;唯一夹具改动是把两处"在途模型调用"忙源行换成带归属输入的真实形状 `owned_attempt`(不这样写它就不是在途,正是本次要修的那条判据)。
  - 文档同步 [src/session/README.md](src/session/README.md) 的两处落点。
  - E5a 的选取序(`journal.order`/`latest_pending_attempt`)与本项无关,未触碰。

### S3-Rust 显式 workflow continuation：

- `Session::continue_workflow(request_id, branch_id)` 从选中 rewind 分支的原 checkpoint 继续 `advance`，原 state/saved 与已采用请求/调查沿用，`initial` 不再调用，原 submission 的终态保全。
- 接纳经共享 inbox staging，固定 History 的继承来源授权在 state 锁外，最终锁内重查 current/head/名额与 `requestId` 后同批持久 input/checkpoint。
- 新调查使用 UUID scope，继承 `conversationKey` 不变；工具事实允许当前输入树或明确继承前缀，A4 兄弟事实在授权前拒绝。
- cold recover 只登记当前分支已接纳输入，并保留原 scope/acceptedAt；调查两额度按同 submission、同 scoped 稳定 key 的原 answer attempt/call 跨 turn 汇总，pending/stop-unknown 不刷新额度。
- 实现见 [session/continuation.rs](src/session/continuation.rs)、[workflow 模块](src/core/execution/workflow/README.md)，六项真实 API 验收见 [tests/workflow_continuation.rs](tests/workflow_continuation.rs)。
- workflow 当前未声明 timeout，续行不新建 deadline 配置或字段。

### S3-Rust rewind 目标授权：

- rewind 从完整 checked timeline 选择实际祖先链包含目标 point node 的 branch，以目标 head 和捕获时 journal seq 固定 History；interactive 复核主 conversation，workflow 复核目标 checkpoint 已采用调查的原 `conversationKey`，零调查仍检查 read。
- 授权复用原 History prepared/sources 闭包并在状态锁外执行，不导入截点后的 A4；原 `operationId` 同参重试也检查当前 rewind/read/原资源权限。
- 最终提交锁重新检查 timeline、`operationId`、完整 current 与开放工作，保持一次四条控制批及 `created` 语义。
- 三项真实 API 测试见 [tests/rewind_authority.rs](tests/rewind_authority.rs)，覆盖 70KB `preparedRef`、拒绝/不明的零写入、缓存调查身份，以及有界 read 回调重入和并发切换/接纳/同 ID 竞争。

### S3-Rust 分支绑定取消：

- `CancelOptions<'a>` 新增借用的 `branch_id: Option<&'a str>`，保持 `Clone + Copy + Default`。
- `cancel`/`cancel_turn` 对 interactive/workflow 在询问宿主 cancel 权之前锁内捕获目标，授权锁外执行，原最终 `commit_stop` 锁内再核目标仍 current；并发 rewind 不会转向新 branch，过时请求为 `stale-branch`。
- 会话级取消只选 captured branch 自己的 inputs，新空 branch 为 `nothing-to-cancel`。
- 精确主 turn 的原 input branch 与目标一致且已终结时，当前 cancel 权成立即可只读返回冻结 branch 的原回执；归属不符、child 与未知 turn 为 `nothing-to-cancel`。
- generation/loop 默认取消保持原顺序，显式 branch 为 `unsupported-capability`。
- 停止批与 join→`stop-unknown` 写账→pump 保持原路径；组合打断的 branch 行为见下条。
- 三项真实 API 测试见 [tests/branch_cancel.rs](tests/branch_cancel.rs)，包括有界授权屏障期间另一线程 rewind 并接纳 B，及授权回调重入 `view()`。

### S3-Rust 分支绑定组合打断：

- `interrupt_and_send(request_id, content, CancelOptions<'_>, turn)` 对新 ID 在 cancel 授权前捕获显式分支或 current，最终提交锁内重新查幂等并核对 captured branch 仍 current。
- 目标只取该分支自己的输入，精确 turn 要求其主 input 的 branch 匹配；不匹配为 `nothing-to-cancel`，授权期间切换为 `stale-branch`，不误停 B。
- 旧 ID 优先于本次 branch/content/turn/kind 校验，但每次都先问当前 cancel；授权后 clone 原 Arc、放锁再问当前 read，两项 Deny/Unknown 均不交付句柄、不追加或重复停止。
- 开放目标沿原容量判定与 queued 接纳，将带 captured `branchId` 的新 input 和停止决定一次 append/apply/register，`keep` 排除新 input；preserve 仍保留 FIFO。
- 空闲或精确已终结目标退化为捕获分支的纯新接纳，经锁外 `submit_on_branch` 再核 current；不借冻结终态返回旧回执。
- workflow fork content 仍为 `invalid-input`，generation/loop 显式 branch 拒绝且默认仍走原 submit。
- 三项真实 API 测试见 [tests/branch_interrupt.rs](tests/branch_interrupt.rs)，覆盖单批与 discard/preserve、跨分支旧 ID 和冷开/read 三态、授权重入同 ID、锁外重入 view 与并发 rewind。

### S3-Rust 当前分支摘要：

- interactive/workflow 的 `Session::view()` 在同一 `SessionState` 锁内读取 checked timeline 的 current，并只用该 branch 自己接纳的 inputs 与 interactive 主 turns 派生 `status` 和 `active`；JSON 返回 `branch:{branchId,head}`。
- 无已提交 current 时返回 `branch:null`、`status:"open"`、`active:false`。
- 空新分支不继承祖先终态；`active` 表示业务尚未终结，不跟随本地 driving/cleanup 标记。
- view 不追加、不派发、不恢复；generation/loop 原摘要与 loop schedule 段保持不变。
- 实现见 [session/branch_view.rs](src/session/branch_view.rs)，两项真实 API 回归见 [tests/branch_view.rs](tests/branch_view.rs)，覆盖 interactive fork/active/cancel、workflow cold reopen/continuation 与 generation 原摘要字段集合。

### `close-contract-gaps` C-Rust 实现指纹与显式 rebind(424 tests = 173 单元 + 251 集成):

- 根 `session-service`「Session 实现依赖和显式重绑定」的 Rust 侧补齐,镜像已验收的 Python 参考。
- 装配期 `server/implementation.rs` 对每个 channel 算全局实现标识(`availableHash`,
- 存入 `Binding.available_hash`):descriptor 只收声明冻结面中影响执行与恢复的输入(kind/
- instructions/解析目录身份 provider id+条目/
- 声明工具名(interactive 归一为名单;workflow 与 loop 配置及委派目标保留省略 `null`、显式 `[]`、排序去重名单三态,省略与显式空哈希不同)/
- 采样即输出上限/恢复上限子集 `maxModelCalls`+`maxToolCalls`/
- workflow 与 loop 命名配置同形声明/委派目标/loop `intervalMs`),
- provider 传输字段、凭证、回调与其他 channel 的声明面不入——
- 无关 channel 变化不判不兼容;
- 序列化取 canonical JSON(`serde_json` 键字典序紧凑)后 sha2 sha256,同声明跨重启逐字节稳定(哈希只在本语言声明面内比较,不承诺与其他语言逐字节一致——各语言声明表达遵循各自惯例)。
- `create_session` 初始批原子首存 `binding` 记录(`{boundHash,availableHash,boundAt}`,`records/binding.rs` 承接形状与回放校验,形状偏离 `corrupt-session` 503),创建即绑定;
- 冷开经 `Session::restore` 读最新 revision,无 binding 的旧日志保持原行为(无 implementation 视图段、无恢复门、不虚构绑定)。
- 视图恒附 `implementation:{boundHash,availableHash,compatible}`(有绑定 session;compatible 即 bound==available)。
- **恢复实现门**:漂移时 session 保持可查询、通用取消照常,`recover()` 收尾段照常按共享停止顺序落盘,实现门在 execute 门之前拒绝 `implementation-incompatible`/409 零续行(loop 定时器不重装、队列不晋升、挂起不复活;到期中断先按 deadline 终态收尾再拒绝)。
- **`AgentServer::rebind_session(channel, session_id, expected_head, implementation_hash)`**:错误优先级「kind→格式→授权→业务」——仅 interactive(其他 kind `unsupported-capability`/400,零 configure 回调,workflow checkpoint 不隐式迁移);
- `{branchId,head}` 恰携两键非空字符串、部署标识非空(400);
- configure 三态以 session 绑定 principal 裁决,回调一律在任何锁外(与 B 项同一条锁序教训);
- 业务复核(整对 `{branchId,head}` 比较 `stale-branch`/409、部署标识 `implementation-mismatch`/409、`open_work_of` 同源静止判据 `session-busy`/409 不隐式取消)与绑定追加共享 session 提交锁(`session/rebind.rs`),没有接纳、停止或终态能插进来。
- 成功追加新绑定快照(初始记录经 Journal 版本历史保留)、镜像 bound hash 并返回更新视图;已绑定当前部署的同参重复幂等零追加。
- 追加是纯物理 append:不装饰 timeline(不建节点、不推进分支头)、不进观察通知,不改任何既有 input/历史/冻结 request/结果/检查点,只有其后新接纳的输入用新绑定。
- 冷 session 直接 rebind(不经 open、不进 registry,冷路径与并发 create 在同一把 registry 锁下串行,投影视图后关闭句柄)。
- 管理面不动,Journal 物理格式不变(`binding` 只是新增记录键),根 spec 词表归父代。
- 既有断言唯一改动:`tests/branch_view.rs` 一处 generation 视图键集加入 `implementation`(绑定三元组恒附于有绑定 session 的直接后果)。
- 十项 Scenario 镜像见 [tests/session_rebind.rs](tests/session_rebind.rs)(勿 SERIAL,语言差异:rebind 参数类型由 `&str` 固定排除非字符串形状、registry 私有故"不进 registry"以可观察后果断言、忙碌断言用公开投影)。
- 文档见 [src/server/README.md](src/server/README.md)、[src/session/README.md](src/session/README.md)、[src/records/README.md](src/records/README.md)。

### `close-contract-gaps` D1/D2-Rust 会话配置读取与显式替换（20 项配置面 + 1 项 rebind 清空）：

- 四个 `define_*_channel` 接受可选 `configuration`，装配期冻结成 `{options, values}` 公开快照——
- 选择器限于该 kind 的真实采样位置（generation `generate`、interactive `main`、workflow/loop 命名配置与 `delegate:<target>`），指令预设仅 `{label}`、knowledge 仅 ID，`values` 是该位置的宿主默认；
- 未知字段、未声明选择器与容纳不下默认值的范围都是 `invalid-configuration`/400，装配期对同一 channel 的再次校验因此对已冻结快照幂等。
- 快照与 session 身份同批写进初始化记录的 `configuration` 字段。
- `Session::configuration()` 只读（一次 `read` 三态，零追加/派发/恢复），`Session::configure(values, expectedBranch)` 完整替换稀疏显式层：形状 → `configure` 三态 → 分支 → 本次所选模型与 `skill:<id>` 的当前授权 → 提交锁内 head 复查；`{}` 清空回创建快照默认、同值零追加、不改 binding 与输入。
- interactive/workflow 的 PUT 与新时间线节点同批，generation/loop 只有该记录；分支自己的层优先，新分支沿 head 祖先链继承；rebind 成功同批把非空显式层清为 `{}`。
- 命名配置绑定因此改名 `resolved_configuration(name)`（公开的 `configuration()` 是视图）。
- 实现见 [src/definitions/configuration.rs](src/definitions/configuration.rs) 与 [src/session/configuration.rs](src/session/configuration.rs)，
- 验证见 [tests/session_configuration.rs](tests/session_configuration.rs) 与 [tests/session_rebind.rs](tests/session_rebind.rs)。

### 配置选择基于有效工具交集（默认 5 项，`--features mcp` 另 3 项）：

- 公开配置面的 `tools` 选项按 conversation **真正拥有**的用户工具投影，而不只是它自己声明过的名字。声明期只有声明本身：
  - 省略 `tools` 的位置继承面未知，`freeze_surface(channel, declaration, None)` 因而不投影那里的 `tools` 选项（也不再拒绝声明）；`generation` 的 `generate` 没有用户工具，打开它仍是 `invalid-configuration`；显式 `[]`/名单按自身声明校验。
  - interactive/workflow/loop 在首次冻结前把声明原文留在 `channel.configuration_declaration`（深拷贝、Debug 脱敏、不进日志），
  - 装配在绑定解析后按 `effective: 选择器 → 有效用户工具名`（`main` = channel 已解析工具，命名配置与 `delegate:<target>` = 各自绑定面）再冻结一次：选项只留仍在面内且宿主声明过的名字，
  - 宿主默认就是该面，因此省略 `tools` 的 conversation 也能开放选择、PUT 面外名字仍是 `invalid-configuration`；
  - interactive 的 `main` 默认取该 channel 已解析的工具面（即它的上限），配置声明只收窄可选项。
  - `refresh_mcp_tools` 在候选段一并重算新面，成功后才与绑定同一段无 await 采纳，失败保持旧绑定/旧面/旧连接；已在 session 记录里的创建快照不随刷新或部署变化，`availableHash` 只读声明名因而不动。
  - 实现见 [src/definitions/configuration.rs](src/definitions/configuration.rs) 与 [src/server/agent_server.rs](src/server/agent_server.rs)（`effective_faces`/`rebuild_surface`），
  - 验证见 crate 内 [src/server/configuration_tool_intersection_tests.rs](src/server/configuration_tool_intersection_tests.rs) 与按新口径更新的 [tests/tool_declaration_layers.rs](tests/tool_declaration_layers.rs)。

### `close-contract-gaps` D3-Rust 接纳冻结选择（10 项）：

- 四种接纳边界（`submit`/`steer`、`continue_workflow`、loop 定时轮、`interrupt_and_send` 的新输入）与 generation 的唯一输入，
- 在最终提交锁内、全部宿主 staging 回调之后，
- 把当时已解析的默认层加显式层复制进输入记录的 `selection`（与公开 `values` 同形：指令预设 id、model、`maxOutputTokens`、tools、limits、delegation、knowledge），与输入同批提交；
- 解析结果为空对象（未声明 configuration，或默认层与显式层都空）时不写该字段，记录沿用旧日志形状，派发把缺失的选择当作 channel 绑定；
- `selection.limits.timeoutMs` 覆盖本批已按 channel 上限算好的 `deadlineAt`。
- 冻结请求只抄这份副本：目录模型条目、输出额度、普通工具名、`main`/`generate` 预设前缀与 `skill:<id>` 来源（`prepare` 的 `sources`；隔离调查、child、ask 与压缩摘要同路），派发不读当前显式层；没有 `selection` 的旧输入保持 channel 绑定。
- 后续 configure、清空或 rebind 只影响其后接纳的输入；rewind 新分支从截点 head 的层继承，旧分支输入保留各自副本。
- 实现见 [src/session/selection.rs](src/session/selection.rs) 与 [src/core/model/selection.rs](src/core/model/selection.rs)，验证见 [tests/admission_configuration.rs](tests/admission_configuration.rs)。

## 文件与目录

- `Cargo.toml` — lib 包 `solaris-agent`,version 0.1.0,edition 2024;
  - 依赖 `async-trait`/async-stream/futures-util/reqwest/serde_json/sha2(内容寻址 artifact)/tokio(macros/rt/rt-multi-thread/sync/time)/url/uuid/chrono,tempfile 为 dev 依赖。
- `src/` — 源码根,见 [src/README.md](src/README.md)。
- `tests/generation.rs` — generation 最小闭环端到端测试(注入 fake protocol,10 个场景)。
- `tests/recovery.rs` — 恢复端到端测试(冷重放幂等、中断收尾、残缺尾行尾修、中间坏行拒绝、卷锁,5 个场景)。
- `tests/cancel.rs` — 停止优先/期限/blocked 授权端到端测试(对齐 `python/tests/test_cancel.py` 八场景)。
- `tests/interactive.rs` —
  - interactive 端到端测试(十二场景:对齐 `python/tests/test_interactive.py` 十一场景——两轮历史、首建前缀、FIFO 队列与状态序列、消息分页身份、取消级联、失败同因丢弃、blocked 保留队列、`queue-full`、重启恢复、只读能力拒绝、声明校验——另加重启后已提交轮次不重跑且下一轮沿用历史,对齐 `typescript/test/interactive.test.ts`)。
- `tests/tools.rs` — 工具层端到端测试(十六场景:对齐 `python/tests/test_tools.py`——请求冻结 schema、成功链路与下一轮配对、拒绝/授权不明、end 独占两路、artifact 证据与 `read_artifact`、工具预算、参数校验、`toModel` 投影、批中取消、重启恢复配对、未注册名、无工具 channel、声明与装配校验)。
- `tests/workflow.rs` —
  - workflow 端到端测试(十七场景:对齐 `python/tests/test_workflow.py` 十四场景——两阶段检查点、
  - 调查全链与 end 候选、同 key 复用、直接请求缓存、
  - finish 校验失败、检查点续行恢复、被打断调查的恢复重建、
  - 取消优先闭合、已完成不重跑、advance 抛错、缺 end schema、
  - 无工具调查仍 end、普通文本纠正反馈、声明校验——另加单次输入上限、
  - 无进度保护、空 session 重开三条本语言补强;语言差异见文件头)。
- `tests/workflow_continuation.rs` — S3 显式 continuation 的六项真实 API 验收，含固定 checkpoint 续行、幂等与授权重入、cache/scope/事实继承、冷恢复两额度及实际追加拒绝。
- `tests/rewind_authority.rs` — S3 rewind 目标固定历史授权的三项真实 API 验收：interactive 原 `preparedRef`/sources 与同参回执撤权、workflow 已采用调查及空起点读取、锁外 callback 的重入与有界并发最终复核。
- `tests/workflow_fact_access.rs` —
  - workflow 事实读取的归属绑定与来源授权回归(A10,三场景:对齐 `python/tests/test_p1b.py` 与 `typescript/test/ts-fact-ownership.test.ts`——别人的 call 记录不可寻址且零授权问询、本树调用可读且授权带产出工具 name+prepared 与其声明 sources、宿主拒 read 时 `forbidden` 且值不返回;语言差异见文件头)。
- `tests/delegation.rs` — 委派端到端测试(十一场景:对齐 `python/tests/test_delegation.py`——创建/观察等待、互等死锁拒绝、ask 闭合快照、send 边界消费、代数上限、容量上限、父级 join 时序、取消级联、恢复续等、同 key 幂等与冲突、声明校验与保留工具名;语言差异见文件头)。
- `tests/delegation_birth_tools.rs` — 委派 child 出生工具上限(D8,八场景,对齐 `python/tests/test_delegation_birth_tools.py`:四侧求交写入 `birthTools`、冻结选择、授权放宽不扩张已在 child、冷重开按记录恢复、空面保留系统工具、出生上限不代替当次授权、缺失/重复名 `corrupt-session`)。
- `tests/loop.rs` —
  - loop 端到端测试(F8,十七场景:逐条对齐 `python/tests/test_loop.py` 十四场景——首轮立即执行、
  - 两轮从空检查点与各自轮命名空间的对话开始、严格晚于收尾的下一时点(10:00 启动/11:20 收尾→12:00)、
  - 时钟向后只重装原 `nextAt`、向前跨点多时点只取最近已到点、
  - 取消同批停未来触发并收尾本轮、等待中取消只保存停止、重启按当前时间重算下一时点且重复 recover 幂等、
  - 重启续行被打断的轮、单轮失败只等下一时点、单轮到期只等下一时点、
  - 空 session 重开、保留前缀与第二条外部输入拒绝、
  - `initial` 失败保存 blocked——另加三条本语言补强:轮终态与调度 revision 落在同一 JSONL 批次、
  - 定时时点上 execute 为 Unknown 时保存受阻且不产生半初始化轮次、
  - 执行途中撤权使该轮 blocked 而调度保持受阻不清除);
  - 语言差异与串行时钟安装见文件头。
  - 时间来源经 crate 根 `use_clock` 注入假时钟,唤醒由测试显式触发/撤销。
- `tests/p0_regressions.rs` — P0 持久不变量回归(对齐 `python/tests/test_p0_regressions.py`,十场景;语言差异适配见文件头)。
- `tests/f5_regressions.rs` —
  - F5 修复批回归(P0/P1+B,十九场景:授权看 prepared、
  - 停止窗口(含委派 `conversation_create` 落在授权窗口时零 child 创建且冷重开不 corrupt)、
  - 残留扫清、迟到 end 守卫、参数唯一持久与派发前上限、
  - `read_artifact` 来源/归属/边界、save/finish 复查、
  - attempt 与缓存同批、内联放大引用、end 证据与 error message、workflow 限额;
  - 含 M1/M2 迟到结果路径负控,变异映射见文件头)。
- `tests/timeline_safe_points.rs` —
  - `safePoints` 只读查询端到端测试(F9-2a,十七场景:无时间线不虚构分支、
  - 固定快照按路径顺序列点且逐项等于日志 point 记录、
  - 四类 kind 各一次、缺省只列当前分支路径而显式点名冻结分支仍可列、
  - 未知分支 `invalid-branch-id`、坏记录 `corrupt-session` 不降级为空页、
  - 有界分页与 `invalid-cursor`、七种未闭合工作各与"没有它"的同一份日志对照后各排除一条、
  - child 收尾后点重新可见、孤儿 pending attempt(输入已终结)不挡点、
  - `blocked` 不是收尾、关闭已开始不给出点、generation/loop 按 kind 拒 `unsupported-capability` 且零授权问询、
  - `read` 授权逐次发起、被拒与成功的查询都零写入且不切换 `current`)。
  - 时间线批次由测试按记录合同手工追加(写这些记录的命令层归 F9-2b)。
- `tests/timeline_rewind.rs` —
  - rewind 命令端到端测试(F9-2b,六项:一次持久提交内的完整回执与四条记录并证明只准备起点——零采样、零新接纳、读取跟随新 current、路径止于截点;
  - `operationId` 幂等三态与两个操作竞争同一 `expectedHead` 至多一个成功;
  - 七种忙源加 `blocked` 与关闭各一条 `rewind-busy` 且零写入;
  - 孤儿 pending attempt 与"活输入拥有它"两行对照后前者放行后者 `rewind-busy`;
  - 写入中断两形态——批次前不发布、批次后重开还原同一新分支与原回执且无半个冻结)。
- `tests/s1.rs` —
  - turn 级取消与停稳等待端到端测试(S1,六场景对齐 `python/tests/test_s1.py`:①点名 turn 的取消走同一停止批——停止决定点名该 turn 的输入、cancelled 终态与排队丢弃同批、停止后不再派发;
  - ②已终结 turn 的重试只读返回原结果且日志零新增、不波及之后的 turn;
  - ③未知 `turnId` 与真实委派 child turn 同为 `nothing-to-cancel` 且不落停止决定(用 delegation 现场产生的 child turn 作反例,它与主 turn 共享 `requestId`);
  - ④空闲与已收尾的 session 立即返回且日志零新增;
  - ⑤等待跟随在途取消走到驱动任务结算,迟到结果不改写停止决定;
  - ⑥blocked 检查点的驱动任务已结算,等待返回而不是重数空转)。
- `tests/s2.rs` —
  - 取消的 `scope`/`queue` 与事务化打断并发送端到端测试(S2-a 六场景对齐 `python/tests/test_s2.py`:①`queue=preserve` 写在停止决定里、排队输入不进停止批且不被任何收尾路径丢弃、由停止收尾后的提升跑完;
  - ②保留的队首在停止返回内已启动,而被放弃的那次调用写账为 `stop-unknown`(断言 attempt 状态历史,证明提升排在写账之后);
  - ③两条崩溃形态(`turn` 仍 `running` 走 `close_turn`/只剩队列走 `recover`)都按持久化的选择处置队列,反方向证明纯业务失败仍按缺省丢弃;
  - ④`scope=current-turn` 停本轮而调度仍 `waiting` 且下一时点照常接纳,等待中 loop 的 `current-turn` 为 `nothing-to-cancel` 409;
  - ⑤显式 `discard` 不写字段且不推进队列;
  - ⑥`scope=session` 结束未来触发且停止后不再接纳新轮;
  - S2-b 追加四场景:⑦新输入与停止决定同批,而级联只丢决定之前排队的 `r2`、不丢本批的 `x`;
  - ⑧三种被拒形态(空内容、`preserve` 超容量、撤权后重放已存在的键)全部零写入且不动旧 turn;
  - ⑨幂等重放返回同一指针且不再停后来那个 turn;
  - ⑩空闲退化(无任何输入 / 上一轮已收尾)都不写 `stop`,直接开 turn 并完成)。
- `tests/branch_cancel.rs` — S3 分支绑定取消的三项真实 API 测试：取消授权期间并发 rewind 不误停新分支、冻结精确 turn 原回执与归属/当前权限拒绝、workflow 空 B 不取祖先且只停 B 自己输入，以及 generation/loop 能力分界。
- `tests/branch_interrupt.rs` — S3 分支绑定 interrupt 的三项真实 API 测试：open 同批接纳与停止、旧 ID 的 cancel/read 当前授权与冷开、授权屏障切分支不误投及 idle/精确终态/kind 分界。
- `tests/branch_view.rs` — S3 当前分支摘要两项真实 API 回归：
  - interactive 完成 A 后 rewind 到空 B，验证状态不继承、B 输入 running 后 active、取消后 inactive、view 零写入且 A 原结果不变；workflow 从已完成 A rewind 到空 B 后冷恢复与只读查询不派发，continue 后 active，完成后 terminal/inactive，且不重跑 initial。
- `tests/skeleton.rs` — 冒烟测试。

## 验证:

`cd rust && cargo check --all-targets && cargo test`;验证结束清理本目录 `target/`,保留 `Cargo.lock`。

## 共同合同:

- [根 openspec](../openspec/) ·
- [多语言 SDK 边界](../openspec/specs/multilanguage-sdk/spec.md) ·
- [generation-channel](../openspec/specs/generation-channel/spec.md) ·
- [workflow-channel](../openspec/specs/workflow-channel/spec.md) ·
- [conversation-delegation](../openspec/specs/conversation-delegation/spec.md)
