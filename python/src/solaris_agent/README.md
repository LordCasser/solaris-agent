# solaris_agent:SDK 包入口

## 用途:

Solaris Agent SDK 的 Python 包根,聚合各子系统并对外导出公开 API。

## 架构位置与职责边界:

- 由 Python AI 服务进程内调用;使用方定义 channel、工具和宿主回调,SDK 管理 session、提交输入并产出结果与异步观察流。
  - 目录树按 [arch_example 目标结构](../../../arch_example/README.md)建立,不含 http/skill/proposals/adapters(已出包);对外 HTTP、认证、SSE、部署归使用方。

S4已接通running step的阻塞压缩、固定采用投影与ask原来源；执行和未交付恢复项见[core](core/README.md)及[包说明](../../README.md)。

## 当前功能:

- F1 generation 最小闭环、F2 持久化/恢复、F3 错误/停止、F4 interactive 与 P1 修复批、F5 工具、F6 workflow、F7 委派、F8 loop 已落地——`define_generation_channel` 声明无工具单次 channel(可声明 `limits.timeoutMs` 期限),
  - `define_interactive_channel` 声明无工具主 conversation(每输入接纳起算期限与可选 `maxQueuedInputs` 队列容量,instructions 冻结为前缀消息),
  - `create_agent_server`(同步装配;MCP 源须先 `await source.connect()`,未连接以 `invalid-channel` 拒绝)装配运行时并持有数据卷锁(单写者,冲突拒绝 volume-already-open 409;锁持有至显式 `close()` 或进程退出),
  - session 接纳输入、单次模型调用、JSONL 持久化(fsync)并经 `Submission.wait()` 返回终态;
  - interactive(F4):主 conversation 首建批次即写前缀消息(guard 围栏+指令),
  - 被纳入的输入在其启动批次建 turn(running;终态只写在 turn 上,输入只保留投递态),
  - followUp FIFO 队列(活动 turn 未终态时排队持久化,turn 终态后自动启动队首;声明容量超限 queue-full 429),
  - 失败/取消在终态批次同批丢弃排队输入(discarded),
  - blocked 头保留队列原地等待,
  - `session.messages(*, branch_id=None, head=None, cursor=None, limit=50, until_commit=None)` 以字符串游标固定分支/head/物理上界分页公开原消息(0 号前缀不返回,响应另有 branchId/head/untilCommit),
  - `view()` 含 kind=interactive 与 turn 状态(running/queued/blocked 或最近主 turn 终态);
  - `session.cancel()` 以持久停止决定优先(迟到结果不覆盖 cancelled,已提交终态不回退),
  - 等待中的模型调用由期限中止,
  - 授权不明落 blocked 检查点(与 failed 区分),
  - `create_session` 按 `(channel, session_id)` 惰性冷加载已有日志(重开核对 channel 与 owner principal,错放 corrupt-session、他人 forbidden 403),
  - 已终态 input 跨进程返回原结果不重跑,
  - 未终态 input 经 `AgentServer.recover()` 以 result-unknown 失败收尾(interactive 同时同批丢弃未启动队列;被打断 turn 已提交时 recover 直接续跑队首;blocked 检查点不是失败,放行后续原请求、原 turn 或原检查点),
  - 损坏分级为尾修(内容完整尾行补换行保留,撕裂尾行截断)/中间坏行与不合形状的回放记录 corrupt-session,
  - journal 写故障 faulted 后拒绝后续 append,
  - `AgentServer.close()` 为 async 收尾(在途任务先在有界期限内结算再关 Journal 与卷锁,closed 后 create_session → server-closed 503)。
  - F5(工具,interactive 主 turn 与 workflow 调查共用):`define_tool` 声明宿主工具(保留名拒绝),server 级 `registered_tools` 注册、channel/配置 `tools=[...]` 上限(装配取交集,未注册名 invalid-channel);
  - 带工具的对话每轮请求冻结用户工具+注入系统工具(read_artifact/end)schema(调查的 end schema 来自配置声明),
  - 模型 toolCalls 经批次校验(end 独占,混合批整批 not-executed/invalid-batch)、
  - 逐 call 串行(逐次授权 false→
  - not-executed/forbidden 零外部调用、不明→
  - blocked;rawArguments 持久→
  - parse+schema 校验失败→
  - failed/invalid-arguments 不派发;execute→
  - 证据 ≤8KB 内联/超限 `<sessionId>.artifacts/<sha256>.json`→
  - toModel/有界 JSON 投影 8KB+截断标记→
  - call 终态与 tool 消息同批配对),
  - 下一轮请求按序携带;
  - `limits.maxToolCalls` 每 turn 上限(→failed/tool-limit);
  - read_artifact 有界读取(单次 action=read 授权、sources 取产生该证据的工具、资源侧只认本 conversation 自己已提交调用的引用、分片始终按字符边界前进),end 单独成批以经 schema 与 channel `read_output` 校验的参数为完成候选并作为工具证据保存;
  - 失败/取消/恢复时未配对调用同批闭合,历史始终配对,`session.messages()` 公开有界 tool 回执且不泄露证据原值。
  - P1 修复批:已保存停止决定命名其停下的 input 并在 recover 时真实收尾为 cancelled;
  - 回放形状校验(缺 requestId/status/output/code → corrupt-session)不抛裸 KeyError;
  - attempt 派发前登记 pending、终态同 id 补全;
  - 驱动任务兜底(含 `Exception` 之外的失败)写持久 internal-error 终态且等待方不会挂起;
  - cancel/close 等待驱动任务带上界(期限 + 固定宽限),超时记录 failed/stop-unknown 并继续收尾;
  - close 非 ServiceError 失败仍关 Journal;
  - generation `limits` 错误码为 invalid-limits;
  - 派发前最小上下文预算检查(`contextTokens` + wire 估算 + 输出预留)并按采样与模型上限的较小值冻结 maxOutputTokens。
  - F6(workflow):`define_workflow_channel(name, version, execute, initial, advance, read_output?, delegation?, limits?)` 声明程序驱动单输入流程(channel `limits.maxModelCalls`/
  - `maxToolCalls` 可选限定单个调查的模型轮与工具调用数,`limits.timeoutMs` 可选作为该输入接纳起算的期限并写入 `deadlineAt`,缺省不写)——`execute.configurations[name]={model,instructions,sampling?,tools?,end?}`,
  - 每配置独立解析 provider/model/工具;
  - submit 即建检查点(`workflow` 记录 `{state, saved{}, investigations{}, requests{}}`,state=initial(content) 解析产物),
  - 宿主 `advance(checkpoint, ctx)` 每阶段一次:阶段结果经 `ctx.save` 落新 revision(顺序键),
  - 终验经 `ctx.finish`(read_output 通过→completed,异常→failed/invalid-output);
  - `WorkflowContext`(包根导出)提供 `request(key, configuration, material?)` 无工具直接采样(结果文本按稳定 key 缓存进检查点,同 key 不重采样)、
  - `investigate(key, configuration, material?)` 隔离调查 conversation(系统前缀自动声明 end 完成义务,工具循环复用 F5 全链路,调查成功只能来自按配置 schema 校验的有效 end 候选,普通文本停止以运行时反馈纠正后继续;创建/终态与检查点登记同批)、
  - `save/finish`、
  - `tool_facts/read_tool_value` 按 callRef 读取已提交调用事实与证据原值(绑定本 submission 归属,前置带 tool+sources 的 read 授权;别处的 callRef 不可寻址),
  - `save`/`finish` 提交前复查停止、期限与当前执行授权;
  - 稳定 key 跨阶段找回已完成的直接请求与调查(completed 直接返回原文本/候选,active 续跑,失败后重建;直接请求的成功 attempt 与稳定 key 缓存同批提交,崩溃窗口也不重采样);
  - 恢复以检查点为锚——被打断调查以 result-unknown 收尾(未配对调用同批闭合)后 advance 从最后检查点续行,取消/失败与调查收束同批且停止决定优先;
  - advance 无保存无完成 → failed/workflow-no-progress,宿主异常 → failed/internal-error,授权不明 → blocked 检查点。
  - F7(委派,见 [core/conversation/delegation](core/conversation/delegation/README.md)):interactive/workflow channel 以 `delegation={"maxGeneration","maxChildren","targets":{name→conversation 配置(必须带 end schema)}}` 声明受监督子对话目标;
  - 主 turn、调查与 child 按代数注入 `conversation_create/observe/cancel/message` 保留系统工具(深度达标隐藏 create)——create 同 turn 同 key 幂等找回、child 隔离 conversation 与回执原子提交并独立驱动(完成只能来自有效 end 候选),
  - observe 返回有界摘要且 wait=true 持久接纳后做等待环检测(隐式 join 边+显式等待边,成环 → failed/wait-deadlock 回执)并挂起至任一目标终态,
  - ask 为目标闭合快照上的一次无工具采样、send 为 callRef 稳定身份的收件接纳(目标每轮前按序消费,收束时未消费落 discarded,材料经 read 授权复核),
  - cancel 级联停直接 child 及后代,
  - 父级成功提交前消费消息并等待全部 children 终态,
  - 恢复对挂起 observe 的对话从原 ToolCall 续等、其余以 result-unknown 收束级联。
  - **F8(loop,见 [session](session/README.md) 与 [core/execution/loop](core/execution/loop/README.md))**:`define_loop_channel(name, version, interval_ms, execute, initial, advance, read_output?, delegation?, limits?)` 声明固定间隔 loop——`execute` 与 workflow 同形,
  - `initial(content?)` **每轮**把固定输入解析为该轮 state,
  - `advance`/`read_output`/`delegation` 同 workflow,
  - `limits` 仅 `timeoutMs`(本轮期限)与 `maxModelCalls`/`maxToolCalls`(单轮调查预算)。
  - 创建 session 只保存锁定配置;首次外部提交同批写入该轮 input(`source:"external"`、`scheduledAt`、轮序)、首版检查点与调度记录(`{anchorAt, intervalMs, nextAt, active, rounds, first, stoppedAt?, blocked?}`)并**立即执行首轮**。
  - 后续轮由服务在固定时间点生成(`requestId="loop-"+时点毫秒`,保留前缀不可被外部提交占用):复用原正文、每轮重跑 `initial`、检查点从空开始(轮间不继承 saved/requests/investigations),调查 conversation 记录键带轮序;
  - `anchorAt` 加整数倍 intervalMs 的时点全域唯一一次接纳,`nextAt` 只前进,过期时点不补跑——**下一轮取严格晚于本轮收尾瞬时的第一个固定点**(10:00 起、1h、11:20 收尾 → 12:00),运行中唤醒跨多点只取最近已到点,空闲恢复跳过全部已到点。
  - 进程内定时器由持久调度派生(运行/停止/阻塞不装),重启后 `recover()` 依调度状态与当前时间重算重装并续行被打断的轮次。
  - 轮次终态与调度推进同批提交;单轮失败或到期只等下一时间点、不就地重试;轮内 `initial` 失败或 `execute` 授权不明落调度阻塞(`loop.blocked`,不在回调里重试)。
  - `cancel()` 同批停未来触发并收尾当前轮(级联其调查/children),等待中的 loop 只写停止;`view()` 增加 `loop` 调度段(running/waiting/stopped/blocked、active、轮计数、nextAt、stoppedAt/blocked),轮次结果仍经 `Submission.wait()`。
  - 观察已由 `Session.watch` 与 activity/facts/usage 读取落地。
  - 包根公开导出仅 `create_agent_server`、
  - `define_generation_channel`、
  - `define_interactive_channel`、
  - `define_loop_channel`、
  - `define_mcp_tools`(close-contract-gaps A,MCP 工具源声明)、
  - `define_tool`、
  - `define_workflow_channel`、
  - `WorkflowContext`、
  - `ServiceError`、
  - `ModelError`(`__all__`;子模块名作为包属性可见属 Python 默认行为,不是公开 API)。
  - F9-1(记录层,见 [records](records/README.md)):`records/timeline.py` 定义 `node`/`branch`/`point`/`current` 记录形状与修订 helpers(frozen 分支拒绝推进)、
  - 安全点纯判定(`point_kind`/`safe_point`,turn 状态与委派收尾作入参)与 `checked_timeline` 冷重放形状+关系校验及派生索引(`chain` 祖先链、`visible` 分支 head 的节点链与提交窗口);
  - 无 timeline 记录的线性 session 索引为空并按线性默认解释,不虚构分支;
  - safePoints 查询、rewind 与分支 History 由 [session](session/README.md) 接线:祖先 seq 集合交 Journal 还原版本,物理分配身份不回退;
  - 模型独立 conversation 投影复核实际来源并仅采用同快照摘要,公开页仍原文。
  - continuation 为后项。
  - F10-1(压缩纯规则层,见 [core/context](core/context/README.md)):`core/context/compaction.py` 只实现"规则与记录"——§8.5 预算算术(B=W-O-H,`P < B` 严格小于)、
  - 闭合选区(消费records给出的step物理结束位置，running turn的旧step可选、范围不越开放尾部，滚动压缩保持起点只延后终点)、
  - 摘要输入与可引用对象清单(指令资产 `core/prompts/compaction/summary.md`)、
  - 采用前五类校验(结构化拒绝,不进入模型修复循环)、
  - compaction 记录形状与重放校验(滚动起点一致且终点更晚、采用一次)。
  - 选区与校验为纯函数:输入快照、无副作用、不产生写记录,压缩不改前驱不删原消息;
  - 触发、采样及采用提交现由S4 execution消费者执行，读路径替换投影归context；
  - 中断摘要的恢复续做归 execution 的 `compaction.resume_interrupted`(沿用原 summary 请求与压缩记录,候选校验后采用或续下一次 attempt),冷开由 `Session.recover()` 分流。
  - **F12(权限完整化,Python 先行,TS/Rust 镜像待做)**:动作词汇表固化为 `{create, submit, read, execute, cancel, rewind}`——`submit` 门覆盖全部新输入入口(普通 submit/steer、`continue_workflow` 新 ID、忙时 `interrupt_and_send` 新输入且先于其携带的 cancel:拒绝零接纳零停止;均在幂等查找与格式校验后、宿主 staging 回调与业务校验之前;deny→
  - forbidden/403、unknown→
  - authorization-unavailable/503,零追加、零宿主回调、零句柄登记;同 ID replay 沿既有 `read` 短路),
  - `when_idle()` 入口 `read` 三态门(等待保持零写入,忙/闲事实不向无读取权调用方泄露),
  - `recover()` 的 `execute` 三态门裁决续行资格而非清理资格——优先序 1–3 收尾(result-unknown 闭合、停止决定收尾、期限处置)在 deny/unknown 下照常执行,
  - 仅重驱动/复活/blocked 续行/队列推进/loop 重装定时器被拒,
  - 收尾后抛错,
  - 本可续行的工作保持中断状态,
  - 获准后再次调用即恢复(loop 定时轮对既有轮的推进不经 submit 门,仍走 `stage_round` 自带 execute 检查)。
  - 测试见 [tests/test_auth_surface.py](../../tests/test_auth_surface.py)。
  - 验证入口:`.venv/bin/python -m pytest -q tests`。

## 文件与目录

- `__init__.py`:包入口,显式导出上述十个公开名字。
- [`server/`](server/README.md):进程内运行时与跨 session 生命周期。
- [`session/`](session/README.md):单 session 持久接纳、followUp 队列、turn 生命周期、loop 调度与 workflow 检查点协调。
- [`records/`](records/README.md):已提交事实的解释层(workflow 检查点、loop 调度与 timeline 分支记录形状、校验与派生索引)。
- [`core/`](core/README.md):执行能力与单一提交边界(context/model/execution/conversation/surface/tool 已实现,execution 含 workflow 与 loop)。
- [`storage/`](storage/README.md):物理存储与编码边界。
- [`definitions/`](definitions/README.md):使用方可装配的公开定义。
- [`llm/`](llm/README.md):单次模型协议调用。
- [`errors/`](errors/README.md):错误合同。
- [`util/`](util/README.md):横切叶子工具。

## 共同合同:

- [根 openspec](../../../openspec/) ·
  - [多语言 SDK 边界](../../../openspec/specs/multilanguage-sdk/spec.md) ·
  - [generation-channel](../../../openspec/specs/generation-channel/spec.md) ·
  - [interactive-channel](../../../openspec/specs/interactive-channel/spec.md) ·
  - [workflow-channel](../../../openspec/specs/workflow-channel/spec.md) ·
  - [loop-channel](../../../openspec/specs/loop-channel/spec.md) ·
  - [conversation-delegation](../../../openspec/specs/conversation-delegation/spec.md)
