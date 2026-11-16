# rust/src：crate 根与模块树

- 本目录是 Rust crate `solaris-agent` 的源码根，承载 `lib.rs` 和按执行职责划分的模块树。
- F1（generation 最小闭环）、F2（持久化与恢复）、F3（错误与停止）、F4（interactive）、F5（工具）、F6（workflow）、F7（委派）与 F8（loop）已落地：
- definitions、storage（含卷锁与冷重放）、llm、core（context/conversation/execution/model/surface/tool）、session、server、records（检查点与 loop 调度记录）有实现，
- records 其余文件仍是空占位。

## 架构位置与职责边界

分包说明见 [rust/README.md](../README.md)。模块树按 [arch_example](../../arch_example/README.md) 的职责位置映射，不含该设计材料中的 `proposals`、HTTP 适配和 skill 目录；可观察行为合同以根 [openspec](../../openspec/README.md) 为准。

- [arch_example](../../arch_example/README.md) 记录的归属分工是：
  - `records` 保存已提交事实的语义，`storage` 管物理追加，`session` 拥有唯一接纳/提交边界，`core` 消费事实并在提交边界交回新事实，`server` 持有跨 session 的 registry、许可与数据卷生命周期，`llm` 只做单次模型 wire 编码与解码。
  - 这份分工是 F1 已部分建立的模块间依赖：`server → session → (core, storage, llm, definitions)`，`core/model → llm`，`core/surface → (session 的调用方)`。

## 当前功能

- F1 generation 最小闭环已落地：
  - `define_generation_channel` → `AgentServer::create` → `create_session` → `Session::submit` → 围栏组装（`include_str!` 资产）→ 冻结 request → execute 授权 → 凭证解析 → 单 attempt → 校验 → JSONL 终态 → `Submission::wait()`。

- F2 持久化与恢复已落地：
  - 装配即取得数据卷所有权（卷锁冲突 `volume-already-open` 409 + `storage-owner` 详情）；
  - Journal 打开即冷重放并分级处理损坏（残缺尾行截断尾修，完整区域坏行 `corrupt-session` 且不改文件），每批 `sync_all` 后递增序号；
  - `create_session` 惰性冷加载（空日志新建，已有日志 `restore`），已收尾输入返回原结果不重跑；
  - `AgentServer::recover()` 把未终态输入以 `result-unknown` 收尾且幂等。

- F3 错误与停止已落地：
  - 宿主授权回调三态 `Decision`（Allow/Deny/Unknown，Unknown 不判失败）；
  - 执行时授权不明落 blocked 检查点（`{status:"blocked",code}`，与 failed 分离、可显式取消）；
  - `Session::cancel()` 把停止决定与 cancelled 终态在同一批持久后协作取消在途执行，已收尾守卫使迟到的 attempt/终态写入成为空操作，先提交的终态原样返回；
  - channel `timeout_ms` 在 submit 起算并持久 `deadlineAt`，派发前与等待期任一到期即 failed/`deadline`（同次竞争期限优先）；
  - `AgentServer::close()` 先取消并等待全部在途执行结算再关 Journal（关闭不是业务取消，检查点保留）。

- F4 interactive 已落地：
  - `Session` 与 `ServerOptions` 持统一的 `definitions::Channel`（`Generation`/`Interactive`）。
  - interactive session 在首建批次写入主 conversation 记录与 0 号前缀消息（围栏 + 声明指令）；
  - `submit` 在空闲时立即开始本输入（`accepted` + 用户消息），忙时持久排队为 `queued`，声明的 `max_queued_inputs` 满时返回 `queue-full` 429；
  - 终态与 assistant 消息同批入史后只提升队首一条（blocked 头挡队列但不丢弃）；
  - 主 turn 失败或取消同批丢弃排队输入并保留原原因（`discarded` + code）；
  - `stop` 记录点名输入，重启后不波及之后的输入；
  - `recover()` 以 `result-unknown` 关闭被打断的 turn 并同批丢弃未启动队列；
  - `messages(cursor, limit)` 按物理下标分页且不返回私有前缀；
  - `view()` 的 kind 为 `interactive`、status 取当前活动项。
  - 执行策略由 [core/execution](core/execution/README.md) 承担，generation 与 interactive 共享请求冻结、派发与取消等待点。

- F5 工具已落地（interactive 独有）：
  - `define_tool` 冻结宿主声明（保留名 `end`/`read_artifact` 与四个 `conversation_*` 委派系统工具名拒绝注册），`ServerOptions.registered_tools` 是 server 级注册，interactive channel 的 `tools` 名单与之求交（未注册名 `invalid-channel`）；
  - 声明了工具的 channel 请求冻结用户工具 + 注入系统工具 `read_artifact`/`end` 的 schema，未声明的请求不带工具（模型伪调 → `unexpected-tool-call`）。
  - turn 按"模型轮次→工具批"循环：模型的 `toolCalls` 事实先入史（assistant 消息），批内缺省按模型顺序串行执行；显式 `max_concurrent_tools` 大于1时由同一工具层按固定普通组并行、原序配对。
  - 原串行单项链为授权（Deny → `not-executed`/`forbidden` 零外部调用、Unknown → 整 turn blocked）
  - → `rawArguments` 持久为 running 调用
  - → parse/schema 校验（失败 → failed/`invalid-arguments` 不派发）
  - → execute → 证据（≤8KB 内联，超限写 `<sessionId>.artifacts/<sha256>.json` 内容寻址 artifact）
  - → `toModel`/有界投影（UTF-8 8KB + 截断标记）
  - → call 终态与 tool 回执同批配对，下一轮按历史顺序携带。
  - `end` 独占成批（混合批整批 `not-executed`/`invalid-batch`），单独成批时校验参数并作为 turn output 完成；`read_artifact` 按 `artifactRef`+offset/limit 有界读取并逐次 read 授权；`max_tool_calls` 每 turn 上限（超出 → failed/`tool-limit`）。
  - 取消/恢复/失败批次同批闭合未配对调用（未派发 → `not-executed`、running → failed+原因），历史始终配对；执行链见 [core/tool](core/tool/README.md)。

- F6 workflow 已落地：
  - `define_workflow_channel` 冻结命名采样配置（`model`/`instructions`/`sampling`/`tools`/`end`）与 `initial`/`advance`/`read_output` 回调。
  - workflow 输入与首个检查点同批接纳，
  - 执行策略逐阶段把检查点副本与公开句柄 `WorkflowContext` 交给 `advance`：`save` 提交下一 revision，
  - `finish` 经声明校验后完成输入，
  - `request` 做无工具直接采样并按稳定 key 缓存正文，
  - `investigate` 按稳定 key 创建或复用一条隔离 conversation 并跑完整工具链（系统前缀带自动声明的 end 完成义务，`end` 用配置声明的候选 schema；普通文本停顿回注运行时反馈继续原调查），
  - `tool_facts`/`read_tool_value` 按 `callRef` 读已提交调用与完整证据。
  - 失败与停止同批闭合活动调查及未配对调用；恢复以检查点为锚、以 `result-unknown` 闭合被打断的调查后重入 `advance`。
  - 请求按命名的配置采样（含该配置的 provider 与工具），对话与消息按物理身份投影，调查不属于公开消息面。
  - 执行链见 [core/execution/workflow](core/execution/workflow/README.md)，session 侧协调见 [session/workflow.rs](session/workflow.rs)。

- F7 委派已落地：
  - interactive/workflow/loop channel 以 `delegation` 声明受监督 child 目标与边界（[`define_delegation`](definitions/delegation.rs)），四个 `conversation_*` 系统工具承担创建、观察等待、取消与 ask/send 通信；
  - 阻塞等待持久接纳原调用并以唤醒通知驱动，等待环在接纳时拒绝；
  - 父级成功提交前 join 本 turn 全部 child；
  - 取消与停止同批级联闭合子树；恢复续等已接纳的等待。
  - 创建 child 时把出生工具上限写入记录 `birthTools`（channel 上限 ∩ 目标配置 ∩ 原输入冻结选择 ∩ 创建时授权），之后的请求与派发只读这份记录。
  - 语义与执行链见 [core/conversation/delegation](core/conversation/delegation/README.md)。

- F8 loop 已落地：
  - `define_loop_channel` 声明固定间隔（正安全整数毫秒）与沿用 workflow 的命名配置、`initial`/`advance`/`read_output` 回调及**单轮**限额（`timeout_ms`/`max_model_calls`/`max_tool_calls`）。
  - 一个 session 只接纳一条外部输入：首次接纳同批保存 input、该轮首个检查点与调度起点（锚点 = 接纳时刻），提交后立即执行。
  - 之后每一轮由服务在固定时点上自己接纳，`requestId` 是 `"loop-" + 时点毫秒`（同一时点最多接纳一次），重跑 `initial` 得到空检查点，输入带可信的 `scheduledAt`/`source`/轮序，调查对话按 `conversation:investigation:r<轮序>:<key>` 记在本轮命名空间下——轮与轮之间不继承历史、缓存或候选。
  - `nextAt` 只前进、`next_after` 严格晚于收尾时刻（[`records/loop.rs`](records/loop.rs)），并且是 [`session/loop.rs`](session/loop.rs) 里那一个进程内定时器的唯一来源：运行中/已停止/已受阻不装，迟到唤醒只取最近已到点，提前到达重装。
  - 取消在同一批结束未来触发并让本轮 cancelled（调查与未配对调用同批收束）；只是等待时没有轮可收尾，只保存调度结束事实。
  - 单轮失败只等下一时点，`initial` 失败或授权不明保存 `loop.blocked` 且不在回调里重试。
  - `recover()` 先续行被打断的轮，否则跳过所有已到点只留未来那一个；`close()` 撤销唤醒；`view()` 附 `session.loop` 调度段。
  - 持久时间戳、期限判断与唤醒都读 [`util/time.rs`](util/time.rs) 的可注入时间来源（`Clock::new` + `use_clock`），因此固定节拍可被确定地验证。
  - 执行策略见 [core/execution/loop](core/execution/loop/README.md)，session 侧协调见 [session/loop.rs](session/loop.rs)。

- crate 根公开导出面仍是三类（另含其签名需要的类型）：
  - `AgentServer`、`ServerOptions`、
  - `Session`、`Submission`、`Authorize`、
  - `Decision`、`ResolveCredential`、
  - `Protocol`、`ModelStream`、`Channel`、
  - `GenerationChannel`、`InteractiveChannel`、
  - `WorkflowChannel`、`WorkflowConfiguration`、
  - `LoopChannel`、`ReadOutput`、`Initial`/`Advance`/`ValidateOutput`、
  - `WorkflowContext`、`Delegation`、
  - `define_generation_channel`、
  - `define_interactive_channel`、
  - `define_workflow_channel`、`define_loop_channel`、
  - `define_delegation`、`InstructionPresets`（声明期私有指令正文的脱敏容器，随 channel 声明提交）、
  - `ToolDefinition`、`Parse`/`Execute`/`ToModel`、
  - `Replay`、`define_tool`、`Error`，
  - 加 F8 的时间来源注入点 `Clock`/`use_clock`（持久时间戳、期限判断与 loop 唤醒共用同一个出处，宿主可换上自己的时钟）。
  - S4 的阻塞压缩已接入 [core/execution/compaction.rs](core/execution/compaction.rs)：records 派生闭合 step，context 选择稀疏物理范围并投影采用结果，History 复核原始来源，运行层采样和原子采用。
  - interactive 主轮、workflow/loop 调查和委派 child 的 answer 可触发；本地预算与 endpoint `context-overflow` 共用一次机会。
  - generation 与 direct 不新增压缩。
  - 阶段验收见[根矩阵](../../docs/implementation-matrix.md)。
  - 委派运行语义支持 interactive、声明了 `delegation` 的 workflow 调查与 loop 每轮调查（F7b：轮调查经 `as_workflow()` 投影走 workflow 的既有委派链，轮的调度/期限/停止语义不变，见 [core/execution/loop](core/execution/loop/README.md)）；内部线性 loop 的来源验证不扩大公开配置。
  - 观察流已由 `Session::watch` 交付；中断摘要的恢复续做由 `Session::recover` 经 `compaction::resume_interrupted` 交付（D9 后半，验证见 [`tests/summary_resume.rs`](../tests/summary_resume.rs)）。

- P0 持久不变量批：
  - 卷所有权即生存期（`close(self)` 按值消费服务，无需运行期 closed 标志）、Journal 写失败后 faulted 拒绝一切后续追加、尾行缺 `\n` 时先按完整批次判据保留再考虑截断、registry 以 `(channel, sessionId)` 为键且 `owner` 入持久 session 记录。
  - 详见 [storage](storage/README.md)、[server](server/README.md) 与 [session](session/README.md)。

## 文件

文件 | 当前功能

- [`lib.rs`](lib.rs)
  - crate 根：`mod` 树声明与公开导出面。
- [`server.rs`](server.rs)
  - 连接 `agent_server`、`options`、`logger`；导出 `AgentServer`/`ServerOptions`。
  - 见 [server/README.md](server/README.md)。
- [`session.rs`](session.rs)
  - 连接 `handle`、`state`、`admission`、`continuation`、`interactive`、`r#loop`、`workflow`、`stop`、`driver`、`submission`、`read`、`history`；
  - 声明 `SessionKind`（四种 channel kind 的分派值）；
  - 导出 `Session`/`Submission` 与宿主回调类型（含 `Decision` 三态裁决），`SessionParts`/`ResolvedConfiguration`/`SessionState`/`Target`/`require_authority`/`change`/`deadline_of`/`turn_id` 为 crate 内可见。
  - 见 [session/README.md](session/README.md)。
- [`records.rs`](records.rs)
  - 模块声明：
  - 连接 binding、checkpoint（F6 workflow/loop 检查点记录）、`r#loop`（F8 loop 调度记录）、queue、schedule、timeline、turn；职责见 [records/README.md](records/README.md)。
- [`core.rs`](core.rs)
  - 连接 context、conversation、execution、model、surface、tool（均 `pub(crate)` 可见）；导出工具证据目录定位。
  - 公开句柄 `WorkflowContext` 由 `core::execution` 定义、经 [`lib.rs`](lib.rs) 再导出。
  - 见 [core/README.md](core/README.md)。
- [`storage.rs`](storage.rs)
  - 连接 `journal`、`lock`；导出 `Journal`/`VolumeLock`。
  - 见 [storage/README.md](storage/README.md)。
- [`definitions.rs`](definitions.rs)
  - 连接 `channel`、`delegation`、`generation_channel`、`interactive_channel`、`loop_channel`、`workflow_channel`、`provider`、`tool`；
  - 导出 `Channel`/`GenerationChannel`/`InteractiveChannel`/`WorkflowChannel`/`WorkflowConfiguration`/`LoopChannel`/`Delegation`/`ReadOutput`/`ToolDefinition` 与回调类型、六个工厂。
  - 见 [definitions/README.md](definitions/README.md)。
- [`llm.rs`](llm.rs)
  - 连接 `chat_completions`；定义 `Protocol`/`ModelStream`，导出 `ChatCompletions`。
  - 见 [llm/README.md](llm/README.md)。
- [`errors.rs`](errors.rs)
  - `Error`（code/status/retryable/retry_after_ms/details）与 `Result` 别名；`with_details` 携带结构化定位字段。
- [`util.rs`](util.rs)
  - 连接 `ids`、`json_copy`、`time`；`time` 经 [`lib.rs`](lib.rs) 对包外公开 `Clock`/`use_clock` 时间来源注入点，其余叶子 crate 内可见。
  - 见 [util/README.md](util/README.md)。

- `errors.rs` 是单文件叶模块，没有自己的目录，职责对应 [arch_example/errors](../../arch_example/errors/README.md)。
- 测试见 [../tests/generation.rs](../tests/generation.rs)、
- [../tests/recovery.rs](../tests/recovery.rs)、
- [../tests/cancel.rs](../tests/cancel.rs)、
- [../tests/interactive.rs](../tests/interactive.rs)、
- [../tests/tools.rs](../tests/tools.rs)、
- [../tests/workflow.rs](../tests/workflow.rs)、
- [../tests/delegation.rs](../tests/delegation.rs) 与 [../tests/p0_regressions.rs](../tests/p0_regressions.rs)。

## 子模块文档

- [core/](core/README.md) — 执行策略、对话推进、上下文、模型、工具与只读投影
- [records/](records/README.md) — 已提交记录的形状与解释规则
- [server/](server/README.md) — 进程内运行时与跨 session 生命周期
- [session/](session/README.md) — 单 session 的接纳、队列、提交、停止、恢复与读取

[上一级](../README.md)
