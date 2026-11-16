# core/tool：从模型调用到可审计回执

`tool/` 管理模型 `ToolCall` 的准备、授权、派发、原证据保存、有界模型可见投影、回执配对。

## 架构位置与职责边界

- 职责参照 [arch_example/core/tool](../../../../arch_example/core/tool/README.md)。
- 关键边界来自该文档：原 `ToolCall` 身份由模型响应和所属 request 决定；evidence 保存宿主执行的原始结果，projection 派生有界模型可见内容，receipt 再把 assistant `tool-call` message 与该调用终态配对。
- 三者是"证据—投影—配对"的单向链：投影不是新证据，配对回执也不能替代原结果。

- 调用路径：
  - registry 选择工具（channel 声明与 server 注册的交集）
  - → batch 批次语义（end 独占、缺省串行/显式固定组、`maxToolCalls` 预算、派发前参数上限）
  - → 逐 call：parse/schema 先行（prepared 快照随原始事实持久）
  - → 按工具声明的 `replay` 决定派发前是否先登记 `running`（`safe` 直到进入 `execute` 的那一刻才写下派发事实）
  - → 授权看到同一份 prepared 值
  - → 派发前复查停止决定 → dispatch 派发同一份值
  - → evidence 保存原值（≤8KB 内联，超限内容寻址 artifact 文件）
  - → projection 按输出预算生成有界视图
  - → receipt 与原 `ToolCall` 终态同批配对提交；
  - 异常收束（取消/恢复/失败）时闭合未配对调用，不猜测未确认的外部副作用。
  - 授权的就是执行的：parse 失败停在授权之前（未派发），宿主拒绝的不是一段它没见过的原文。

- [mcp.rs](mcp.rs)（`arch_example` 中为 `mcp/` 目录）只负责按需绑定远端工具并适配成普通工具定义，不拥有 session、request 或调用事实。
- 客户端是可选 feature `mcp`（rmcp 3.9.0，默认关闭）；stdio 是唯一生产传输，测试可在 crate 内替换内存双工——依赖钩子与传输工厂是进程级私有槽（`pub(crate)`），不进 crate 根公开面，宿主的正常路径仍是先 `connect` 再把来源交给装配。
- 转换后的定义走同一条 batch 路径。

- 装配失败（连接、握手或列举工具）的公开 `details` 只有两项：
  - `toolSource` 是宿主声明的 `name_prefix`，`reason` 是固定阶段标识——
  - `unsupported-capability`（feature 关闭或依赖缺失）、`connect-failed`（进程启动/传输建立失败）、`handshake-failed`（MCP initialize 握手失败）、`list-failed`（`tools/list` 失败），`code` 仍是 `invalid-channel` 家族（缺依赖保留 `unsupported-capability`）。
  - 阶段由调用点决定，不解析错误文本。
  - 启动命令、命令行参数、环境变量值与子进程输出都不进 `details`：原始错误来自 rmcp 与 `std::io`，长度与内容不受本 crate 控制，可能夹带路径、凭证或宿主不打算公开的参数，因此在叶子处丢弃（`errors::Error` 没有 source 链，crate 也没有日志通道；需要更多诊断时正确的补法是给宿主一个显式回调，而不是往 `Error` 加没人读的字段）。
  - `name_prefix` 缺省是 `mcp_`，所以两个都用缺省前缀的来源在诊断里**无法区分**——要唯一定位来源，宿主须给每个来源设不同前缀；共用前缀时的工具名冲突属声明错误，但那与诊断区分是两件事。

遗留：持久来源标识 `mcp:<启动命令>:<工具>`（`McpConnection.server_id`，写进 call 记录与 `toolSources` 快照）仍含启动命令。那是材料来源身份而不是诊断，不在本次"公开错误路径不回显启动参数"的范围内；将来若要收，属跨语言公共契约变更，需要先改根 spec 再动三语言。

父模块声明在 [../tool.rs](../tool.rs)，上层职责见 [core/README.md](../README.md)。

## 当前功能

- S7 的 `Batch.qualification` 是可选的原 `Arc<dyn Qualification>`：
  - 调查及其创建的后代持同一不可改写资格，主 turn/冷恢复路径为 `None`。
  - 本目录只消费 [共享端口](../execution/qualification.rs)，不依赖 `WorkflowContext`。
  - parse、授权、execute 和 `to_model` 返回后，新 running/派发组、证据/投影物化和配对采用都经过 gate→state 最终门；外部 future 的等待同时观察撤销并 drop。
  - end 的证据 staging 与完成提交同样受原资格约束。
  - Session 的停止/恢复配对闭合保持原所有权，关闭资格不会阻止必要收尾。
  - 真实阻塞回调回归见 [`tests/workflow_invocation.rs`](../../../tests/workflow_invocation.rs)。

- `batch.rs` 与 `parallel.rs` 仅在原 parse／授权／停止复查后、实际执行前通过 Session 的 `track_tool` 取得 RAII guard：同步 execute 回调可重入读取本地活动，等待返回、错误或 future drop 即释放。
- 并行组每个实际 poll 的调用独立登记；准备与授权阶段没有本地活动。
- `read_artifact` 的实际读取与 end 完成等待也使用同一端口。
- 登记只表达本进程活动，不授权、不追加 Journal，不改变 safe／unsafe 原提交粒度；没有已提交 call 的本地登记不构造工具事实。

- F11 工具声明在原 declaration append 中消费 caller 显式借用的 `Option<(&Value, &str)>`（已采用 result、实际最终 `requestRef`）。
- 有值时 assistant 保存原 `text` 为 `content`、完整有序 `blocks` 和该本地 ref；缺省仍为 `content:''` 且无 blocks/ref。
- provider JSON 中的同名字段不参与交接，工具层不查最新 request 或相等正文。
- Session 继续独占结果采用，storage 继续校验正文和归属并只在物理行省正文；safe/unsafe 串行与 parallel 均保留 Rust 原声明先提交粒度。
- 真实 main、workflow/loop 调查、ordinary/workflow child、replacement、warm/cold 当前读取及 300KB 以上默认 HTTP adapter 下一请求验证见 [`tests/tool_response_message.rs`](../../../tests/tool_response_message.rs)。

F5（interactive）与 F6（workflow 调查）；generation 无工具。一个批次把变更提交进它的目标对话：interactive 是主 conversation，workflow 调查是它自己的隔离 conversation（[`Batch::target`](batch.rs)），因此调查历史与公开消息面互不影响。

- **registry**：
  - server 级注册（`ServerOptions.registered_tools`，名称唯一，重复 `invalid-tool`）；
  - interactive channel 声明 `tools`、workflow/loop 的每个命名配置与委派目标各声明自己的 `tools`——后者是三态：省略继承可继承面（workflow/loop 是整个注册面，interactive 目标以 channel 已解析工具为上限），`[]` 没有用户工具，显式名单与该面求交；
  - 装配时未注册的显式名 `invalid-channel`，刷新的解析入口（`refreshed_conversation_tools`）则让消失的名字直接退出；
  - `request_specs(tools, end)` 投影冻结请求的工具 schema——有用户工具或有 `end` 合同时附加注入系统工具 `read_artifact` 与 `end`（`end` 用本次锁定的候选 schema：interactive 是系统默认，workflow 调查是配置声明的候选），两者都没有的请求不带任何工具（模型伪调 → `unexpected-tool-call` 终态）。
- **arguments**：
  - `prepare(raw, schema, parse?)` 把模型原始 arguments 字符串解析为独立快照——JSON 解析 → schema 校验 → 可选 parse 转换 → 再次 schema 校验。
  - SDK 自己判定失败（JSON 解析、两次 schema 校验）即 failed/`invalid-arguments`（不派发）。
  - 诊断是 `{constraint:"arguments", field, expected}`：`field` 从 `$` 起，标识符用 `$.word`，其余键与数组下标用括号；`expected` 是声明类型或 `json`/`enum`/`required`，不回显提交值。
  - JSON 解析失败是 `$`/`json`。
  - 宿主 `parse` 自己拒绝时原样透传它给出的 code 与诊断，不改写成 `invalid-arguments`。
  - 0.1.0 校验子集为 `type/required/properties/items/enum`，其余 JSON Schema 关键字接受但不生效（零依赖手写校验，见偏离说明）。
- **参数唯一持久**：
  - 序列化 >64KB 的原文与快照不重复入日志——全文唯一存放处是内容寻址 artifact（与工具证据同一机制），assistant 消息、call 记录与快照都携带 `argumentsRef`/`preparedRef` 标记（`receipt::reference_arguments`/`reference_prepared`），可经 `read_artifact` 读回；
  - 序列化 >1MiB 的参数在派发前以 `not-executed`/`tool-arguments-too-large` 拒绝（原文与快照各查一次），外部动作不先于持久预算发生。
- **派发前登记时机（replay）**：
  - 普通用户工具按自身声明的 `replay` 分流——`unsafe`（缺省）先经 `receipt::open_running` 把该调用连同声明与批次草稿提交为 `running`，崩溃留下"已发出、结果未知"；`safe` **在派发之前不写任何调用事实**，崩溃于进入 `execute` 之前时它保持 `not-executed`，宿主据此可知它确定没有发生。
  - 两档都不触发恢复时的自动重派发，`replay` 也不参与并行资格或额度判断。
  - **一旦 `execute` 已经进入**，两档在任何终止原因（崩溃、取消、停止、期限）下同形：`receipt::open_running` 在真正调用宿主前写下这次派发的 `prepared` 快照与 `sources`，于是收尾读到的是"已派发、结果未知、材料保留"，`not-executed` 只属于确实没进入 `execute` 的调用。
  - 判定只用持久事实，不用"有没有 running 记录"：显式 `dispatchStarted: false` 的声明占位是未派发，其余 running 记录都是已派发。
  - `open_running` 把「可以执行」和「已被闭合」分开：返回 `true` 才调用宿主（新登记，或 `unsafe` 重复调用命中同一份 running 的幂等早退）；返回 `false` 表示停止、失败或恢复批已经写下终态，调用方按 `Flow::Stopped` 留下那条记录，不进入 `execute`、不覆盖。
  - 这封住登记与 `commit_stop` 争同一把会话锁的窗口——`safe` 的那次登记，以及 `unsafe` 提前登记之后进入宿主前的同一次登记。
  - 声明占位（并行组、与 end 混批的保留额度）与系统工具（`end`、`read_artifact`）的既有语义不变；这两处系统工具同样在 `open_running` 返回 `false` 时不再执行。
  - 串行批里尚未写下 call 记录的兄弟不在日志里补占位；公开事实读取按同一 turn 的 assistant 声明把它投影为 `not-executed`，不回写 Journal。
  - 显式恢复仍走 `stage_open_closures` 的无记录分支写入真实回执。
  - 回归见 [`tests/tool_replay_tier.rs`](../../../tests/tool_replay_tier.rs) 与 [`tests/undeclared_call_facts.rs`](../../../tests/undeclared_call_facts.rs)。
- **dispatch**：
  - `authorize` 逐次派发授权——宿主 `Allow` 放行、`Deny` → `not-executed`/`forbidden`（零外部调用，回执照常配对）、`Unknown` → 先写 `not-executed`/`authorization-unavailable` 回执再阻塞整个 turn（blocked 检查点）。
  - 授权的 `tool={name,arguments}` 是 **prepared 值**（与执行同一份），用户工具 action=`execute`（携带声明 sources），`read_artifact` 走 action=`read`（sources 是原产出调用冻结的来源，旧记录回退它声明的名字）。
  - 派发前（授权通过后）再复查一次停止决定：已落盘的停止让调用按收束原因闭合、不执行。
  - `tool_context` 构造纯事实对象（`callRef`/name/arguments/sessionId/channel/conversationId/turnId/requestId/principal），无 signal/deadline 扩展点（停止信号由执行层 `select` 持有）。
  - `configurationKey`、`generation` 与 `parentConversationId` 从当前对话记录读取（调查的 `configuration` 优先于委派 child 的 `target`，根代数为 0、父 id 为 null），不进入授权、也不另存字段。
- **evidence**：
  - execute 返回值即原始证据——紧凑 JSON 序列化 ≤8KB 内联 `{value}`，超限写入 session 级 artifact 目录 `<sessionId>.artifacts/<sha256>.json`（内容寻址、幂等）并记录 `{artifactRef,bytes}`；
  - artifact 读取按 sha256 复核，形状/缺失/损坏 → `artifact-not-found`；
  - 写入失败 → `storage-failed`。
- **projection**：
  - `project(evidence, definition, dir)` 从证据副本派生模型可见文本——有 `to_model` 用其返回文本，否则字符串原样/其余 JSON 文本；统一施加 UTF-8 8KB 上限与截断标记（artifact 证据附 `artifactRef`，切点回退到字符边界）。
  - 内联证据的投影超出上限时先把同一值物化为 artifact（`evidence::materialize`），标记携带模型实际可读回的引用。
  - 投影只影响本轮可见，不改证据；`to_model` 失败 → failed/`invalid-tool-projection`（证据保留在失败记录上）。
  - `value(evidence, dir)` 还原证据原值（内联或 artifact），供 workflow 父流程按 `callRef` 读回已提交取值。
- **receipt**：
  - `receipt.rs` 的 running 登记、assistant/回执、迟到闭合与残留扫清批统一委托 `SessionState::append`，由 session 同批补 timeline node/head，调用点保留 append 后 apply 的原顺序；工具辅助批不自行发布 point。
  - call 终态记录与 tool 消息同批提交（`{role:'tool',callRef,callId(=provider 调用 id),name,content,isError}`）；
  - assistant `toolCalls` 消息（`{role:'assistant',content,blocks?,responseRef?,toolCalls:[{callRef,id,name,arguments}]}`；显式已采用交接保存完整正文，None 保留空 content）在批处理前先入历史（超大原文引用化）；
  - 已配对或已终结的 call 不被迟到结果重写或重复配对（终态守卫），`open_running` 也不再改写已被停止/失败/恢复批闭合的调用，并返回 `false` 让调用方不要执行；仍可执行时返回 `true`。
  - 它服务于两档的派发事实——`replay: unsafe` 在授权前登记，`replay: safe` 在进入 `execute` 的那一刻登记（已在盘上且内容相同的重复调用幂等不追加，仍返回 `true`）。
  - `stage_open_closures` 在 turn/调查失败、取消或恢复批次中闭合未配对调用：只有显式 `dispatchStarted: false` 的声明占位 → `not-executed`，其余 running → failed（携带收束原因，材料保留），保证下一请求历史始终配对；
  - `stage_stranded_closures`/`close_stranded_closures` 在 turn 复用前扫清"停止批与批次提交之间"残留在已收束 turn 下的 running 调用；
  - `close_late_result` 收尾迟到的模型结果——结果本身丢弃，其批次已提交进历史的调用按收束原因闭合。
  - call 的 error 对象是 `{code,message,details?}`。
  - `message` 恒为 `Tool error: {code}.`；只有非空 JSON object 才写 `details`。
  - 有 details 时模型回执是 `{"error":{code,message,details}}`，否则仍是这句短句。
  - 普通授权 `forbidden`、参数过大、收束闭合与宿主 `tool-failed` 不带 details。
  - 残留扫清手工编号每条回执时也写入对应消息 `index`，保留其各自 `turnId`，并在同批末尾写最终 `messageCount`。
  - call 记录是 session 级事实（`turnId` 取所属批次的目标 turn），消息只进入目标对话。
  - `open_running`/`start_group` 还把本次派发生效的材料 `sources`（去重非空字符串数组）随 running/占位记录冻结：用户工具取定义声明，`read_artifact` 取原产出的来源（产出调用自己的 `sources`，旧记录回退它声明的名字），assistant 协调回执由处理方给出（ask 的目标材料闭包）。
  - `receipt::freeze` 是这份材料的唯一写入点：`unsafe` 由 `open_running` 在派发前写下，`safe` 由 `open_running` 在进入 `execute` 的那一刻写下（终态再补齐同一份），`start_group` 为并行组预先提交同一份。
  - 后来刷新或删除定义不能改写已记录的回执来源；缺少该字段的旧记录合法，由读取方回退到日志 `session` 记录的 `toolSources`。
- **batch**：
  - `run_batch(session, submission, record, batch, calls, response)` 批次语义——end 独占（与任何其他调用同批 → 整批 `not-executed`/`invalid-batch`，不派发）；
  - 单批缺省按模型顺序串行执行，显式上限大于1时委托 parallel 固定组消费者；
  - `max_tool_calls` 在普通对话按 turn 计数，workflow/loop 调查按同一 submission、同一 scoped 稳定 `conversationKey` 的历次 answer turn 调用累计，恢复重建 turn 不刷新额度；
  - 本批将超出 → failed/`tool-limit`（在提交任何新事实前判定）。
  - 输入 selection 的 `maxToolCalls` 先于这条宿主上限：同一 `callRef` 只计一次，放不下的整批先保存原调用和 `not-executed`/`tool-call-limit` 回执，再以 `tool-call-limit` 收尾且不派发；额度启用时，新 `callRef` 在第一次 await 前与检查同一把锁里占位。
  - 未写入 selection 时不启用；
  - 未注册名 → `not-executed`/`tool-not-allowed`，details 为 `{constraint:"conversation-tools", tool, callRef, conversationId?}`，不含参数；
  - `adopted_calls` 采纳模型 `toolCalls`（id/name/arguments 必须是字符串，否则 `invalid-stream`）。
  - `Batch` 携带目标对话、目标 turn、本场景的有效用户工具、锁定的 `end` 候选 schema 与 end 成功后的终态提交动作。
- **S6 有界普通工具组**：
  - channel 的冻结 `max_concurrent_tools` 缺省/1 保持原串行路径；大于1由 `parallel.rs` 按模型声明位置把连续普通工具分为至多 N 项的固定组，`read_artifact` 与全部保留 conversation 名称构成单独串行边界。
  - 完整额度与 end 独占仍先判定。
  - assistant 原批与全部 `running/dispatchStarted=false` 占位一次入史；每组原序 parse/尺寸/同 prepared 与 sources 授权只产生内存结果，明确拒绝保留已知快照，未知工具与非法参数仍占声明位置。
  - 授权不明时本组零外部动作，原序保存已确定错误，其余本组及后组以 `not-executed/authorization-unavailable` 配对后交原 driver blocked；同步回调取消优先。
  - 准派发组的 prepared（沿原引用机制）与 `dispatchStarted=true` 同一真实 Journal append 成功后，逐 future 检查停止、closing、原 deadline 才调用 execute。
  - 组内 future 归原 driver 的 `join_all/select` 持有，无独立 task；普通错误各自保存，全部等待结束后按模型原序证据/投影/回执，整组配对后才推进后组或模型。
  - 停止与恢复把 false 闭合为 `not-executed`，true/旧 absent 闭合为 failed 并保留原原因；终态守卫拒绝迟到结果。
- **`read_artifact`（系统工具）**：
  - 按 `artifactRef+offset/limit` 有界读取（1..8192 字节），返回 `{artifactRef,text,nextOffset,done}`。
  - 读取有界于当前路径、目标对话的实际调用：执行前从固定 History snapshot 的该对话消息取实际声明/回执的 `callRef`，再取同 snapshot 的原调用记录派生“引用 → 最早产出调用”，兄弟分支和全卷物理调用表不参与。
  - 找到后先以原读取参数授权 `read_artifact` 操作，再以产出调用原 prepared 参数（引用化快照读回）授权该具体材料；
  - 两项只带该产出调用的材料来源——
  - 产出记录自己的 `sources`，旧记录才是它经 `declared_sources` 解析的声明（含调查配置与委派目标工具）——
  - 同时把同一份来源冻结在本次 `read_artifact` 回执上，拒绝 → `not-executed`/`forbidden`，details 为 `{constraint:"material-read", sourceTool, sourceCallRef, conversationId?}`，只点名产出调用；
  - 不明 → `not-executed` 并让整个 turn blocked，且不写 details。
  - 两者都在证据 I/O 前收束。
  - 找不到产出（或产出没有 prepared 依据）→ failed/`artifact-not-found`，不发起授权也不读证据。
  - 分片对齐字符边界：落在字符中间的下标向前对齐，剩余预算装不下一个完整字符时以 `invalid-arguments` 失败（不产生无法前进的空页或替换字符）。
- **end（系统工具）**：
  - 单独成批时收束当前 turn 或调查——按锁定候选 schema 校验参数（interactive 默认 `{type:object}`，调查用配置声明的候选；结果必须是对象）→ `open_running` → execute 授权 → 已校验候选保存为调用证据（`evidence.shape`，超大快照引用化）→ call succeeded + 回执 + 终态同批提交；
  - 参数失败 → failed/`invalid-arguments` 并继续循环；
  - 授权拒绝 → `not-executed` 并继续。
  - `OBLIGATION`/`FEEDBACK` 是随调查 system 前缀与普通文本停顿注入的完成义务与运行时反馈文本（不是新的用户输入）。

- **call 记录**（`call:<callRef>`，uuid）：
  - `{callRef,name,rawArguments(模型原文或 argumentsRef 标记),prepared(parse 后快照、preparedRef 标记或 null),sources?(派发生效的去重非空材料来源),status: running|succeeded|failed|not-executed,evidence?,error?{code,message,details?},turnId,requestId,dispatchStarted?(S6私有false/true)}`。
  - `not-executed`=授权拒绝/批次拒绝/确实没有进入 `execute` 的收束（未派发）；running 为派发前后已持久、尚未收束的中间事实（含 `safe` 在进入 `execute` 那一刻写下的派发事实；重放按词表校验并核对所属 turn 存在）。

## 文件

文件 | 当前功能

- [`../tool.rs`](../tool.rs)
  - 父模块声明：
  - 连接子模块并重导出 `Batch`/`Flow`/`run_batch`/`adopted_calls`/`stage_open_closures`/registry 函数、`artifacts_dir`、`evidence_value` 与 end 文本资产。
- [`registry.rs`](registry.rs)
  - server 注册校验、channel/配置工具上限解析、请求工具 schema 投影（用户工具 + 注入系统工具与锁定 end 候选 schema）。
- [`arguments.rs`](arguments.rs)
  - 原始 arguments → 校验/parse 后独立快照；JSON Schema 支持子集校验（含单元测试）。
- [`dispatch.rs`](dispatch.rs)
  - 逐次派发授权（三态）与 `ToolContext` 纯事实构造（含目标对话 id 与批次 turn）。
- [`evidence.rs`](evidence.rs)
  - 证据成形（内联/artifact 内容寻址写读）、artifact 目录定位、内联值物化 `materialize`、已提交调用的可读引用集合 `owned_refs`、超限模型原文 `restore_arguments`（`argumentsRef` 标记读回原文，缺失或损坏为 `corrupt-session`；含单元测试）。
- [`projection.rs`](projection.rs)
  - `to_model`/有界 JSON 文本投影、带原资格的 `project_qualified`（回调后与 artifact 物化前复查）、UTF-8 8KB 上限与截断标记 `bound_text`，以及证据原值还原 `value`（含单元测试）。
- [`receipt.rs`](receipt.rs)
  - call 记录构造（含 >64KB 参数的 `argumentsRef`/preparedRef 引用化、派发生效的 `sources` 与收束原因）、
  - `freeze`（材料唯一写入点：两档的派发登记与终态共用）、
  - assistant `toolCalls` 消息（仅显式已采用交接克隆完整 text/blocks 与最终 `requestRef`）与 tool 回执值、
  - 按目标对话同批提交（`open_running` 返回是否仍可执行：终态不改写且为 false，同一份 running 幂等早退且为 true）、
  - S6 完整声明与 false 占位/整组 prepared+sources+true 提交、
  - 异常收束闭合、observe 恢复后未派发兄弟配对（`close_unstarted_siblings`）、
  - 残留扫清与迟到结果收尾（`close_late_result`）。
  - 测试可在取得会话锁之前安装按 session 过滤的会合点（`Session::arm_open_running_gate`，`doc(hidden)`，不进入宿主契约）。
- [`batch.rs`](batch.rs)
  - `Batch` 目标、完成动作与可选 owned 资格、
  - 批次入口（end 独占/缺省串行/显式固定组/工具预算/派发前参数上限）、
  - 逐 call 执行链（parse 校验→快照与原文持久→`unsafe` 在授权前登记 running，已闭合则 `Flow::Stopped`→授权(prepared)→派发前 settled 复查→进入 `execute` 的那一刻两档都落下派发事实，登记发现已非 running 则不调用宿主并 `Flow::Stopped`→派发→证据→投影→回执；
  - 材料由 `terminal_base` 补齐，未进入 `execute` 的 `safe` 调用仍不写任何事实）、
  - `read_artifact` 的当前路径原产出定位与双资格授权、模型 `toolCalls` 采纳。
- [`parallel.rs`](parallel.rs)
  - 显式有界普通工具组：
  - 固定声明位置分组、系统串行边界、原序内存准备与授权、整组 prepared/派发提交后由原 driver 等待、原序终态回执，停止/原期限与授权不明收束。
- [`read_artifact.rs`](read_artifact.rs)
  - 系统 `read_artifact` 的 schema、当前路径产出集合核对与字符边界有界读取执行。
- [`end.rs`](end.rs)
  - 系统 end 的默认/候选 schema、完成义务与反馈文本、参数→turn output 校验、候选作为证据的终态批 staging。
- [`mcp.rs`](mcp.rs)
  - 可选 MCP 客户端边界：
  - `require_mcp`、stdio 连接、分页 `tools/list` 与单次 `call_tool`。
  - feature 关闭时不编译 rmcp。
  - 装配失败按 `Stage` 收敛成 `{toolSource:name_prefix, reason}`，原始错误不进 `details`。
  - crate 私有测试缝：依赖钩子 `set_require_mcp`、传输槽 `set_stdio_transport`、`RunningService` 适配 `client_from_running`（均 `pub(crate)` 且只在 test 构建存在）与串行换槽的 `seam_guard`。
- [`mcp_tests.rs`](mcp_tests.rs)
  - 由 `mcp.rs` 挂接的 crate 内端到端测试（`--features mcp`）：
  - 内存双工上的真实 rmcp 握手/列出/调用、双路注册与刷新增删、失败刷新保持旧面、未知来源、撤权零调用、冻结请求与下一轮新 schema；装配失败回执只认 `name_prefix` 与阶段 token（连接、握手、列举、缺依赖各一例，命令/argv/env 里的假标记不得出现在 `details`）。

## 共同合同

- [根 openspec](../../../../openspec/) ·
  - [tool-conversations](../../../../openspec/specs/tool-conversations/spec.md) ·
  - [workflow-channel](../../../../openspec/specs/workflow-channel/spec.md) ·
  - F5 共同记录形状 [design-f5-tools](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f5-tools.md)

[上一级](../README.md)
