# delegation：受监督委派与同树通信（F7）

**用途**：让 interactive 主 conversation 与 workflow 的隔离调查（以及复用同一工具链的 child）通过四个内建系统工具创建并监督 child conversation——`conversation_create`/`conversation_observe`/`conversation_cancel`/`conversation_message`、有界递归（`maxGeneration`）与并发上限（`maxChildren`）、持久阻塞等待与等待环检测、ask 闭合快照问答与 send 材料投递、父级成功提交前的子项 join。

**架构位置与职责边界**：本目录是 [core/conversation](../README.md) 的关系层——多个 conversation 之间的父子、等待与消息关系。子对话的记录/消息/turn 复用 [main.rs](../main.rs) 的既有机制；工具批次、回执与证据复用 [core/tool](../../tool/README.md) 全链路；child 的模型轮次复用 [core/execution](../../execution/interactive.rs) 的请求冻结与派发。提交边界、恢复与级联收束归 [session](../../../session/README.md)（`SessionState` 的 `children`/`inbox` 投影、驱动任务登记与唤醒信号）；声明校验归 [definitions/delegation.rs](../../../definitions/delegation.rs)，装配绑定归 session 的 `DelegationBinding`。共同合同是根 [conversation-delegation spec](../../../../../openspec/specs/conversation-delegation/spec.md)（schema `conversation-delegation@0.1.0`）。

## 委派树的根

委派树按 session kind 取根（[`state::conversations`](state.rs)）：

- **interactive**：主 conversation 是唯一根，第 0 代。
- **workflow / loop**：没有主 conversation；**每条调查各自是一棵树的根**，第 0 代。调查条目以检查点为权威状态（`active` → `working`，因取消收尾的显示 `cancelled`），对话记录取自日志，因此已收尾的调查仍在索引里——重放时 working child 的父级必须找得到。

调查的 child 以调查的记录 id 为父级，`generation` 为 1，稳定 key 锚在**调查自己的 turn** 上；child 因此能按同一套同树规则观察/问询父调查（`observe` 的显式 id、`message` 的 ask/send）。调查作为父级的执行接线在 [core/execution/workflow](../../execution/workflow/README.md)。

## 当前功能

S7：从 workflow 调查创建的 child/孙级在 `spawn` 时捕获同一个原 `Arc<dyn Qualification>`，后续模型、工具、ask/observe、消息消费、候选/失败提交均消费该资格；不在 Session 或 carrier 保存可改写 current token。invocation 关闭使所有代的本地等待撤退，`quiesce_input` 按原 requestId 从既有 child 表撤销任务并限时 join（100ms）；同步宿主回调仍可能稍后返回，资格门阻止其迟到派发或采用。Unknown 保留 blocked input 和原 working child 持久事实，失效 token 的错误不经泛型护栏伪造 child failed；原 pending attempts 交 Session 记 stop-unknown。冷开只还原，显式 recover 仍沿原子树收束/重建策略，新恢复驱动传 `None`。真实 child→孙级 held 后 Unknown、零迟到事实和冷开零派发见 [`tests/workflow_invocation.rs`](../../../../tests/workflow_invocation.rs)。

`child.rs` 的 `cancel_tasks` 只向原 submission 发取消并借用原 `ChildState.task` 发出 abort，保留该唯一 slot；`quiesce_input` 与 close 的 `join_tasks` 在短 state 锁内一次领取各自集合，锁外 abort 并在同一个总计 100ms 窗口内并发 join。已完成者确认析构，超界仍在同步宿主回调中的任务显式 detach；close 的 closing 闸门、workflow 原 invocation 资格及 Journal 关闭守卫继续阻止迟到采用，不承诺强制终止同步回调。真实公开主对话与 workflow 调查创建 child 的预算内释放、超界关闭/冷开/零迟到写入及纯异步 pending 回收见 [`tests/child_close_join.rs`](../../../../tests/child_close_join.rs)。

`child.rs` 与 `message.rs` 的成功 attempt writer 消费原采用布尔值：false 时 child 直接结束该次驱动、ask 返回原停止值 None，不继续保存文本/反馈、工具批或回答回执；ordinary 路径的关闭裁决归 `Session::record_attempt` 的同锁闸门，qualified 路径沿用原 permit。

F11 工具声明：`child.rs` 在原成功 attempt 返回已采用之后，借用本次 result 与本地派发 reference，经 `run_child_batch` → `run_batch` → 原 declaration append 保存完整正文、blocks 和显式 responseRef。child 继续使用自身 CID/turn 与原输入 requestId，provider 的未知 responseRef 不参与身份交接；创建/取消/join 与恢复边界保持原实现。ordinary interactive child 和 qualified workflow child 的下一冻结 payload、原 owner/CID 与 cold response 验证见 [`tests/tool_response_message.rs`](../../../../tests/tool_response_message.rs)；loop 没有 delegation 入口。

F11 缺 `end` 的普通文本纠正：同一次成功 attempt 的布尔值也决定 `remember_plain` 的写入形状。已采用时原 assistant 消息与运行时 `FEEDBACK` 仍同批入史（`append_messages` 照旧分配原 childCID/index/turn，canonical attempt 保持在前一批），assistant 消息在 `stop_text` 返回的原正文之外带本轮实际采用 result 的完整有序 blocks 与该本地 reference；物理 assistant 行因此只留身份与引用，正文与 blocks 由原 `request.result` 精确恢复（大正文只存一份 canonical 附件），下一冻结 payload 再次展开为完整逻辑项。`FEEDBACK` 由 runtime 生成、不是模型响应，两种情况下都不带 blocks/ref；provider 自报的 `responseRef`、相等正文和 latest 记录都不构成来源。未采用（成功 attempt 返回 false）时 `drive` 直接结束，不写消息；`stop_text` 的 length 与工具拒绝语义仍先于任何写入。写入在最终同一 state 锁内复核 child 仍 working、turn 绑定未变且 Session 未 closing：停止/关闭先行时本次纠正不写，已采用的 canonical 结果与 usage 保持。资格、候选、join 与恢复沿原边界，不新增授权、时钟、宿主回调或采样。真实验收见 [`tests/correction_response_child.rs`](../../../../tests/correction_response_child.rs)：interactive 主对话与 workflow 调查两条创建链上的 child 两轮普通文本 + `end`、有序 Unicode/空文本/reasoning blocks、同批两条消息与原 index、下一冻结 payload 的逻辑项与省正文的物理嵌套项、公开 response 与冷开零采样、350KB 单 canonical 附件与原行上限，以及采用之前的取消、关闭与调查撤权三种零迟到消息（协议挂起只覆盖采用前阶段）。

`child.rs` 与 `message.rs` 的真实模型发送显式传原 requestRef 和 attempt number 给共享 dispatch，观测句柄由 Session 持有；独立 usage 与 result 计量沿原成功／失败／停止 attempt 批保存，ask 仍归发送方及原目标采样身份，不从当前最新 pending 猜测归属。

`tools.rs` 在原授权、parse 和停止复查后，仅围绕实际系统工具 handle 持有 Session `track_tool` 的 RAII guard，协调等待返回、错误或 future drop 即移除原 callRef。`observe.rs::resume` 在实际续等原调用时独立取得同一所有者端口的 guard；初次 handle 不重复登记，避免同 ref 的内层 guard 提早移除。登记不写 Journal、不改变 observe 持久接纳或资格；主对话、调查和 child 都消费原 Session。对应内部集合验证在 [`session/handle.rs`](../../../session/handle.rs) 的 `tool_activity_liveness_tests`。

`child.rs` 的完成/反馈/闭合、`message.rs` 的收件消费及 `receipts.rs` 的系统回执批统一委托 `SessionState::append`，由 session 同批补 timeline node/head；调用点仍保留 append 后 apply 的原顺序。child end 与 inbox 收尾只形成辅助 node，主 turn 或父 workflow 的显式 save 才请求安全点。

`message.rs::send` 与 interactive followUp 共用 [inbox.rs](../inbox.rs) 的同步 locate → authorize → stage：send 的同树/working 定位错误直接传播，材料 read 保持锁外原一次问询，原 callRef 与 inbox 记录仍交给 `receipts::succeed` 同批提交。`consume_qualified` 把原确定 pending 集对应的 consumed 修订与内部消息交给共享 `claim`，再在原 state 锁内一次 append/apply；消息下标仍取原物理目标 conversation，不建立另一份队列或持久事实。

S3 的 History 读取边界由 [session/history.rs](../../../session/history.rs) 固定：`child.rs` 每轮仅调用一次 `history_context(Target::Child(key))`，以同次 `messages` 组装 payload，将授权回调前捕获的 `history_source` 交给既有 prepare，在原 answer 请求首批保存本 child 自身的 key/CID 与 branch/head/物理上界；不从父级或回调后的镜像补来源，不进入 wire 或预算，也不触发 child 压缩。真实 interactive/workflow → child、读取重入、撤权、冷开及旧记录缺省回归见 [`tests/child_material_snapshot.rs`](../../../../tests/child_material_snapshot.rs)；Rust 的 `LoopChannel` 当前不声明 delegation，因此不据此声称 loop child 来源已验证。`message.rs::closed_history`/ask 与 `state.rs::summary`/observe 都消费所选 snapshot 的消息，并传播当前读取拒绝或 Unknown。`require_same_tree` 使用全卷对话表定位后，另要求 caller/target 在同 snapshot 可达，已知兄弟 childId 不能跨路径寻址。父历史授权只沿真实 callRef、ask 当时冻结请求及 observe 回执已计入消息的引用展开，继承 child 保留截点版本和原工具 prepared 资源权限；child 私有消息不直接混入主 conversation。

- **声明与注入**：channel 以 `delegation` 声明目标配置与边界（[`define_delegation`](../../../definitions/delegation.rs)，形状错误 → `invalid-delegation`）；四个系统工具名与 `end`/`read_artifact` 同为保留名，[`define_tool`](../../../definitions/tool.rs) 注册拒绝（`reserved-tool-name`）。声明了委派的 channel（interactive 或 workflow），其主 conversation / 调查与各代 child 的请求工具面注入四个系统工具；深度达到 `maxGeneration` 的对话不再暴露 `create`，伪造调用得到 failed/`delegation-generation-limit` 回执。
- **conversation_create**（[`child.rs`](child.rs)）：同 turn 稳定 key 幂等找回同一 child（更换 target/material → failed/`delegation-key-conflict`）；代数越界 → `delegation-generation-limit`，session 内未收尾 child 数达上限 → `delegation-capacity`，未声明目标 → `delegation-target-not-allowed`。child 的 turn、记录（`conversation:child:<创建turn>:<key>`）、系统前缀（围栏 + target 指令 + end 义务 + 自身/父级身份行）与开口材料消息同创建回执**同一批次原子提交**；随后 spawn 独立驱动任务跑完整工具链，完成只能来自按 target `end` schema 校验的 standalone `end`，普通文本把原正文与遗漏 end 反馈同批入史后继续。`end` 候选只有当 child 记录仍是 `working` 时才提交——停止或取消已收尾的 child 保持自己的状态，迟到的 end 不改写、不发布候选；每次模型派发前先登记 pending attempt（终态在同一日志 id 下补全）。嵌套创建按**执行方 turn** 归属：child 驱动循环把原输入记录改写为自己的 `turnId` 作为执行者事实（requestId 保持原输入），因此 grandchild 的稳定 key、parent 链与"本 turn 的直接 child"判定都锚在创建它的 conversation 上。
- **conversation_observe**（[`observe.rs`](observe.rs)）：省略 `conversationIds` 观察当前 turn 的直接 child（>100 → `observation-too-large`）；显式 ids 1..100 不重复，按同 session、同输入、同归属树解析（跨树/未知/不允许自引用 → `conversation-forbidden` 403）。`wait` 缺省/false 从已提交事实返回有界摘要（身份、代数、状态、activity、modelCalls、toolCalls），reason=`snapshot`。`wait:true` 挂起前按序检查：caller 有未消费消息 → reason=`message`；任一目标已终结（含无目标）→ reason=`completed`；否则先做等待环检测（成环 → failed/`wait-deadlock`，details=`{constraint:"wait-cycle", conversationId, targetConversationId}`，会话继续），再复查停止/closing/原期限，沿原 `open_running` 保存 prepared 并接纳为 running，然后注册唤醒并挂起——不发起模型请求、不建独立等待任务；任一目标终结即唤醒，回执**重读提交事实**而不是缓存挂起时刻的快照。期限沿用原输入 `deadlineAt`，到期 failed/`deadline`。
- **等待与唤醒**（[`wait_graph.rs`](wait_graph.rs)）：依赖边由已提交事实派生——未终结 child 的隐式父⇒子 join 边、各对话已接纳未解除的 observe(wait) 显式边（[`state.rs`](state.rs) 的 `suspended_wait` 按"本 turn 最后一条带 toolCalls 的 assistant 消息里仍 running 的 observe"定位）；候选目标沿图可达调用方（含自身）即拒绝。唤醒是纯通知：`Session` 上的 `tokio::sync::watch` 计数（每次终态提交 `notify_waiters`），等待点醒来重读事实；等待受原输入期限约束（有界或依赖环检测拒绝，不无界悬空）。
- **conversation_message**（[`message.rs`](message.rs)）：`ask` 先以目标最近闭合边界（全部 toolCalls 已配对）的最后物理 index 限定 [History 准备](../../../session/README.md)，再用该次已授权原文所对应的采用摘要投影 + 固定问答指令 + 问题构成一次**无工具请求**；冻结请求私有 `historySource` 从同次已授权 History 复制目标的 key/CID、branch/head 与物理提交上界，`historyUntilCommit` 保留且等于 `historySource.untilCommit`；request owner/origin 仍归发送方，来源字段不进入 wire 或预算，不额外读取历史、查询授权或凭证。双向 main/workflow ask、未配对目标尾部、读取回调重入及冷开缺省见 [`tests/ask_material_snapshot.rs`](../../../../tests/ask_material_snapshot.rs)。读旧 ask 时只从所选路径在该上界的 records/order/raw 还原原覆盖范围，继续检查原工具 prepared/sources 的当前 read 权；后来 rolling adoption 或新增来源不扩大旧请求的来源。用目标配置的采样身份发起（attempt 归发送方输入计量、沿发送方期限），回答 `{answer}` 沿原调用回执返回；上下文超预算 → failed/`context-budget`；不修改目标历史。`send` 以原 callRef 为稳定消息身份，把收件事实（`inbox:<callRef>`，`delivery: pending`）随回执同批提交，不调用模型；目标已终结 → failed/`target-finished`。目标在每轮模型请求前按接纳顺序消费 pending 消息（`before_round` → `consume_qualified`）：以标记发送方的内部 user 消息入史（不构成新授权），delivery 同批改 `consumed`；对话收束时未消费消息显式落 `discarded`。ask/send/create 均复核当前 read 授权（失败 → `conversation-forbidden`，授权不明沿原链 blocked）。
- **conversation_cancel**（[`child.rs`](child.rs)）：只作用于本 turn 的直接 child（否则 `conversation-forbidden` 403）；级联把该 child 及全部后代按最深在前闭合——未配对调用闭合、turn 关闭、记录落 `cancelled`、pending 收件落 `discarded`，同批提交后唤醒等待方并协作取消（cancel 信号 + abort）各驱动任务；已终结目标原样返回其状态。本地停止不撤销外部副作用。
- **父级 join 与完成竞争**（[`wait_graph.rs`](wait_graph.rs)）：成功提交前先消费已接纳消息（有则继续下一轮由模型重判，end 候选可被推迟：回执先配对入史、循环继续），再等待本 turn 全部 child 终态；join 期间新到的消息同样触发重判。interactive 主 turn 与 workflow 调查共用这套闸门；workflow 输入没有自己的执行期限，调查的等待只受 session 关闭与等待图约束。
- **S6 系统串行边界**：四个保留名称在普通工具并行批里仍单独执行。`tools.rs` 保留原 raw 参数授权与 parse 顺序，在 handle 前检查持久停止、closing 和原 deadline；若非 observe 调用来自 `dispatchStarted=false` 占位，只将本调用连同 prepared 提升为 true，其他组仍为 false。observe 的 snapshot、空目标或其它即时返回均与终态回执同批保存，不预先写可续等的 running/true；只有 `wait:true`、存在仍 working 的目标且通过等待环检查后才由 `observe::run` 接纳。`suspended_wait` 依据已接纳记录的 prepared `wait:true` 识别等待，排除 false 占位；旧串行无派发字段且 prepared=null 的已接纳事实保持原语义。`resume` 优先用已保存 prepared，旧串行记录才沿原 raw 解析；成功续等后的 `observe::resume` 在下一模型前通过 tool receipt 将原批未配对且仍显式 false 的兄弟按原声明序闭合为 `not-executed/result-unknown`，不执行它们，停止与终态守卫保持。
- **恢复**（[`child.rs`](child.rs) 的 `adopt_children`/`resume_after_restart` 与 session `recover`）：重放重建全部 child 投影（working child 的父对话必须未终结，否则 `corrupt-session`）；interactive 挂起在已接纳 observe 等待上的子树**续等**——恢复已接纳的 running 调用并重新挂起，不重跑已完成轮次（期限已过的等待除外：recover 收尾段先判原期限，已到期的等待沿 deadline 路径收尾，不进复活）；其余中断点以 `result-unknown` 收束并级联后代。workflow 侧（[session/workflow.rs](../../../session/workflow.rs)）与 TS 一致：被打断的调查整体以 `result-unknown` 收尾并在同批级联它的 child 子树，`advance` 随后从检查点重建调查（新 turn，不复用旧 child），不续等挂起的等待。

**记录形状**：child 记录（`conversation:child:<创建turn>:<key>`）在主 conversation 记录之上增加 `target`/`generation`/`delegationKey`/`material`/`parent:{conversationKey,conversationId,turnId}`/`status`（working|completed|failed|cancelled，completed 另携 `candidate`）；收件记录 `inbox:<callRef>`：`{messageId, senderConversationId, targetKey, targetTurn, content, delivery}`。

**与 Python 侧的偏离**（0.1.0 最小闭环）：等待边派生遇到畸形已接纳等待事实（rawArguments 非 JSON、ids 非字符串）时跳过该边而不是 `corrupt-session`——接纳路径已校验这些形状，实际流程不可达；驱动任务的停止是协作取消信号加 `abort`（Python 为 `task.cancel()`）；send 不唤醒 observe 等待者、maxChildren 按 session 内全部未收尾 child 计数——与 Python 侧共同的最小闭环偏离，见 [Python 侧 README](../../../../../python/src/solaris_agent/core/conversation/delegation/README.md)。

**workflow 调查作为父级时与 TS/Python 的对齐与偏离**：与 TS 一致——调查是第 0 代根、协调工具按代数注入、`end` 前 join、取消/恢复同批级联子树、恢复以 `result-unknown` 收束后重建调查。与 Python 的偏离：Python 在恢复时**续等**挂起在已接纳 observe 等待上的调查（`stage_closures(skip=keep)` + `resume_after_restart`），Rust 与 TS 一致地不续等——被打断的调查整体以 `result-unknown` 收尾并从检查点重建。原因：workflow 输入没有自己的执行期限，续等会让一个挂起的调查在无人观察时无界等待；重建则把"未完成的调查"交回 `advance` 重跑，语义更保守。此外 Rust 在 `close()` 时立起 `closing` 闸门（TS 有同名机制，Python 用 `_closing` 标志），避免关闭留下"父已收尾而 child 仍 working"的不可恢复形态。

## 文件

| 文件 | 当前功能 |
|---|---|
| [`../delegation.rs`](../delegation.rs) | 目录入口：子模块声明与 crate 内重导出（`run_tool`、`specs_for`、`before_round`、`ready_to_finish`、级联/恢复入口，以及供 Session 原材料 reader 核对冻结 ask 尾部的 `ASK_INSTRUCTION`；message 模块仍私有）。 |
| [`specs.rs`](specs.rs) | 四个系统工具的锁定 schema、固定指引文案与按代数裁剪的工具面（深度达标即隐藏 create）；保留名判定。 |
| [`state.rs`](state.rs) | 会话侧索引的有界视图：委派树的根（interactive 的主 conversation 或流程 kind 的各条调查）与全部 child 的统一 `Entry`、调查条目状态折算（`shown_status`）、`target_of`（条目 → 消息目标）、同树目标解析（`require_same_tree`）、直接 child 查找、有界活动摘要（`summary`）、挂起等待定位（`suspended_wait`）、日志 id 构造；含 key 形状单元测试。 |
| [`child.rs`](child.rs) | child 的创建与幂等找回（稳定 key/冲突/代数/容量）、驱动循环（每轮 before_round → pending attempt 登记 → 采样 → 工具批；执行者事实按本 child turn 改写）、working 守卫下的 `end` 完成提交、失败/取消闭合、子树级联（`close_subtree`/`stage_cascade`/`stage_turn_closures`）、驱动任务 spawn/cancel/join、原 input 的本地撤退 `quiesce_input`、创建链原资格透传、恢复（`resume_after_restart`/`adopt_children`）；含 key/material 形状与创建回执单元测试。 |
| [`observe.rs`](observe.rs) | `conversation_observe`：目标解析（显式 ids/直接 child 与容量上限）、快照/挂起/环检测分派、挂起-复核循环（watch 订阅先于首次事实检查）、恢复续等（`resume`）与各循环轮前钩子（`before_round`：续等挂起调用 + 消费消息）。 |
| [`message.rs`](message.rs) | `conversation_message`：闭合边界快照（`closed_history`）、采样身份解析（主对话按 channel 级、child 按目标配置、调查按它锁定的命名配置）、ask 无工具采样链（闭合物理前缀的采用摘要投影、私有目标 `historySource` 与相同 `historyUntilCommit` 首批冻结、发送方归属与上下文预算估算）、经共享 inbox staging 的 send 收件接纳、经共享 claim 的消息消费（`consume_qualified`）与收束丢弃（`discard_pending`）、材料 read 授权复核；含预算估算单元测试。 |
| [`wait_graph.rs`](wait_graph.rs) | 等待依赖：唤醒通知（`notify`/`subscribe`/`wait`，期限有界）、父级 join（`join_children`）与完成前置（`ready_to_finish`）、依赖边派生（隐式 join 边 + 显式 observe 边）与环检测（`deadlock_target`）。 |
| [`receipts.rs`](receipts.rs) | 系统调用回执配对：succeed/fail/reject 与推迟批提交（`commit_deferred`），staged 变更与配对消息同批落盘，非 running 调用不被迟到结果改写；含日志 id 单元测试。 |
| [`tools.rs`](tools.rs) | `run_tool` 派发入口：原 raw 参数授权（execute 三态）→ 参数校验（含未声明字段拒绝）→ handle 前复查输入停止/closing/原期限，S6 false 占位只提升本次非 observe 调用 prepared+true（observe 由实际等待入口接纳） → 四个保留名分派；deadline/授权不明/存储错误沿原执行链传播，其余降级为单工具 failed 回执，停止信号生效时不做收尾写入。 |

端到端验收见 [`../../../../tests/delegation.rs`](../../../../tests/delegation.rs)（十二场景，含持久 inbox 冷开后单次消费）与 [`../../../../tests/workflow_delegation.rs`](../../../../tests/workflow_delegation.rs)（workflow 调查作为第 0 代父级，七场景）。

**共同合同**：[根 openspec](../../../../../openspec/) · [conversation-delegation](../../../../../openspec/specs/conversation-delegation/spec.md)

[上一级](../README.md)
