# Grow 上下文全生命周期与异步压缩：固定快照机制核对

## 0. 范围、证据等级与阅读结论

核对快照：`LordCasser/grow@0a0dd07cd3aa35d39365ae971df8f9b316185c9d`。以下源码链接均固定到该 SHA；历史提交另列完整 SHA。先读取了仓库 `AGENTS.md`、OpenSpec 索引、`context-compaction` / `session-timeline` 现行规范以及相关归档设计，随后核对实际调用方、实现、测试和 Git diff。只读上游代码，未安装、编译或运行 Grow；本文所有“测试覆盖”是静态阅读测试代码或明确标注的上游验证记录，不是本次执行结果。

本文补充既有 `docs/research/grow/` 仅提示词/插件专章及历史对照中的概述，独立解释当前上下文数据流，不提供 Solaris 架构或选型建议。控制切换和 Sideband 的完整准入/结算链见 [控制与 Sideband](control-and-sideband.md)；用户授权与消息通道身份见 [授权与通道](authority-and-channels.md)。

**核心事实：Grow 压缩的是 Timeline 派生的模型可见 Surface，而不是删除原始会话账本。异步阶段只生成摘要，真正替换由前台在闭合 Step 边界发布；保留尾部不是摘要完成后拼一个旧快照，而是对当前 Surface 的身份范围做 splice，因此生成期间新增的 tail 自动留下。**

还需区分四个常被混为一谈的“完成”：

1. provider 摘要返回；
2. Sideband 摘要结果持久化；
3. 主 Timeline 的范围 replacement 和 Compaction Completed 持久化；
4. 下一普通请求完成完整 projection，才发异步压缩 UI 完成通知。

进程恢复保障第 3 项的事实一致性，但不恢复第 1 项尚未完成的 Rust Future；第 4 项待通知槽也是内存态。不能把 Grow 的异步压缩描述成“持久工作流自动接着算”。[G01][G02][G03]

## 1. 三层上下文与状态所有权

### 1.1 Timeline、Surface、ConversationRequest 各负责什么

- **Timeline**：持久化事实序列，包含 Messages、Turn/Step/Tool 生命周期、控制变更、Compaction、Sideband 引用等。`Timeline::from_events` 逐条校验、重放。完整消息是事实，流式 delta 不承担可恢复上下文权威。
- **Surface**：Timeline 折叠出来的当前模型历史。每项以 `SurfaceId { event: EventSeq, item: u32 }` 定位；同一事件多项由 item 区分。`SurfaceRange { start, end, shadowed }` 中真正有权威的是完整 `shadowed` 列表，而不是数组下标或两个端点。
- **ConversationRequest**：具体一次 provider 输入。除 Surface clone 外，还包含 active Goal 投影、图片呈现、工具 schema、输出 schema、route、输出上限、native continuation、prompt cache key。它可能与 Surface 的 token 数不同；不会把所有请求时转换都永久写回历史。

`ConversationItem` 区分 System、User、Assistant、ToolResult、Reasoning、BackendToolCall、AgentMessage；工具调用参数、结果附件、运行时消息不是一串无类型聊天文本。`ChatStateActor` 串行拥有 Timeline 和压力量；`SessionActor` 协调 turn、工具执行、控制边界和压缩任务。后者运行于 LocalSet，是 `!Send`，所以压缩槽使用 `RefCell/Cell`，provider generation 用 `spawn_local`，不是跨线程共享一个可随意改写的 Vec。[G04][G05][G06]

### 1.2 一次普通模型 Step 的实际上下文链路

按调用次序理解比逐函数罗列更准确：

1. turn 准入把用户输入及 TurnStarted 写入事实；新 durable turn 清掉 `background_failed` 与 `SUPPRESS_TURN`，同 turn 内的重试/Stop-hook continuation 不会借此重新开放已知失败的压缩。
2. Step 之间先处理已接纳控制、Goal settlement；如路由变小窗口，先执行模型切换压缩；如上一轮留下 `pending_forced_compaction`，在此执行同步压缩。
3. `background_compaction_boundary()` 收取已就绪摘要，或在预阈值启动一个冻结输入的摘要 worker。它拒绝 active Step 内发布。
4. owner 仍允许普通 turn 后继 Step 时，如果刚发布异步摘要且 `next_step_index()>0`，先持久化 synthetic AutoContinue，再开始 Step；新 turn 首 Step 不追加这条旧回合续接提示。
5. `build_conversation_request` 先持久修复工具 identity/pairing，按需去重追加 MemoryContext，再 clone Surface；应用 Goal 和图片投影；近请求字节上限时移除旧图片；协调 native continuation；组装 tools/schema 等完整 envelope；最后 `estimate_request_input_tokens → apply_request_projection`。
6. 此时检查硬压缩阈值。如果超阈值，不直接在 active Step 内跑摘要，而是置 `pending_forced_compaction`、continue，跨过 StepEnded fence 再做压缩。异步完成通知若在等待，先按这份已经物化的 projection 发布。
7. provider output 只有通过 admission 才可以更新 context-pressure anchor；每次 provider attempt 的计费/Goal usage settlement 是另一条账本，不能用“没有接纳回答”推断“没有花 token”。工具执行再追加 ToolResult；工具结果使投影超窗口时，同样安排闭合 Step 后恢复。[G07][G08][G09][G57]

**技术取舍（推断）**：把 pressure check 放在完整请求组装之后，避免工具 schema 或 Goal/ImageShadow 造成“聊天历史看起来能放下，实际请求已经超窗”；把摘要调用挪到闭合 Step，则避免摘要 sideband 与未结算工具/请求抢占同一控制权。它付出的代价是请求可能先构建一次、因压缩而丢弃，再重新构建。

## 2. token 计量：粗估、provider 锚点和 envelope 的增量校正

### 2.1 估算不是 tokenizer

`token-estimation` 的基本规则是 **UTF-8 字节数整除 4**，不是 Unicode 字符数/4，图片每张约 765 token。`"abc"` 会估为 0。逐项估算再求和也会产生逐项取整误差。Assistant 计算正文和 tool arguments；ToolResult 计算正文、附件文本与图片；工具 definitions 计算名称、description、JSON parameters；AgentMessage 单个 canonical item 会按实际投影的 receive call/result 协议计量。[G10][G11]

请求估计还包括 tool choice、native JSON schema；无 native continuation 时普通估算排除 reasoning；有 native spans 时按 portable 前缀、fragment 估值和尾部组合。其目标是近似真实 wire input，并不是保证与 provider tokenizer 同构。[G11]

**误差边界（事实＋推断）**：编码、语言、图片分辨率、消息 envelope、provider 工具包装、opaque native fragment 都可使本地和 provider 不同。源码没有给出可证明的最坏误差率，也没有声称 5% 余量能保证请求合法；因此明确 provider context overflow 比本地“未超窗”判断更权威。[G10][G12]

### 2.2 投影更新的数学含义

令 `P` 为当前 projected_tokens，`S` 为 Surface 静态估计，`R` 为最后一份完整请求输入估计。系统不是每次压缩都把 P 重置成摘要字节数，也不是乘一个压缩比例：

- 普通 Surface 增删/压缩：`P ← saturating(P + S_after - S_before)`。
- 新请求物化：先撤销旧 envelope 差值 `R_old - S_old`，再加入新差值 `R_new - S_now`。
- 接纳 provider usage：在满足最低可信阈值后，以 `usage.total_tokens` 建立新 anchor。

关键原码：[G13]

```rust
self.apply_projected_token_delta(
    self.state.projected_request_input_tokens,
    self.state.projected_request_surface_tokens,
);
let surface_tokens =
    super::state::estimate_conversation_tokens(self.state.timeline.surface());
self.apply_projected_token_delta(surface_tokens, request_input_tokens);
```

这样摘要替换减少内容时，旧 provider overhead 不会凭空消失；请求重新物化时旧 tool/schema envelope 也不会被重复累计。`record_provider_context_anchor` 还拒绝低于 `projected_request_input_tokens + max(当前Surface估计 - 构建请求时Surface估计, 0)` 的 provider 总量，避免不完整 usage 把压力虚假降到很低。[G54]

例如旧 P=90k、旧 S=70k，摘要使 S 减到30k，则 P先变50k；若旧 envelope=10k，新请求 envelope=6k，再变46k。这里数值仅用于说明源码的有符号 delta，不是实测数据。

恢复进程时 `ChatState::from_timeline` 从 Surface 静态估计初始化 P/S/R，usage ledger 可从 Timeline恢复，**历史 provider pressure anchor 和 native continuation 并不因此恢复**。第一份新请求再次校正 envelope。[G14]

### 2.3 阈值与摘要预算应分开看

默认硬阈值 H=80%，预触发 H-10=70%；比较是 `used*100 >= window*percent`，相等就触发。预阈值仅当 H>10 才存在；H<=10 不启动预压缩。直接从低水位跳到硬阈值交给同步路径，而不是先发后台再另开同步请求。配置优先级为环境变量、用户模型配置、用户 session 配置、远端模型配置、远端全局配置、默认；因此 70/80 是默认值，不是所有运行实例固定值。[G10][G15][G16]

摘要的独立预算为：

- 原文保留尾部目标：`floor(context_window*16/100)`；
- 最小摘要来源：5000 估算 token；
- 输出 cap：窗口 1/8，限制在 1..32768，再不超过用户显式模型输出上限（至少1）；
- 输入预算：窗口减输出 cap，再减窗口 5%；
- 来源预算：再减“System + canonical 摘要指令 + 手动上下文”的估计 overhead。

100k 窗口的例子：输出 cap=12,500，完整输入预算=82,500，实际旧历史可用预算还要扣 System/摘要指令。即使主模型 output_limit=131072，摘要仍显式使用12500；Sideband audit 与三个 backend wire 共用这个 cap。[G17][G18]

普通请求的自动压缩压力判断与这个“摘要输入＋摘要输出”预算是不同概念，不能据此声称每个普通请求都预留了相同 1/8 输出空间。

## 3. 先做什么压缩：model-free pruning 与模型摘要

### 3.1 默认先尝试工具结果裁剪

`maybe_pre_prune_at` 用默认每条窗口5%的预算（至少1），选择最旧、超过预算的 ToolResult。纯 planner 以所有项静态估计计算预计节省，选到总量不高于 target 停止；actor 真正裁剪当前正文，head占字节预算1/2、tail占1/4、中间 marker有1/4空间，UTF-8边界安全。[G58] marker或已低于预算的正文跳过，因此重复计划不会重复裁剪。[G19][G20]

这条路径是**有损文本剪裁**，不要与后文“摘要来源完整保留工具证据”的规则混用。它改 ToolResult.content，不替换工具为名称，也不删除图片附件；若图片占主要成本，实际节省可能小于 planner 预期。修改以 `ToolResultPrune` 全 Surface replacement 事件持久化，原始 Timeline事实仍在，但这不是摘要路径的局部 identity 保留承诺。[G20]

只有实际 post-prune projected_tokens **严格低于触发线**才跳过摘要；planner 的 `<= target` 不足以宣布成功。没有计划、实际零裁剪、仍在阈值、裁剪返回错误都走现有摘要路径。这里“fail-open”仅指优化失败后转摘要，不表示后面的持久化安全门可被绕过。账号/auth/turn suppression阻止prune；schema sticky仍允许，若真降压成功则清除sticky。[G19]

### 3.2 手动与同步入口

- 手动 `/compact [context]`：先取消后台任务，取 Manual lease，投影已知不支持图片的模型，发起可选 memory flush，再进入摘要事务；不受自动 suppression 限制。成功后清理旧 pending async notice。
- 同步自动：`run_compact_only` 尊重待处理手动压缩优先级，取 Auto lease，**先 `finish_background_compaction(true)` 提升已有 worker**，没有可用 worker才自己做图片投影、prune和摘要。
- 普通硬阈值、工具输出后的 `P>window` preflight、模型窗口缩小、provider明确overflow都能导向同步恢复。preflight 是严格 `>`，不是硬阈值的 `>=80%`。
- 共用执行链：`run_compact_inner → run_compact_transaction → run_compact_attempt → prepare_compaction → generation.await → commit_generated_compaction → finish_compaction_transaction`。image unsupported可先安装持久ImageShadows，再对新投影开新的合法压缩事务。[G21][G22][G12]

`maybe_pre_compaction_flush` 是另一个冻结记忆快照后 `spawn_local` 的可选工作；`.await` 等待的是快照/启动准备，不是整个memory flush写完。它不等同于压缩摘要，也不是压缩输入已落盘到某个可继续执行checkpoint的证据。[G23]

## 4. 选区：为什么不会把调用和结果切开

### 4.1 常规旧 turn 与长 turn 的两级选区

`CompactionRangePlan` 同时保存用于本次快照切片的 `start_index/end_index/source_tokens` 和用于提交的 `SurfaceRange`。先从末尾累计 suffix tokens，按 `prompt_index` 找真实因果prompt边界，选择能保留16%尾部的最早prompt；优先摘要它之前的完整旧turn。这里prompt边界包含运行时有因果prompt坐标的Goal continuation，不仅是人类User。紧贴最早live prompt之前的旧CompactionMeta也纳入滚动摘要，避免每压缩一次永久增加一层摘要节点。[G24]

若完整旧turn不足5000来源，则保留 `tail_start` 对应prompt，在其后的较旧响应组内找边界，摘要这些组；并不只检查最后一个prompt。这修复“长旧片段后又来了一个很短新prompt，实际有大量可压缩内容却选不出”的死锁。tail从完整响应组开始，不能从ToolResult或 `[Reasoning, BackendToolCall, ..., Assistant]` 中段开始。[G24][G25]

### 4.2 预算收缩改变真实 replacement target

`fit_compaction_range_to_budget` 以选区起点向后累计，维护 pending call ID集合：Assistant工具调用入集合，ToolResult必须移除对应ID；重复ID、孤立结果、未完成批次等停止向后接受。边界须 pending为空、末项不是Reasoning/BackendToolCall，且下项是新response group或prompt；选最大满足预算和5000最小来源的完整前缀。[G26]

因此超大单个工具交换可能完全不可分，系统明确失败而不是截断其正文假装已摘要。初始候选带未完成调用、部分并行结果或孤立reasoning尾部时，该尾部不进target。non-verbatim路径采用 `project_portable_history` 保留合法完整工具调用参数、结果和图片，删除不适宜复用的reasoning/native信息；它不是旧版“只剩工具名”的简化器。[G26][G27]

摘要 input 还剔除context recall衍生内容以免重复摘要派生答案。System单独作为context，实际 selected IDs每次写入Sideband manifest；结果 `CompactionEvent::Summary.target` 使用**成功那一次实际选区**。输入预算收缩不能仍遮蔽最初更大的范围。[G17][G28]

## 5. 异步时序：冻结生成、增量尾部与前台发布

### 5.1 冻结了哪些东西

`PreparedCompaction` 为：

```rust
struct PreparedCompaction {
    target: chat_state::SurfaceRange,
    authority: Vec<chat_state::SurfaceId>,
    model_key: (String, ApiBackend, u64),
    generation: CompactionGeneration,
}
```

冻结的内容包括：materialized Surface与IDs、Timeline input_ref、surface_revision、active control context IDs、模型catalog ID/backend/window、选定来源、摘要配置和provider client；generation闭包捕获这些值。`BackgroundCompaction` 还保存UUID、source_items、开始Instant、cancel token、background标志、JoinHandle。[G05][G17]

`background_compaction_boundary` 只在普通RegularTurn、Goal准入开放、没有pending manual、没有已有后台/待通知/lease、没有memory flush或task输出预算、没有自动抑制/本turn后台失败时启动。启动先写Compaction Started(mode=Background)，再prepare，最后 `tokio::task::spawn_local(prepared.generation)`。因此“异步”主要覆盖provider生成阶段，快照、hook及Sideband启动仍在边界准备中。[G16]

### 5.2 tail并非从旧snapshot追加

设冻结Surface为 `[P, old_range, recent_tail]`，后台生成期间前台写入 `[new_tool_result, new_prompt, ...]`。提交时不是拿冻结数组替换全部，而是：

```rust
self.surface.splice(start_index..=end_index, messages.items.iter().cloned());
self.surface_ids.splice(
    start_index..=end_index,
    (0..item_count).map(|item| SurfaceId {
        event: event_seq,
        item,
    }),
);
```

于是当前Surface变为 `[P, summary, recent_tail, new_tool_result, new_prompt, ...]`。未入选项内容、身份和顺序保持。成功overflow降级可能只摘要old_range前缀，剩余旧段也自然留在summary之后。调用链在ChatState中重新验证范围，持久ACK后才暴露splice。[G29][G30]

**技术取舍（推断）**：这里无需把“后台开始之后的数组长度差”当作可靠增量，也不用仅因整个surface_revision增长而废弃摘要。新事实append允许通过，只要原目标连续身份还在、控制authority和模型没变。这是并发继续前台工作又不丢消息的关键。

### 5.3 提交条件与竞态防线

`background_compaction_source_is_current` 判断：[G31]

```rust
Ok(authority == pending.authority
    && model_key.as_ref() == Some(&pending.model_key)
    && compaction_range_is_current(&materialized.surface_ids, &pending.target))
```

校验有两次：取得任务后、等待provider完成后。等待provider不是控制锁；两次之间可以发生控制转换。range检查要求从start起完整shadowed子切片一致且最后ID等于end，不接受“端点相同、中间被改写”。pending保存最初准备target；若后续overflow缩区，generation最后target更小，但前台仍先检查原target，属保守失效策略（由两结构字段的数据流推得），不是仅检查最终小范围。[G05][G31]

拿到结果不代表拥有发布权：

1. 非提升路径获取Auto publication lease；提升调用者已拥有Auto lease。
2. `CompactCancelGate::enter_background` 把**原始token**转给前台publisher，嵌套scope共享token；不因任务从RefCell槽移到局部变量就失去控制取消能力。
3. `select! biased` 优先取消；完成后再次authority/model/range检查。
4. `commit_generated_compaction` 开头查取消；在摘要链接持久化、刷新运行时提醒等await之后、replacement前再查一次。
5. ChatState/Timeline独立验证当前range和活动compaction事务，持久ACK再接受替换。

手动压缩、rewind真正提交、模型/Agent/Goal控制转换、Goal预算关闭/usage不完整、Stop、teardown/shutdown等都取消后台。rewind预览不取消，实际rewind才失效。`Drop`取消token，`cancel_background_compaction`记录Failed；就绪任务若含fatal持久化错误仍向上抛，不能以“反正丢结果”掩盖账本失败。[G31][G32][G33]

### 5.4 到硬阈值时提升同一个任务

`finish_background_compaction(true)` 写Promoted，并等待相同JoinHandle，不另开一次provider摘要。`background`标志转false，Goal/Sideband可按前台准入处理，但冻结内容和原始deadline不变。这样避免“已经为摘要付费，达到硬阈值却再发一份”的重复工作。若已失效或没有worker，普通同步路径才能重新准备。[G22][G31]

promotion后控制转换仍可取消；等待后必须重检model。背景失败若尚未替换且不是fatal/auth，只设置本turn `background_failed`、丢弃并允许后续同步恢复；不会在每个边界重启同一后台失败。不能把它理解为后台所有失败都无声忽略。[G31]

## 6. 发布之后：当前状态重建、续接语义与通知

### 6.1 摘要不拥有当前执行状态

`commit_generated_compaction` 会重新materialize当前Surface，收集被shadowed的控制context，再从**当前运行时**收集本session后台任务、活动子agent、todo、MCP概况、skills/AGENTS.md、Workflow行为和运行、定时任务等构建reminder。摘要源是冻结的历史，但这些提醒可以是提交时的新状态；两者并不冲突。[G28][G34]

replacement是 `ConversationItem::user_meta(...)`，包含清理后的summary、明确的历史范围说明、可用时context recall提示、系统reminder。范围说明明确：summary只描述被替换旧历史；后面的用户消息和工具结果更新；旧摘要“已完成/等待用户/下一步”不得覆盖新工作，也不授权新动作。[G02][G34]

替换后对被shadowed的active control contexts作持久reprojection；若首次失败，先运行必要reset/hook，再尝试从Timeline事实修复，仍失败就阻止后续Step。即使返回错误，replacement既已durable，事务仍应记Completed，不可假装回滚。[G34][G35]

### 6.2 AutoContinue只交接已准入的下一Step

同turn、非首Step且owner已允许继续时，synthetic AutoContinue放在保留tail后，要求继续最新已授权工作，不重复已完成动作、不启动无关任务。它不是真实用户输入、不作为权限证据、不打开新turn，也不单独制造额外provider请求；后续模型正常给无工具的合法最终回答仍正常结束。持久化续接失败则不能启动下一Step。[G08]

这条修复解决的是模型看到旧摘要“任务完成”而忽略新tail的语义漂移；它不是强制模型无限工具执行的循环。跨turn首Step靠新用户输入承担任务接纳，不追加旧turn续接。[G02][G08]

### 6.3 两种“token after”为什么不能混用

范围替换刚完成时P还带旧请求envelope。异步提交只存 `PendingAsyncCompactionNotice { tokens_before, elapsed_ms }`，下一普通请求完整projection后 `take()`并发布AutoCompactCompleted(async_compact=true)。如果下一请求构造失败，槽不消费；如果turn已经结束，等未来真实请求；等待期间不启动另一轮后台压缩。手动/同步成功或rewind先替换了上下文，则清掉旧通知，不把新的token数字归因给旧事务。[G03][G36]

同步提升、同步自动、手动路径保留即时完成通知，因此不能宣称所有完成通知均对应下一完整请求。pending notice不持久化：退出前没形成新请求，就不会重启后补发旧UI完成行，但Timeline的Completed可恢复。这一点在上游归档设计中明确写出。[G36]

## 7. 摘要提示词、退化结果和有界失败

### 7.1 摘要指令的具体结构

canonical prompt来自 `common/compaction/src/code_compaction/templates/summary_prompt.txt`，由 `build_summary_prompt`把可选 `/compact <text>` 插入固定位置，再作为最终User项附在摘要来源后。它要求简明忠实摘要、保留前次摘要仍相关内容、不输出独立analysis、不调用工具，只输出summary标签内九节：请求意图、技术概念、文件/代码、错误修复、问题解决、所有用户消息、待办、当前工作、可选下一步。要求排除摘要请求本身，且下一步必须受最新用户任务约束。[G37]

需注意提示词仍使用“conversation so far”“successor sees original query”等概述性措辞，而实际传入是**选定历史范围**，并非完整当前对话。提交层的COMPACTION_HISTORY_SCOPE与保留tail承担明确旧/新事实边界；不能根据模板措辞认定完整最新任务都进入了摘要输入。[G17][G37]

清理器剥掉领先analysis草稿，把外层summary转为 `Summary:`，对正文里回显的summary/analysis控制标签插入零宽字符中和，保护正文正常引用不被误裁。清理后少于500 Unicode字符视为degenerate；非空不等于成功。[G38]

### 7.2 重试两层预算

内层shared `sample_summary_with_retries`：每个固定来源最多3次attempt，间隔3秒；空/退化结果、HTTP/5xx/408/429等暂态可重试；auth、配置、serialization、lifecycle、其他4xx、context overflow属于确定性，停止对同payload重试。普通重试沿用冻结输入，不按当前新消息重新取样。[G39][G40]

外层对**明确context overflow**最多再缩区2次，每次把当前来源预算乘0.7，在同一冻结Surface上重新选完整前缀。3种来源尺寸 × 每种最多3次，使Sideband max_attempts设置为9；这是上限，不是必然9次请求。没有合法>=5000来源就失败，不能截断证据后仍替换旧大范围。[G17]

`ShellCompactionSampler`构造时建立单个wall-clock deadline，默认300秒，env/remote可覆盖，0关闭；每个retry从相同deadline取剩余时间。提升不会重置deadline。每chunk还有idle timeout；外层select在deadline或cancel时退出，usage meter在所有出口恰好结算已知usage或None，再经Sideband/Goal持久结算，才允许shared loop重试。[G15][G28][G40]

默认300秒是代码参数；配置注释里的fleet p99属于上游经验记录，本次未取线上样本，不能作为实测性能结论。

### 7.3 摘要截断、超窗与抑制

- provider以length/max-token结束的非退化摘要可以被接受，`CompactOutput.truncated`只在诊断中记Truncated；不是一切截断都拒绝发布。它有边界风险：长度满足500字符不能证明语义完整。[G35][G39]
- 替换后P仍严格大于window：记录该事实，运行reset及控制修复，返回 `CompactConvergedOverWindow`，当前turn停止重复恢复；replacement事务仍Completed。它不“撤销摘要”，也不循环再压到成功。[G34][G35]
- suppression分级：size/other只到下一durable turn；schema sticky等context预算变化（成功压缩/rewind/model switch）；provider account/quota等成功采样；auth等credential refresh，避免“已经超窗，必须先采样200才允许恢复”的死锁。手动压缩绕过自动suppression。[G32][G41]
- provider明确context-length错误可触发恢复，即使本地估计低于window；仅metadata窗口变化的错误则需要P确实超过报告窗口。未知窗口不随意猜。[G12]

## 8. 缓存、持久化与重启恢复

### 8.1 不同“缓存”不可互换

1. **provider prompt cache key**：普通请求的key哈希timeline_id、rewind branch anchor、backend、base URL、model、continuation epoch nonce。只append时key稳定；fork有新timeline_id，rewind换branch anchor，压缩reset continuation换epoch。key只是provider支持时的路由/复用提示，不能保证cache hit。[G42]
2. **native continuation lane**：同route的临时原生响应片段/签名，只在内存；持久历史不恢复它。Surface replacement调用reset。历史完整工具往返通过portable projection保留，但opaque native片段/签名不会因为模型名字相同就复活。另有已学习route的portable visible-reasoning例外：同backend reset保留该能力标记，cold restore不保留；不要把“撤销native”误写成“任何路径都删除所有可见reasoning文本”。[G13][G14][G27][G55]
3. **图片预算选择**：`ImageBudgetSelection`记route、Goal、description模式、Surface IDs和具体part身份；append且prefix和part匹配才复用，以便不每次刚释放一点空间又抖动；压缩/rewind/route变更需重新确定域。它是请求copy中的字节预算，和不可逆unsupported-model ImageShadows、文本摘要不同。[G06]
4. **发现/记忆状态**：压缩后重置memory.context_injected，通知AGENTS.md与skill discovery重新提醒，并持久公告状态；已发现资源和是否需要再提醒不是同一件事。上下文收缩后重注入避免必要规则被摘要吞掉。[G35]

压缩请求本身不携带普通Agent tool schema，也不装配普通请求的native_continuation；verbatim源的reasoning处理仍按backend分支，不能据此概括为所有历史reasoning都消失。可有历史prefix cache复用，但没有声明摘要结果memoization。[G56]

### 8.2 持久化事务并非一个大数据库事务

同步/异步共用事实序列：

`Compaction Started → Sideband Started/attempt/usage/result → Compaction Summary(input_ref,result_ref,target) → Messages(cause=Compaction, SurfaceOp::Replace) → Compaction Completed`。

失败在未replacement时写Failed。Summary链接先于replacement；sideband成功不等于主Surface已变。Timeline状态机限制同一open compaction只有一个summary、一个replacement、target完全相同；Completed必须已有replacement，Failed不得已有replacement；后台Started/Promoted/Summary发布拒绝未闭合Step/request/tool。[G01][G43]

ChatState先构造candidate验证事件，再 `persist_timeline_event_and_ack`，ACK成功才 `timeline.accept`及更新pressure/发事件。失败/ACK不明保存同一seq/时间戳/内容的pending event，25ms起指数backoff封顶1秒，最迟30秒或caller更早deadline停止；不可恢复错误、取消或deadline使writer poisoned，防止后续事件复用未确认序号。不能把“重试写入”描述成另造一条相似事件。[G30][G44]

这种多事件流程承认“replacement已durable，PostCompact hook或控制重建失败”的中间状态：CompactionCompleted表示替换成功，调用结果仍可以失败并阻断新Step。用一个布尔成功概括会掩盖这一点。[G21][G35]

### 8.3 恢复的是事实，不是后台Future

写模式load先取得独占writer epoch，再读取/验证Timeline；只观察session不会顺便关闭活跃sideband。恢复过程中：

- 重放Surface及identity；
- 对open compaction，若恰好已有summary和replacement，补Completed；否则补Failed(`process_interrupted`)；
- 独立sideband由写模式load修复未结束生命周期；
- 工具执行结果不可知时补outcome_unknown，随后修复Surface pairing，避免“生命周期关掉了但模型工具协议还悬空”；
- 新ChatState无native spans，pressure从静态估计起步。

因此后台摘要已经返回但尚未replacement就崩溃，重启不自动把该摘要发布，也不恢复同一个provider请求继续流式采样。原历史仍可查，已提交替换可重放，未提交工作被明确结算为中断。这是恢复边界事实，不是对执行连续性的承诺。[G14][G45][G46]

context recall从本agent不可变branch transcript查询旧历史，摘要载体提供可用时的召回工具提示；它不是把所有旧token重新常驻window。源码对recall衍生内容在后续摘要源中再过滤，避免反复摘要召回产物。[G47][G17]

## 9. 测试、历史修复与证据限制

### 9.1 本次静态确认的测试矩阵

| 关注点 | 固定快照测试入口 | 能证明/不能证明 |
|---|---|---|
| 默认预阈值与硬阈值 | `compaction_pre_prune_tests.rs:29-81` | 精确预阈值启动，硬阈值不启动后台；不是运行中的配置调查 |
| 边界发布、request projection后通知、同turn续接、跨turn | 同文件 `84-158` 声明及 `158-455` scenario | mock阻塞provider/Step gate固定时序，检查恰好一次与请求内容；不能保证真实模型必然采取工具动作 |
| promotion原请求、控制取消、model重检、deadline不刷新 | 同一scenario测试 | worker/promoted竞态安全；不证明任意调度下无全部潜在bug |
| selected来源、target、三个backend预算 | 同文件 `1747-1953` | 三backend×两verbatim、12500输出cap、82500输入预算、overflow缩区、503复用payload、保留未选identity |
| 大小失败后新turn恢复 | 同文件 `1955`起 | 同session可重试；不能推导任意超大不可分组都成功 |
| 选区边界与未完成工具 | `compaction_utils.rs:1406-1680` | 跨prompt长段、whole pair、reasoning/并行tool、unfinished尾部、最小5000、stale IDs |
| append不丢消息与范围identity | `chat-state/actor/tests.rs:391-510` | unrelated append可通过；未选项identity不变 |
| provider overhead有符号delta | 同文件 `4432-4564` | 保留anchor overhead，post-response增长不重复计量 |
| crash settlement | `timeline.rs:12840-13050` | 已publication补Completed，未publication补Failed；不恢复计算 |

上述测试文件链接：[G48][G49][G50][G51]。本次没有执行这些测试。

上游归档验证（不是本次结果）：9月17日budget recovery记录chat-state compaction_utils 136通过、shell compact 136通过、recap63通过，并保留先失败后修复的记录；9月10日continuity记录17异步/25相关场景通过，但另一个truncation recovery fixture当时18过1失败，且专门“续接单条持久写故障”的Shell组合测试未新增，只做调用链核对＋底层ACK故障测试。不能把归档任务勾选转述成当前整workspace全绿。[G52][G53]

### 9.2 Git演进：具体修复了什么，而非只列提交名

完整历史已与目标SHA祖先链核对。以下为实际 `git show` 中可见的设计变化：

- [`2652ccb981b9e1d90f8860cd3ae710287d75c55a`](https://github.com/LordCasser/grow/commit/2652ccb981b9e1d90f8860cd3ae710287d75c55a)（2026-08-24）：把final request envelope投影放到压缩判断之前，增加request envelope delta和测试。它解释为何只量聊天正文不够，以及为何异步通知不能拿刚replacement的数直接展示。
- [`ed3b8cf59594dcd0e8563b62f6b110728d928d08`](https://github.com/LordCasser/grow/commit/ed3b8cf59594dcd0e8563b62f6b110728d928d08)（2026-09-02）：引入proactive async压缩、Background/Promoted生命周期、冻结generation/前台publication、部分范围替换和预阈值。应与后续修复一起读，不能拿首版并发保证代表当前快照。
- [`667e1bdf0ca8b2df49ea19ca2415ebbfb0135451`](https://github.com/LordCasser/grow/commit/667e1bdf0ca8b2df49ea19ca2415ebbfb0135451)（同日）：抽出source_current检查并在provider wait后重检；`enter_background(pending.cancel.clone())`保留promotion后取消权；boundary返回是否实际提交，使调用方刷新工具与状态。diff直接显示此前只在等待前核对，无法覆盖等待期间control变化。
- [`f8652cb65876c9c9ef07d18d342290dcdaaedf38`](https://github.com/LordCasser/grow/commit/f8652cb65876c9c9ef07d18d342290dcdaaedf38)（综合release提交）：在compaction.rs新增COMPACTION_HISTORY_SCOPE和ASYNC_COMPACTION_CONTINUE_PROMPT，turn调用方在真正owner准入后写synthetic续接。归档change记录了旧任务完成摘要影响新任务续接的证据边界，mock验证不能当真实模型A/B效果。
- [`48dbcf24c847ecc9cbc01601f7ce463b3a9250fb`](https://github.com/LordCasser/grow/commit/48dbcf24c847ecc9cbc01601f7ce463b3a9250fb)（2026-09-17）：旧固定32768 reserve、Fitted/Simplified输入缩减被“完整来源选区收缩”替代；加入显式输出cap、selected SurfaceIDs与成功target一致；size suppression从sticky改turn。diff不是单纯调小token阈值，而是消除“摘要没看到的工具证据也被遮蔽”的错误替换范围。
- [`b0a835cc043882e4c529281f9a274beb8aa8df2f`](https://github.com/LordCasser/grow/commit/b0a835cc043882e4c529281f9a274beb8aa8df2f)（2026-09-23 checkpoint综合提交）：compaction.rs新增pending_async_notice及publish函数，把异步通知从replacement立即发送改为下一普通request projection后发送，防止UI永久显示Surface-only中间值。因为是综合checkpoint，不能把整个提交所有改动归因于压缩。

9月15日retention-deadlock归档设计还明确fallback由last_prompt改为tail_start，保留原16%/5000阈值，不靠降低保障绕过无选区。它与9月17日预算收缩解决的是不同问题。[G25]

### 9.3 未知、推断与保留限制

- 未跑测试、未调用线上provider、未测吞吐/延迟/cache hit，所有性能效果仅可作机制推断。
- 5%误差余量、500字符退化门只能提供有界启发式，不能证明摘要充分、无信息遗失或provider永不拒绝。
- native恢复、请求缓存与Timeline恢复是三种不同保证；本实现没有“摘要future可重放继续”承诺。
- 源码中完整来源/工具证据保护针对摘要选区；默认pre-prune是独立有损优化，不能概括为所有上下文转换都无损。
- cancellation token与range验证覆盖已见路径；未形式化证明每个await组合的线性化。实际持久化提交后即算替换发生，晚到Stop不能被解释为物理回滚已写事实。
- runtime模型默认/远端配置会覆盖默认阈值，本地代码不能确定用户某一次session的有效值。
- OpenSpec为契约、源码为行为、测试为指定场景证据、历史验证为当时环境记录；本文不把四者相互替代。

## 固定SHA源码索引

[G01]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/timeline.rs#L5590-L5718
[G02]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/compaction.rs#L56-L72
[G03]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/compaction.rs#L2327-L2413
[G04]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/timeline.rs#L84-L102
[G05]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/compaction.rs#L70-L140
[G06]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/actor/request_builder.rs#L14-L237
[G07]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/turn/mod.rs#L1023-L1043
[G08]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/turn/mod.rs#L1110-L1139
[G09]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/turn/sampling.rs#L2289-L2358
[G10]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/token-estimation/src/lib.rs#L8-L85
[G11]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/actor/state.rs#L28-L208
[G12]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/compaction.rs#L143-L166
[G13]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/actor/mutations.rs#L990-L1049
[G14]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/actor/state.rs#L832-L863
[G15]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/util/config/resolve/compaction.rs#L45-L168
[G16]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/compaction.rs#L1993-L2155
[G17]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/compaction.rs#L1033-L1446
[G18]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/helpers/session_compact.rs#L195-L225
[G19]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/compaction.rs#L2610-L2770
[G20]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/actor/mutations.rs#L410-L499
[G21]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/compaction.rs#L842-L958
[G22]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/compaction.rs#L2788-L2868
[G23]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/compaction.rs#L422-L473
[G24]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/compaction_utils.rs#L475-L582
[G25]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/openspec/changes/archive/2026-09-15-fix-compaction-retention-deadlock/design.md#L1-L22
[G26]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/compaction_utils.rs#L584-L709
[G27]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/sampling-types/src/conversation.rs#L1808-L1950
[G28]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/helpers/summary_compaction.rs#L151-L258
[G29]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/timeline.rs#L4516-L4561
[G30]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/actor/mutations.rs#L946-L961
[G31]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/compaction.rs#L2157-L2391
[G32]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/compaction_config.rs#L21-L157
[G33]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/compaction.rs#L1940-L1990
[G34]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/compaction.rs#L1451-L1857
[G35]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/compaction.rs#L1858-L1935
[G36]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/openspec/changes/archive/2026-09-21-finalize-async-compaction-notice-projection/design.md#L1-L25
[G37]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/common/compaction/src/code_compaction/templates/summary_prompt.txt#L1-L19
[G38]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/common/compaction/src/code_compaction/summary.rs#L9-L135
[G39]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/common/compaction/src/code_compaction/sample.rs#L66-L173
[G40]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/helpers/session_compact.rs#L106-L152
[G41]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/turn/admission.rs#L388-L399
[G42]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/actor/request_builder.rs#L241-L284
[G43]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/compaction.rs#L1504-L1516
[G44]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/actor/mod.rs#L53-L203
[G45]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/timeline.rs#L2914-L2995
[G46]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/storage/jsonl/mod.rs#L539-L570
[G47]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/context_recall.rs#L147-L205
[G48]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/tests/compaction_pre_prune_tests.rs#L29-L455
[G49]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/tests/compaction_pre_prune_tests.rs#L1747-L2020
[G50]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/actor/tests.rs#L391-L510
[G51]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/timeline.rs#L12840-L13050
[G52]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/openspec/changes/archive/2026-09-17-fix-compaction-budget-recovery/verification.md#L1-L48
[G53]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/openspec/changes/archive/2026-09-10-preserve-async-compaction-task-continuity/verification.md#L1-L43

[G54]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/actor/mutations.rs#L502-L522
[G55]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/chat-state/src/actor/state.rs#L639-L701
[G56]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/helpers/session_compact.rs#L398-L543
[G57]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/turn/mod.rs#L1260-L1325
[G58]: https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/common/compaction/src/prune.rs#L32-L64
