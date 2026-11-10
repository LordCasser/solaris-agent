# F11：输入读取与已提交进度

共同合同见 [session-service](../../../specs/session-service/spec.md)「查询与观察不改变执行」「Input 进度的稳定读取路径」及 [timeline-branches](../../../specs/timeline-branches/spec.md) 的原输入 historyHead。此增量接在 [事实读取](design-f11-tool-facts.md) 后；input 视图属于 surface，固定版本、原材料权限及观察生命周期仍由 Session 持有。

## 接口与数据

Python `find_input(request_id) -> dict | None`、`list_inputs(*, cursor=None, limit=50) -> dict`；TypeScript `findInput(requestId): InputView | null`、`listInputs(query?): InputPage`；Rust `find_input(&str) -> Result<Option<Value>>`、`list_inputs(InputQuery<'_>) -> Result<Value>`。查找未知 ID 经当前基础 read 后返回空值。查找和列表不返回 Submission、不创建另一层运行句柄，也不改既有 submit／wait 返回值。

InputView 为 `{sessionId,requestId,commitSeq,contentVersion,status,cancelRequested,progress}`，适用时附 `branchId,historyHead,delivery,turnId,source,scheduledAt,deadlineAt,output,error`。不返回业务输入正文、内部 checkpoint、工具参数或候选。`progress` 为 `{phase,details?}`；details 只来自该输入的已提交业务投影，没有时省略或 null，不把 saved、调查候选或模型叙述直接公开。

contentVersion 来自原 session 初始化同批保存的 channel.version；当前原生包尚无 rebind／输入级配置选择，不能从读取时的部署定义猜原版本。缺少原版本的记录不补写、不从新部署回填。后续 rebind 实施时须改为原输入绑定的版本，本轮不预建 bindingId。

interactive 的 delivery 由持久接纳事实解释为 queued／included／discarded；Py／Rust 已绑定 turn 的 accepted 与 TS included 在此都为 included。内部 next-step 标记不是公开 delivery 状态；尚未 claim 的 steer 仍为 queued。included 输入读取自己的 turn，共享 steer 保留各自 requestId 并共享原 turn 结果，canonical request 仅用于判定实际驱动与停止归属。generation／workflow／loop 不增加 delivery。

状态与 phase 的优先级：

- 原 input 或其绑定 turn 的 completed／failed／cancelled／discarded 优先，status 与 phase 均为该值；completed 才附 output，普通失败、丢弃与有原因的 blocked 按原 code／message／获准 details 交付 error。
- 未绑定的 queued 输入显示 accepted／queued，不因冷开而改变排队事实。持久 blocked 保持 blocked。除此之外，已接纳且尚未结束、没有真实本地驱动的输入显示 blocked／blocked，不能把冷开等待恢复显示为执行中；不凭当前时钟制造 deadline 或取消事实。
- 已绑定且真实驱动的 interactive 输入为 working／conversation；workflow／loop 为 working／workflow。
- generation 尚无 attempt 时为 accepted／accepted；已有 attempt 且真实驱动为 working／generating；完整协议响应已在原 succeeded attempt／已接纳 result 中持久保存而业务结果尚未提交时为 working／validating。TS 同步 drive 调用在 `Submission.attach` 之前发生的 execute 授权重入窗口，既有 settling 摘要还没有登记该驱动，因而读取可暂显示 blocked／blocked；这只表示此次捕获没有本地驱动证据，不写持久 blocked，也不借 accepted 记录推断运行。

cancelRequested 仅由该输入／canonical turn 的已保存停止决定或 cancelled 结局解释；后来的无关停止不标记旧 completed 输入。公开 historyHead 仅用于 interactive：开放输入固定此次读取捕获的原 branch 头；已终结输入固定原 turn 终态提交对应 node，不随新 turn 或 current 分支移动；queued／discarded 无 turn 时固定自身接纳／丢弃提交边界。historyHead 必须是可用于 messages 的原字符串 node 身份，不暴露数值位置来让调用者猜内部键。

## 固定版本与分页

Session 在首个可重入回调前捕获完整物理上界、输入接纳顺序、每项原 branch／head 和实际驱动摘要。find 按原输入分支；list 保留所有分支及 loop 各轮，按物理首次接纳序，不能使用 requestId 字典序、acceptedAt 排序或 latestInput 替代原身份。列表为 `{untilCommit,items,nextCursor}`，数量默认50、范围1–200；opaque cursor 绑定 kind、channel／session、固定物理上界及下一个接纳位置。后追加、切分支和冷开不改变后续页集合；每页仍检查当前权限。

Journal 现有不可变物理版本索引足以证明接纳和终态提交的 seq，也能从 loop 下一轮覆盖 workflow 之前取得旧轮最后 checkpoint。为这些读取提供单个 record 的内部版本枚举：按 seq 升序返回固定上界内的独立值副本，不做 I/O、不写入、不新增索引、缓存或进度账本。Session 根据原 input 接纳区间、branch ancestry 和终态边界选择其 workflow 版本，再把普通固定值交给 surface；surface 不访问 Journal。

## 业务进度的写入边界

workflow／loop 可声明同步 `progress(checkpoint)`，输入为与 advance 相同的纯 checkpoint 数据（state、saved、requests、investigations 及适用的 round／schedule），返回 JSON 业务投影。声明不是 callable 时拒绝为 invalid-progress/400；调用返回 awaitable／Promise、非 JSON 或普通异常时同样为 invalid-progress，不等待异步进度计算。已声明的 ServiceError 沿原错误传播规则处理。传给回调的 checkpoint 不包含私有持久 progress 字段，避免把上次公开投影再次作为业务状态递归输入。它只在原 initial 和显式 save 时求值并与对应 checkpoint 同批保存；request 缓存、调查候选及 retry 不发布新的阶段进度。finish 沿用最近已提交 details，由终态 phase 表示业务完成。读取、冷开和恢复准备不调用旧 progress；显式恢复后发生新的合法 save 才按当前可用原实现求值。

回调在 Session 锁和 invocation gate 外执行。save 使用最新 checkpoint 构造本次 prospective checkpoint，求值及 JSON 复制后，再按原资格协议检查 invocation、在途调查、停止、期限及原 branch／loop。若回调重入或并发提交改变了作为输入的 checkpoint，本次保存以 invalid-workflow-call 拒绝，不能用较旧投影覆盖更新；不反复运行回调来追赶新状态。未声明 progress 时保留原 save 从最新 checkpoint 合并的行为。拒写零采用；progress 异常或非法 JSON 不保留半个新 checkpoint／进度。initial 仍与 input 同批持久接纳，loop 每轮重置独立投影，continuation 继承截点投影。

投影留在原 workflow checkpoint 的私有字段中，不把 InputView 持久化，也不追加 progress 事件表。旧轮读取从原版本取得 details；不得读取 singleton workflow 的最新轮代替旧轮。未来观察只在原批成功提交后发布本地通知。

initial／progress 都可同步重入公开入口。首轮接纳在回调结束后继续按同 ID 幂等优先、唯一固定外部输入名额的顺序复核；不能让不同 ID 的内层成功后，外层再次接纳并覆盖 schedule。定时轮在全部 staging 回调后、append 前确认原 schedule 未变、仍为空闲等待且 Session 未开始关闭；停止、阻塞或已接纳另一轮使外层过时接纳以 invalid-workflow-call 拒绝，不重跑回调。定时 fire 的失败阻塞也只可修改它捕获的原等待 schedule，不能覆盖回调里已经提交的停止或新 active 轮。

Rust 原先将 initial 放在接纳锁内；initial writer 已将这两个宿主回调一起移到锁外。接纳采用两段短临界区：先读取原 branch／名额／固定 loop 调度等普通 staging 数据，锁外生成 checkpoint 和投影，再回到原接纳所有者复查同 ID、名额、branch 或 schedule，完成 append、镜像及任务登记。期间不预占输入或发布句柄。对于定时轮，若取消在锁外 initial／progress 等待期间先提交停止，原轮尚未接纳，取消沿既有等待回执结束未来调度；回调返回后不得补建该轮。原测试中依赖「initial 持锁、取消必定晚于接纳」的时序随此有意改变，须改用屏障证明先停止、迟到接纳零写；接纳已提交时，原取消仍须同批收掉新轮。progress 的 Rust 返回类型保证 JSON／同步；回调返回 Error 保留其稳定错误，panic 映射 invalid-progress，不在装配或读取时试运行回调。

Rust 的 initial 已按上述两段接纳实现。显式 save 继续遵守原 gate→SessionState 锁序：首次锁外取时间后，在 gate→state 内复核并捕获最新 checkpoint 和该 record 最后一次已提交版本；释放两锁后求值 prospective 投影，再锁外取最终时间，在原 gate→state 内复核资格和同一个 checkpoint 版本后追加。版本从 Journal 原有单 record versions 取得，不新建 revision 计数器或进度账本；只比较 Value 内容会漏掉同内容的已提交替换，比较 session 全局 seq 又会误拒无 checkpoint 的 request／attempt 批。无 progress 声明时仍用原单次 gate→state 的 latest 合并路径。回调不持任一锁，也不因 checkpoint 变化重试回调。

## 当前读取权与验收

基础 metadata read 拒绝先于已知／未知 ID 差异，每次回调前后检查固定 owner、当前 principal 和生命周期。含 output、业务 progress.details 或 error.details 的交付还须复核其原固定输入材料；字段存在性按键判断，null／false 不跳过资格。复用事实 reader 的持久来源和原 prepared 闭包，不扫描当前可执行工具定义，不用后来调查或下一 loop 轮扩大原投影的来源。interactive 从该输入历史边界以内的原主 conversation 消息取得 producer；历史中 relay 继续按原消费窗口递归。workflow／loop 从本输入区间与原 branch 的调查根和后代取得 producer，continuation 引用的已完成原根使用 continuation.head 的固定祖先范围；直接 request 的宿主提供材料沿该输入的基础 read，不臆造缺失的工具 lineage。尚未包含业务正文的 metadata 项只需基础 read，不为没有材料的 queued 输入读取工具证据。列表逐项检查，权限不明不泄露已准备正文，交付前再次检查；读取不启动 parse、initial、progress、readOutput、模型、工具、凭证或 recover。

按行为分别交付：原版本读取、纯 InputView、公开 find、固定 list、progress 声明与原批写入、输入观察。真实入口验收包含共享 turn／steer、queued／discarded、业务成功与协议成功区别、冷开 blocked、old A／current B、固定终态 historyHead、loop 旧轮、嵌套 continuation、游标跨追加／冷开、撤权／Unknown／主体与生命周期重入，以及 progress 回调重入和 Journal 拒写。独立 review、全量及源码外包消费仍在 F11 阶段门执行。
