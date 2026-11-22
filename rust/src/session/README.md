# `session/` — 单会话状态机、授权门与生命周期协调

`session/` 是单个 `Session` 的核心协调层：连接主体身份、通道绑定、底层 `Journal` 与上层 `core/` 执行策略，负责输入幂等接纳、三态授权裁决、停止优先级、两阶段显式 `recover`、`interactive` 空闲边界手动压缩（`compact`）、时间线分支 `rewind`、配置选择（`configure`）、显式 `rebind`、有界观察流（`watch`）以及各类只读表面查询。

## 架构位置与职责边界

本目录的父模块声明位于 [../session.rs](../session.rs)。本模块位于 [server/](../server/README.md) 之下、[core/](../core/README.md) 和 [storage/](../storage/README.md) 之上：

- **短锁状态转换与单一提交入口**：会话的所有持久状态变更均通过 `SessionState` 互斥锁内的 `append` / `append_with_point` 写入 `Journal`（自动通过 `timeline_commit::decorate` 为 `interactive`/`workflow` 补齐时间线节点、分支头与安全点）。所有宿主回调与网络 I/O 严格在 `SessionState` 锁外执行。
- **冷打开按需水合优化（Hydrate）**：当 `loop` 或 `generation` 会话冷打开且 `<stem>.index/` 派生读索引校验通过时，`Session::restore` 仅按需物化 `session`、`binding`、`stop`、`loop`、`input:` 与活跃记录，跳过已闭合历史大响应附件的密集扫描。

## 核心能力

1. **统一输入接纳、分支绑定与三态授权（`admission.rs`、`steer.rs`、`continuation.rs`）**：
   - `submit`、`steer`、`submit_with_options`、`interrupt_turn`、`interrupt_and_send` 与 `continue_workflow` 先按会话全局 `requestId` 查找已有记录：若命中幂等重提，在锁外核对当前 `read` 权限与原始输入材料来源后直接返回原 `Submission`。
   - 若为新 `requestId`，按“格式校验 → `submit` 三态授权门（`Allow` / `Deny` 403 / `Unknown` 503）→ 分支/名额/队列容量校验 → 原子落盘并冻结当前配置 `selection`”顺序执行。`SubmitMode::Interrupt` 在首个回调前捕获目标分支与已启动主采样候选，单批原子落盘 `pending` 输入、`interrupt:<requestRef>:<attempt>` 失效决定、物理 `kind="interrupt"` 说明槽与已观测计量，仅局部中断目标 attempt；随后在主步边界按全卷物理接纳序与截点前 `steer` 合并认领、复核共享树额度并将收紧期限传播给在跑子采样。
   - `submit_with_submitter` 只接纳新的 interactive followUp，并在同一批输入记录上写入宿主 `submitter`。新 ID 在正文格式之后校验两个非空字段（`invalid-submitter`），其他 channel 或携带 `submitter` 的新 `steer`/`interrupt` 返回 `unsupported-capability`，然后才把 `submitter` 附加到这次 `submit` 授权描述。同 ID 重试先过 `read`，缺字段或身份不等为 `submitter-conflict`。公开投影不含该字段。
2. **取消、打断与停止优先级（`stop.rs`、[interactive/](interactive/README.md)）**：
   - `cancel`、`cancel_turn` 与 `interrupt_and_send` 在同一提交批次内写入持久停止决定、目标 `Turn`/输入取消终态、未配对工具调用的停止回执以及未完结子对话的级联取消（认领前的 `pending` 同轮打断随原轮记为 `discarded` 且不在 `queue=preserve` 时晋升），随后发出取消信号并在有限宽限期内等待本地任务退出。
3. **两阶段显式恢复（`handle.rs`、`driver.rs`）**：
   - `Session::recover` 第一阶段无条件收尾已保存停止决定、已过期工作及崩溃遗留的未决单次生成/主轮请求与非幂等工具（收敛为 `result-unknown`）；第二阶段校验 `binding` 实现指纹，并比对待续行冻结请求保存的 `modelBindingHash` 与当前模型目录（不兼容报 `409 implementation-incompatible`）。重驱 `blocked` 主轮或单次生成前，缺少指纹但归属和路由可确认的旧回答请求须通过原执行位置的 Provider 和冻结 wire 名校验。随后检查当前 `execute` 权限（拒绝时不把已登记续采 attempt 提前写死为 `result-unknown`），通过后恢复未完结的 `workflow`/`loop` 阶段、同轮原位打断的四类续采断点与私存工具候选（`Resume::InterruptContinuation`，零重采样）、挂起在 `observe(wait=true)` 或 `blocked` 上的轮次、已采用待派发的压缩替换请求以及 `loop` 定时器。冷打开时 `validate_interrupts` 双向校验 `interrupt:`、`pending` 输入与 `kind="interrupt"` 消息槽的完整性。
4. **Timeline 分支、安全点与空闲手动压缩（`branch.rs`、`read.rs`、`timeline_commit.rs`、`summary_resume.rs`）**：
   - 提供 `safe_points` 分页查询、`when_idle` 停稳等待、空闲安全边界的原子 `rewind` 分叉切换以及 `workflow` 分叉后的 `continue_workflow` 显式续行。`rewind` 在两次授权回调之后，若仍是新操作且分支未换、但存在未结工作（含 `pending` 打断，即使 head 已前移），返回 `rewind-busy` 且不写安全点；`stale-branch` 只留给真正换分支，或同分支没有未结工作时的 head 漂移。
   - `Session::compact` 对空闲 `interactive` 当前分支执行显式闭合步前缀压缩（与新 `submit`/`steer`/`interrupt_and_send`、`rewind`、`rebind` 共享同步串行边界并并入 `open_work`/`when_idle`），绕过时间线装饰单批提交 `adoptedOp` 压缩记录与回执以保持 `branch.head` 和安全点不变，并支持按 `operationId` 隔离的会话取消与五断点显式 `recover`（已存候选零重采样）。
5. **配置选择、技能加载与只读观察表面**：
   - 管理会话创建时的 `configuration.knowledge` 与 `configuration.discoverableSkills` 共享技能快照扫描和版本化读写（`skills.rs`，不跟随符号链接；冷打开、`recover` 与 `rebind` 仅只读既有快照，不重扫部署目录）与 `configure` 显式配置层更新（`configuration.rs`、`selection.rs`）。
   - 提供 `view`、`find_input`/`list_inputs`、`messages`、`activity`、`response`、`context`、`usage`、`tool_facts`/`read_tool_value` 只读查询，以及具备 32 条通知 / 1 MiB 正文预算保护的 `watch` 异步观察流（`watch.rs`）。输入观察的模型 delta 只发给已纳入（`included`，或认领前 `accepted` 且已绑定 turn）且没有对应失效键的输入；打断说明按物理 index 进入消息事件，其它 system 不进入。历史授权遍历跳过打断说明，不把它当成业务调用。

## 文件与子模块说明

| 文件或子目录 | 功能说明 |
|---|---|
| [../session.rs](../session.rs) | 父模块声明，定义 `SessionKind` 并导出公开句柄与查询/回调类型 |
| [handle.rs](handle.rs) | 实现 `Session` 主体方法：协调初始化恢复、`compact` 空闲手动压缩、`recover` 两阶段流程、`when_idle`、`close` 与内部状态访问 |
| [summary_resume.rs](summary_resume.rs) | 实现 `Session::compact` 的空闲准入、幂等回执、按当前分支冻结默认 `main` 选择与技能来源、独立 `manual-compaction` 摘要采样、单批非节点采用、`operationId` 作用域取消及五断点显式恢复（已存候选零重采样） |
| [state.rs](state.rs) | 定义 `SessionState`：维护内存记录镜像、首插键序、活跃 `AttemptObservation` 与工具跟踪集合、在途手动压缩驱动槽、观察者唤醒通道及单会话提交入口（含非节点手动压缩批次追加与 `operationId` 停止隔离） |
| [submission.rs](submission.rs) | 实现 `Submission` 句柄与 `wait()` 异步终态等待 |
| [driver.rs](driver.rs) | 会话后台驱动任务入口：按通道类型分派执行策略、捕获未预期 panic 收尾为 `internal-error` 并处理压缩替换请求续行 |
| [admission.rs](admission.rs)、[steer.rs](steer.rs)、[continuation.rs](continuation.rs) | 实现普通 `submit`、带可信提交者的 `submit_with_submitter`、`steer` 同轮补充与 `workflow` `continue_workflow` 显式续行的前置授权、分支校验与批次落盘 |
| [stop.rs](stop.rs) | 实现 `cancel`、`cancel_turn` 与 `interrupt_and_send` 的停止批次提交、队列 `Discard`/`Preserve` 处置与本地有界等待 |
| [interactive.rs](interactive.rs) / [interactive/](interactive/README.md) | `interactive` 会话的批次组装、FIFO 队列晋升（`pump`）与 `Turn` 收尾协调子模块 |
| [workflow.rs](workflow.rs) | 实现 `workflow` 会话的检查点提交、阶段 `progress` 求值、未完结调查与子对话级联闭合（`stage_closures`） |
| [loop.rs](loop.rs) | 实现 `loop` 会话的首次接纳锚点、Tokio 定时器挂载、到点轮次生成、双粒度取消与恢复重算 |
| [branch.rs](branch.rs)、[branch_view.rs](branch_view.rs)、[timeline_commit.rs](timeline_commit.rs) | 实现 `rewind` 原子分叉、分支可见性解析与业务提交批次的时间线节点/安全点自动装饰 |
| [configuration.rs](configuration.rs)、[selection.rs](selection.rs)、[rebind.rs](rebind.rs) | 实现 `configuration` 读取与 `configure` 替换（含 `discoverableSkills` 可选集合与空表关闭发现）、输入接纳时 `selection` 冻结及空闲显式 `rebind`。`configuration.rs` 还在会话的 channel、命名配置和委派目标范围解析完整模型 key 对应的 Provider 与目录项，并提供带该 key 的模型 `execute` 授权。 |
| [skills.rs](skills.rs) | 实现新会话创建时的一次性技能目录扫描（`scan_skills`，禁止跟随符号链接与非法路径）及 `<sessionId>.skills` 私有快照原子读写（旧版纯正文映射 `write_snapshot` 与含可发现目录元数据、正文和目录预算的版本化快照 `write_catalog_snapshot`/`load_skills`、`SkillCatalog`、`LoadedSkills`）；`open`/`recover`/`rebind` 只读既有快照且不重扫部署目录，损坏快照按 `corrupt-session` 拒绝 |
| [read.rs](read.rs)、[history.rs](history.rs)、[request_material.rs](request_material.rs) | 实现 `view`、`messages`、`safe_points`、分支历史同版本快照捕获（含 `history_seqs` 按末节点或后继节点创建分支继承非节点手动压缩批次 seq）及冻结请求/摘要的原始材料来源回溯授权；`request_material.rs` 按冻结摘要的 `summaryMaterialVersion` 选择版本化材料投影（缺省沿用旧未过滤规则，版本矛盾或未知判 `corrupt-session`），并识别 `manual-compaction` 摘要操作链；`history.rs` 复核已披露技能目录回复依赖的 `catalogSkills` 来源、对成功合成 `recall` 按 `recallRequestRef` 复核全部候选（含未引用工具与助手产出请求来源），并为成功 `read_artifact` 页提供 `resolve_succeeded_page_producer`（优先按 `producerCallRef` 在所选路径目标对话全部已提交调用定位原生产者，挂起对应生产者直至第一道门通过以避免拒绝时解开 `preparedRef`，`p1.` 缺失或不匹配直接报 `corrupt-session` 不回退，旧裸 64-hex 沿 `owned_refs` 兼容） |
| [recall.rs](recall.rs)、[recall_resume.rs](recall_resume.rs) | 把单次系统 `recall` 绑定到发起调用的冻结 answer：在短锁内捕获 `session` 出生摘要与固定 `historySource` 快照（replacement 经 `replaces` 定位同批 adoption，不推到最新头），传入快照记录过滤语料中的系统 `recall` 交换，锁外复用 `MaterialRead` 与 `authorize_request_read` 复核原材料当前读取权，并在宿主冻结 `recallSynthesis = true` 且窗口/额度（预检保留两份、委派 child 归属业务输入 `owner.submissionId`）/期限可行时执行至多一次无工具 `purpose = "recall"` 辅助采样（持久化全部候选定位含未引用项、采样后复核全部候选权限、格式拒绝或明确模型失败降级为 `unavailable` 且零自动重试）。`recall_resume.rs` 实现五态恢复（第 2 行已冻结无 attempt 在原期限/额度内完成首次派发，第 4 行已保存候选或明确模型失败不重采、按原范围/预算与当前授权复核后同 `callRef` 配对一次，第 3 行 pending attempt 按保守 `result-unknown` 收尾且零额外采样，第 1/5 行分别由既有闭合与只读路径承接） |
| [inputs.rs](inputs.rs)、[input_list.rs](input_list.rs) | 实现 `find_input` 与 `list_inputs` 的固定版本捕获、分支过滤与材料来源 `read` 权限复核 |
| [response.rs](response.rs)、[context.rs](context.rs)、[usage.rs](usage.rs) | 实现 `Session::response`、`Session::context` 预算快照与 `Session::usage` 多范围统计的锁外授权与只读投影 |
| [activity.rs](activity.rs)、[watch.rs](watch.rs) | 实现 `Session::activity` 快照查询与 `Session::watch` 有界观察流（`WatchStream`，含 32 条 / 1 MiB 慢观察者断开与流式预览） |
| [facts.rs](facts.rs)、[fact_read.rs](fact_read.rs)、[tool_value.rs](tool_value.rs) | 实现 `Session::tool_facts`（含绑定全参数的十六进制游标与字节预算裁剪）与 `Session::read_tool_value` 大值 UTF-8 分片读取；`fact_read.rs` 对 `read_artifact` 第一道门与 `search_tools` 回执改用调用记录上的冻结来源（`frozen_sources`），并复用统一 `producerCallRef` 定位与延迟生产者复核，第一道门拒绝时原 `preparedRef` 零 I/O |
