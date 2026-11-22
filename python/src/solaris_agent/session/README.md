# `session/` — 单会话状态机、授权门与生命周期协调

`session/` 是单个 `Session` 的核心协调层：连接主体身份、通道绑定、底层 `Journal` 与上层 `core/` 执行策略，负责输入幂等接纳、三态授权裁决、停止优先级、两阶段显式 `recover`、时间线分支 `rewind`、配置选择（`configure`）、显式 `rebind`、有界观察流（`watch`）以及各类只读表面查询。

## 架构位置与职责边界

本模块位于 [server/](../server/README.md) 之下、[core/](../core/README.md) 和 [storage/](../storage/README.md) 之上：

- **无 `await` 同步提交段**：在单 `asyncio` 事件循环中，会话内的所有持久化变更均通过 `Session._append` 在不含 `await` 的同步片段内完成校验、时间线节点装饰（`commit.decorate_timeline`）、`Journal.append` 落盘与内存镜像更新。所有宿主回调与网络流等待均在提交片段之外执行。
- **公开接口与内部方法隔离**：`Session`、`Submission` 与 `WorkflowContext` 的公开方法严格对齐 SDK 契约，仅供内部执行器与协调子模块调用的提交、收尾与状态访问入口统一采用单下划线前缀（如 `_append`、`_apply_batch`、`_fail_input`、`_commit_workflow`），防止外部调用方绕过权限门或停止守卫。模型尝试前的 `execute` 带所选完整 key；`recover`、工具派发和阶段提交仍不带模型。

## 核心能力

1. **统一输入接纳、分支绑定与三态授权（`admission.py`、`steer.py`、`continuation.py`）**：
   - `submit`、`steer`、`interrupt_and_send` 与 `continue_workflow` 先按会话全局 `requestId` 查找已有记录：若命中幂等重提，核对当前 `read` 权限与原始输入材料来源后直接返回同一 `Submission`。
   - 若为新 `requestId`，按“格式校验 → `submit` 三态授权门（`True` 放行、`False` 抛 `403 forbidden`、其余抛 `503 authorization-unavailable`）→ 分支/名额/队列容量校验 → 原子落盘并冻结当前配置 `selection`”顺序执行。
   - 仅 interactive 的新 `followUp` 可另带宿主已认证的 `submitter`（恰好 `{namespace, id}` 两个非空字符串）。新 ID 在既有 `requestId`/`content` 校验之后才检查该形状，再拒绝其他模式或 channel（`unsupported-capability`），然后 `submit` 授权附带独立快照且 `principal` 不变；私有 input 在同一批落盘。同 ID 重试（含接纳过程中的重入）先复制观察到的声明，当前 `read` 成功后才返回 `invalid-submitter`（400）或与首次绑定比较；缺失或不一致为 `submitter-conflict`（409），不改写、不再执行。未带该字段时重读语义不变。该字段不进入公开视图或模型材料。参考 HTTP 正文仍只白名单既有字段。无此字段的旧记录照常可读、可恢复。
2. **取消、打断与停止优先级（`stop.py`、`interactive.py`、[interrupt.py](interrupt.py)）**：
   - `submit(mode="interrupt", turn_id=...)` 捕获主轮在本进程已开始的具体采样。接纳批保存 pending 输入、失效决定、物理说明槽和已观测用量。原采样单独取消、有界排空后记 `cancelled`。下一主步先消费子来信，再按接纳顺序认领打断与 steer。整轮停止在认领前将打断输入丢弃，认领后由同轮输入共享终态。
   - `interrupt.py` 校验输入、说明槽和失效决定属于同一批，在显式恢复获授权后按原卷证据继续。已冻结且零 attempt 的请求沿用原身份，已登记且结果未明的续采以 `result-unknown` 收尾；成功批的工具候选按原序交给正常工具执行入口。
   - `cancel` 与 `interrupt_and_send` 在提交边界原子写入 `stop` 记录、目标 `Turn`/输入取消终态、未配对工具调用停止回执以及未完结子对话级联取消，并按 `queue`（`discard` 或 `preserve`）处置排队中的 `followUp`（未认领的 `steer` 自动退回 `next-turn` 队列），随后取消在途异步任务并在有限宽限期内等待结算。
3. **两阶段显式恢复（`session.py`）**：
   - `session.recover()` 先收尾已保存的停止决定、已过期的工作，以及崩溃留下的未决单次生成、主轮请求和非幂等工具，无法确定结果时以 `result-unknown` 结算。随后核对 `binding` 实现指纹和待续行请求上已保存的私有 `modelBindingHash`。不兼容时同步抛出 `409 implementation-incompatible`，在读取凭证或派发前结束恢复。通过校验及当前 `execute` 授权后，才恢复未完结的 `workflow`/`loop` 阶段、挂起在 `observe(wait=true)` 或 `blocked` 上的轮次、已完整提交显式收件或读页的交互主轮、中断的压缩摘要、已采用的替换请求或 `loop` 定时器。打开会话和历史读取可独立于请求绑定校验进行。
4. **Timeline 分支、安全点与 `when_idle`（`branches.py`、`branch_control.py`、`idle.py`）**：
   - 提供 `safe_points` 分页查询、`when_idle` 停稳等待、空闲边界的原子 `rewind` 分叉切换以及 `workflow` 分叉后的 `continue_workflow` 显式续行。`pending` 打断输入计入未结工作。授权回调返回后，新操作若仍在同一分支且存在未结工作，先报 `rewind-busy`，`stale-branch` 只留给真正换分支或没有未结工作的 head 漂移；已有回执的幂等重放不变。`pending` 与 `queued` 一样不生成安全点。
5. **配置选择、技能加载与只读观察表面**：
   - 管理会话创建时的 `configuration.knowledge` 与 `discoverableSkills` 两者并集的技能文件快照读取（`skills.py`）、`configure` 显式配置层更新（`selection.py`）。发现声明另冻元数据与目录预算；GET/PUT 只投影当前 `read` 明确放行的发现 ID,拒绝与未知 ID 同一授权结果,不可确认即零部分视图。
   - 提供 `view`、`find_input`/`list_inputs`、`messages`、`activity`、`response`、`context`、`usage`、`tool_facts`/`read_tool_value` 只读查询，以及具备 32 条通知 / 1 MiB 正文预算保护的 `watch` 异步生成器观察流（`watch.py`）。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [`__init__.py`](__init__.py) | 子包入口，重导出 `Session` 与 `Submission` |
| [session.py](session.py) | 实现 `Session` 主类：协调初始化与冷重放恢复、两阶段 `recover`、三态授权、提交入口 `_append`、`close` 与公开只读/控制接口 |
| [submission.py](submission.py) | 实现 `Submission` 句柄类：封装单条已接纳输入的状态投影与 `await submission.wait()` 异步等待 |
| [admission.py](admission.py)、[steer.py](steer.py)、[continuation.py](continuation.py) | 实现普通 `submit`、`steer` 同轮补充与 `workflow` `continue_workflow` 显式续行的前置授权、分支校验与批次落盘 |
| [stop.py](stop.py) | 实现 `cancel` 与 `interrupt_and_send` 的停止目标解析、参数规范化、停止批次提交与在途任务有界等待 |
| [interactive.py](interactive.py) | 实现 `interactive` 会话的主对话初始化、`followUp`/`steer` 队列晋升（`resume_queue`）、主步边界认领与 `Turn` 终态闭合。`followUp` 在 staging 时钟回调之后若发现空闲槽已被另一输入占用，则丢掉候选 turn 与用户消息、保留原接纳时间并改为 queued。主轮 plain 完成在来源检查返回后，无论是否判到消息，都先重读同一 live turn、closing、已持久停止和真实期限再写成功终态；有期限时时钟样本先于这次重读，回调里落下的停止不会被之前的 completed 候选覆盖。回调新接纳的 steer 在成功提交前再认领，其后仍成功的候选才检查可投递或尚未判定的消息，以及原来的拒绝或不可用错误 |
| [workflow.py](workflow.py) | 实现 `workflow` 会话的初始检查点提交、阶段保存、未完结调查与子对话级联闭合（`stage_closures`） |
| [loop.py](loop.py) | 实现 `loop` 会话的首次接纳锚点、事件循环定时器挂载、到点轮次生成、双粒度取消与恢复重算 |
| [commit.py](commit.py)、[branches.py](branches.py)、[branch_control.py](branch_control.py)、[branch_view.py](branch_view.py) | 实现业务批次的时间线节点/安全点自动装饰（`decorate_timeline`）、`safe_points` 分页、`rewind` 原子分叉与分支可见性解析 |
| [selection.py](selection.py)、[skills.py](skills.py) | 实现 `configuration` 读取、`configure` 显式层替换、输入接纳时 `selection` 冻结（含 `discoverableSkills` 两份选择）以及本地 `SKILL.md` 快照读取。快照保存必备 `knowledge` 与发现条目的并集正文；发现声明另写版本化目录（元数据 + `catalogBudgetTokens`）。旧 id→正文快照仍读作未启用发现，损坏的新目录按 `corrupt-session` 处理且不回读部署目录 |
| [history.py](history.py)、[request_material.py](request_material.py) | 实现分支对话历史同版本快照捕获、消息分页游标编解码以及冻结请求/压缩摘要的原始材料来源回溯授权。公开消息页保留打断说明的物理槽；模型上下文在 original↔wire 配对前丢掉该槽，授权遍历也不把它当来源。快照序号包含落在该路径上的手动压缩批次：末节点属于操作分支，或后继节点由该分支创建；节点自身的创建分支不是所有者。手动摘要没有业务来源请求，材料回溯按 `compaction-op` 与冻结区间核对。历史读取同时复核已披露技能目录助手回复依赖的 `catalogSkills` 来源；成功的 `read_artifact` 页按 `producerCallRef` 在所选路径定位生产者，跨对话时核对读页调用前已消费的同树交接，再以原生产者身份复核具体 prepared 资源。普通内部消息也会按冻结谱系复核具体资源；`p1` 页缺少或对不上生产者是 `corrupt-session`，无该字段的裸摘要仍走 `owned_refs`。摘要按请求上的 `summaryMaterialVersion` 重建：缺省精确重放未过滤正文，1 去掉系统 `recall` 对，其他值或与正文不一致都是 `corrupt-session`。历史读取成功的 `recall` 时，会按该回执保存的候选闭包复核每一条候选的当前读权，包括未引用的候选 |
| [recall.py](recall.py) | 把一次系统 `recall` 绑到发起它的冻结 answer：按该请求的历史上界选定唯一已采用范围，复核会话读权和每条材料的当前读权，再交给 [core/recall/](../core/recall/README.md)。启用合成时，无候选、未知窗口或额度只够下一主回答则 `skipped` 且不冻结请求；否则至多一次 `purpose=recall`，出向去掉 `recallFor`。替换请求用 `replaces` 定位同批 adoption。引用不授权 |
| [recall_resume.py](recall_resume.py) | 显式恢复中断的辅助合成。未过派发点与 pending attempt 沿原结算零再采样；已冻结无 attempt 补完首次派发；已保存候选或确定失败则按原候选重验后配对一次；已配对回执只重读 |
| [manual.py](manual.py) | 空闲手动压缩。`compact` 在同步段验收并追加 `compaction-op`；未完成操作计入 `open_work`，摘要由单独驱动任务采样，采用批次不装饰时间线节点，因此不移动 `branch.head` |
| [inputs.py](inputs.py)、[input_list.py](input_list.py) | 实现 `find_input` 与 `list_inputs` 的固定版本捕获、分支过滤与原始材料来源 `read` 权限复核 |
| [progress.py](progress.py)、[status.py](status.py)、[idle.py](idle.py) | 实现 `workflow` 同步 `progress(checkpoint)` 求值、会话状态派生与 `when_idle` 停稳等待 |
| [response.py](response.py)、[context.py](context.py)、[usage.py](usage.py) | 实现 `Session.response`、`Session.context` 预算快照与 `Session.usage` 多范围统计的授权与只读投影 |
| [activity.py](activity.py)、[watch.py](watch.py) | 实现 `Session.activity` 快照查询与 `Session.watch` 有界观察流（含 32 条 / 1 MiB 慢观察者断开与流式预览）。输入 delta 只发给已纳入主轮且 attempt 未失效的输入；打断说明按 system 槽投递一次；失效决定出现后丢弃已排队的旧预览 |
| [facts.py](facts.py)、[fact_read.py](fact_read.py)、[tool_value.py](tool_value.py) | 实现 `Session.tool_facts` 分页与 `Session.read_tool_value` 大值 UTF-8 字符边界切片读取。`read_artifact` 的第一道 `read` 使用页记录上冻结的原产出 sources，而不是按工具名查到的空系统授权；`search_tools`/`search_skills`/`load_skill` 回执同理使用调用记录上冻结的交付项来源集合；普通调用同步合并该调用冻结的已披露 `skill:` 来源。生产者定位与历史读取相同 |
