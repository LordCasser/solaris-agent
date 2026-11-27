# `session/` — 单会话状态机、授权门与生命周期协调

`session/` 是单个 `Session` 的核心协调层：连接主体身份、通道定义、底层 `Journal` 与上层 `core/` 执行策略，负责输入幂等接纳、三态授权裁决、停止优先级、两阶段显式 `recover`、时间线分支 `rewind`、配置选择（`configure`）、显式 `rebind`、有界观察流（`watch`）以及各类只读表面查询。

## 架构位置与职责边界

本模块位于 [server/](../server/README.md) 之下、[core/](../core/README.md) 和 [storage/](../storage/README.md) 之上：

- **单一提交边界所有者**：会话内的所有持久化变更（输入接纳、模型请求冻结、`attempt` 登记与结果采用、工具派发与回执、阶段检查点推进、停止决定与分支切换）均通过本模块的同步提交入口写入 `Journal`。
- **结构化端口注入**：为保持 `core/` 不反向依赖 `session/`，本模块在启动 `interactive` 主轮、`workflow`/`loop` 阶段或受监督子对话时，将提交、完整模型 key 与工具的授权、选中 Provider 的凭证解析与活跃工具/Attempt 跟踪能力封装为结构化端口（`TurnContext`、`WorkflowPort`、`DelegationPort`）注入 `core/`。

`SessionHandle.compact({operationId, expectedHead})` 只对声明 `manualCompact` 的空闲 interactive 会话开放。同参重投读取当前回执，首次受理返回 `created: true`。新主轮按所在分支拾取已采用摘要与召回工具。

## 核心能力

1. **输入接纳、分支绑定与三态授权**：
   - `submit`、`steer`、`interruptAndSend` 与 `continueWorkflow` 首先按会话全局 `requestId` 查找已有记录：若命中幂等重提，核对当前 `read` 权限与原始输入材料来源后直接返回同一 `SubmissionHandle`。
   - 新的 interactive `followUp` 可另带宿主已认证的 `submitter`（`{namespace,id}` 两个非空字符串）。它只出现在该次 `submit` 授权描述的独立快照和同一批私有 input 记录上，不进入公开视图或模型材料，也不替换会话 `principal`。同 ID 重试在 `read` 回调前复制身份或暂存形状错误：读拒绝仍优先；读通过后，未带该字段保持原重读，形状非法返回 `400 invalid-submitter`，与首次绑定缺失或不同返回 `409 submitter-conflict` 且不改原输入。`steer` 与其他 channel 携带时返回 `unsupported-capability`。
   - 若为新 `requestId`，按“格式校验 → `submit` 三态授权门 → 分支/名额/队列容量校验 → 原子落盘”顺序执行。`authorityDecision` 将宿主回调返回值严格区分为 `true`（放行）、`false`（抛出 `403 forbidden`）与其余非布尔值（抛出 `503 authorization-unavailable` 或在执行侧写入 `blocked` 检查点）。
2. **取消、打断与停止优先级**：
   - `submit(..., {mode: 'interrupt', turnId})` 捕获主 answer 的精确 attempt。接纳批同时写入 `pending`、失效决定、计量及物理说明槽，随后取消该次传输。排空后与 steer 按输入接纳序同轮认领；整轮停止在认领前丢弃 pending，认领后保留共享终态。
   - `cancel` 与 `interruptAndSend` 在提交边界持久化停止决定（及队列 `discard`/`preserve` 策略），随后通过 `AbortSignal` 通知在途任务并在有限宽限期内等待本地收尾。停止决定一旦落盘，任何迟到的模型或工具结果均不再被采纳为成功。
3. **两阶段显式恢复（`recover`）**：
   - **第一阶段（无条件收尾）**：在检查 `execute` 权限前，先将崩溃遗留的未决单次生成/主轮请求与非幂等工具收敛为 `result-unknown`，将已有停止决定或已过期的工作分别收尾为 `cancelled` 或 `deadline`（`loop` 收尾时仅更新调度记录而不提前挂载定时器）。
   - 同轮打断另有可验证的续采位置。获准执行后，未认领者补结旧 attempt 并认领，已认领者只继续冻结。零 attempt 的请求以原引用首发；已登记而无结果者按 `result-unknown` 收尾。已存的有序工具候选从原响应恢复一次。
   - **第二阶段（实现与权限核验后续行）**：校验 `binding` 记录中的实现指纹，并以恢复时可能派发的冻结请求的完整模型 key 解析当前目录绑定、比对已记录的 `modelBindingHash`。已保存的摘要候选沿用采用流程，丢失的普通子轮沿用重启收尾。旧请求按原执行位置的 Provider 和冻结 wire 名核对。任一绑定不兼容均在解析凭证和派发前报 `409 implementation-incompatible`。通过绑定和当前 `execute` 权限检查后，恢复生成请求的 `blocked` 检查点、未完结的 `workflow`/`loop` 阶段、处于挂起等待或 `blocked` 的交互轮次、压缩后待续行的替换请求（`summaryResume`）以及 `loop` 定时器。
4. **Timeline 分支、安全点与 `whenIdle`**：
   - 管理 `safePoints` 分页查询、`whenIdle` 停稳等待与空闲边界的原子 `rewind` 分叉切换，并支持 `workflow` 在分叉后通过 `continueWorkflow` 显式续行。
   - 声明了 `background` 或项目 2 `toolScheduling` 的 interactive 会话持有唯一内存任务表 `Session.background`（默认配额 8；两者同时声明时名额仍取 `background.maxTasks`）。只声明 `toolScheduling` 也会建表。初始化早于 `InteractiveSession`，主对话与 delegation child 共用。`whenIdle` 仍只等已提交业务事实，不把后台占用或仍在运行的普通调度工作计入 `openWork`，也不把已交接的 ready 服务当成普通 tracked job。`rewind`、删除和 `rebind` 另读 `backgroundResourcesActive`：任务表里尚未退出的工作（含停止未确认，也含仍存活的服务）以及项目 2 里仍占 `activeToolCalls` 的普通调度调用会拒绝为 `rewind-busy` 或 `session-busy`。普通调度调用靠已持久的 `schedule.batchRef` 找到原请求的对话和 Turn；`status: 'backgrounded'` 是已交接服务，不占这道普通所有权。主驱动在新驱动尚未派发工具时调用 `waitForPriorScheduledTools`，等待该对话已接纳且未交接的普通物理工作（含复入同一 Turn 的遗留调用），实际退出唤醒，5 秒宽限后未确认则 `stop-unconfirmed`。`close` 首先封闭新启动并停止全部任务，与现有驱动以及项目 2 的普通物理退出并行等待，共用从关闭开始的 5 秒宽限；未确认退出在日志关闭后以 `stop-unconfirmed` 上报，确认前不把关闭当成成功。未启用项目 2 时，`activeToolCalls` 不改变这道关闭等待。宿主可在没有活跃轮时用 `listBackgroundTasks` / `cancelBackgroundTask` 读取和取消当前分支上可见的主对话任务，进行中的后续轮次本身不拒绝这两项；列表不含原始结果。授权回调返回后会再查关闭状态。
5. **配置选择、技能加载与只读观察表面**：
   - 在会话初始化时扫描并固定 `configuration.knowledge` 与 `discoverableSkills` 并集的 `SKILL.md` 快照（`skills.ts`）。两者重叠时只存一份正文。公开配置只有 id。`configure` 更新显式层，输入接纳时把当时的 knowledge 与 discoverable 选择一起冻进 `selection`。旧的 id→正文快照仍表示没有发现目录。
   - 提供 `view`、`findInput`/`listInputs`、`messages`、`activity`、`response(requestRef)`、`context(requestRef)`、`usage`、`toolFacts`/`readToolValue` 只读查询，以及具备 32 条通知 / 1 MiB 正文预算保护的 `watch` 实时观察流。

声明 `toolScheduling` 且档位为 `control`（省略 `mode` 同义）的 interactive 主对话在启动 Turn 驱动时装配本轮调度器和 `background_task` 控制工具，无业务工具时也提供控制入口。`overlap` 不挂载该控制工具，也不给业务工具追加调度字段；通道同时声明了 `background` 时才改挂项目 1 的 `background_task`。调度器沿会话当前路径读取原调用，用该版本的 prepared 参数和来源询问宿主读权。主驱动以原输入信号和期限等待旧驱动遗留的普通执行释放，沿同一提交边界记录调度事实，并在持久停止或终态处停止本轮调度。冷开后的显式恢复先收尾旧进程遗留的调度调用，已配对的回执沿用。显式 detach 的服务归 Session 资源管理。

启用异步工具调度时，`requestMaterial.ts` 只从每次冻结的 `historySource` 还原 `<tasks>` 与迟到结果的原调用、实际状态和交付正文。重放块按历史助手的 `responseRef` 验证来源和首次冻结版本。`history.ts`、`factRead.ts` 和 `recall.ts` 对公开历史、事实、摘要和召回复用原生产者的当前读权。排队 ACK 用该快照实际保存的参数和来源，后续派发与终态各自保留在其提交版本。`factRead.ts` 复核 ACK 回执时，从该调用所属原批请求已冻结的 v5 档位推出应采用的回执形式（`overlap` 为紧凑 `{"status":...}`，`control` 保留 `taskId` 与可选 `queue_id`），再用同一 `acknowledge()` 重建并逐字节比对，而不是把两种形式都当作合法。恢复可以撤销同一 Turn 未确认发送的屏障，原终态内容、来源和回执仍由各自的首次提交证明。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [public.ts](public.ts) | 定义对外公开的 `SessionHandle` 与 `SubmissionHandle` 只读接口及方法签名。宿主后台入口是 `listBackgroundTasks` 与 `cancelBackgroundTask` |
| [session.ts](session.ts) | 实现 `Session` 主类：协调四类通道入口、三态授权、提交守卫、`recover`、`cancel`、`close` 与公开只读方法。interactive 且通道声明 `background` 或 `toolScheduling` 时持有唯一 `BackgroundTasks`。`trackTool` 保留真实宿主工作的所有权直到其退出；`waitForPriorScheduledTools` 给主驱动挡住同对话已接纳的普通物理工作，复入同一 Turn 也不绕过。关闭时与任务表并行确认停止。应答发送前按冻结历史复核后台提示和调度材料的原工具读权 |
| [submission.ts](submission.ts) | 实现 `Submission` 句柄类：封装单条已接纳输入的状态投影与 `wait()` 异步等待 |
| [generation.ts](generation.ts) | 实现 `generation` 通道的单次请求冻结与技能投影估值、冻结绑定校验及派发前按完整模型 key 二次 `execute` 复核、`readOutput` 校验与终态提交 |
| [interactive.ts](interactive.ts) | 实现 `interactive` 会话的主对话初始化、`followUp`/`steer`/`interruptAndSend` 队列管理、主步边界钩子与 `TurnContext` 端口装配。主轮工具面不含 `end`，完成只走无工具的助手正文，不经 `readOutput`。工具授权把调用上的 `submitter` 交给 `toolDecision`，由后者再克隆后交给宿主；`historyRecords` 按冻结请求的 history 重新读取快照。启用后台实验时装配 `background_task` 与等待唤醒边界，完成门读取原调用的冻结来源，终态提示随请求提交后登记为已告知；原 Turn 的持久终态提交后才收尾它持有的后台任务 |
| [recall.ts](recall.ts)、[recallResume.ts](recallResume.ts) | 把系统 `recall` 绑定到发起调用的冻结 answer：固定 history 端点、同批 adoption、当前 read 与精读/词法检索，并在宿主冻结 `recall: {synthesis: true}` 且窗口/额度/期限可行时执行至多一次无工具 `purpose: 'recall'` 辅助采样（持久化全部候选定位含未引用项、采样后复核全部候选权限、格式拒绝或明确模型失败降级为 `unavailable` 且零自动重试）。`recallResume.ts` 负责显式恢复边界：已冻结无 attempt 在原期限/额度内完成首次派发，已保存候选或确定失败在原范围/预算/当前授权复核后同 callRef 零重采样配对一次，pending attempt 按保守结果未知收尾且零再采样。启用工具调度时，已中断的 `recall` 从原调用的派发和终态记录闭合，辅助请求的冻结或候选不另行触发续做 |
| [workflow.ts](workflow.ts) | 实现 `workflow` 会话的初始检查点提交、`advance` 循环驱动、`WorkflowPort` 装配与 `continueWorkflow` 显式续行 |
| [loop.ts](loop.ts) | 实现 `loop` 会话的首次接纳锚点初始化、内存定时器挂载、定时轮次生成、双粒度取消（`session` / `current-turn`）与恢复重算 |
| [timeline.ts](timeline.ts)、[timelineCommit.ts](timelineCommit.ts) | 实现时间线节点与安全点的提交封装、`safePoints` 分页与 `rewind` 原子分叉切换。`pending` 输入计入未结工作并挡住安全点；授权回调后的复核因此返回 `rewind-busy` 且不产生安全点。后台任务和项目 2 仍在运行的普通调度调用是否仍可能运行由 `backgroundResourcesActive` 另读，不进入 `openWork`；已交接服务的 `backgrounded` 调用本身不计入后者 |
| [branchAdmission.ts](branchAdmission.ts)、[branchControl.ts](branchControl.ts)、[branchView.ts](branchView.ts) | 实现输入接纳与取消操作时的当前分支捕获、`expectedBranchId` 校验与按分支隔离的视图投影 |
| [continuation.ts](continuation.ts) | 实现 `workflow` 在 `rewind` 后的显式续行准入校验与检查点克隆重绑 |
| [summaryResume.ts](summaryResume.ts) | 实现 `compact({operationId, expectedHead})` 的空闲准入、幂等回执和显式恢复。手动摘要与输入互斥，用排除打断槽后的原文与模型消息选择同一压缩范围，在当前授权下原子采用，保留原始 head 与安全点。冷开后的 `recover()` 优先复核已存候选，取消以 `operationId` 限定。按冻结请求的完整模型 key 核验路由并恢复中断的摘要或替换请求。旧请求的兼容核验以原执行位置的 Provider 为准。启用工具调度时，冷恢复在复核原分支、模型执行权、停止与期限后，由原主轮或子对话持久收束遗留调用。收束成功才捕获历史并续发冻结摘要，原串行屏障随其旧批次收尾 |
| [skills.ts](skills.ts) | 在会话创建时校验并读取技能目录下的 `SKILL.md`。只有 knowledge 时仍写 id→正文；声明了可发现条目时另冻元数据、正文和目录预算。缺文件或损坏的新快照直接失败，不回读部署目录 |
| [credential.ts](credential.ts) | 封装宿主 `resolveCredential` 回调调用、校验非空凭证字符串并将异常映射为 `503 invalid-credential` |
| [attempts.ts](attempts.ts) | 管理会话内活跃 `AttemptObservation` 句柄集合、流式预览绑定与响应存储失败（`storage-failed`）时的降级收尾 |
| [input.ts](input.ts)、[inputs.ts](inputs.ts)、[inputList.ts](inputList.ts) | 定义请求 id、内容与可信 `submitter` 的接纳形状，以及 `findInput` / `listInputs` 的分支可见性过滤、版本固定与材料来源授权 |
| [history.ts](history.ts)、[requestMaterial.ts](requestMaterial.ts) | 实现对话历史的同版本快照捕获、冻结请求原始消息与压缩摘要的来源回溯及 `read` 权限复核。摘要还原按冻结请求的 `summaryMaterialVersion` 选择材料投影，缺省版本沿用未过滤规则。历史读取同时复核已披露技能目录助手回复依赖的 `catalogSkills` 来源；成功的合成 `recall` 在历史和事实读取时按 `recallRequestRef` 复核全部候选；已消费内部消息的 `producers` 按当前具体资源读权复核。成功的 `read_artifact` 页按 `producerCallRef` 在所选路径的本地调用或读页前同树已消费交接中定位原生产者，再复核页参数与原工具 prepared。后台领取及状态回执的 `backgroundOriginRefs` 与冻结请求提示的 `taskId` 进一步定位原对话的背景交接，以每个原工具的冻结参数、来源独立复核当前读权。主轮在已配对的交接读页或收件边界冷开后可显式恢复续读；`p1` 页缺少或对不上生产者是 `corrupt-session`，无该字段的裸摘要仍走 `ownedRefs` |
| [progress.ts](progress.ts)、[status.ts](status.ts)、[idle.ts](idle.ts) | 实现 `workflow` 同步 `progress(checkpoint)` 求值、会话状态派生与 `whenIdle` 停稳判据 |
| [activity.ts](activity.ts)、[watch.ts](watch.ts) | 实现会话/对话 `activity` 快照查询，以及输入范围和会话范围的有界 `watch` 异步迭代器（含 32 条 / 1 MiB 慢观察者断开）。模型 delta 只发给 `status === 'included'` 且 attempt 未被 `interrupt:<requestRef>:<attempt>` 失效的输入；公开消息流从同一物理下标投影打断说明 |
| [response.ts](response.ts)、[context.ts](context.ts)、[usage.ts](usage.ts) | 实现 `session.response(requestRef)`、`session.context(requestRef)` 预算快照与 `session.usage(query)` 的授权与只读投影 |
| [facts.ts](facts.ts)、[factRead.ts](factRead.ts)、[toolValue.ts](toolValue.ts) | 实现 `session.toolFacts` 与 `session.readToolValue` 的归属校验、来源授权与分页/字节切片读取。普通调用按会话日志里的工具声明及该调用冻结的已披露 `skill:` 来源复核；成功的 `read_artifact` 页及 `search_tools`/`search_skills`/`load_skill` 回执用调用记录上冻结的来源。页的第二道门对实际产出调用沿用同一来源。后台材料在该门之后继续检查各原工具精确的冻结参数与来源，跨 Turn 领取与已存附件复用同一个 `FactRead` 依赖遍历。原 answer 同时冻结后台实验与系统召回 Schema 时，召回事实及值还会按原采用范围复核精读目标或完整词法扫描窗口，包括未命中的材料 |
