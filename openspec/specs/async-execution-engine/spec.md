# async-execution-engine Specification

共同 Schema：`async-execution-engine@1.2.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.zh-CN.md#版本与兼容性)。

## Purpose

定义 11 相位异步 `ReActLoop` 状态机、`BoundaryCommit` 单一写入漏斗、唯一五车道自动重叠 `ToolScheduler`、`PairReceipts`/`CompletionGate` 收口门控与面向任意 `Conversation` 的正交 `Directive = Control × BehaviorSet` 事务引擎。

## Requirements

### Requirement: 11 相位 ReActLoop 与 BoundaryCommit 单一状态漏斗
每个活跃 `Conversation` 的推理驱动器（`ReActLoop`）SHALL 按显式定义的 11 个命名相位演进：`Idle`、`BoundaryCommit`、`BlockingCompact`、`Sampling`、`BatchAdmit`、`Coalescing`、`SuspendedWait`、`PairReceipts`、`CompletionGate`、`Paused` 与 `Closed`。

`BoundaryCommit` SHALL 作为跨步状态变更汇入对话历史的唯一串行提交边界：
1. 在 `Sampling`、工具并发执行或挂起等待期间到达的宿主 `steer` 指令、待交付 `stagedEvents`、可吸收 `inbox`、迟到后台工具终态与已结案未见 `delegation_settled`，MUST 先驻留待交付缓冲，SHALL NOT 原地回改或插入已冻结的历史消息前缀；
2. 每次进入 `BoundaryCommit` 时，运行时按固定确定性顺序原子落盘已认领的 `Directive`（含 `activeBinding` 更新与新增用户消息）、**在叠加完既有持久化排队 `steer`/`interrupt` 增量后立即对结果绑定执行服务器 `bindingFallback` 策略解析（若存在因配置变更失效的持久化 `(model, effort)`，原子落盘回落绑定、同步对账 `BINDING_KEY` 并在提交后发射携带 `fallbackReason` 的 `conversation_binding` 事件；策略为 `'strict'` 或回调返回 `{ action: 'reject' }` 时以 `409 implementation-incompatible` 终止，回调非法报 `400 invalid-fallback-binding`）**、`stagedEvents`、`conversation_inbox_delivery`、迟到 `tool_scheduling_results` 与归属当前活跃轮次 `(conversationId, activeTurnId)` 的未见已结案 `delegation_settled`（全数以原生 `role: 'event'` 记录落盘，同步将对应 `delegation:<callRef>.deliveredToDelegator` 置 `true`）；当本步无新增输入、无迟到结果、无新运行事件且无在途任务状态跃迁时，SHALL NOT 注入空动态状态消息（零变动零注入）；
3. **同轮工具循环中途实际换路由的单次 `route_handoff` 边界**：在活跃轮次 `BoundaryCommit` 完成指令、回落绑定、事件、收件箱与调度回执合并、**且确认未进入 `Paused`（在暂停/配额检查之后）**、即将进入下一步 `Sampling` 前（即使本步无新 `steer`/`inbox`，例如 `paused` 态经 `configure` 换模型后恢复或 `bindingFallback` 将失效模型回落至新默认模型），若同时满足：① 当前有效上下文窗口的最后一条持久消息为 `role: 'tool'` 回执（天然保证一旦已有新 `user`、`role: 'event'` 或压缩锚点时绝不重复插入）；② 仅沿尾部连续 `role: 'tool'` 消息回溯其直接归属的 `assistant(toolCalls)` 消息（不跨越 `user`、`role: 'event'` 或压缩锚点），且与当前生效目标发生**实际路由变化**（`lastAsst.model !== activeModelKey`，或两者均具非空 `modelBindingHash` 且不等；**仅变更 `effort` 或 `maxOutputTokens` 绝不触发**），运行时 MUST 在同一事务中原子追加恰好一条原生 `role: 'event'`（`event: 'route_handoff'`）记录（线层经 `llm/projection` 投影为 `user` 上下文块），以在严格思考模式上游安全闭合旧路由工具往返；
4. 当单次模型尝试在 `Sampling` 相位（以及 `compaction` / `sideband` / `probe` / `recall` 辅助采样）因可重试模型错误失败时，受控退避重试循环 MUST 在同一冻结 `request:<requestRef>` 内原地执行（不引入第 12 相位），依次创建递增编号的 `attempt:<requestRef>:1, 2, ...`，并在采样与退避睡眠期间严格按 `cancel > interrupt > turnDurationMs > stream-idle-timeout` 优先级保持 `0ms` 即时抢占响应；
5. **三语言统一上游 `context-overflow` 单次阻塞压缩恢复闭环**：在主轮次 `Sampling` 收到上游 `ModelError('context-overflow')` 且满足前置条件（本步尚未执行过溢出重试、目标 `Profile.context.compaction` 已启用、`modelCalls < maxTurnModelCalls`、且若配置 `turnDurationMs` 则剩余时长 `> 0`）时，三语言运行时 MUST 在提交该次失败 `attempt` 后进入至多一次 `BlockingCompact` 恢复尝试（严密包裹异常处理，确保压缩自身失败或被取消绝不掩盖原始 `context-overflow` 错误；等待 `turnDurationMs` 截止计时器时 MUST 采用显式 `deadlineFired` 标志与提前唤醒重设机制，杜绝定时器提前触发引发的虚假超期竞态）；`BlockingCompact` 返回后 MUST **先**按 `cancel > interrupt > turnDurationMs` 判定抢占，未被抢占且实际提交了有净缩减的新 `CompactionView`（`compacted === true`）时，在当前逻辑步内重装更小载荷并**创建全新冻结 `request:<newRef>`（`attempt:<newRef>:1`）重发一次**（消耗 `maxTurnModelCalls` 但**绝不重复扣减 `maxTurnSteps`**）；否则立即以原始 `context-overflow` 结束该步。

#### Scenario: 采样期间后台慢工具完成不污染当前在途前缀并在下一步 BoundaryCommit 交付
- **WHEN** 第 2 轮模型正在 `Sampling` 流式输出时，第 1 轮转入后台的慢查询完成并返回结果
- **THEN** 第 2 轮流式采样不受干扰直至当前批次闭合，该慢查询终态在随后进入第 3 轮前的 `BoundaryCommit` 相位一次性原子追加为原生 `role: 'event'`（`event: 'tool_scheduling_results'`）记录交付（三语言统一，不再动态插 `role: 'system'`/`role: 'user'`）

#### Scenario: 同 Turn 工具循环中途实际切换模型路由注入单次 route_handoff 而纯 effort 切换不注入
- **WHEN** 用例 A：对话在模型 `m1` 上完成一轮工具调用后，通过 `configure` / `steer` 在安全边界切换至 `m2`（或同键但 `modelBindingHash` 变化的新网关）并继续同轮采样；用例 B：同一场景仅将 `effort` 由 `high` 改为 `low`
- **THEN** 用例 A 在 `BoundaryCommit` 原子追加恰好一条原生 `role: 'event'` `route_handoff` 记录并投影为线层 `<runtime_event name="route_handoff">` `user` 上下文块（不重复追加）；用例 B 不产生任何 `route_handoff` 记录

#### Scenario: 三语言主采样收到上游 context-overflow 自动触发单次阻塞压缩并在有净缩减时重试成功
- **WHEN** 启用了 `Profile.context.compaction` 的对话在主采样时估算未达阻塞水位但上游仍返回 `context-overflow`（覆盖 TS、Python、Rust）；另测 `BlockingCompact` 自身失败或无净缩减场景
- **THEN** 前者提交失败 `attempt` 后自动触发一次 `BlockingCompact` 并在成功缩减上下文后重发一次完成本步；后者不掩盖原始 `context-overflow` 错误且不无限循环重试

#### Scenario: Sampling 退避等待期间收到 interrupt 或 cancel 立即 0ms 抢占退出
- **WHEN** 模型在 `attempt:1` 遇到 `transport` 失败并进入 `5,000 ms` 退避睡眠，10ms 后宿主提交 `interrupt` 或 `cancel`
- **THEN** 退避睡眠立即中止（不等待剩余退避窗口），不创建幽灵 `attempt:2` 且不泄漏 `maxTurnModelCalls` 额度：`interrupt` 直接重入 `BoundaryCommit`，`cancel` 立即按取消策略收尾

### Requirement: 单一自动重叠调度模型与五车道正交分流
`Profile.toolScheduling` SHALL 采用无多档位分叉的单一自动重叠调度模型，仅通过 `maxConcurrentTools`（缺省 `1`）与 `serialTools` 声明并发上限与互斥约束：
- 运行时 SHALL NOT 向领域业务工具或远端 MCP 工具的 JSON Schema 附加 `queue_id` 或 `force_serial` 等调度字段，宿主业务工具可自由定义任意同名业务属性；
- 后台任务控制工具 `background_task`（`status | wait | cancel | detach`）SHALL 仅在对话启用长驻后台任务或装配 `kind: 'service'` 常驻工具时同源按需挂载；未开启后台驻留能力的普通对话 SHALL NOT 挂载 `background_task`。

在 `BatchAdmit` 相位，所有获准工具调用 SHALL 统一按职责分流至五条车道：
1. `ImmediateControl`：无外部长阻塞的内置协同与控制调用，零池槽位占用并当步结算真实终态；
2. `SuspendWait`：显式挂起等待调用，MUST 在 `BatchAdmit` 同步帧立即获取等待租约、SHALL NOT 占用 `ConcurrentPool` 槽位、SHALL NOT 生成 `queued` 或 `running` 占位回执，并在同批可运行项启动后使对话进入零模型采样的 `SuspendedWait` 相位；
3. `ConcurrentPool`：普通业务工具，受 `maxConcurrentTools` 并发槽位约束，采用空闲槽自动滚动补位与完成驱动自适应合并窗口（整批终结或**中断性外部输入边界** `hasInterruptiveBoundary() || wakeableInbox` `0ms` 唤醒；纯配置 `steer` 或 `conversations.configure()` SHALL NOT 提前打断正在等待中的工具合并窗口或催生伪 `"running"` ACK，而是顺延至当前批次自然闭合后的下一个 `BoundaryCommit` 生效；全慢在途零定时器驻留；成功微批静默/上限聚拢与多波补位顺延；局部快失败宽限）；
4. `ExclusiveSerial`：列于 `serialTools` 的领域工具及 `read_artifact`、`recall_context`，等待前置在途池工作排空后独占执行；
5. `ExclusiveTerminal`：独占批次的轮次契约交付工具 `submit_turn_output`，与同批其他工具混排时整批以 `invalid-batch` 拒绝。

#### Scenario: 普通异步重叠对话保持业务工具 Schema 纯净且零控制工具税
- **WHEN** 对话启用 `toolScheduling`（`maxConcurrentTools = 8`）且仅装配普通只读/读写业务工具（无长驻 `background` 或 `service` 工具），在执行 1 个 80ms 的普通业务工具（尚未超时合并窗口）期间宿主调用 `conversations.configure(cid, { model: 'p/m2', effort: 'low' })` 或纯配置 `steer([model, effort])`
- **THEN** 出站请求 `tools` 列表不包含 `background_task`，所有业务工具参数 Schema 不含 `queue_id` 或 `force_serial`；在途工具合并等待不被纯配置 `steer` 提前打断、不向模型吐出伪 `"running"` ACK，待该工具自然完成后配对真实结果并在下一 `BoundaryCommit` 原子生效 `'p/m2'` 与 `'low'`，快慢混合调用自动并发重叠并经 `tool_scheduling_results` 交付迟到结果

#### Scenario: 装配常驻 service 工具时按需挂载 background_task 并支持 SuspendWait 挂起
- **WHEN** `maxConcurrentTools = 2` 且对话装配了后台驻留能力，当前已有 2 个慢业务工具占满 `ConcurrentPool`，模型调用 `background_task({ action: 'wait', taskIds })`
- **THEN** 该 `wait` 调用走 `SuspendWait` 车道立即注册等待而不因池满排队为 `queued`，挂起期间模型新增请求数为 `0`，待目标任务终结后一次性写入真实终态 `role: 'tool'` 回执

### Requirement: 唯一原序回执配对与 CompletionGate 迟到失败即时抢占
在 `PairReceipts` 相位，运行时 SHALL 按模型原始 `tool_calls` 声明顺序为每个调用持久写入唯一一条 `role: 'tool'` 回执（已终结项写入终态结果或产物摘要，仍在后台排队/运行项写入极简 `{"status":"queued"}` / `{"status":"running"}` 受理回执）；后续迟到终态仅更新 `call:<callRef>` 并经 `BoundaryCommit` 原生 `tool_scheduling_results` 事件投递，SHALL NOT 产生第二条同 `tool_call_id` 的 `role: 'tool'` 消息。

当模型给出最终回复或通过 `submit_turn_output` 候选进入 `CompletionGate` 时：
- **Step ①（在途后台工具排空）**：若当前轮次仍有未收敛的排队/运行任务（显式跨轮 `detach` 的服务除外），运行时 SHALL 零采样等待其全部排空；等待期间一旦任意后台任务报错失败，运行时 MUST 立即作废当前完成候选（不再等待其余在途慢任务完成）并回流 `BoundaryCommit -> Sampling`；若全部排空后存在模型尚未见过的迟到工具结果，同样回流 `BoundaryCommit`（附带单次 `<tasks view="settled"/>` 标记）由模型重新决策；
- **Step ②（本轮未结案正式委派排空，进门与每次唤醒共用唯一四级判定序）**：运行时 SHALL **仅检查归属本对话当前活跃轮次 `(conversationId, currentTurnId)` 的 `delegation:*` 记录**（绝不扫描对话树下非本轮委派的活跃子对话）：
  1. 若存在未见**异常/暂停**已结案委派（`status ∈ { 'failed', 'cancelled', 'closed', 'paused' } && !deliveredToDelegator && !observedByDelegator`，POSIX `WUNTRACED` / OTP `DOWN`），立即抢占返回 `BoundaryCommit`（作废 `pendingReplyCandidate` 与 `acceptedContractOutput`）交付其 `delegation_settled`；
  2. 否则若存在未结案委派（`status ∈ { 'queued', 'running' }`），三语言 MUST 统一进入/保持 `SuspendedWait`（调用 `enterSuspendPhase()`、置位 `inDelegationGateWait` 并双向发出 `stateChange` 通知；正常 `completed` 的兄弟委派绝不提前抢占其余仍在运行的委派），在全部未结案委派均满足严格非空传递 HITL 阻塞谓词期间按 POSIX `SIGTTIN` 冻结本轮 `turnDurationMs` 活跃计时时钟（1:1 配对保障），并按 `cancel > interruptive externalBoundary > stateChange > turnDurationMs`（超期三语言统一报 `408 turn-duration-exceeded`）零轮询等待；
  3. 否则（本轮全部委派均已结案）若存在任意未见已结案委派（`!deliveredToDelegator && !observedByDelegator`），返回 `BoundaryCommit`（作废旧候选）单批整合交付全部正常完成的 `delegation_settled`；
  4. 否则（无未结案且全部已见）直通 Step ③（零额外采样）；
- **Step ③（完成模式、黑板与宿主结算裁决）**：
  - 在 `mode: 'strict'` 下模型未调用 `submit_turn_output` 时，在剩余单轮预算内写入原生 `role: 'event'`（`event: 'strict_mode_nudge'`）并回流 `BoundaryCommit -> Sampling`；
  - 若对话开启了任务黑板（`TaskBoard`）且 `requireCleanOnSettle !== false`，当黑板仍存在 `status: 'in_progress'` 的未收口悬空事务（且本轮尚未对该黑板修订版提醒过）时，`CompletionGate` MUST 自动注入一条原生 `role: 'event'`（`event: 'task_board_settle_reminder'`，`meta: { rev }`）并回流 `BoundaryCommit -> Sampling`；
  - 若对话生效了宿主结算裁决策略（来自 `activeBinding.settlePreset` 选中的 `settlePresets` 项或默认 `onBeforeSettle`），`CompletionGate` SHALL 传入只读 `TurnSettleContext`（含候选产出、`bounceCount`、`conversationMetadata`、`taskBoard` 快照及零污染 `probe()` 入口）执行裁决：返回 `settle` 时原子完成本轮；返回 `continue(feedback)` 且 `bounceCount < maxSettleBounces` 时写入三语言统一 JSON 格式的原生 `role: 'event'`（`event: 'completion_settle_feedback'`，`content: JSON.stringify({ action: 'continue', feedback, bounceCount, maxBounces, preset? })`）记录并留在当前 `Turn` 内无缝回流 `BoundaryCommit -> Sampling`（**严禁伪造 `role: 'user'`，严禁提前落入 `Idle` 或误唤醒正在 `conversation_observe(wait=true)` 等待本对话的观察者**）；返回 `pause` 时安全转入 `Paused`。

#### Scenario: 后台慢工具在模型拟结束轮次时失败触发 CompletionGate 即时抢占重采
- **WHEN** 模型在 2 个后台任务仍在运行时先行输出“操作已提交”进入 `CompletionGate`，随后其中 1 个后台任务率先报错失败而另 1 个仍在运行
- **THEN** `CompletionGate` 立即拦截本轮结束并将失败回执通过 `BoundaryCommit` 交付给模型重新采样，无需干等另一个慢任务超时结束

#### Scenario: 子对话在 onBeforeSettle 返回 continue 续跑期间绝不误唤醒父对话 conversation_observe
- **WHEN** 父对话调用 `conversation_observe({ conversationIds: ['worker'], wait: true })` 挂起等待，而子对话 `worker` 在首次拟结束时被其 `onBeforeSettle` 以 `{ action: 'continue', feedback: '补充验证' }` 打回继续第二波工具调用直至最终 `{ action: 'settle' }`
- **THEN** `worker` 在被打回续跑期间始终维持 `'active'`，父对话 `conversation_observe` 不会在半途被提前唤醒，仅在 `worker` 最终通过 `settle` 后一次性获得完整终态结果

### Requirement: 面向任意 Conversation 的正交 Directive 事务引擎
SDK SHALL 提供面向 `ConversationRegistry` 内任意 `conversationId` 的统一指令提交接口 `directive(input)`，将控制切入边界 `Control`（`followUp | steer | interrupt | cancel`）与无序正交行为集 `BehaviorSet`（`message`［支持纯文本或多模态图文内容块数组］、`model`、`effort`、`maxOutputTokens`、`instructions`、`tools`、`allowAskUser`、`settlePolicy`、`skills`、`timeout`）组合，并通过 `requestId` 保证幂等。（若宿主需在 `paused` 态静默修改 `model`/`effort`/`maxOutputTokens` 而不唤醒对话，请使用专用正交原语 `conversations.configure()` / `handle.configure()`；既有 `directive()` 在 `paused` 态恢复轮次的语义保持不变，但在 `paused(quota_paused)` 且确认下界仍 `>= effectiveMaxSessionTokens` 时，除 `cancel` 与空 `interrupt([])` 外任何唤醒性 `directive()` 均在联合预检零副作用返回 **`429 session-token-quota-reached { limit, actual }`**。）

三语言 SHALL 统一冻结单目标恢复 `session.resume(conversationId?)` / `conv.resume()` 与整会话恢复 `session.resumeAll()` / `session.resume_all()` 的目标选择、配额预检与返回值：
- **`session.resume(conversationId?)`（缺省仅作用于前台对话；Python 支持位置或关键字参数）与 `conv.resume()`**：
  - 前置校验会话已打开且 `ensureCompatible()` 通过；省略 `conversationId` 时三语言统一作用于当前 `foregroundConversationId`（后台专家处于 `paused` 而前台为 `idle` 且无待排空工作时，无参 `session.resume()` MUST 仅检视前台并以 `409 not-paused` 拒绝，绝不静默唤醒后台对话）；
  - 统一返回结构化回执（仅承诺已启动对应动作，不等待整轮执行结束）：恢复暂停轮返回 **`{ conversationId, turnId, status: "resumed" }`**；开始排空 `idle` 对话已接纳排队 `pending-directive` 或无挂起 `ask_user` 的 `wake: "always"` 收件箱返回 **`{ conversationId, status: "draining" }`**；
  - 目标不存在报 `404 conversation-not-found`；目标已关闭或处于关闭屏障报 `409 conversation-closed`；`paused(quota_paused)` 且确认下界 `>= effectiveMaxSessionTokens`（按目标所属 Profile 解析有效上限）报 `429 session-token-quota-reached { limit, actual }`；其余 `idle`/`active` 目标统一报 **`409 not-paused { conversationId, lifecycle }`**；
- **`session.resumeAll()` / `session.resume_all()`（整会话单锁原子批量恢复与排空）**：
  - 前置校验会话已打开且 `ensureCompatible()` 通过（`compatible === false` 时即使当前 0 个可恢复目标亦 MUST 返回 `409 implementation-incompatible`，绝不静默返回 `[]`）；
  - 在单一串行提交锁内扫描当前活跃分支全部未关闭且非关闭屏障中的对话（按 `conversationId` ASCII 升序），选中所有 `paused` 或（`idle` 且存在待排空工作）的目标；
  - **整批原子预检**：在提交唤醒任意目标前，先对批次内全部 `paused(quota_paused)` 目标逐一按其所属 Profile 校验 `effectiveMaxSessionTokens`（任一超限则整批原子拒绝返回 `429 session-token-quota-reached { limit, actual }`），并同步完成全部 `paused` 目标的 `bindingFallback` 预检，确保绝不先唤醒一半再在中途失败；
  - 无可恢复/可排空目标时幂等返回空数组 `[]`；有目标时在持锁区间内原子提交全部 `paused -> active` 迁移（含过期/存活 HITL 结算、回落绑定物化与 `waitGraph` 镜像委派边同步），释放锁后启动驱动并触发 `idle` 排空，按 `conversationId` ASCII 升序返回逐目标回执数组 `ResumeResult[]`。

每条 `Directive` MUST 严格经历三阶段事务处理：
1. **无序槽归约（Commutative Reduction）**：将 `behaviors` 数组归约为顺序无关的正交属性槽，同槽出现冲突值时三语言统一以 **`400 conflicting-behaviors`** 拒绝；
2. **中断前联合预检（Joint Preflight）**：在掐断任何在途流或写入日志前，按控制类型投影合成目标绑定 `B_next = merge(B_effective, delta)`（当对话处于活跃运行中时，`steer`/`interrupt` 基于当前有效绑定叠加待消费 `interrupt`/`steer` 增量，`followUp` 在此基础上继续按 FIFO 叠加尚未消费的排队 `followUp` 增量；**当对话处于 `idle` 非运行态时，三语言 `followUp` 联合预检 MUST 严格按持久化 FIFO 顺序重放全部未消费排队 `pending-directive`，不再按 `interrupt > steer > followUp` 二次重排**；重放既有持久化 `activeBinding` 与既有排队 `pending-directive` 增量时，若其中某已持久化 `(model, effort)` 因配置变更失效，先经 `bindingFallback` 解析出有效基线再叠加本次新 `delta`，而当次新提交的显式 `model`/`effort`/`maxOutputTokens` 增量绝不回落，活跃态仍须同时通过本轮锁定 `pinnedCoreSurface` 与实时 `liveSurface` 校验；凡切换 `model` 而未显式指定 `effort` 或 `maxOutputTokens` 时，三语言统一清除新模型不兼容的继承/默认 `effort` 为 `null` 并将继承 `maxOutputTokens` 钳位至新模型上限）并联合校验目标对话状态（含上述 `paused(quota_paused)` 唤醒性指令 `429 session-token-quota-reached` 门控）、模型/推理强度兼容性（返回 `400 model-not-allowed` 时附带 `allowedModels`，返回 `400 effort-not-allowed` 时附带 `supportedEfforts`）、多模态输入块与目标模型 `inputModalities` 兼容性、工具白名单子集、`allowAskUser` 单调性上限（当对话所属 `Profile.humanInteraction.allowAskUser` 未开启为 `true` 时，尝试通过 `Directive` 将 `allowAskUser` 设为 `true` MUST 以 `400 invalid-directive` 拒绝）、`settlePolicy` 预设合法性（非 `null` 的 `preset` MUST 已在目标 `Profile.completion.settlePresets` 中注册，否则以 **`400 invalid-settle-preset`** 拒绝）及输出限额，预检失败保持零副作用；
3. **切入边界原子提交（Atomic Boundary Commit）**：
   - **`followUp`**：当目标对话处于 `Idle` 且不存在更早的未消费持久化排队指令或排队正式委派时立即生效；若当前活跃或已存在未消费排队项，MUST 按 FIFO 顺序写入持久化待消费队列（严禁插队；若处于 `Idle` 且兼容，追加后立即触发排空防止队列滞留），待前序轮次结束后排空生效；
   - **`Idle` 态无 `message` 纯绑定指令（binding-only）**：当目标对话处于 `Idle`（且无需入队等待）时，提交不含 `message` 槽的 `followUp`、`steer` 或非空 `interrupt` 指令 MUST 仅原位合并更新 `activeBinding`（含上述跨模型 `effort`/输出上限归一与 `model` 变化时原子对账 `BINDING_KEY`），保持 `lifecycle: "idle"`，**SHALL NOT 分配 `turnId`、创建 `turn:*` 记录或发起模型采样轮次**；仅当包含 `message` 或目标处于 `Paused`（非空指令用于解除暂停并续行原轮次）时才启动或恢复 `Turn`；
   - **活跃态排空纯绑定 `followUp` 与排队正式委派（严格持久化 FIFO 与 `1 delegation = 1 dedicated Turn`）**：轮次完成回归 `Idle` 后，或宿主在 `compatible === true` 状态下调用 `resume()` / `resumeAll()` / `recover()` 触发 `Idle` 队列排空时，三语言 MUST 严格按**持久化 FIFO 顺序**（禁止在 `idle` 态按 `control` 二次重排）连续吸收队首全部不含 `message` 且非委派的纯绑定排队指令，逐条增量合并至最新 `activeBinding`（每条既有持久化排队增量应用后均经 `bindingFallback` 校验回落，绝不把已退役模型写回 `activeBinding` 或楔死队列，严禁以提交期旧快照覆盖前序排队修改，并同步执行跨模型 `effort`/输出上限归一）并统一对账 `BINDING_KEY`：
     - 若队首下一项为含 `message` 的排队 `followUp` 或一条排队正式委派（`delegation`），弹出该**唯一**项并合并前序绑定变更开启单个独立 `Turn`（若为委派项，写入 `role: 'event'` `delegation_assigned` 并将对应 `delegation:<callRef>` 原子更新为 `status: 'running', targetTurnId`；其余后续排队委派或 `followUp` 留待本轮结束后继续 FIFO 排空）；
     - 若队列全部为纯绑定指令且目标对话存在 `wake: "always"` 的持久化排队收件箱事件（且无挂起 `ask_user`，不限于 `persistent` 留存模式），MUST 在应用全部绑定更新后开启单次收件箱唤醒 `Turn`；
     - 若队列全部为纯绑定指令且无可唤醒收件箱事件，运行时 MUST 在同一原子提交中保持 `lifecycle: "idle"`、标记排队指令已吸收/已纳入、在全会话满足 `pointReady` 时落盘时间线安全点并确保 `whenIdle()` 等待该排空提交完成后再返回，**SHALL NOT 启动空幽灵轮次**或发射 `turn_started`/`conversation_state(active)` 事件；
     - 处于 `implementationIncompatible` 漂移状态的会话在 `whenIdle()`（扫描边界与排空入口双守卫，绝不忙等死循环）、`recover()`、`resume()` 与 `resumeAll()` 中均 MUST NOT 绕过兼容性守卫执行排队排空；
   - **`interrupt` / `steer` / `cancel`**：`interrupt` 立即掐断目标对话在途采样/摘要流（保留本对话已派发后台工具及子对话运行；空行为集 `interrupt([])` 在活跃态使对话驻留于 `Paused` 并按 `WUNTRACED` 结案目标所承接的在途/排队委派，在 `Paused` 态保持驻留且不分配虚假新 `turnId`），`steer` 保全当前采样流并在下一 `BoundaryCommit` 按增量原子生效（纯配置 `steer` 不打断运行中工具批合并等待；同源切换 `allowAskUser` 时同步增删内置 `ask_user` 工具与提示词，切换 `settlePolicy` 时持久化更新 `activeBinding.settlePreset`），`cancel` 级联清场目标对话及其后代子树（不终结 `persistent` 对话，全部取消错误在三语言统一 HTTP `499 cancelled`）。

#### Scenario: 对正在流式采样且有后台工具的对话执行同轮 interrupt 热切配置并重采
- **WHEN** 宿主提交 `interrupt` 指令并组合 `[effort('high'), allowAskUser(true), message('修正方向')]`（或反序排列，且 `Profile` 允许 `allowAskUser`）
- **THEN** 两种顺序归约为完全一致的变更集，当前未落盘流式回复立即中止而后台在途慢工具继续运行，新推理强度、`allowAskUser` 开关与修正消息在 `BoundaryCommit` 单批原子落盘并立即启动新一轮采样

#### Scenario: Profile 未开启 allowAskUser 时通过 Directive 尝试开启被单调性预检拦截
- **WHEN** 对话所属 `Profile` 未开启 `humanInteraction.allowAskUser`（为 `false` 或省略），宿主提交包含 `allowAskUser: true` 的 `Directive`
- **THEN** 联合预检器立即以 `400 invalid-directive` 拒绝，对话绑定与持久日志保持零变更

#### Scenario: 运行期通过 Directive 动态开启与关闭命名 settlePolicy 预设并跨恢复保持
- **WHEN** `Profile` 注册 `settlePresets: { goal: fn }`，宿主通过 `directive('steer', [{ type: 'settlePolicy', preset: 'goal' }, { type: 'message', content: '推进目标' }])` 激活预设，而尝试传入未注册预设 `'unknown'`
- **THEN** 未注册预设以 `400 invalid-settle-preset` 拒绝；合法预设 `'goal'` 持久化于 `activeBinding.settlePreset` 并在 `CompletionGate` 生效，后续传入 `{ type: 'settlePolicy', preset: null }` 可随时关闭该门控

#### Scenario: 空行为集 interrupt 使对话驻留于 Paused 直至后续 steer 唤醒
- **WHEN** 宿主对正在采样的对话提交空行为集 `interrupt([])`
- **THEN** 当前采样流中止后对话进入零采样的 `Paused` 状态且后台已派发工具继续运行，直至宿主提交后续 `steer` 指令才原子应用变更并恢复采样

#### Scenario: 活跃运行中连续排队两条纯绑定 followUp 不启动幽灵轮次并按序合并绑定
- **WHEN** 对话处于 `active` 执行 Turn 1 工具调用期间，宿主先后提交 `directive('followUp', [{ type: 'model', model: 'm2' }])` 与 `directive('followUp', [{ type: 'effort', effort: 'high' }])`（均不含 `message`），随后 Turn 1 正常完成
- **THEN** Turn 1 结束后排空循环按持久化 FIFO 顺序一次吸收两条纯绑定指令，最终 `activeBinding` 同时保留 `model: 'm2'` 与 `effort: 'high'`（不互相覆盖）并完成 `BINDING_KEY` 对账；对话直接停稳于 `idle` 并产生可用安全点，`turns` 数量仍为 `1`（零幽灵 Turn 2/Turn 3），未向模型发送任何额外采样请求

#### Scenario: 后台专家暂停时无参 resume 只作用于前台，resume(id) 与 resumeAll 按回执与整批配额预检精确生效
- **WHEN** 根前台对话处于 `idle`（无排队工作），后台长驻专家子对话 `E1` 因 `host_pause` 暂停、`E2` 因 `quota_paused`（确认下界超出 `maxSessionTokens`）暂停；宿主先后调用无参 `session.resume()`、`session.resumeAll()`、提高 `maxSessionTokens` 后的 `session.resume(E1.id)` 与 `session.resumeAll()`
- **THEN** 首次无参 `session.resume()` 仅检视前台并报 `409 not-paused`（`E1`/`E2` 保持 `paused` 不被误唤醒）；首次 `session.resumeAll()` 因整批配额预检拦截 `E2` 而整体报 `429 session-token-quota-reached`（`E1` 亦未被先唤醒一半）；提额后 `session.resume(E1.id)` 仅恢复 `E1` 并返回 `{ conversationId: E1.id, turnId, status: "resumed" }`；随后 `session.resumeAll()` 恢复剩余 `E2` 并返回 `[{ conversationId: E2.id, turnId, status: "resumed" }]`，再次调用 `session.resumeAll()` 幂等返回 `[]`

#### Scenario: 纯绑定 followUp 后紧跟含 message 的 followUp 或 wake=always 收件箱事件时按新绑定启动单轮
- **WHEN** 用例 A 在活跃 Turn 1 期间依次排队 `directive('followUp', [{ type: 'model', model: 'm2' }])` 与 `submit('继续')`；用例 B 在活跃 Turn 1 期间依次排队 `directive('followUp', [{ type: 'model', model: 'm2' }])` 与 `postToInbox({ source: 'timer', content: 'tick', wake: 'always' })`
- **THEN** Turn 1 结束后，用例 A 与用例 B 均先应用 `model: 'm2'` 再分别仅启动 1 个 Turn 2（用例 A 携带 `'继续'`，用例 B 携带原生 `role: 'event'` `conversation_inbox_delivery`），Turn 2 首步采样即使用 `m2`，全程无中间空轮次

#### Scenario: 空闲态提交纯绑定 followUp 或 steer 原位更新绑定且不起轮次
- **WHEN** 对话处于 `idle` 且无排队指令，宿主提交 `directive('followUp', [{ type: 'effort', effort: 'high' }])` 或 `steer([{ type: 'model', model: 'm2' }])`（无 `message`）
- **THEN** 调用成功更新 `activeBinding` 与 `BINDING_KEY`，对话保持 `lifecycle: "idle"`，`turns` 计数不变且不触发模型请求

#### Scenario: 漂移会话的 whenIdle 与 recover 遵守兼容性守卫，且 recover 不因 added_receipts 漏排空
- **WHEN** 存在排队 `followUp` 的会话重启后出现实现漂移（`compatible === false`），宿主调用 `whenIdle()`；另有一兼容会话在崩溃前 `idle` 且同时存在待配对孤儿工具回执与排队纯绑定 `followUp`，重启后宿主调用 `recover()`
- **THEN** 漂移会话的 `whenIdle()` 不得绕过漂移守卫排空队列；兼容会话的 `recover()` 同时完成孤儿回执补齐与排队纯绑定 `followUp` 吸收并停稳于 `idle`

### Requirement: 宿主非人类异步事件投递（post_event）与排队合并及唤醒安全边界
`Session` 与 `ConversationHandle` SHALL 提供宿主侧异步收件箱投递原语 **`postToInbox`** / **`post_to_inbox({ source, content, data?, artifactRefs?, coalesceKey?, requestId?, wake? })`**（彻底取代并移除旧名 `postEvent` / `post_event`，使收件箱投递与宿主观察流 `WatchEvent` 及历史运行事件 `role: "event"` 各自具备无歧义入口），用于承载后台监听流、常驻服务退出通知、外部定时触发等非人类异步消息：
- 消息 MUST 写入目标对话的持久化收件箱 `Inbox` 并在 `BoundaryCommit` 统一物化为带来源标识的原生 `role: "event"`（`event: "conversation_inbox_delivery"`）记录，**严禁伪造 `role: "user"` 人类消息或旧版 `synthetic: true` 工具对**；
- 目标对话处于 `closed` 终态或关闭屏障中时 MUST 立即以 `409 target-closed` 拒绝；提供 `requestId` 时保证同载荷幂等重放（返回 `replayed: true`）、异载荷 `409 request-id-conflict`；
- 若传入 `artifactRefs`，运行时 MUST 校验每项引用的合法格式（`<sha256>` 或 `p1.<sha256>`，非法格式以 `400 invalid-input` 拒绝）及在当前 `Session` 活动分支上的真实存在性与可达性（不存在或不可达引用以 `404 artifact-not-found` 拒绝且零日志写入）；
- 当提供非空 `coalesceKey` 且目标对话收件箱中已存在同 `coalesceKey` 且仍处于 `queued` 未交付状态的记录时，MUST 原地更新合并该记录、递增 `coalesceCount`、对 `artifactRefs` 取保序去重并集，并按 `"always" > "if_active" > "never"` 单调合并 `wake` 级别（严禁后到的低级别消息覆盖降级已排队的唤醒级别）；
- `wake` 支持 `"always"`（缺省）、`"if_active"` 与 `"never"` 三种模式，并统一保留既有结构化回执 `{ conversationId, messageId, status: "woken" | "queued", delivery: "woke_idle_turn" | "queued_active_turn" | "queued_idle" | "queued_paused", woke, coalesced, coalesceCount, commitSeq, replayed, requestId?, turnId? }`：
  - `"always"` 在目标处于 `Idle` 时原子开启新 `Turn` 唤醒推理（`delivery: "woke_idle_turn"`, `status: "woken"`, `woke: true`, `turnId`），在活跃运行态且非等待人类时返回 `delivery: "queued_active_turn"`, `status: "woken"`, `woke: true` 并通知步边界汇入；
  - `"if_active"` 在目标处于 `Idle` 时不开启新 `Turn`（`delivery: "queued_idle"`, `woke: false`），在目标活跃且非等待人类时通知步边界汇入；
  - `"never"` 仅静默入箱（不唤醒 `Idle`，**也绝不唤醒正在进行的 `Coalescing`、`CompletionGate` 或 `conversation_observe(wait=true)`**），仅待后续正常步边界顺带排空；
  - **严格保护人工边界**：当目标对话处于 `Paused` 或正在挂起等待人类 `ask_user` 回复时，任何 `wake` 模式均 MUST 仅将消息持久化入 `Inbox`（`woke: false`），严禁强行解冻 `Paused` 或取消在途 `ask_user` 交互单。

#### Scenario: 高频周期触发按 coalesceKey 单调合并且不打断在途 ask_user
- **WHEN** 对话正在等待人类回复 `ask_user`，宿主先后以 `wake: 'always'` 与 `wake: 'if_active'` 调用同 `coalesceKey: 'loop:check'` 的 `postToInbox`，随后人类提交 `ask_user` 答案
- **THEN** `ask_user` 交互单保持 `pending` 不被取消，收件箱中同 `coalesceKey` 消息合并为单条记录（`coalesceCount = 2`，`wake` 保持 `'always'`），人类回答后进入下一 `BoundaryCommit` 时一并作为单条原生 `role: "event"`（`event: "conversation_inbox_delivery"`）记录汇入上下文

#### Scenario: wake 为 never 的事件不误唤醒挂起中的 conversation_observe(wait=true) 且非法 artifactRefs 被拦截
- **WHEN** 父对话正在 `conversation_observe(wait=true)` 挂起等待子对话，宿主对父对话调用 `postToInbox({ source: 'monitor', content: 'bg note', wake: 'never' })`，并另一次调用传入不存在的 `artifactRefs: ['0'.repeat(64)]`
- **THEN** 含不存在产物的调用以 `404 artifact-not-found` 拒绝；`wake: 'never'` 的投递静默入箱返回 `woke: false` 且父对话继续保持 `SuspendedWait` 零采样挂起直至观察目标真正变化

### Requirement: 异步运行期句柄跨线程调度安全（Rust `Send` 约束）
在多线程异步运行时语言（如 Rust Tokio）中，SDK 暴露的全部公开异步方法（覆盖 `AgentServer`、`Session`［含 `resume` / `resume_all` / `post_to_inbox`］、`ConversationRegistry`［含 `terminate`］、`ConversationHandle`［含 `terminate` / `post_to_inbox` / `steer` / `steer_message` / `interrupt` / `when_idle`］、`SkillLoader`、`InteractionChannel`、`InteractionSubscription`、`WatchStream` 与可选 MCP 连接方法）返回的 `Future` MUST 满足 `Send` 约束，严禁跨 `.await` 边界持有非 `Send` 同步互斥锁守卫（如 `std::sync::MutexGuard`）。

#### Scenario: Rust Session::resume 与全部公开异步入口可在 tokio::spawn 多线程任务中直接调度
- **WHEN** 宿主在多线程 Tokio 运行时内经 `tokio::spawn` 并发调用 `session.resume(...)`、`session.resume_all()`、`conv.terminate()`、`conv.post_to_inbox(...)`、`conv.steer(...)`、`conv.interrupt(...)` 及其他公开异步 API
- **THEN** 所有公开异步方法均通过编译期 `Send` 静态检查且在等待旧驱动停稳期间不持有 `drivers` 互斥锁，不引发编译错误或线程死锁

### Requirement: 可重试模型错误的步内受控退避重试与多尝试原子入账
在 `Sampling`（以及 `compaction`、`sideband`、`probe`、`recall` 采样）执行同一冻结请求 `request:<requestRef>` 时，运行时 SHALL 按对话 `Profile.limits.modelRetry` 策略（默认 `maxAttempts: 4`、`initialDelayMs: 500`、`maxDelayMs: 30_000`、`retryOnMidStream: true`；`maxAttempts: 1` 关闭重试）与可选服务端 `AgentServerOptions.modelErrorPolicy`（缺省 `'default'`）对模型错误执行步内受控退避重试：
- **默认封闭可重试集合与抢占优先级**：在默认策略（`'default'`）下，仅当错误为模型协议错误、`retryable === true` 且 `code ∈ { 'transport', 'rate-limit', 'incomplete-stream', 'stream-idle-timeout' }` 时才允许自动重试；`context-overflow`、`invalid-request`、`model-auth`、`invalid-stream`、`model-error`（即使自定义协议误标 `retryable: true`）等在默认策略下均 MUST NOT 触发退避重试；当宿主显式配置自定义 `AgentServerOptions.modelErrorPolicy` 时，可基于受控上下文覆写重试、压制重试或请求单次压缩重试，但仍 MUST 严格服从本节及 `modelErrorPolicy` 的全部硬安全边界；采样收尾严格遵守 `cancel > interrupt > turnDurationMs > stream-idle-timeout` 优先级，并发取消或轮次超时绝不可误判为可重试模型错误或触发错误策略回调；
- **流式中途（mid-stream）重试边界**：因流式 `delta` 严格属未落盘瞬态预览，`hadDelta` 追踪是否已发出至少 1 条非空 `delta` 预览事件（非 `turn` 用途不发射 `delta`，`hadDelta` 恒为 `false`）；当 `retryOnMidStream === true` 时允许在 `hadDelta === true` 后重试，并在退避前向 `WatchStream` 发射携带 `hadDelta: true` 的 `attempt_retry` 事件通知宿主清空旧尝试草稿；当 `retryOnMidStream === false` 且 `hadDelta === true` 时 MUST 立即中止重试（硬 Profile 边界，自定义 `modelErrorPolicy` 亦不得绕过）；
- **退避计算与 `Retry-After` 尊重**：第 `k` 次失败后的默认退避按指数基线 `expBase = min(maxDelayMs, initialDelayMs * 2^(k-1))` 施加 `[0.5, 1.0]` 等幅抖动（`initialDelayMs === 0` 时 `jittered` 确定性为 `0ms`），并取 `delayMs = min(maxDelayMs, max(jittered, error.retryAfterMs))`；若自定义 `modelErrorPolicy` 为 `retry` 显式提供合法非负安全整数 `delayMs`，则取 `min(maxDelayMs, delayMs)`；
- **多尝试持久记录、凭据轮换与部分用量保真**：每次尝试持久化独立记录 `attempt:<requestRef>:<number>`（`number = 1, 2, ...`），不重复覆写冻结 `request:<requestRef>`，每次重发前重新调用 `resolveCredential(ref)`；失败或被取消/超时中止的尝试 MUST 保留原始真实 `error.code`、已观测的部分 `usage`、`finalFields` 与经 `publicDiagnostics(error.code, error.details)` 净化的 `error.details`；在退避睡眠期间若发生取消或未来丢弃，MUST NOT 覆写已提交终态的 `:k` 或写入幽灵 `:(k+1)`；崩溃恢复 `recover()` MUST 结算任意编号（含 `number > 1`）的遗留 `pending` `attempt:*` 记录；
- **配额与截止边界**：单次逻辑步的重试不额外扣减 `maxTurnSteps`；重试决策前先检查本轮已用模型调用计数 `modelCalls < maxTurnModelCalls`（已达上限则停止重试并呈现最后一次真实模型失败而非覆盖为 `turn-model-limit`），且仅在退避睡眠结束并通过取消/打断/超时校验后、提交 `attempt:<ref>:(k+1)` 前递增本轮已用模型调用计数 `modelCalls`；若配置了 `turnDurationMs` 且剩余时间 `<= 0`（含在退避睡眠期间因调度抖动耗尽截止窗口）则以 `turn-duration-exceeded` 失败且不创建 `attempt:<ref>:(k+1)`，若 `0 < remainingMs <= effectiveDelayMs` 则不睡眠越界而是直接呈现原模型失败。

#### Scenario: 长跑中途流断流经自动退避重试在 attempt 2 恢复成功且保留两次用量
- **WHEN** 对话在 `attempt:1` 已流式吐出部分 `delta` 并上报部分输入用量后遭遇 `transport`（`stream-read-exception`），随后在 `attempt:2` 成功返回完整回复
- **THEN** `attempt:<ref>:1` 落盘为 `failed`（保留 `error.details.transport` 与部分 `usage`），`WatchStream` 在退避前发出 `attempt_retry`（`failedAttempt: 1, nextAttempt: 2, hadDelta: true, details.transport.source === 'stream-read-exception'`），`attempt:<ref>:2` 复用同一冻结请求并成功完成整轮，累计 `usage()` 同时涵盖两次尝试的实际消耗

### Requirement: 可覆盖的统一模型错误处理策略（modelErrorPolicy）
`AgentServerOptions` SHALL 暴露可选的同步、纯运行态模型错误处理策略 `modelErrorPolicy`（各语言按惯例命名，缺省为 `'default'`），允许宿主在不编写自定义流式 `Protocol` 装饰器、不修改冻结请求语义的前提下，统一观察并覆盖全部 5 类模型采样用途（`turn`、`sideband`、`probe`、`compaction`、`recall`）的默认模型错误处理决策：
- **调用时机与无锁隔离**：仅在单次模型尝试产出 `ModelError` 且通过 `cancel > interrupt > turnDurationMs` 抢占检查与会话/对话关闭检查之后、严格在 `commitMutex` 与全部内部互斥锁之外调用；外部取消、打断、轮次超时、对话关闭及非模型 `ServiceError`（如凭据解析失败、模态不支持、工具错误、旁路输出 Schema 校验失败）MUST NOT 触发 `modelErrorPolicy`；默认 `'default'` 模式下零回调分配开销；
- **只读零出站凭据上下文（`ModelErrorContext`）**：向自定义回调传入隔离只读上下文（各语言按惯例使用只读对象/冻结 dataclass/不可变借用结构体与原生快捷访问器），包含会话 ID、对话 ID、可选轮次 ID（仅 `turn` 用途提供）、Profile ID、采样用途（`turn | sideband | probe | compaction | recall`）、冻结请求引用、完整模型键、Provider ID、有效线协议、失败尝试号、最大尝试数、`hadDelta`、`retryOnMidStream`、`overflowCompacted`、`compactionAvailable`、**未经 `publicDiagnostics` 人为裁剪的完整 `error` 快照**（`code`、原始 `message`、`retryable`、`retryAfterMs`、完整只读 `details` 副本［保留自定义 `Protocol` 附加字段与线层诊断］及 `raw`［`UpstreamRawError`，直传原始 HTTP 状态码/响应头/正文/完整 JSON/网络 `cause`］），以及 SDK 按内置规则预先计算好的 `defaultDecision`（`retry(delayMs)` / `compact_and_retry` / `fail`）；绝不暴露出站凭据、网关认证配置或内部可变句柄；
- **封闭决策集（`ModelErrorDecision`）**：各语言按原生惯例类型（可辨识联合 / 冻结 dataclass［兼顾字典互操作］/ 强类型枚举 / 值结构体构造器）表达 4 种明确动作：
  1. **`default`**：采纳 `defaultDecision`（当其为 `retry` 时直接复用 `defaultDecision.delayMs`，不二次重掷随机抖动）；
  2. **`retry`（可选 `delayMs`）**：以同一冻结请求进入下一次尝试；省略 `delayMs` 时复用 `defaultDecision.delayMs`（若 `defaultDecision` 为 `retry`）或按标准公式计算 `computeRetryDelayMs`；显式提供非负安全整数 `delayMs` 时钳位至 `[0, retryPolicy.maxDelayMs]`；
  3. **`compact_and_retry`**：请求在当前步执行单次 `BlockingCompact` 并基于新压缩视图重建冻结请求重试；
  4. **`fail`**：立即停止重试或压缩并呈现原始 `ModelError`；
- **不可绕过的 SDK 硬安全边界**：
  - `retry` 始终受限于 `attemptNumber < retryPolicy.maxAttempts`（`maxAttempts: 1` 恒禁止重试）、`!(hadDelta && !retryPolicy.retryOnMidStream)`、`turn` 的 `maxTurnModelCalls` 与 `turnDurationMs`（剩余 `<= 0` 报 `408 turn-duration-exceeded`，`0 < remainingMs <= effectiveDelayMs` 退化为 `fail`）；任一上限未满足时确定性退化为 `fail` 并呈现原 `ModelError`；
  - `compact_and_retry` 仅在同时满足 `purpose === 'turn'`、`!overflowCompacted`、`profile.context.compaction !== undefined`、`hasModelCallBudget` 与（若配置 `turnDurationMs`）`remainingTurnMs > 0` 时执行（`remainingTurnMs <= 0` 报 `408 turn-duration-exceeded`）；其余不满足结构条件的情形（含非 `turn` 用途、已压缩过一次、未配置 `compaction` 或模型调用配额耗尽）MUST 确定性退化为 `fail` 并呈现原 `ModelError`，严禁引发递归压缩或崩溃；若压缩执行失败或返回 `compacted: false`，在完成停止优先级检查后仍呈现原 `ModelError`；
- **同步回调隔离与 fail-closed 语义**：回调抛异常、panic、返回 Go `error`、返回 Promise/awaitable（Python 须主动关闭未等待协程）或返回非法决策结构（非对象、未知 `action`、多余字段、非 `retry` 附带 `delayMs`、负数/浮点/非有限 `delayMs`）时，运行时 MUST 在锁外安全隔离并以 **`400 invalid-model-error-policy`**（`details: { reason: 'callback-threw' | 'async-callback' | 'invalid-decision' }`）fail-closed 终止当前采样（`recall` 合成与 `compaction` 子调用按既有子调用降级语义收尾，绝不崩溃主轮或掩盖上游 `context-overflow`），且已提交的 `attempt:<ref>:<k>` MUST 完整保留原始 `ModelError` 与部分 `usage`，绝不发起额外重试或损坏日志。

#### Scenario: 自定义策略对网关私有 model-error 执行受控退避重试并完整保留原始诊断
- **WHEN** 宿主配置 `modelErrorPolicy` 识别 `ctx.error.code === 'model-error'` 且 `ctx.error.details.upstream.type === 'gateway_reset'` 返回 `{ action: 'retry', delayMs: 25 }`（另测传入超上限 `delayMs: 999_999` 钳位至 `maxDelayMs`），上游在 `attempt:1` 吐出部分文本预览与部分 `usage` 后发送该 SSE 错误帧，`attempt:2` 成功返回完整回复
- **THEN** `attempt:<ref>:1` 落盘保留原始 `code: 'model-error'`、`details.upstream.type === 'gateway_reset'` 与部分 `usage`；`WatchStream` 在退避前发出 `attempt_retry`（`code: 'model-error'`, `hadDelta: true`, `delayMs: 25`, `details.upstream.type: 'gateway_reset'`，绝不伪造 `'transport'`）；`attempt:<ref>:2` 复用同一冻结请求并成功完成整轮，累计 `usage()` 涵盖两次尝试

#### Scenario: 自定义策略对默认可重试的 429 配额耗尽或 provider_protocol_error 压制重试快速失败
- **WHEN** 宿主配置 `modelErrorPolicy` 对 `ctx.error.code === 'rate-limit'` 且 `ctx.error.details.upstream.type === 'insufficient_quota'`（或对 `provider_protocol_error`）返回 `{ action: 'fail' }`，上游返回对应错误且 `maxAttempts: 4`
- **THEN** 策略收到 `ctx.defaultDecision.action === 'retry'`，返回 `fail` 后仅执行 1 次真实上游请求、发射 `0` 条 `attempt_retry`，并立即以原错误码（`rate-limit` / `transport`）与完整有界 `upstream` 详情失败

#### Scenario: 自定义策略对未收录超窗报错触发单次 compact_and_retry，非 turn 或重复触发安全退化
- **WHEN** 用例 A：`turn` 对话配置了 `profile.context.compaction`，上游返回未被内置短语命中的 HTTP 400 `invalid-request`（`upstream.message: 'gateway token ceiling reached'`），宿主策略在 `ctx.compactionAvailable === true` 时返回 `{ action: 'compact_and_retry' }`，压缩后第二次请求成功；用例 B：同一策略在 `sideband`、`probe`、无 `compaction` 的 Profile 或当步已压缩过一次后再次返回 `{ action: 'compact_and_retry' }`
- **THEN** 用例 A 仅执行 1 次 `BlockingCompact` 并基于新冻结请求成功完成轮次（`attempt:1` 保留原始 `invalid-request` 诊断）；用例 B 不触发压缩也不崩溃，全部确定性退化为 `fail` 并呈现原 `ModelError`

#### Scenario: 自定义策略无法绕过 maxAttempts、retryOnMidStream、maxTurnModelCalls、turnDurationMs 与停止优先级
- **WHEN** 宿主配置始终返回 `{ action: 'retry', delayMs: 10 }` 的 `modelErrorPolicy`，分别在以下 5 种边界下收到失败：① `maxAttempts: 1` 或已达 `maxAttempts`；② `retryOnMidStream: false` 且 `hadDelta === true`；③ `maxTurnModelCalls` 已耗尽；④ `turnDurationMs` 剩余窗口 `<= 10ms`（及 `<= 0ms`）；⑤ 采样期间或退避期间发生 `cancel` / `interrupt`
- **THEN** ①②③ 均确定性退化为 `fail` 并呈现原 `ModelError`（绝不掩盖为 `turn-model-limit`）；④ 在 `0 < remaining <= 10ms` 时退化为原 `ModelError`、在 `remaining <= 0` 时返回 `408 turn-duration-exceeded`；⑤ 严格按 `cancel > interrupt > turnDurationMs` 结算，抢占先于失败时不调用 `modelErrorPolicy`，退避中抢占不写幽灵 `attempt:(k+1)`

#### Scenario: 全五类采样用途统一生效且回调异常、异步或非法决策均 fail-closed 保留原尝试诊断
- **WHEN** 分别在 `turn`、`sideband`、`probe`、`compaction` 与 `recall` 采样遇 `ModelError` 时验证策略调用；另分别注入抛异常/panic、返回 Promise/协程、返回未知 `action` 或负 `delayMs` 的 `modelErrorPolicy` 回调
- **THEN** 五类用途均收到准确 `purpose`、`providerId`、`protocol` 与 `turnId`（非 `turn` 省略）；非法或异常回调在 `turn`/`sideband`/`probe` 中均不崩溃驱动且返回 `400 invalid-model-error-policy`（携带对应 `reason`：`callback-threw` / `async-callback` / `invalid-decision`），`attempt:<ref>:1` 仍完好保存原始上游 `ModelError` 与部分 `usage` 且零额外重试；在 `recall` 与 `compaction` 子调用中分别按 `unavailable` 与 `compaction_settled(failed)` 平滑收尾而不破坏主轮

### Requirement: 显式取消活跃流式采样时的受限展示级部分输出落盘（TurnRecord.partialOutput）
当活跃 `Conversation` 的主轮次在 `Sampling` 相位已通过流式 `delta` 产出至少 1 字节非空可见 `text` 或 `reasoning` 内容、随后被宿主显式 `directive("cancel")` / `cancelConversation()` 或 `conversations.terminate()` / `conversation_terminate` 中止并将 `turn:<cid>:<turnId>` 结算为 `status: "cancelled"` 时，四语言运行时 SHALL 在同一取消结算提交中将当前被取消尝试的受限部分输出持久化至 `TurnRecord.partialOutput`（严格仅供轨迹回放与导出，绝不进入模型上下文）：
- **严格隔离模型上下文与压缩视图**：`partialOutput` MUST 仅挂载于 `conv:<cid>:turn:<turnId>`，SHALL NOT 写入 `conv:<cid>:msg:*`，SHALL NOT 投影进任何后续轮次的 `llm/projection`、`estimateInputTokens`、`CompactionView`、`ContextUnit`、`recall_context` 或 `delegation_settled`；
- **精确尝试归属与作废隔离**：每个尝试（`attemptNumber = 1, 2, ...`）使用独立缓冲；当 `attempt:k` 失败并触发 `attempt_retry(hadDelta: true)` 时，旧尝试草稿 MUST 立即丢弃（退避休眠期或 `attempt:(k+1)` 首字到达前取消不得残留 `attempt:k` 草稿）；`interrupt`（含 `interrupt([])` 进入 `Paused`）中止流时 MUST 清除草稿且绝不持久化；纯 `tool_call` 参数流（零 `text`/`reasoning` 增量）、`BlockingCompact` / `sideband` / `probe` / `recall` 旁路流以及进程崩溃后 `recover()` 结算的轮次均 MUST 省略 `partialOutput`；多步工具循环在 Step 1 已落盘工具往返、Step 2 流式总结中途取消时，MUST 完整保留 Step 1 的所有持久化消息与工具事实，且 `partialOutput` 仅承载 Step 2 的取消草稿；
- **规范结构与线层元剥离**：`partialOutput` MUST 采用统一 JSON 结构 `{ text, blocks, requestRef, attempt, afterMessageIndex, truncated }`：
  - `blocks` 为非空有序数组（`1 <= blocks.length <= 64`），每项仅允许 `{ type: "text" | "reasoning", text: string }` 且 `text` 非空，MUST 剥离所有协议私有字段（`signature`、`redactedData`、`encryptedContent`、`reasoningId`、`reasoningFormat`、`reasoningSummary`）与未闭合工具调用片段；
  - `text` 恒等于 `blocks` 中全部 `type === "text"` 项的顺序拼接（纯 `reasoning` 取消时为 `""`）；
  - `requestRef` 与 `attempt` 严格匹配产出该草稿的冻结请求引用与 1-based 尝试序号；
  - `afterMessageIndex` 为该次取消提交落盘完成后该对话末条持久化消息的 0-based 物理 `StoredMessage.index`（若对话消息数为 `0` 则为 `null`）；
- **流式期独立有界截断与防 `413` 保证**：运行时 MUST 在流式接收阶段即完成 UTF-8 / 孤立代理对净化并按 `serializedInnerJsonBytes` 对 `text`（上限 **`65,536` 字节**）与 `reasoning`（上限 **`32,768` 字节**）分别独立限额、且总块数不超过 **`64` 块**；任一类型超限时立即按 UTF-8 码点边界保留合法前缀、置 `truncated: true` 并锁定该类型不再接收后续字符（保证严格前缀单调性），同时不得挤占另一类型的独立配额，确保单次取消提交绝不因流式体积触发 `413 record-too-large`。

#### Scenario: 单步与多步工具循环流式取消持久化 partialOutput 且绝不污染下一轮模型上下文
- **WHEN** 用例 A：单步采样已流式输出 `reasoning` 与多行 `text` 后被 `directive("cancel")` 中止，随后宿主重开会话提交下一轮提问；用例 B：多步工具循环完成 Step 1（`assistant(toolCalls)` + `role: "tool"` 回执）后，在 Step 2 流式总结中途被 `cancel`
- **THEN** 用例 A 中已取消 `TurnRecord` 持久化 `{ text, blocks, requestRef, attempt: 1, afterMessageIndex: 0, truncated: false }`（`blocks` 仅含纯文本 `reasoning`/`text`，零签名字段），重开后 `turns()` 完整还原该 `partialOutput`，且下一轮发往模型的 `messages` 与 `CompactionView` 均不包含该取消草稿；用例 B 中 Step 1 的 `assistant(toolCalls)` 与 `role: "tool"` 完整保留，`partialOutput` 仅含 Step 2 草稿且 `afterMessageIndex` 精确指向 Step 1 末条 `role: "tool"` 下标

#### Scenario: 重试作废草稿、interrupt、纯工具参数流与崩溃恢复不残留 partialOutput，且长思考超限不挤占正文
- **WHEN** 用例 A：`attempt:1` 吐出 `delta` 后遇 `transport` 进入退避（或进入 `attempt:2` 首字前）时被 `cancel`；用例 B：流式采样中途执行 `interrupt([])` 进入 `Paused` 后再 `cancel`；用例 C：流式仅输出 `> 32 KiB` `reasoning` 后再输出 `text` 并被 `cancel`；用例 D：活跃流式子对话被 `conversations.terminate()` 终止
- **THEN** 用例 A 与用例 B 的已取消轮次均省略 `partialOutput`；用例 C 的 `partialOutput.truncated === true`、`reasoning` 截断至 `<= 32,768` 序列化字节且 `text` 完整保留（未被 `reasoning` 挤占），单次取消提交成功无 `413`；用例 D 的已关闭子对话已取消轮次保留该 `partialOutput`
