# async-execution-engine Specification

共同 Schema：`async-execution-engine@0.3.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.md#版本与兼容性)。

## Purpose

定义 11 相位异步 `ReActLoop` 状态机、`BoundaryCommit` 单一写入漏斗、唯一五车道自动重叠 `ToolScheduler`、`PairReceipts`/`CompletionGate` 收口门控与面向任意 `Conversation` 的正交 `Directive = Control × BehaviorSet` 事务引擎。

## Requirements

### Requirement: 11 相位 ReActLoop 与 BoundaryCommit 单一状态漏斗
每个活跃 `Conversation` 的推理驱动器（`ReActLoop`）SHALL 按显式定义的 11 个命名相位演进：`Idle`、`BoundaryCommit`、`BlockingCompact`、`Sampling`、`BatchAdmit`、`Coalescing`、`SuspendedWait`、`PairReceipts`、`CompletionGate`、`Paused` 与 `Closed`。

`BoundaryCommit` SHALL 作为跨步状态变更汇入对话历史的唯一串行提交边界：
1. 在 `Sampling`、工具并发执行或挂起等待期间到达的宿主 `steer` 指令与后台已终结工具结果，MUST 先驻留待交付缓冲，SHALL NOT 原地回改或插入已冻结的历史消息前缀；
2. 每次进入 `BoundaryCommit` 时，运行时按固定确定性顺序原子落盘已认领的 `Directive`（含 `activeBinding` 更新与新增用户消息）与已到达的后台工具终态交付块；当本步无新增输入、无迟到结果且无在途任务状态跃迁时，SHALL NOT 注入空动态状态消息（零变动零注入）。

#### Scenario: 采样期间后台慢工具完成不污染当前在途前缀并在下一步 BoundaryCommit 交付
- **WHEN** 第 2 轮模型正在 `Sampling` 流式输出时，第 1 轮转入后台的慢查询完成并返回结果
- **THEN** 第 2 轮流式采样不受干扰直至当前批次闭合，该慢查询终态在随后进入第 3 轮前的 `BoundaryCommit` 相位一次性原子追加交付

### Requirement: 单一自动重叠调度模型与五车道正交分流
`Profile.toolScheduling` SHALL 采用无多档位分叉的单一自动重叠调度模型，仅通过 `maxConcurrentTools`（缺省 `1`）与 `serialTools` 声明并发上限与互斥约束：
- 运行时 SHALL NOT 向领域业务工具或远端 MCP 工具的 JSON Schema 附加 `queue_id` 或 `force_serial` 等调度字段，宿主业务工具可自由定义任意同名业务属性；
- 后台任务控制工具 `background_task`（`status | wait | cancel | detach`）SHALL 仅在对话启用长驻后台任务或装配 `kind: 'service'` 常驻工具时同源按需挂载；未开启后台驻留能力的普通对话 SHALL NOT 挂载 `background_task`。

在 `BatchAdmit` 相位，所有获准工具调用 SHALL 统一按职责分流至五条车道：
1. `ImmediateControl`：无外部长阻塞的内置协同与控制调用，零池槽位占用并当步结算真实终态；
2. `SuspendWait`：显式挂起等待调用，MUST 在 `BatchAdmit` 同步帧立即获取等待租约、SHALL NOT 占用 `ConcurrentPool` 槽位、SHALL NOT 生成 `queued` 或 `running` 占位回执，并在同批可运行项启动后使对话进入零模型采样的 `SuspendedWait` 相位；
3. `ConcurrentPool`：普通业务工具，受 `maxConcurrentTools` 并发槽位约束，采用空闲槽自动滚动补位与完成驱动自适应合并窗口（整批终结或外部输入边界 `0ms` 唤醒；全慢在途零定时器驻留；成功微批静默/上限聚拢与多波补位顺延；局部快失败宽限）；
4. `ExclusiveSerial`：列于 `serialTools` 的领域工具及 `read_artifact`、`recall_context`，等待前置在途池工作排空后独占执行；
5. `ExclusiveTerminal`：独占批次的轮次契约交付工具 `submit_turn_output`，与同批其他工具混排时整批以 `invalid-batch` 拒绝。

#### Scenario: 普通异步重叠对话保持业务工具 Schema 纯净且零控制工具税
- **WHEN** 对话启用 `toolScheduling`（`maxConcurrentTools = 8`）且仅装配普通只读/读写业务工具（无长驻 `background` 或 `service` 工具）
- **THEN** 出站请求 `tools` 列表不包含 `background_task`，所有业务工具参数 Schema 不含 `queue_id` 或 `force_serial`，且快慢混合调用自动并发重叠并经 `tool_scheduling_results` 交付迟到结果

#### Scenario: 装配常驻 service 工具时按需挂载 background_task 并支持 SuspendWait 挂起
- **WHEN** `maxConcurrentTools = 2` 且对话装配了后台驻留能力，当前已有 2 个慢业务工具占满 `ConcurrentPool`，模型调用 `background_task({ action: 'wait', taskIds })`
- **THEN** 该 `wait` 调用走 `SuspendWait` 车道立即注册等待而不因池满排队为 `queued`，挂起期间模型新增请求数为 `0`，待目标任务终结后一次性写入真实终态 `role: 'tool'` 回执

### Requirement: 唯一原序回执配对与 CompletionGate 迟到失败即时抢占
在 `PairReceipts` 相位，运行时 SHALL 按模型原始 `tool_calls` 声明顺序为每个调用持久写入唯一一条 `role: 'tool'` 回执（已终结项写入终态结果或产物摘要，仍在后台排队/运行项写入极简 `{"status":"queued"}` / `{"status":"running"}` 受理回执）；后续迟到终态仅更新 `call:<callRef>` 并经 `BoundaryCommit` 结果块投递，SHALL NOT 产生第二条同 `tool_call_id` 的 `role: 'tool'` 消息。

当模型给出最终回复或通过 `submit_turn_output` 候选进入 `CompletionGate` 时：
- 若当前轮次仍有未收敛的排队/运行任务（显式跨轮 `detach` 的服务除外）或直接活跃子对话，运行时 SHALL 零采样等待其全部排空；等待期间一旦任意后台任务报错失败，运行时 MUST 立即作废当前完成候选（不再等待其余在途慢任务完成）并回流 `BoundaryCommit -> Sampling`；若全部排空后存在模型尚未见过的迟到工具结果，同样回流 `BoundaryCommit`（附带单次 `<tasks view="settled"/>` 标记）由模型重新决策；
- 若对话开启了任务黑板（`TaskBoard`）且 `requireCleanOnSettle !== false`，当黑板仍存在 `status: 'in_progress'` 的未收口悬空事务（且本轮尚未对该黑板修订版提醒过）时，`CompletionGate` MUST 自动注入一次成对 `synthetic: true` 收口提示回执并回流 `BoundaryCommit -> Sampling`；
- 若对话生效了宿主结算裁决策略（来自 `activeBinding.settlePreset` 选中的 `settlePresets` 项或默认 `onBeforeSettle`），`CompletionGate` SHALL 传入只读 `TurnSettleContext`（含候选产出、`bounceCount`、`conversationMetadata`、`taskBoard` 快照及零污染 `probe()` 入口）执行裁决：返回 `settle` 时原子完成本轮；返回 `continue(feedback)` 且 `bounceCount < maxSettleBounces` 时写入成对 `synthetic: true`（`completion_settle_feedback`）记录并留在当前 `Turn` 内无缝回流 `BoundaryCommit -> Sampling`（**严禁伪造 `role: 'user'`，严禁提前落入 `Idle` 或误唤醒正在 `conversation_observe(wait=true)` 等待本对话的观察者**）；返回 `pause` 时安全转入 `Paused`。

#### Scenario: 后台慢工具在模型拟结束轮次时失败触发 CompletionGate 即时抢占重采
- **WHEN** 模型在 2 个后台任务仍在运行时先行输出“操作已提交”进入 `CompletionGate`，随后其中 1 个后台任务率先报错失败而另 1 个仍在运行
- **THEN** `CompletionGate` 立即拦截本轮结束并将失败回执通过 `BoundaryCommit` 交付给模型重新采样，无需干等另一个慢任务超时结束

#### Scenario: 子对话在 onBeforeSettle 返回 continue 续跑期间绝不误唤醒父对话 conversation_observe
- **WHEN** 父对话调用 `conversation_observe({ conversationIds: ['worker'], wait: true })` 挂起等待，而子对话 `worker` 在首次拟结束时被其 `onBeforeSettle` 以 `{ action: 'continue', feedback: '补充验证' }` 打回继续第二波工具调用直至最终 `{ action: 'settle' }`
- **THEN** `worker` 在被打回续跑期间始终维持 `'active'`，父对话 `conversation_observe` 不会在半途被提前唤醒，仅在 `worker` 最终通过 `settle` 后一次性获得完整终态结果

### Requirement: 面向任意 Conversation 的正交 Directive 事务引擎
SDK SHALL 提供面向 `ConversationRegistry` 内任意 `conversationId` 的统一指令提交接口 `directive(input)`，将控制切入边界 `Control`（`followUp | steer | interrupt | cancel`）与无序正交行为集 `BehaviorSet`（`message`［支持纯文本或多模态图文内容块数组］、`model`、`effort`、`maxOutputTokens`、`instructions`、`tools`、`allowAskUser`、`settlePolicy`、`skills`、`timeout`）组合，并通过 `requestId` 保证幂等。

每条 `Directive` MUST 严格经历三阶段事务处理：
1. **无序槽归约（Commutative Reduction）**：将 `behaviors` 数组归约为顺序无关的正交属性槽，同槽出现冲突值时立即以 `400 conflicting-behaviors` 拒绝；
2. **中断前联合预检（Joint Preflight）**：在掐断任何在途流或写入日志前，合成目标绑定 `B_next = merge(B_cur, delta)` 并联合校验目标对话状态、模型/推理强度兼容性、多模态输入块与目标模型 `inputModalities` 兼容性、工具白名单子集、`allowAskUser` 单调性上限（当对话所属 `Profile.humanInteraction.allowAskUser` 未开启为 `true` 时，尝试通过 `Directive` 将 `allowAskUser` 设为 `true` MUST 以 `400 invalid-directive` 拒绝）、`settlePolicy` 预设合法性（非 `null` 的 `preset` MUST 已在目标 `Profile.completion.settlePresets` 中注册，否则以 `400 invalid-directive` 拒绝）及输出限额，预检失败保持零副作用；
3. **切入边界原子提交（Atomic Boundary Commit）**：`interrupt` 立即掐断目标对话在途采样/摘要流（保留本对话已派发后台工具及子对话运行；空行为集 `interrupt([])` 使对话驻留于 `Paused`），`steer` 保全当前采样流并在下一 `BoundaryCommit` 原子生效（同源切换 `allowAskUser` 时同步增删内置 `ask_user` 工具与提示词，切换 `settlePolicy` 时持久化更新 `activeBinding.settlePreset`），`cancel` 级联清场目标对话及其后代子树。

#### Scenario: 对正在流式采样且有后台工具的对话执行同轮 interrupt 热切配置并重采
- **WHEN** 宿主提交 `interrupt` 指令并组合 `[effort('high'), allowAskUser(true), message('修正方向')]`（或反序排列，且 `Profile` 允许 `allowAskUser`）
- **THEN** 两种顺序归约为完全一致的变更集，当前未落盘流式回复立即中止而后台在途慢工具继续运行，新推理强度、`allowAskUser` 开关与修正消息在 `BoundaryCommit` 单批原子落盘并立即启动新一轮采样

#### Scenario: Profile 未开启 allowAskUser 时通过 Directive 尝试开启被单调性预检拦截
- **WHEN** 对话所属 `Profile` 未开启 `humanInteraction.allowAskUser`（为 `false` 或省略），宿主提交包含 `allowAskUser: true` 的 `Directive`
- **THEN** 联合预检器立即以 `400 invalid-directive` 拒绝，对话绑定与持久日志保持零变更

#### Scenario: 运行期通过 Directive 动态开启与关闭命名 settlePolicy 预设并跨恢复保持
- **WHEN** `Profile` 注册 `settlePresets: { goal: fn }`，宿主通过 `directive('steer', [{ type: 'settlePolicy', preset: 'goal' }, { type: 'message', content: '推进目标' }])` 激活预设，而尝试传入未注册预设 `'unknown'`
- **THEN** 未注册预设以 `400 invalid-directive` 拒绝；合法预设 `'goal'` 持久化于 `activeBinding.settlePreset` 并在 `CompletionGate` 生效，后续传入 `{ type: 'settlePolicy', preset: null }` 可随时关闭该门控

#### Scenario: 空行为集 interrupt 使对话驻留于 Paused 直至后续 steer 唤醒
- **WHEN** 宿主对正在采样的对话提交空行为集 `interrupt([])`
- **THEN** 当前采样流中止后对话进入零采样的 `Paused` 状态且后台已派发工具继续运行，直至宿主提交后续 `steer` 指令才原子应用变更并恢复采样

### Requirement: 宿主非人类异步事件投递（post_event）与排队合并及唤醒安全边界
`Session` 与 `ConversationHandle` SHALL 提供宿主侧异步外部事件投递原语 `postEvent` / `post_event({ source, content, data?, artifactRefs?, coalesceKey?, requestId?, wake? })`，用于承载后台监听流、常驻服务退出通知、外部定时触发等非人类事件：
- 事件 MUST 写入目标对话的持久化收件箱 `Inbox` 并在 `BoundaryCommit` 统一物化为带来源标识的 `synthetic: true` 成对 `conversation_inbox_delivery` 工具记录，**严禁伪造 `role: "user"` 人类消息**；
- 目标对话处于 `closed` 终态时 MUST 立即以 `409 target-closed` 拒绝；提供 `requestId` 时保证同载荷幂等重放（返回 `replayed: true`）、异载荷 `409 request-id-conflict`；
- 若传入 `artifactRefs`，运行时 MUST 校验每项引用的合法格式（`<sha256>` 或 `p1.<sha256>`，非法格式以 `400 invalid-input` 拒绝）及在当前 `Session` 活动分支上的真实存在性与可达性（不存在或不可达引用以 `404 artifact-not-found` 拒绝且零日志写入）；
- 当提供非空 `coalesceKey` 且目标对话收件箱中已存在同 `coalesceKey` 且仍处于 `queued` 未交付状态的记录时，MUST 原地更新合并该记录、递增 `coalesceCount`、对 `artifactRefs` 取保序去重并集，并按 `"always" > "if_active" > "never"` 单调合并 `wake` 级别（严禁后到的低级别事件覆盖降级已排队的唤醒级别）；
- `wake` 支持 `"always"`（缺省）、`"if_active"` 与 `"never"` 三种模式，并统一返回 `{ conversationId, messageId, status: "woken" | "queued", delivery: "woke_idle_turn" | "queued_active_turn" | "queued_idle" | "queued_paused", woke, coalesced, coalesceCount, commitSeq, replayed, requestId?, turnId? }`：
  - `"always"` 在目标处于 `Idle` 时原子开启新 `Turn` 唤醒推理（`delivery: "woke_idle_turn"`, `status: "woken"`, `woke: true`, `turnId`），在活跃运行态且非等待人类时返回 `delivery: "queued_active_turn"`, `status: "woken"`, `woke: true` 并通知步边界汇入；
  - `"if_active"` 在目标处于 `Idle` 时不开启新 `Turn`（`delivery: "queued_idle"`, `woke: false`），在目标活跃且非等待人类时通知步边界汇入；
  - `"never"` 仅静默入箱（不唤醒 `Idle`，**也绝不唤醒正在进行的 `Coalescing`、`CompletionGate` 或 `conversation_observe(wait=true)`**），仅待后续正常步边界顺带排空；
  - **严格保护人工边界**：当目标对话处于 `Paused` 或正在挂起等待人类 `ask_user` 回复时，任何 `wake` 模式均 MUST 仅将事件持久化入 `Inbox`（`woke: false`），严禁强行解冻 `Paused` 或取消在途 `ask_user` 交互单。

#### Scenario: 高频周期触发按 coalesceKey 单调合并且不打断在途 ask_user
- **WHEN** 对话正在等待人类回复 `ask_user`，宿主先后以 `wake: 'always'` 与 `wake: 'if_active'` 调用同 `coalesceKey: 'loop:check'` 的 `postEvent`，随后人类提交 `ask_user` 答案
- **THEN** `ask_user` 交互单保持 `pending` 不被取消，收件箱中同 `coalesceKey` 事件合并为单条记录（`coalesceCount = 2`，`wake` 保持 `'always'`），人类回答后进入下一 `BoundaryCommit` 时一并作为单对 `synthetic: true` 记录汇入上下文

#### Scenario: wake 为 never 的事件不误唤醒挂起中的 conversation_observe(wait=true) 且非法 artifactRefs 被拦截
- **WHEN** 父对话正在 `conversation_observe(wait=true)` 挂起等待子对话，宿主对父对话调用 `postEvent({ source: 'monitor', content: 'bg note', wake: 'never' })`，并另一次调用传入不存在的 `artifactRefs: ['0'.repeat(64)]`
- **THEN** 含不存在产物的调用以 `404 artifact-not-found` 拒绝；`wake: 'never'` 的事件静默入箱返回 `woke: false` 且父对话继续保持 `SuspendedWait` 零采样挂起直至观察目标真正变化
