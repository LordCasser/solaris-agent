## MODIFIED Requirements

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
