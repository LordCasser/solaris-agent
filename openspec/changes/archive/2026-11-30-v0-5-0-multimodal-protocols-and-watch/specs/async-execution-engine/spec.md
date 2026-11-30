## MODIFIED Requirements

### Requirement: 面向任意 Conversation 的正交 Directive 事务引擎
SDK SHALL 提供面向 `ConversationRegistry` 内任意 `conversationId` 的统一指令提交接口 `directive(input)`，将控制切入边界 `Control`（`followUp | steer | interrupt | cancel`）与无序正交行为集 `BehaviorSet`（`message`［支持纯文本或多模态图文内容块数组］、`model`、`effort`、`maxOutputTokens`、`instructions`、`tools`、`allowAskUser`、`skills`、`timeout`）组合，并通过 `requestId` 保证幂等。

每条 `Directive` MUST 严格经历三阶段事务处理：
1. **无序槽归约（Commutative Reduction）**：将 `behaviors` 数组归约为顺序无关的正交属性槽，同槽出现冲突值时立即以 `400 conflicting-behaviors` 拒绝；
2. **中断前联合预检（Joint Preflight）**：在掐断任何在途流或写入日志前，合成目标绑定 `B_next = merge(B_cur, delta)` 并联合校验目标对话状态、模型/推理强度兼容性、多模态输入块与目标模型 `inputModalities` 兼容性、工具白名单子集、**`allowAskUser` 单调性上限（当对话所属 `Profile.humanInteraction.allowAskUser` 未开启为 `true` 时，尝试通过 `Directive` 将 `allowAskUser` 设为 `true` MUST 以 `400 invalid-directive` 拒绝，严禁越过 `Profile` 权限上限提权）**及输出限额，预检失败保持零副作用；
3. **切入边界原子提交（Atomic Boundary Commit）**：`interrupt` 立即掐断目标对话在途采样/摘要流（保留本对话已派发后台工具及子对话运行；空行为集 `interrupt([])` 使对话驻留于 `Paused`），`steer` 保全当前采样流并在下一 `BoundaryCommit` 原子生效（同源切换 `allowAskUser` 时同步增删内置 `ask_user` 工具与提示词），`cancel` 级联清场目标对话及其后代子树。

#### Scenario: 对正在流式采样且有后台工具的对话执行同轮 interrupt 热切配置并重采
- **WHEN** 宿主提交 `interrupt` 指令并组合 `[effort('high'), allowAskUser(true), message('修正方向')]`（或反序排列，且 `Profile` 允许 `allowAskUser`）
- **THEN** 两种顺序归约为完全一致的变更集，当前未落盘流式回复立即中止而后台在途慢工具继续运行，新推理强度、`allowAskUser` 开关与修正消息在 `BoundaryCommit` 单批原子落盘并立即启动新一轮采样

#### Scenario: Profile 未开启 allowAskUser 时通过 Directive 尝试开启被单调性预检拦截
- **WHEN** 对话所属 `Profile` 未开启 `humanInteraction.allowAskUser`（为 `false` 或省略），宿主提交包含 `allowAskUser: true` 的 `Directive`
- **THEN** 联合预检器立即以 `400 invalid-directive` 拒绝，对话绑定与持久日志保持零变更

#### Scenario: 空行为集 interrupt 使对话驻留于 Paused 直至后续 steer 唤醒
- **WHEN** 宿主对正在采样的对话提交空行为集 `interrupt([])`
- **THEN** 当前采样流中止后对话进入零采样的 `Paused` 状态且后台已派发工具继续运行，直至宿主提交后续 `steer` 指令才原子应用变更并恢复采样

## ADDED Requirements

### Requirement: 宿主非人类异步事件投递（post_event）与排队合并及唤醒安全边界
`Session` 与 `ConversationHandle` SHALL 提供宿主侧异步外部事件投递原语 `postEvent` / `post_event({ source, content, data?, artifactRefs?, coalesceKey?, requestId?, wake? })`，用于承载后台监听流、常驻服务退出通知、外部定时触发等非人类事件：
- 事件 MUST 写入目标对话的持久化收件箱 `Inbox` 并在 `BoundaryCommit` 统一物化为带来源标识的 `synthetic: true` 成对 `conversation_inbox_delivery` 工具记录，**严禁伪造 `role: "user"` 人类消息**；
- 目标对话处于 `closed` 终态时 MUST 立即以 `409 target-closed` 拒绝；提供 `requestId` 时保证同载荷幂等重放（返回 `replayed: true`）、异载荷 `409 request-id-conflict`；
- 若传入 `artifactRefs`，运行时 MUST 校验每项引用的合法格式（`<sha256>` 或 `p1.<sha256>`，非法格式以 `400 invalid-input` 拒绝）及在当前 `Session` 活动分支上的真实存在性与可达性（不存在或不可达引用以 `404 artifact-not-found` 拒绝且零日志写入）；
- 当提供非空 `coalesceKey` 且目标对话收件箱中已存在同 `coalesceKey` 且仍处于 `queued` 未交付状态的记录时，MUST 原地更新合并该记录、递增 `coalesceCount`、对 `artifactRefs` 取保序去重并集，并按 `"always" > "if_active" > "never"` 单调合并 `wake` 级别（严禁后到的低级别事件覆盖降级已排队的唤醒级别）；
- `wake` 支持 `"always"`（缺省）、`"if_active"` 与 `"never"` 三种模式，并统一返回 `{ conversationId, messageId, status: "woken" | "queued", delivery: "woke_idle_turn" | "queued_active_turn" | "queued_idle" | "queued_paused", woke, coalesced, coalesceCount, commitSeq, replayed, requestId?, turnId? }`：
  - `"always"` 在目标处于 `Idle` 时原子开启新 `Turn` 唤醒推理（`delivery: "woke_idle_turn"`, `status: "woken"`, `woke: true`, `turnId`），在活跃运行态且非等待人类时返回 `delivery: "queued_active_turn"`, `status: "woken"`, `woke: true` 并通知步边界汇入；
  - `"if_active"` 在目标处于 `Idle` 时不开启新 `Turn`（`delivery: "queued_idle"`, `woke: false`），在目标活跃且非等待人类时通知步边界汇入（`woke: true`）；
  - `"never"` 仅静默入箱（不唤醒 `Idle`，**也绝不唤醒正在进行的 `Coalescing`、`CompletionGate` 或 `conversation_observe(wait=true)`**），仅待后续正常步边界顺带排空；
  - **严格保护人工边界**：当目标对话处于 `Paused` 或正在挂起等待人类 `ask_user` 回复时，任何 `wake` 模式均 MUST 仅将事件持久化入 `Inbox`（`woke: false`），严禁强行解冻 `Paused` 或取消在途 `ask_user` 交互单。

#### Scenario: 高频周期触发按 coalesceKey 单调合并且不打断在途 ask_user
- **WHEN** 对话正在等待人类回复 `ask_user`，宿主先后以 `wake: 'always'` 与 `wake: 'if_active'` 调用同 `coalesceKey: 'loop:check'` 的 `postEvent`，随后人类提交 `ask_user` 答案
- **THEN** `ask_user` 交互单保持 `pending` 不被取消，收件箱中同 `coalesceKey` 事件合并为单条记录（`coalesceCount = 2`，`wake` 保持 `'always'`），人类回答后进入下一 `BoundaryCommit` 时一并作为单对 `synthetic: true` 记录汇入上下文

#### Scenario: wake 为 never 的事件不误唤醒挂起中的 conversation_observe(wait=true) 且非法 artifactRefs 被拦截
- **WHEN** 父对话正在 `conversation_observe(wait=true)` 挂起等待子对话，宿主对父对话调用 `postEvent({ source: 'monitor', content: 'bg note', wake: 'never' })`，并另一次调用传入不存在的 `artifactRefs: ['0'.repeat(64)]`
- **THEN** 含不存在产物的调用以 `404 artifact-not-found` 拒绝；`wake: 'never'` 的事件静默入箱返回 `woke: false` 且父对话继续保持 `SuspendedWait` 零采样挂起直至观察目标真正变化
