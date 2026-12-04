## MODIFIED Requirements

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
