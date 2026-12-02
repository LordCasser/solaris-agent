# async-execution-engine Delta Specification

共同 Schema：`async-execution-engine@0.4.0`（原 `0.3.0`）。

## MODIFIED Requirements

### Requirement: 面向任意 Conversation 的正交 Directive 事务引擎
SDK SHALL 提供面向 `ConversationRegistry` 内任意 `conversationId` 的统一指令提交接口 `directive(input)`，将控制切入边界 `Control`（`followUp | steer | interrupt | cancel`）与无序正交行为集 `BehaviorSet`（`message`［支持纯文本或多模态图文内容块数组］、`model`、`effort`、`maxOutputTokens`、`instructions`、`tools`、`allowAskUser`、`settlePolicy`、`skills`、`timeout`）组合，并通过 `requestId` 保证幂等。

每条 `Directive` MUST 严格经历三阶段事务处理：
1. **无序槽归约（Commutative Reduction）**：将 `behaviors` 数组归约为顺序无关的正交属性槽，同槽出现冲突值时立即以 `400 conflicting-behaviors` 拒绝；
2. **中断前联合预检（Joint Preflight）**：在掐断任何在途流或写入日志前，按控制类型投影合成目标绑定 `B_next = merge(B_effective, delta)`（其中 `steer`/`interrupt` 基于当前有效绑定叠加待消费 `interrupt`/`steer` 增量；`followUp` 在此基础上继续按 FIFO 叠加目标对话尚未消费的排队 `followUp` 增量；凡切换 `model` 而未显式指定 `effort` 或 `maxOutputTokens` 时，三语言统一清除新模型不兼容的继承/默认 `effort` 并将继承 `maxOutputTokens` 钳位至新模型上限）并联合校验目标对话状态、模型/推理强度兼容性、多模态输入块与目标模型 `inputModalities` 兼容性、工具白名单子集、`allowAskUser` 单调性上限（当对话所属 `Profile.humanInteraction.allowAskUser` 未开启为 `true` 时，尝试通过 `Directive` 将 `allowAskUser` 设为 `true` MUST 以 `400 invalid-directive` 拒绝）、`settlePolicy` 预设合法性（非 `null` 的 `preset` MUST 已在目标 `Profile.completion.settlePresets` 中注册，否则以 `400 invalid-directive` 拒绝）及输出限额，预检失败保持零副作用；
3. **切入边界原子提交（Atomic Boundary Commit）**：
   - **`followUp`**：当目标对话处于 `Idle` 且不存在更早的未消费持久化排队指令时立即生效；若当前活跃或已存在未消费排队指令，MUST 按 FIFO 顺序写入持久化待消费队列（严禁插队；若处于 `Idle` 且兼容，追加后立即触发排空防止队列滞留），待前序轮次结束后排空生效；
   - **`Idle` 态无 `message` 纯绑定指令（binding-only）**：当目标对话处于 `Idle`（且无需入队等待）时，提交不含 `message` 槽的 `followUp`、`steer` 或非空 `interrupt` 指令 MUST 仅原位合并更新 `activeBinding`（含上述跨模型 `effort`/输出上限归一与 `model` 变化时原子对账 `BINDING_KEY`），保持 `lifecycle: "idle"`，**SHALL NOT 分配 `turnId`、创建 `turn:*` 记录或发起模型采样轮次**；仅当包含 `message` 或目标处于 `Paused`（非空指令用于解除暂停并续行原轮次）时才启动或恢复 `Turn`；
   - **活跃态排空纯绑定 `followUp`（零幽灵轮次与增量合并）**：轮次完成回归 `Idle` 后，或宿主在 `compatible === true` 状态下调用 `resume()` / `recover()` 触发 `Idle` 队列排空时，运行时 MUST 按 FIFO 顺序连续吸收队首全部不含 `message` 的纯绑定排队指令，逐条增量合并至最新 `activeBinding`（严禁以提交期旧快照覆盖前序排队修改，并同步执行跨模型 `effort`/输出上限归一）并统一对账 `BINDING_KEY`：
     - 若后续存在含 `message` 的排队指令，将已吸收的前序绑定变更与该 `message` 指令合并开启**唯一**新 `Turn`；
     - 若队列全部为纯绑定指令且目标对话存在 `wake: "always"` 的持久化排队收件箱事件（且无挂起 `ask_user`，不限于 `persistent` 留存模式），MUST 在应用全部绑定更新后开启单次收件箱唤醒 `Turn`；
     - 若队列全部为纯绑定指令且无可唤醒收件箱事件，运行时 MUST 在同一原子提交中保持 `lifecycle: "idle"`、标记排队指令已吸收/已纳入、在全会话满足 `pointReady` 时落盘时间线安全点并确保 `whenIdle()` 等待该排空提交完成后再返回，**SHALL NOT 启动空幽灵轮次**或发射 `turn_started`/`conversation_state(active)` 事件；
     - 处于 `implementationIncompatible` 漂移状态的会话在 `whenIdle()`（扫描边界与排空入口双守卫，绝不忙等死循环）、`recover()` 与 `resume()` 中均 MUST NOT 绕过兼容性守卫执行排队排空；
   - **`interrupt` / `steer` / `cancel`**：`interrupt` 立即掐断目标对话在途采样/摘要流（保留本对话已派发后台工具及子对话运行；空行为集 `interrupt([])` 在活跃态使对话驻留于 `Paused`，在 `Paused` 态保持驻留且不分配虚假新 `turnId`），`steer` 保全当前采样流并在下一 `BoundaryCommit` 按增量原子生效（同源切换 `allowAskUser` 时同步增删内置 `ask_user` 工具与提示词，切换 `settlePolicy` 时持久化更新 `activeBinding.settlePreset`），`cancel` 级联清场目标对话及其后代子树。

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

#### Scenario: 活跃运行中连续排队两条纯绑定 followUp 不启动幽灵轮次并按序合并绑定
- **WHEN** 对话处于 `active` 执行 Turn 1 工具调用期间，宿主先后提交 `followUp([{ type: 'model', model: 'm2' }])` 与 `followUp([{ type: 'effort', effort: 'high' }])`（均不含 `message`），随后 Turn 1 正常完成
- **THEN** Turn 1 结束后排空循环一次吸收两条纯绑定指令，最终 `activeBinding` 同时保留 `model: 'm2'` 与 `effort: 'high'`（不互相覆盖）并完成 `BINDING_KEY` 对账；对话直接停稳于 `idle` 并产生可用安全点，`turns` 数量仍为 `1`（零幽灵 Turn 2/Turn 3），未向模型发送任何额外采样请求

#### Scenario: 纯绑定 followUp 后紧跟含 message 的 followUp 或 wake=always 收件箱事件时按新绑定启动单轮
- **WHEN** 用例 A 在活跃 Turn 1 期间依次排队 `followUp([{ type: 'model', model: 'm2' }])` 与 `followUp([{ type: 'message', content: '继续' }])`；用例 B 在活跃 Turn 1 期间依次排队 `followUp([{ type: 'model', model: 'm2' }])` 与 `postEvent({ source: 'timer', content: 'tick', wake: 'always' })`
- **THEN** Turn 1 结束后，用例 A 与用例 B 均先应用 `model: 'm2'` 再分别仅启动 1 个 Turn 2（用例 A 携带 `'继续'`，用例 B 携带 `conversation_inbox_delivery`），Turn 2 首步采样即使用 `m2`，全程无中间空轮次

#### Scenario: 空闲态提交纯绑定 followUp 或 steer 原位更新绑定且不起轮次
- **WHEN** 对话处于 `idle` 且无排队指令，宿主提交 `followUp([{ type: 'effort', effort: 'high' }])` 或 `steer([{ type: 'model', model: 'm2' }])`（无 `message`）
- **THEN** 调用成功更新 `activeBinding` 与 `BINDING_KEY`，对话保持 `lifecycle: "idle"`，`turns` 计数不变且不触发模型请求

#### Scenario: 漂移会话的 whenIdle 与 recover 遵守兼容性守卫，且 recover 不因 added_receipts 漏排空
- **WHEN** 存在排队 `followUp` 的会话重启后出现实现漂移（`compatible === false`），宿主调用 `whenIdle()`；另有一兼容会话在崩溃前 `idle` 且同时存在待配对孤儿工具回执与排队纯绑定 `followUp`，重启后宿主调用 `recover()`
- **THEN** 漂移会话的 `whenIdle()` 不得绕过漂移守卫排空队列；兼容会话的 `recover()` 同时完成孤儿回执补齐与排队纯绑定 `followUp` 吸收并停稳于 `idle`

## ADDED Requirements

### Requirement: 异步运行期句柄跨线程调度安全（Rust `Send` 约束）
在多线程异步运行时语言（如 Rust Tokio）中，SDK 暴露的全部公开异步方法（覆盖 `AgentServer`、`Session`、`ConversationRegistry`、`ConversationHandle`、`SkillLoader`、`InteractionChannel`、`InteractionSubscription`、`WatchStream` 与可选 MCP 连接方法）返回的 `Future` MUST 满足 `Send` 约束，严禁跨 `.await` 边界持有非 `Send` 同步互斥锁守卫（如 `std::sync::MutexGuard`）。

#### Scenario: Rust Session::resume 与全部公开异步入口可在 tokio::spawn 多线程任务中直接调度
- **WHEN** 宿主在多线程 Tokio 运行时内经 `tokio::spawn` 并发调用 `session.resume(...)` 与其他公开异步 API
- **THEN** 所有公开异步方法均通过编译期 `Send` 静态检查且在等待旧驱动停稳期间不持有 `drivers` 互斥锁，不引发编译错误或线程死锁
