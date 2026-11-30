## ADDED Requirements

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
- 若当前轮次仍有未收敛的排队/运行任务（显式跨轮 `detach` 的服务除外），运行时 SHALL 零采样等待其全部排空；
- 等待期间一旦任意后台任务报错失败，运行时 MUST 立即作废当前完成候选（不再等待其余在途慢任务完成）并回流 `BoundaryCommit -> Sampling`；若全部排空后存在模型尚未见过的迟到工具结果，同样回流 `BoundaryCommit`（附带单次 `<tasks view="settled"/>` 标记）由模型重新决策。

#### Scenario: 后台慢工具在模型拟结束轮次时失败触发 CompletionGate 即时抢占重采
- **WHEN** 模型在 2 个后台任务仍在运行时先行输出“操作已提交”进入 `CompletionGate`，随后其中 1 个后台任务率先报错失败而另 1 个仍在运行
- **THEN** `CompletionGate` 立即拦截本轮结束并将失败回执通过 `BoundaryCommit` 交付给模型重新采样，无需干等另一个慢任务超时结束

### Requirement: 面向任意 Conversation 的正交 Directive 事务引擎
SDK SHALL 提供面向 `ConversationRegistry` 内任意 `conversationId` 的统一指令提交接口 `directive(input)`，将控制切入边界 `Control`（`followUp | steer | interrupt | cancel`）与无序正交行为集 `BehaviorSet`（`message`、`model`、`effort`、`maxOutputTokens`、`instructions`、`tools`、`skills`、`timeout`）组合，并通过 `requestId` 保证幂等。

每条 `Directive` MUST 严格经历三阶段事务处理：
1. **无序槽归约（Commutative Reduction）**：将 `behaviors` 数组归约为顺序无关的正交属性槽，同槽出现冲突值时立即以 `400 conflicting-behaviors` 拒绝；
2. **中断前联合预检（Joint Preflight）**：在掐断任何在途流或写入日志前，合成目标绑定 `B_next = merge(B_cur, delta)` 并联合校验目标对话状态、模型/推理强度兼容性、工具白名单子集与输出限额，预检失败保持零副作用；
3. **切入边界原子提交（Atomic Boundary Commit）**：`interrupt` 立即掐断目标对话在途采样/摘要流（保留本对话已派发后台工具及子对话运行；空行为集 `interrupt([])` 使对话驻留于 `Paused`），`steer` 保全当前采样流并在下一 `BoundaryCommit` 原子生效，`cancel` 级联清场目标对话及其后代子树。

#### Scenario: 对正在流式采样且有后台工具的对话执行同轮 interrupt 热切配置并重采
- **WHEN** 宿主提交 `interrupt` 指令并组合 `[effort('high'), message('修正方向')]`（或反序排列）
- **THEN** 两种顺序归约为完全一致的变更集，当前未落盘流式回复立即中止而后台在途慢工具继续运行，新推理强度与修正消息在 `BoundaryCommit` 单批原子落盘并立即启动新一轮采样

#### Scenario: 空行为集 interrupt 使对话驻留于 Paused 直至后续 steer 唤醒
- **WHEN** 宿主对正在采样的对话提交空行为集 `interrupt([])`
- **THEN** 当前采样流中止后对话进入零采样的 `Paused` 状态且后台已派发工具继续运行，直至宿主提交后续 `steer` 指令才原子应用变更并恢复采样
