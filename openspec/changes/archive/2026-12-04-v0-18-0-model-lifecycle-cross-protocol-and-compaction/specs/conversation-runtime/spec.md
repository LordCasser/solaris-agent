## MODIFIED Requirements

### Requirement: 统一的 Session 与 ConversationRegistry 核心实体
SDK SHALL 以 `Session` 作为单数据卷持久事务与共享资源边界，并通过会话内的 `ConversationRegistry` 统一管理根对话及全量动态派生的 `Conversation` 实例，SHALL NOT 将会话能力拆分为互斥的 `generation`、`workflow`、`interactive` 或 `loop` 固定通道类型。

每个 `Conversation` SHALL 拥有稳定唯一的 `conversationId`、正交持久记录 `conversation:<conversationId>`、生命周期状态 `'idle' | 'active' | 'paused' | 'closed'` 以及显式驻留策略 `retention: 'persistent' | 'ephemeral'`：
- `retention: 'persistent'` 的对话在单轮推理完成后 SHALL 转入 `'idle'` 并完整保留上下文，支持后续宿主输入或跨对话消息再次激活；
- `retention: 'ephemeral'` 的对话在交付最终轮次输出、失败或被取消后 SHALL 自动推进至终态 `'closed'`、在同一原子提交中取消该对话全部 `status === 'queued'` 的 `pending-directive` 与 `conv:<cid>:inbox:*` 并清空 `stagedBackfills`（同步清空内存指令队列，避免永久毒化 `isPointReady()` / `rewind`）、立即释放父级活跃子对话并发槽位、同步清理该对话名下全部后台任务（含 `detached`），且若其当时为 `foregroundConversationId` MUST 在同一原子提交中将 `foregroundConversationId` 重置为 `session:meta.rootConversationId`，其已提交历史与产物仍可供只读观测。

`Session` SHALL 维护 **根对话存活不变量**、**对称出生模型配置**、**非唤醒配置修改原语**与**前台焦点契约**：
- 三语言 `createSession` 与 `conversations.create`（`CreateConversationOptions`）均 MUST 支持可选 `model?: string`、`effort?: ReasoningEffort | null` 与 `maxOutputTokens?: number | null`，并经三语言统一的出生绑定解析原语落盘（`entry.reasoningEfforts` 省略时三语言统一视为 `[]`；切换至非默认模型时自动将不兼容的 `defaultEffort` 显式置 `null`；`maxOutputTokens` 省略或 `null` 时若 `profile.models.maxOutputTokens` 存在则钳位写入 `min(profile.models.maxOutputTokens, entry.maxOutputTokens)`，否则省略该键；错误详情附带结构化 `allowedModels` / `supportedEfforts`，输出上限越界统一报 `400 invalid-sampling`）；
- 三语言 `createSession` MUST 在 `session:meta` 持久化 `rootConversationId`（缺省为 `'main'`；读取预 `0.17.0` 既有 v6 会话卷时按 `meta.rootConversationId ?? 'main'` 兼容，三语言严禁硬编码字面量 `'main'` 作为业务比较目标，以保留未来切换根对话的演进边界）；只要 `Session` 存在，当前 `rootConversationId` MUST 指向一个存活（非 `'closed'`）对话——`createSession` MUST 拒绝使用 `retention: 'ephemeral'` 的 Profile 创建根对话（返回 `400 invalid-input`、`details: { field: 'profile', reason: 'root-must-be-persistent' }`）；
- `Session` 在三语言统一通过 `conversations.configure(conversationId, patch)` 与 `ConversationHandle.configure(patch)` 提供**不唤醒 `paused`、零幽灵轮、安全边界切换的专用配置修改原语**（`patch` 接受 `{ model?, effort?, maxOutputTokens? }`，至少提供一个字段，不做 `.trim()`，拒绝未知键、非法类型或 `model: null`/空串报 `400 invalid-arguments`；已关闭或正处于关闭屏障的目标报 `409 conversation-closed`）：
  1. **`idle`**：无未消费 `queued` `PendingDirective` 时，基于 `liveSurface` 校验并原位合并更新 `activeBinding`（`model` 变化时原子对账 `BINDING_KEY`，`pointReady` 时落盘安全点），保持 `lifecycle: 'idle'` 零幽灵轮次并返回更新后记录；若存在未消费 `queued` `PendingDirective`，先按 FIFO 顺序全队列投影校验：队中全为纯配置时单批 FIFO 折叠落地保持 `'idle'` 并返回更新后记录，队中含 `message` `followUp` 时按 FIFO 追加为队尾纯配置 `PendingDirective(followUp)` 并在兼容态触发排空（绝不越序覆写），返回当前记录；
  2. **`paused`**：基于 `liveSurface` 校验并直接原位合并更新 `activeBinding`，**严格保持 `lifecycle: 'paused'`、既有 `pauseReason`/`pauseNote` 不变，绝不唤醒暂停中的对话**，并在 `model` 变化时原子对账 `BINDING_KEY` 后返回更新后记录（既有 `directive()` 在 `paused` 态恢复轮次的语义保持不变）；
  3. **`active`**：先按 `activeBinding → queued interrupt → queued steer` 顺序投影基线并叠加本次 `patch`，同时通过本轮锁定 `pinnedCoreSurface` 与实时 `liveSurface` 双重校验（确保本轮采样可用且不引入已退役模型悬空引用，失败返回带 `allowedModels`/`supportedEfforts` 的 `400`），原子持久化一条纯配置 `PendingDirective`（`control: 'steer'`, 无 `message`）并入队驱动器，**不触发中断唤醒**，等待当前工具批合并自然闭合或当前采样步骤结束到达下一个安全 `BoundaryCommit` 时原子生效并对账 `BINDING_KEY`，返回当前已提交的 `ConversationRecord`；
- `Session` 在三语言统一通过 `conversations.close(conversationId)` 与 `ConversationHandle.close()` 提供**幂等收敛式子树关闭**能力（统一返回关闭后的根目标 `ConversationRecord`）：调用前校验会话已打开且 `ensureCompatible()` 通过；若目标为当前 `session:meta.rootConversationId`（含 TS `cancel({ closeConversation: true })`）MUST 以 `409 cannot-close-root`（`details: { conversationId }`）拒绝（结束会话实例请调用 `session.close()`）；对任意非根目标，在登记引用计数内存关闭屏障（`closingConversations`；阻止并发 `submit`/`directive`/`configure`/`resume`/`spawn`/`create`/`drain`/`compact`/`setForeground`/`reparent`［含源与新父］/`send`［`409 target-closed`］/`postEvent`［`409 target-closed`］/`rewind`［`409 rewind-busy`］/`rebind`［`409 session-busy`］、令 `whenIdle` 等待屏障清零且使 `SidebandCommit.recordSyntheticExchange` 跳过处于屏障或已关闭的目标，支持重叠并发 `close()` 互不提前撤防）后，先对整棵子树（`allSubtreeIds`，含已关闭中间节点，早于已关闭快路径返回）收敛中止并静默全部活跃 driver 与 compaction，再单次原子提交结算全部未决 HITL、排队指令、排队信箱、运行中 turn/call、未配对 `assistant(toolCalls)` 与 `purpose ∈ {'turn', 'compaction', 'recall'}` 的孤儿 `pending` `attempt:*`（三语言按各自记录或伴生 `request:<ref>` 定位，TS 同步结清 `compaction`/`recall` `sideband:*`，不触碰合法并发只读 `sideband`/`probe` 尝试），清空 `stagedBackfills`、将所有非关闭子树节点永久置为 `'closed'` 并在前台受影响时重置 `foregroundConversationId` 为 `session:meta.rootConversationId`（有业务结算时记录时间线安全点；纯空闲关闭不新建冗余时间线截点，宿主仍可在既有安全点回退），随后同步触发已结 HITL 清理与状态变更通知并取消安全地停止全子树所有后台任务（含 `detached`）；全路径在途/游离写回（`completeTurn`/`failTurn`［同时核验 `turn.status === 'running'`］/`commitCallTerminal`/approval monitor/`commitBatchReceipts` 等）均 MUST 守卫不得复活或覆写已 `'closed'` 对话；
- 常规 `conversation_cancel` 与默认级联 `cancel()` 在三语言统一保持不关闭 `persistent` 目标与后代（仅 `ephemeral` 按其保留策略自动关闭）；
- `Session` 维护指向当前默认交互焦点的持久字段 `foregroundConversationId`（初始指向 `rootConversationId`），并提供 `setForeground(conversationId)` 原语；当目标不存在、正处于关闭屏障中或已处于 `'closed'` 状态时，`setForeground` SHALL 拒绝切换并返回结构化错误且不产生持久写入。

#### Scenario: 同一 Session 内组合长驻前台对话与一次性子对话
- **WHEN** 宿主创建根 `Conversation`（`retention: 'persistent'`），并在运行中通过 `conversations.create({ profile, model, effort, maxOutputTokens })` 派生 `retention: 'ephemeral'` 的结构化分析子对话
- **THEN** 子对话按指定模型绑定运行并在完成交付后自动进入 `'closed'`、清理其 detached 后台任务且历史可读，根对话完成本轮回复后回到 `'idle'` 并继续接受下一轮输入

#### Scenario: conversations.configure 在 idle/paused/active 三态下严格遵守零幽灵轮、不唤醒暂停与安全边界生效
- **WHEN** 宿主先后对 `idle` 对话、`paused`（等待人工或配额暂停）对话与正在执行工具批的 `active` 对话调用 `conversations.configure(cid, { model: 'p/m2', effort: 'low' })`，再对已 `'closed'` 对话调用 `configure`
- **THEN** `idle` 对话原位更新且保持 `'idle'` 零新轮次；`paused` 对话原位更新且保持 `'paused'`（绝不唤醒、不丢失 `pauseReason` 与挂起 HITL），待后续恢复时立即使用 `'p/m2'`；`active` 对话不中断在途工具等待而在下一 `BoundaryCommit` 原子生效；已 `'closed'` 对话以 `409 conversation-closed` 拒绝

#### Scenario: 动态切换前台焦点拒绝已关闭对话
- **WHEN** 宿主对处于 `'idle'` 或 `'active'` 的子对话调用 `setForeground` 后再对已 `'closed'` 的对话调用 `setForeground`
- **THEN** 第一次切换原子落盘并更新 `foregroundConversationId`，第二次调用返回结构化状态错误且 `foregroundConversationId` 保持第一次切换后的值

#### Scenario: 收敛式子树关闭原子收口全子树并拒绝关闭根对话
- **WHEN** 宿主尝试调用 `session.conversations.close(rootId)`；另在根对话下存在设为前台的 `persistent` 子对话 `P`（含运行中轮次、挂起 HITL、未配对工具调用、`detached` 后台任务以及经已关闭 `ephemeral` 中间节点挂接的活跃 `persistent` 孙对话 `G`），随后调用 `session.conversations.close('P')`
- **THEN** 关闭根对话被 `409 cannot-close-root` 拒绝且零副作用；关闭 `P` 原子收敛关闭 `P` 与 `G`、结清全部 HITL/turn/call/`pending` attempt/未配对工具、停止全部含 `detached` 后台任务、将 `foregroundConversationId` 回退至 `rootConversationId`、立即释放 `maxActiveChildren` 槽位，且关闭后对 `P`/`G` 的并发 `submit`/`configure`/`send` 均被拒绝且只读 `conversation_ask` 仍可用

### Requirement: 声明式 Profile 与三模式 CompletionPolicy 完成门控
SDK SHALL 通过声明式 `Profile` 定义 `Conversation` 的系统指令、模型选择、允许工具集、上下文策略、委派边界、可选任务黑板与 `CompletionPolicy`，并支持三类显式完成模式：
- `mode: 'open'`：模型停止发起工具调用并产出合法助手回复后进入 `CompletionGate`，SHALL NOT 挂载 `submit_turn_output` 工具；
- `mode: 'strict'`：运行时 SHALL 自动挂载内置工具 `submit_turn_output`（若声明 `outputSchema` 则以其作为参数 Schema），模型 MUST 成功调用 `submit_turn_output` 并通过 Schema 校验与可选宿主 `validate(candidate, ctx)`（`ctx` 包含只读 `conversationMetadata`）门控后方可进入后续结算；
- `mode: 'collaborative'`：运行时挂载 `submit_turn_output` 供结构化结论交付，同时允许模型在无挂起任务时以普通助手消息进入 `CompletionGate` 结算回到 `'idle'` 等待后续协作信号。

在 `mode: 'strict'` 下：
1. 若模型未调用 `submit_turn_output` 即结束工具调用，运行时 SHALL 在剩余单轮预算内注入完成义务提示并继续采样；
2. 若 `submit_turn_output` 参数未通过 `outputSchema` 校验或宿主 `validate` 返回 `{ accepted: false, feedback }`，运行时 SHALL 将该调用配对为 `isError: true` 且包含具体错误反馈的标准 `role: 'tool'` 回执，SHALL NOT 回删已采样的 `assistant` 消息，以保持前序 Prefix KV Cache 完整命中。

此外，三种完成模式均 SHALL 支持可选的轮次结算裁决策略（`onBeforeSettle`、命名策略表 `settlePresets` 及单轮打回上限 `maxSettleBounces`，缺省 `5`），允许宿主在 `CompletionGate` 对拟结束的轮次执行确定性规则或零污染 `probe()` 评估并返回 `settle`、`continue(feedback)` 或 `pause(reason)`，无需在 SDK 内硬编码单一的业务 `Goal` 流程。

`Profile.delegation` SHALL 支持可选布尔字段 **`allowConfigure`**（默认 `false`；非布尔值或显式 `null` 在 `defineProfile` / `createAgentServer` / `updateSurface` 双入口报 `400 invalid-profile`；规范表面描述符中将省略项与 `false` 归一化为等价表示；排除于 `implementationHash` v6 之外，对既有 v6 会话零 `409`）。

`Profile.context` SHALL 支持以下受校验软配置字段（全量在 `defineProfile` 与 `createAgentServer`/`updateSurface` 双入口严格校验［非法报 `400 invalid-profile`］，在规范表面描述符中将省略项与显式默认值归一化为等价表示，并保持随 `Profile.context` 整体排除于 `implementationHash` v6 之外，对既有 v6 会话零 `409 implementation-incompatible`）：
- `toolOutputContextRatio`（默认 `0.10`，合法范围为有限实数 `(0, 0.5]`，拒绝布尔值、`NaN`/`Infinity`、越界值、显式 `null` 及同键 camelCase/snake_case 混传）；
- `maxToolOutputBytes`（默认 `262,144`［`256 KiB`］，合法范围为安全正整数 `[4,096, 262,144]`，拒绝非整数、布尔值、越界值、显式 `null` 及同键混传）；
- `compaction` 可选配置：
  - `backgroundTriggerRatio` 与 `blockingLimitRatio`（三语言统一严格校验 `0 < backgroundTriggerRatio < blockingLimitRatio < 1`）；
  - `prompt`（可选非空去空白字符串）；
  - `model`（可选已注册目录模型键，装配/热更新期仅按 `compaction.model` 自身目录能力校验 `compaction.maxOutputTokens` 与 `compaction.effort`；主模型 `profile.models.maxOutputTokens` 仅校验 `profile.models.default` 上限，**严禁拿主模型的 `profile.models.maxOutputTokens` 误校验较小的 `profile.models.allowed` 或 `compaction.model`**）；
  - `toolsMode`（`'inherit' | 'disabled'`，默认 `'inherit'`）；
  - `maxOutputTokens`（可选正整数 `>= 1`；装配/热更新期校验 `<= (compaction.model ?? profile.models.default).maxOutputTokens`，运行期未指定 `compaction.model` 切小模型时自动钳位）；
  - `effort`（可选属于 `REASONING_EFFORTS` 的字符串；装配/热更新期对称校验属于 `(compaction.model ?? profile.models.default).reasoningEfforts`，运行期若仅来自 Profile 配置且未指定 `compaction.model` 而当前活跃模型不支持该档位，自动省略降级以防自动压缩断链）。

#### Scenario: strict 模式候选被宿主校验器驳回后原地纠偏通过
- **WHEN** `Profile` 声明 `completionPolicy: { mode: 'strict', outputSchema, validate }`，首次 `submit_turn_output` 触发 `validate` 返回 `{ accepted: false, feedback: '缺少风险等级字段依据' }`
- **THEN** 运行时保留原 `assistant` 调用并追加带该反馈的 `isError: true` 工具回执触发重采；模型第二次提交合规结构并通过 `validate` 后轮次成功完成并持久化结构化结果

#### Scenario: 无工具单次推理通过 Profile 直接表达
- **WHEN** 宿主以 `tools: []` 与 `completionPolicy: { mode: 'open' }`（或带 `outputSchema` 的 `'strict'`）运行单轮对话
- **THEN** 对话按声明完成无业务工具推理或结构化输出校验，无需单独通道类型

#### Scenario: open 模式配置 onBeforeSettle 自定义 Goal 门控在同一轮内闭环验收
- **WHEN** `Profile` 声明 `mode: 'open'` 并配置 `onBeforeSettle`，模型首次停止工具调用输出阶段小结时 `onBeforeSettle` 返回 `{ action: 'continue', feedback: '请补跑回归测试确认无回归' }`，模型补跑测试后第二次输出结论时返回 `{ action: 'settle' }`
- **THEN** 对话在第一次候选时保持 `'active'` 不假进 `'idle'`，通过成对 `synthetic: true` 回执无缝继续同轮采样，第二次通过门控后才原子进入 `'idle'` 并发出唯一一次 `turn_completed`

#### Scenario: Profile.context 动态工具输出配置校验、热更新归一化与零 v6 漂移
- **WHEN** 宿主声明 `profile.models.maxOutputTokens = 32_768` 并配置较小独立 `context.compaction: { model: 'p/small-8k', maxOutputTokens: 4_096, effort: 'low' }` 及 `delegation: { allowConfigure: true, ... }`；另尝试声明 `blockingLimitRatio = 1.0`、越界 `compaction.maxOutputTokens`、越界 `toolOutputContextRatio`/`maxToolOutputBytes` 或非布尔 `allowConfigure`；再将既有 v6 会话 Profile 的软配置补全默认值并调整为新值
- **THEN** 独立 `compaction.model` 合法装配（不被主模型 `32_768` 误拒）；非法配置在 `defineProfile`/`createAgentServer`/`updateSurface` 均以 `400 invalid-profile` 拒绝；补全默认值 `updateSurface.changed === false`，调整新值 `changed === true` 且对既有 v6 会话零 `409 implementation-incompatible`

### Requirement: 双层工具注册、激活快照与提示词同源装配
SDK SHALL 将全部工具统一归属单一工具抽象，明确划分为 SDK 内置系统级工具（`owner: 'system'`）与使用者注册的领域工具（`owner: 'registered'`），并在使用者注册工具上支持可选中性元数据 `kind`（默认 `'custom'`，MCP 工具为 `'mcp'`，匹配 `^[a-z][a-z0-9_.-]{0,63}$`）、`group`（核心工具恒为 `'default'`；动态组键匹配 `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$` 且禁止为 `'default'`）与 `delivery`（`'eager' | 'deferred'`），使 MCP 工具与其他宿主工具走同一执行与治理管线且便于按类型与分组枚举。

在上下文组装阶段，SDK SHALL 执行分层同源注入并维持确定性出站前缀序：
1. **Layer 4a（系统内置工具指引同源装配）**：每个内置工具（如 `submit_turn_output`、`read_artifact`、`search_tools`、`conversation_spawn`、`conversation_configure`、`conversation_cancel`、`conversation_close`、`conversation_observe`、`conversation_ask`、`conversation_send` 等）的系统提示词片段 MUST 与该工具的能力挂载开关同源判定；当某项内置能力未启用时，其工具 Schema 与对应系统提示词片段 SHALL 同时缺席。
2. **Layer 4b（领域工具 `usagePrompt` 同源装配）**：宿主在注册 `ToolDefinition` 时可提供可选字符串 `usagePrompt`。运行时 MUST 仅对当前 `Conversation` 实际激活与已准入的领域工具按确定性顺序注入非空 `usagePrompt` 至 `system[0]`（Layer 4b）；未选中或尚未经 `search_tools` 准入的延迟工具，其 `usagePrompt` SHALL NOT 进入系统提示词。
3. **四段确定性出站 `tools` 排序**：出站请求 `tools` 数组 MUST 严格按 `[非延迟静态核心工具 (Profile.tools 声明序)] -> [内置系统工具 (固定常量序，委派段为 conversation_spawn -> conversation_configure -> conversation_cancel -> conversation_close -> conversation_observe -> conversation_ask -> conversation_send)] -> [eager 动态组工具 (按 (group, name) ASCII 码点序)] -> [已准入延迟工具 (严格按当前分支成功 search_tools 的 Journal 物理 commitSeq 顺序纯推导)]` 排列，保证跨重启与跨语言逐项一致。

#### Scenario: 禁用能力时零内置提示词泄漏且延迟工具准入后才注入 usagePrompt
- **WHEN** 对话配置 `completionPolicy.mode = 'open'`、启用子对话派生但保持默认 `allowConfigure: false`，且 `kind: 'mcp'` 的延迟工具 B 附带 `usagePrompt`
- **THEN** 初始模型请求中既不包含 `submit_turn_output` 与 `conversation_configure` 的 Schema/提示词，也不包含工具 B 的 `usagePrompt`；仅当工具 B 经 `search_tools` 准入后，后续请求按物理准入序将工具 B 追加至 `tools` 末尾并按 Layer 4b 稳定包含工具 B 的 `usagePrompt`
