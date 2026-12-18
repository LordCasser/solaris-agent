## MODIFIED Requirements

### Requirement: 统一的 Session 与 ConversationRegistry 核心实体
SDK SHALL 以 `Session` 作为单数据卷持久事务与共享资源边界，并通过会话内的 `ConversationRegistry` 统一管理根对话及全量动态派生的 `Conversation` 实例，SHALL NOT 将会话能力拆分为互斥的 `generation`、`workflow`、`interactive` 或 `loop` 固定通道类型。

每个 `Conversation` SHALL 拥有稳定唯一的 `conversationId`、正交持久记录 `conversation:<conversationId>`、生命周期状态 `'idle' | 'active' | 'paused' | 'closed'` 以及显式驻留策略 `retention: 'persistent' | 'ephemeral'`：
- `retention: 'persistent'` 的对话在单轮推理完成后 SHALL 转入 `'idle'` 并完整保留上下文，支持后续宿主输入、正式委派或跨对话消息再次激活；
- `retention: 'ephemeral'` 的**非根对话**（三语言自动关闭分支 MUST 同时守卫 `cid !== session:meta.rootConversationId`，纵使面对极端异常记录亦永不自动关闭根对话）在交付最终轮次输出、失败或被取消后 SHALL 自动推进至终态 `'closed'`、使用**不复制原始消息正文的紧凑取消墓碑**取消该对话全部 `status === 'queued'` 的 `pending-directive` 与 `conv:<cid>:inbox:*`、结算任何仍指向该对话的未结案 `delegation:*`（保留该轮真实终态 `completed`/`failed`/`cancelled`，未启队列委派结案为 `'closed'`）、清空 `stagedEvents`（同步清空内存指令队列，避免永久毒化 `isPointReady()` / `rewind`）、立即释放父级 `maxOpenChildren` 并发槽位、同步清理该对话名下全部后台任务（含 `detached`），且若其当时为 `foregroundConversationId` MUST 在同一原子提交中将 `foregroundConversationId` 重置为 `session:meta.rootConversationId`，其已提交历史与产物仍可供只读观测（当积压取消墓碑总序列化字节超过 `512 KiB` 时按有界分批提交避免 `413 record-too-large`）。

`Session` SHALL 维护 **根对话存活不变量**、**对称出生模型配置**、**非唤醒配置修改原语**、**明确四动词生命周期边界**与**前台焦点契约**：
- **四动词正交边界（Pre-1.0 冻结）**：
  - `close()` 严格仅存在于进程资源句柄（`AgentServer`、`Session`、`SessionInspector`、`SkillLoader`、`VolumeLock`），用于可逆释放当前实例与锁，持久数据完整保留可重新打开；**`ConversationHandle` SHALL NOT 提供 `close()` 方法**；
  - `cancel()` 仅停止目标对话在途工作与排队项（支持独立布尔控制 `cascadeChildren` / `reclaimQueuedInputs` / `cancelRunningTools`），`persistent` 对话保留并可继续 `submit()`，`ephemeral` 对话可按保留策略自动结束；**彻底移除 TypeScript 旧版 `cancel({ closeConversation: true })` 选项**（传入 `closeConversation` 以 `400 invalid-input` 拒绝）；
  - `terminate()`（宿主 `conversations.terminate(conversationId)`、`ConversationHandle.terminate()` 与模型内置工具 `conversation_terminate`）使**当前分支**的非根子树不可逆进入终态 `lifecycle: 'closed'` 并立即释放父级 `maxOpenChildren` 槽位，已提交历史与产物仍可只读观测（且可通过 `rewind()` 回退至终结前安全点开启新分支）；
  - `deleteSession()` 物理删除静止会话的持久存储数据。
- **三语言 `ConversationHandle` 统一 5 个提交/控制动词**：`submit`（仅接受与 `session.submit` 一致的消息内容并返回接纳回执；移除 TS 旧版多态 `ConversationHandle.followUp()`，任意 `DirectiveBehavior[]` 追尾统一使用 `directive('followUp', behaviors, options)`）、`steer`、`interrupt`、`directive`、`cancel`（Rust 同步补齐 `ConversationHandle::steer` / `steer_message` / `interrupt` 及其编译期 `Send` 保证）。
- **三语言出生与补丁省略态**：三语言 `createSession` 与 `conversations.create`（`CreateConversationOptions`）均 MUST 支持可选 `model?: string`、`effort?: ReasoningEffort | null` 与 `maxOutputTokens?: number | null`，并经三语言统一的出生绑定解析原语落盘（`entry.reasoningEfforts` 省略时三语言统一视为 `[]`；切换至非默认模型时自动将不兼容的 `defaultEffort` 显式置 `null`；`maxOutputTokens` 省略或 `null` 时若 `profile.models.maxOutputTokens` 存在则钳位写入 `min(profile.models.maxOutputTokens, entry.maxOutputTokens)`，否则省略该键；未知 Profile 统一报 `404 profile-not-found`；错误详情附带结构化 `allowedModels` / `supportedEfforts`，输出上限越界统一报 `400 invalid-sampling`；Rust 共用枚举 `EffortOverride` 与 `MaxOutputTokensOverride` 统一以 `Unspecified / Clear / Set` 表达省略、显式清空与显式设定，`Unspecified` 在出生时按 Profile 解析、在配置补丁时保留当前值）；
- 三语言 `createSession` MUST 在 `session:meta` 持久化 `rootConversationId`（缺省为 `'main'`；三语言严禁硬编码字面量 `'main'` 作为业务比较目标，以保留未来切换根对话的演进边界）；只要 `Session` 存在，当前 `rootConversationId` MUST 指向一个存活（非 `'closed'`）对话——`createSession` MUST 拒绝使用 `retention: 'ephemeral'` 的 Profile 创建根对话（返回 `400 invalid-input`、`details: { field: 'profile', reason: 'root-must-be-persistent' }`）；
- `Session` 在三语言统一通过 `conversations.configure(conversationId, patch)` 与 `ConversationHandle.configure(patch)` 提供**不唤醒 `paused`、零幽灵轮、安全边界切换的专用配置修改原语**（`patch` 接受 `{ model?, effort?, maxOutputTokens? }`，至少提供一个字段，不做 `.trim()`，拒绝未知键、非法类型或 `model: null`/空串报 `400 invalid-arguments`；已关闭或正处于关闭屏障的目标报 `409 conversation-closed`），且三语言宿主入口 MUST 统一返回结构化回执 **`{ conversation, applied: "immediate" | "queued", model, effort?, maxOutputTokens? }`**（其中 `conversation` 为当前已提交记录快照，`applied` 明确区分即时落盘与入队待生效，`model`/`effort?`/`maxOutputTokens?` 为本次接纳后的生效或队列投影预期绑定；当生效/投影 `effort` 为 `null`/未设时 MUST 省略 `effort` 键绝不序列化为 `null`；当 `maxOutputTokens` 清除且无 Profile 默认上限时 MUST 省略 `maxOutputTokens` 键，若存在 Profile 默认上限则返回钳位后的整数 `min(profile.models.maxOutputTokens, entry.maxOutputTokens)`）：
  1. **`idle`**：无未消费 `queued` `PendingDirective` 时，基于 `liveSurface` 校验并原位合并更新 `activeBinding`（`model` 变化时原子对账 `BINDING_KEY`，`pointReady` 时落盘安全点），保持 `lifecycle: 'idle'` 零幽灵轮次并返回 `applied: "immediate"`；若存在未消费 `queued` `PendingDirective`，三语言 MUST 严格按**持久化 FIFO 顺序**（禁止在 `idle` 态按 `control` 二次重排）全队列投影校验：队中全为纯配置时单批 FIFO 折叠落地保持 `'idle'` 并返回 `applied: "immediate"`，队中含 `message` `followUp` 或排队 `delegation` 时按 FIFO 追加为队尾纯配置 `PendingDirective(followUp)` 并在兼容态触发排空（绝不越序覆写），返回 `applied: "queued"` 及投影预期绑定；
  2. **`paused`**：基于 `liveSurface` 校验并直接原位合并更新 `activeBinding`，**严格保持 `lifecycle: 'paused'`、既有 `pauseReason`/`pauseNote` 不变，绝不唤醒暂停中的对话**，并在 `model` 变化时原子对账 `BINDING_KEY` 后返回 `applied: "immediate"`（既有 `directive()` 在 `paused` 态恢复轮次的语义保持不变）；
  3. **`active`**：先按 `activeBinding → queued interrupt → queued steer` 顺序投影基线并叠加本次 `patch`，同时通过本轮锁定 `pinnedCoreSurface` 与实时 `liveSurface` 双重校验（确保本轮采样可用且不引入已退役模型悬空引用，失败返回带 `allowedModels`/`supportedEfforts` 的 `400`），原子持久化一条纯配置 `PendingDirective`（`control: 'steer'`, 无 `message`）并入队驱动器，**不触发中断唤醒**，等待当前工具批合并自然闭合或当前采样步骤结束到达下一个安全 `BoundaryCommit` 时原子生效并对账 `BINDING_KEY`，返回 `applied: "queued"` 与投影预期绑定；
- `Session` 在三语言统一通过 `conversations.terminate(conversationId)` 与 `ConversationHandle.terminate()` 提供**幂等收敛式当前分支子树终结**能力（统一返回终结后的根目标 `ConversationRecord`）：调用前校验会话已打开且 `ensureCompatible()` 通过；若目标为当前 `session:meta.rootConversationId` MUST 以 `409 cannot-close-root`（`details: { conversationId }`）拒绝（释放会话实例请调用 `session.close()`，物理删除请调用 `server.deleteSession()`）；对任意非根目标，在登记引用计数内存关闭屏障（`closingConversations`；阻止并发 `submit`/`directive`/`configure`/`resume`/`spawn`/`delegate`/`create`/`drain`/`compact`/`setForeground`/`reparent`［**覆盖 `newParentId` 及被移动整棵子树内任意节点**］/`send`［`409 target-closed`］/`postToInbox`［`409 target-closed`］/`rewind`［`409 rewind-busy`］/`rebind`［`409 session-busy`］、令 `whenIdle` 等待内存屏障清零且使 `SidebandCommit.recordEvent` 跳过处于屏障或已关闭的目标，支持重叠并发 `terminate()` 互不提前撤防）后，先对整棵子树（`allSubtreeIds`，含已关闭中间节点，早于已关闭快路径返回）收敛中止并静默全部活跃 driver 与 compaction，再按以下容量安全事务收口：
  - **紧凑取消墓碑（零正文复制）**：取消排队 `conv:<cid>:inbox:*` 与 `pending-directive:*` 时 MUST 剥离大体积正文载荷（`content`/`data`/`behaviors`/`message`），仅写入紧凑终态记录（信箱保留 `{ messageId, toConversationId, status: 'cancelled', cancelledAt, fromConversationId?, source?, requestId?, coalesceKey? }`；指令保留 `{ requestId, conversationId, control, status: 'cancelled', cancelledAt, fingerprint?/payloadHash?, delegationRef? }`，保全 `requestId` 幂等冲突检测）；
  - **有界单批或可恢复分批落盘（永不因合法积压报 `413 record-too-large`）**：若全子树结算变更（含未决 HITL、运行中 turn/call［已派发非幂等统一 `result-unknown` + `effectUncertain: true`］、未配对 `assistant(toolCalls)` 取消回执及其 `messageCount` 递增、`purpose ∈ {'turn','compaction'}` 孤儿 `pending` `attempt:*`、未结案 `delegation:*`［OTP `DOWN` 结算 `'closed'`］、紧凑取消墓碑、`stagedEvents: []`、全非关闭节点置 `'closed'` 与前台回退）总序列化字节 `<= 512 KiB`，保持单次原子提交；若超过 `512 KiB`，MUST 按以下三条分批原子不变量落盘：① 首阶段按 `<= 512 KiB` 分批将全子树非关闭节点置 `'closed'`/`closedAt`/`stagedEvents: []`，且**首批 MUST 原子落盘目标根 `targetId` 置 `'closed'`、`foregroundConversationId` 回退与紧凑持久子树关闭意图记录 `subtree-close:<targetId>`（`status: 'closing'`）**，使即便在 Phase 1 跨批封后代途中崩溃，任何尚未落盘 `'closed'` 的后代亦立即被禁止接纳新工作并由 `recover()` 识别该意图继续封口与清扫（绝不误关自闭 `ephemeral` 父节点合法遗留的 `persistent` 子对话）；② 每条未配对工具取消回执 `conv:<tid>:msg:<idx>` MUST 与对应 `conversation:<tid>.messageCount` 递增**位于同一原子批次**（绝不出现消息与计数跨批错位）；③ `safePoint: true` 与覆盖子树内全部活跃 `subtree-close:*` 意图的结案清除 MUST 仅在**最终收口批次**提交（含崩溃重试或祖先 `terminate()` 覆盖嵌套崩溃意图时完整清扫全部残余 Phase 2/3 记录）；其余结案与紧凑取消墓碑按每批 `<= 512 KiB` 确定性提交（未清除 `subtree-close:*` 期间 `pointReady()` 恒为 `false`，重开后 `recover()` 自动完成剩余后代封口并按同样 `<= 512 KiB` 有界分批收口剩余残留）；随后同步触发已结 HITL 清理、状态变更通知并取消安全地停止全子树所有后台任务（含 `detached`）；全路径在途/游离写回均 MUST 守卫不得复活或覆写已 `'closed'` 对话；
- 常规 `conversation_cancel` 与默认级联 `cancel()` 在三语言统一保持不关闭 `persistent` 目标与后代（仅 `ephemeral` 按其保留策略自动关闭）；
- `Session` 维护指向当前默认交互焦点的持久字段 `foregroundConversationId`（初始指向 `rootConversationId`），并提供 `setForeground(conversationId)` 原语；当目标不存在、正处于关闭屏障中或已处于 `'closed'` 状态时，`setForeground` SHALL 拒绝切换并返回结构化错误且不产生持久写入。

#### Scenario: 同一 Session 内组合长驻前台对话与一次性子对话
- **WHEN** 宿主创建根 `Conversation`（`retention: 'persistent'`），并在运行中通过 `conversations.create({ profile, model, effort, maxOutputTokens })` 派生 `retention: 'ephemeral'` 的结构化分析子对话
- **THEN** 子对话按指定模型绑定运行并在完成交付后自动进入 `'closed'`、清理其 detached 后台任务且历史可读，根对话完成本轮回复后回到 `'idle'` 并继续接受下一轮输入

#### Scenario: conversations.configure 在 idle/paused/active 三态下严格遵守零幽灵轮、不唤醒暂停与安全边界生效
- **WHEN** 宿主先后对 `idle` 对话（含持久化顺序为 `[1: followUp(model=A), 2: steer(model=B)]` 的纯配置队列）、`paused` 对话与正在执行工具批的 `active` 对话调用 `conversations.configure(cid, patch)`（含 `effort: null` 清除），再对已 `'closed'` 对话调用 `configure`
- **THEN** `idle` 空闲纯配置队列在三语言均严格按持久化 FIFO 折叠落盘为模型 `B`（零模型调用）并返回 `{ conversation, applied: "immediate", model: "B", ... }`（清除 `effort` 时省略 `effort` 键）；`paused` 原位更新且保持 `'paused'` 返回 `applied: "immediate"`；`active` 不中断在途工具等待，返回 `{ conversation, applied: "queued", model: projectedModel, ... }` 并在下一 `BoundaryCommit` 生效；已 `'closed'` 对话报 `409 conversation-closed`

#### Scenario: 动态切换前台焦点拒绝已关闭对话
- **WHEN** 宿主对处于 `'idle'` 或 `'active'` 的子对话调用 `setForeground` 后再对已 `'closed'` 的对话调用 `setForeground`
- **THEN** 第一次切换原子落盘并更新 `foregroundConversationId`，第二次调用返回结构化状态错误且 `foregroundConversationId` 保持第一次切换后的值

#### Scenario: 收敛式子树关闭原子收口全子树并拒绝关闭根对话
- **WHEN** 宿主尝试调用 `session.conversations.terminate(rootId)`；另在根对话下存在设为前台的 `persistent` 子对话 `P`（含运行中轮次、挂起 HITL、未配对工具调用、`detached` 后台任务以及经已关闭 `ephemeral` 中间节点挂接的活跃 `persistent` 孙对话 `G`）：先对 `P` 调用 `P.cancel()` 并再次调用 `P.submit('continue')`，随后调用 `P.terminate()`（另验 `conversations.terminate('P')` 幂等）并尝试 `P.submit('after terminate')`
- **THEN** 终结根对话被 `409 cannot-close-root` 拒绝且零副作用；`P.cancel()` 停止当前工作后 `P` 保留存活且后续 `P.submit('continue')` 正常接纳执行；`P.terminate()` 原子终结 `P` 与 `G`、结清全部残余与 `detached` 后台任务、将 `foregroundConversationId` 回退至 `rootConversationId`、立即释放 `maxOpenChildren` 槽位，终结后历史仍可读且 `P.submit('after terminate')`、`configure`、`send`、`delegate` 均以 `409 conversation-closed` / `409 target-closed` 拒绝（只读 `conversation_ask` 仍可用）

### Requirement: 声明式 Profile 与三模式 CompletionPolicy 完成门控
SDK SHALL 通过声明式 `Profile` 定义 `Conversation` 的系统指令、模型选择、允许工具集、上下文策略、委派边界、可选任务黑板与 `CompletionPolicy`，并支持三类显式完成模式：
- `mode: 'open'`：模型停止发起工具调用并产出合法助手回复后进入 `CompletionGate`，SHALL NOT 挂载 `submit_turn_output` 工具；
- `mode: 'strict'`：运行时 SHALL 自动挂载内置工具 `submit_turn_output`（若声明 `outputSchema` 则以其作为参数 Schema），模型 MUST 成功调用 `submit_turn_output` 并通过 Schema 校验与可选宿主 `validate(candidate, ctx)`（`ctx` 包含只读 `conversationMetadata`）门控后方可进入后续结算；
- `mode: 'collaborative'`：运行时挂载 `submit_turn_output` 供结构化结论交付，同时允许模型在无挂起任务时以普通助手消息进入 `CompletionGate` 结算回到 `'idle'` 等待后续协作信号。

在 `mode: 'strict'` 下：
1. 若模型未调用 `submit_turn_output` 即结束工具调用，运行时 SHALL 在剩余单轮预算内注入原生 `role: 'event'`（`strict_mode_nudge`）完成义务提示并继续采样；
2. 若 `submit_turn_output` 参数未通过 `outputSchema` 校验或宿主 `validate` 返回 `{ accepted: false, feedback }`，运行时 SHALL 将该调用配对为 `isError: true` 且包含具体错误反馈的标准 `role: 'tool'` 回执，SHALL NOT 回删已采样的 `assistant` 消息，以保持前序 Prefix KV Cache 完整命中。

此外，三种完成模式均 SHALL 支持可选的轮次结算裁决策略（`onBeforeSettle`、命名策略表 `settlePresets` 及单轮打回上限 `maxSettleBounces`，缺省 `5`），允许宿主在 `CompletionGate` 对拟结束的轮次执行确定性规则或零污染 `probe()` 评估并返回 `settle`、`continue(feedback)` 或 `pause(reason)`，无需在 SDK 内硬编码单一的业务 `Goal` 流程。

`Profile.delegation` SHALL 支持可选布尔字段 **`allowConfigure`**（默认 `false`；非布尔值或显式 `null` 在 `defineProfile` / `createAgentServer` / `updateSurface` 双入口报 `400 invalid-profile`；规范表面描述符中将省略项与 `false` 归一化为等价表示；排除于 `implementationHash` v8 之外）。

`Profile.context` SHALL 支持以下受校验软配置字段（全量在 `defineProfile` 与 `createAgentServer`/`updateSurface` 双入口严格校验［非法报 `400 invalid-profile`］，在规范表面描述符中将省略项与显式默认值归一化为等价表示，并保持随 `Profile.context` 整体排除于 `implementationHash` v8 之外）：
- `toolOutputContextRatio`（默认 `0.10`，合法范围为有限实数 `(0, 0.5]`，拒绝布尔值、`NaN`/`Infinity`、越界值、显式 `null` 及同键 camelCase/snake_case 混传）；
- `maxToolOutputBytes`（默认 `262,144`［`256 KiB`］，合法范围为安全正整数 `[4,096, 262,144]`，拒绝非整数、布尔值、越界值、显式 `null` 及同键混传）；
- `compaction` 可选配置：`backgroundTriggerRatio` 与 `blockingLimitRatio`（`0 < backgroundTriggerRatio < blockingLimitRatio < 1`）、`prompt`、`model`、`toolsMode`、`maxOutputTokens`、`effort` 维持既有双入口校验与独立能力归属契约；
- `recall` 可选配置：`maxPageBytes`（默认 `16,384`，合法区间 `[2,048, 65,536]`）与 `spineMaxBytes`（默认 `2,048`，合法区间 `[0, 8,192]`），四语言统一移除旧 `synthesis`/`recall_synthesis`/`RecallSynthesis`。

#### Scenario: strict 模式候选被宿主校验器驳回后原地纠偏通过
- **WHEN** `Profile` 声明 `completionPolicy: { mode: 'strict', outputSchema, validate }`，首次 `submit_turn_output` 触发 `validate` 返回 `{ accepted: false, feedback: '缺少风险等级字段依据' }`
- **THEN** 运行时保留原 `assistant` 调用并追加带该反馈的 `isError: true` 工具回执触发重采；模型第二次提交合规结构并通过 `validate` 后轮次成功完成并持久化结构化结果

#### Scenario: 无工具单次推理通过 Profile 直接表达
- **WHEN** 宿主以 `tools: []` 与 `completionPolicy: { mode: 'open' }`（或带 `outputSchema` 的 `'strict'`）运行单轮对话
- **THEN** 对话按声明完成无业务工具推理或结构化输出校验，无需单独通道类型

#### Scenario: open 模式配置 onBeforeSettle 自定义 Goal 门控在同一轮内闭环验收
- **WHEN** `Profile` 声明 `mode: 'open'` 并配置 `onBeforeSettle`，模型首次停止工具调用输出阶段小结时 `onBeforeSettle` 返回 `{ action: 'continue', feedback: '请补跑回归测试确认无回归' }`，模型补跑测试后第二次输出结论时返回 `{ action: 'settle' }`
- **THEN** 对话在第一次候选时保持 `'active'` 不假进 `'idle'`，通过原生 `role: 'event'`（`completion_settle_feedback`）无缝继续同轮采样，第二次通过门控后才原子进入 `'idle'` 并发出唯一一次 `turn_completed`

#### Scenario: Profile.context 动态工具输出配置校验、热更新归一化与零 v6 漂移
- **WHEN** 宿主声明 `profile.models.maxOutputTokens = 32_768` 并配置较小独立 `context.compaction: { model: 'p/small-8k', maxOutputTokens: 4_096, effort: 'low' }` 及 `delegation: { allowConfigure: true, ... }`；另尝试声明 `blockingLimitRatio = 1.0`、越界 `compaction.maxOutputTokens`、越界 `toolOutputContextRatio`/`maxToolOutputBytes` 或非布尔 `allowConfigure`；再将既有 v7 会话 Profile 的软配置补全默认值并调整为新值
- **THEN** 独立 `compaction.model` 合法装配（不被主模型 `32_768` 误拒）；非法配置在 `defineProfile`/`createAgentServer`/`updateSurface` 均以 `400 invalid-profile` 拒绝；补全默认值 `updateSurface.changed === false`，调整新值 `changed === true` 且对既有 v7 会话零 `409 implementation-incompatible`
