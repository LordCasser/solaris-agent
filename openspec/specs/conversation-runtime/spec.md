# conversation-runtime Specification

共同 Schema：`conversation-runtime@2.0.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.zh-CN.md#版本与兼容性)。

## Purpose

定义统一的 `Session`、`ConversationRegistry`、声明式 `Profile`（含三模式 `CompletionPolicy`）、双层工具装配、纯拓扑结构守卫与三维解耦配额契约，彻底取代历史四类独立 channel 抽象与内置 IAM 鉴权。

## Requirements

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

### Requirement: 双层工具注册、激活快照与提示词同源装配
SDK SHALL 将全部工具统一归属单一工具抽象，明确划分为 SDK 内置系统级工具（`owner: 'system'`）与使用者注册的领域工具（`owner: 'registered'`），并在使用者注册工具上支持可选中性元数据 `kind`（默认 `'custom'`，MCP 工具为 `'mcp'`，匹配 `^[a-z][a-z0-9_.-]{0,63}$`）、`group`（核心工具恒为 `'default'`；动态组键匹配 `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$` 且禁止为 `'default'`）与 `delivery`（`'eager' | 'deferred'`），使 MCP 工具与其他宿主工具走同一执行与治理管线且便于按类型与分组枚举。

在上下文组装阶段，SDK SHALL 执行分层同源注入并维持确定性出站前缀序：
1. **Layer 4a（系统内置工具指引同源装配）**：每个内置工具（如 `submit_turn_output`、`read_artifact`、`search_tools`、`conversation_spawn`、`conversation_configure`、`conversation_cancel`、`conversation_terminate`、`conversation_observe`、`conversation_ask`、`conversation_delegate`、`conversation_send` 等）的系统提示词片段 MUST 与该工具的能力挂载开关同源判定；当某项内置能力未启用时，其工具 Schema 与对应系统提示词片段 SHALL 同时缺席。
2. **Layer 4b（领域工具 `usagePrompt` 同源装配）**：宿主在注册 `ToolDefinition` 时可提供可选字符串 `usagePrompt`。运行时 MUST 仅对当前 `Conversation` 实际激活与已准入的领域工具按确定性顺序注入非空 `usagePrompt` 至 `system[0]`（Layer 4b）；未选中或尚未经 `search_tools` 准入的延迟工具，其 `usagePrompt` SHALL NOT 进入系统提示词。
3. **四段确定性出站 `tools` 排序**：出站请求 `tools` 数组 MUST 严格按 `[非延迟静态核心工具 (Profile.tools 声明序)] -> [内置系统工具 (固定常量序，委派段为 conversation_spawn -> conversation_configure -> conversation_cancel -> conversation_terminate -> conversation_observe -> conversation_ask -> conversation_delegate -> conversation_send)] -> [eager 动态组工具 (按 (group, name) ASCII 码点序)] -> [已准入延迟工具 (严格按当前分支成功 search_tools 的 Journal 物理 commitSeq 顺序纯推导)]` 排列，保证跨重启与跨语言逐项一致。

#### Scenario: 禁用能力时零内置提示词泄漏且延迟工具准入后才注入 usagePrompt
- **WHEN** 对话配置 `completionPolicy.mode = 'open'`、启用子对话派生但保持默认 `allowConfigure: false`，且 `kind: 'mcp'` 的延迟工具 B 附带 `usagePrompt`
- **THEN** 初始模型请求中既不包含 `submit_turn_output`、`conversation_configure` 与已退役的 `conversation_close` 的 Schema/提示词，也不包含工具 B 的 `usagePrompt`；仅当工具 B 经 `search_tools` 准入后，后续请求按物理准入序将工具 B 追加至 `tools` 末尾并按 Layer 4b 稳定包含工具 B 的 `usagePrompt`

### Requirement: 纯粹的跨 Conversation 结构与协作合法性守卫
SDK SHALL NOT 执行宿主业务主体身份鉴权（`Principal`）、三态授权回调（`authorize`）或数据血缘撤权过滤（`sources`）；宿主业务权限由宿主应用在调用 SDK 前或业务工具执行体内自行裁决。SDK MUST 强制维护以下跨 `Conversation` 结构与协作合法性不变量：
1. **中性工具池边界（`toolPool`）**：每个 `Conversation` 在 `SESSION_SCHEMA_VERSION = 7` 下持久化其工具池配置 `toolPool`（判别联合：`{ mode: 'locked', tools }` 或 `{ mode: 'dynamic', allowedTools?, allowedGroups? }`，默认 `'locked'`）。是否锁止或允许随 `HostSurface` 动态刷新由业务按 `Profile` 或宿主创建接口决定；当模型经 `conversation_spawn` 委派派生子对话时，子对话的工具池边界 MUST 基于父对话池边界（不含内存覆盖与临时收窄）严格单调不扩张（`locked` 父不可派生 `dynamic` 子；`dynamic` 子对话必须物化 `allowedTools` 与规范前缀交集 `allowedGroups`）；任何 `reparent` 操作均 SHALL NOT 将 `'locked'` 转为 `'dynamic'` 或扩张工具池。
2. **代数深度双重边界**：每个 `Conversation` 同时受全局 `maxDepth` 与自父节点单调递减的 `remainingDepth` 约束；任一余量为 `0` 时禁止继续派生子对话（越界统一报 `409 max-depth-exceeded`）。
3. **直接子对话开放名额上限（`maxOpenChildren`）**：每个父对话可同时占用的直接子对话名额上限，包含所有未关闭的直接子对话（`idle | active | paused`）以及正在创建的派生预留（`pendingSpawn`）；长驻专家回到 `idle` 后继续占位，终结进入 `'closed'` 后立即释放该名额，允许父对话在后续波次继续派生新子对话；越界统一报 **`409 max-open-children`** 且全路径（`create`/`spawn`/`reparent`）附纯结构化 `details: { parentId, limit }`，不泄露模型内置工具名（Python 接受 `"maxOpenChildren"`/`"max_open_children"` 并在双别名混传时以 `400 invalid-profile` 拒绝）。
4. **严格后代取消与终结边界**：`conversation_cancel`、`conversation_terminate` 与 `conversation_configure` 仅允许严格祖先对话对后代节点发起，并在单写锁内原子校验严格后代关系；尝试操作自身、祖先、兄弟或无关分支对话时 SHALL 拒绝并返回结构化错误 `403 not-descendant`。
5. **动态重挂载四项原子预检与容量安全分片（`reparent`）**：调用 `reparent(conversationId, newParentId)` 时，运行时 MUST 在同一原子事务内验证：① 不存在未收尾的活跃 `subtree-reparent:*` 意图（否则报 `409 invalid-reparent`、`reason: 'reparent-recovery-pending'`；**在存在活跃 `subtree-reparent:*` 恢复屏障期间，`conversations.create()` 与 `rewind()` 亦 MUST 拒绝直至显式 `recover()` 收敛所有后代的 `depth`/`remainingDepth`/`maxDepthCeiling`**）；目标非根且目标、**被移动子树 `subtree(conversationId)` 内的全部节点**及 `newParentId` 均未 `'closed'` 且**均不处于 `closingConversations` 内存关闭屏障中**（目标或 `newParentId` 或移动子树任一节点在关闭屏障中报 `409 conversation-closed`，根/已关闭报 `409 invalid-reparent`）；② `newParentId` 不等于目标自身且不是目标的后代（保持有根树无环，否则四语言统一报 **`409 reparent-cycle`**）；③ 目标子树最大相对高度叠加到 `newParentId` 后不越过 `maxDepth` 且不突破原出生 `remainingDepth`（否则统一报 **`409 max-depth-exceeded`**）；④ 若目标未 `'closed'`，`newParentId` 当前开放子对话数（含预留）未满 `maxOpenChildren`（否则四语言统一报 **`409 max-open-children`** 并附 `{ parentId, limit }`）。任一条件不满足时 SHALL 整体拒绝且零状态变更；`reparent` 仅迁移树监督归属，不改变任何既有在途正式委派的 `delegatorTurnId` 交付归属。在持久化写入阶段：**若目标为无后代的叶子对话（仅 1 条记录变动），MUST 直接单批原子提交 `[targetChange]`（不额外写入 `subtree-reparent:*` 意图），使所有合法创建的大指令叶子对话均可无障碍重挂**；若存在后代且全子树变更超过 `512 KiB`，启用可恢复 `subtree-reparent:<targetId>` 屏障分片提交（当 `[intent, targetChange]` 合并会超过单行安全上限时拆为 Batch 0 仅写 `intent` → Batch 1 仅写 `targetChange` → Batch 2..N 按 BFS 分片提交后代，单条超过 `512 KiB` 且合法 `< 1 MiB` 的记录独占一片 → 尾批清除墓碑），且崩溃后 `recover()` MUST 完整恢复目标与全部后代的 `parentId`/`depth`/`remainingDepth`（以及 `maxDepthCeiling`）。

#### Scenario: 子对话关闭后立即释放活跃并发配额
- **WHEN** 父对话配置 `maxOpenChildren = 2`，先后派生持久子对话 C1、C2（两者均回到 `idle` 占位），再尝试派生 C3，随后终结 C1 后再次派生 C3
- **THEN** `idle` 状态的 C1 与 C2 共同占满名额使首次派生 C3 报 `409 max-open-children { parentId, limit: 2 }`；C1 经 `terminate()` / `conversation_terminate` 进入 `'closed'` 后立即释放名额，再次派生 C3 成功获准

#### Scenario: 动态重挂载阻断环路与越权取消
- **WHEN** 树结构为 `Root -> A -> B`，尝试执行 `reparent('A', 'B')` 或由 `B` 对 `A` 调用 `conversation_cancel` 或 `conversation_terminate`
- **THEN** `reparent` 因环路预检失败被原子拒绝并返回 `409 reparent-cycle`，`conversation_cancel` 与 `conversation_terminate` 均返回 `not-descendant` 错误，树拓扑、各对话 `toolPool` 与 `A` 的运行状态保持不变

### Requirement: 三维解耦配额与按轮归零预算
SDK SHALL 将执行边界正交解耦为三类独立机制，并支持在 `Profile.limits` 声明步内模型重试策略 `modelRetry`：
1. **单轮软自主预算（Per-Turn Soft Autonomy Budgets）**：包含 `maxTurnSteps`、`maxTurnModelCalls`、`maxTurnToolCalls` 与 `turnDurationMs`，仅统计当前 `Conversation` 单次从 `'idle'` 进入 `'active'` 直至本轮结束期间的前台消耗；每次对话回到 `'idle'` 时，上述单轮计数器 MUST 全部自动归零。达到单轮上限时，对话完成当前配对收口并优雅结束本轮（或进入可恢复暂停），不损毁会话。步内模型重试不重复扣减 `maxTurnSteps`，仅在实际发出下一次尝试时计入 `maxTurnModelCalls` 并严格受剩余 `turnDurationMs` 约束；本对话等待自身 HITL 交互或全部未结案委派均处于 HITL 阻塞（POSIX `SIGTTIN`）期间，`turnDurationMs` 活跃计时时钟自动冻结。
2. **单步存活性看门狗与步内重试策略（Step Liveness Watchdogs & `modelRetry`）**：
   - 包含模型流式空闲超时 `streamIdleTimeoutMs`（每收到有效流分片即刷新计时，超时在三语言统一抛出可重试 `ModelError('stream-idle-timeout', retryable: true)` 并附 `{ limit, elapsedMs }` 详情，其中 `elapsedMs` 为自本次尝试启动起钳位至 `0..=86_400_000` 的总耗时毫秒数）与单工具调用执行超时 `toolExecutionTimeoutMs`（超时仅终止该慢工具并生成超时错误回执，不连带杀死同对话其他健康工具）；
   - `Profile.limits.modelRetry` 可选声明 `{ maxAttempts?: 1..=10 (默认 4), initialDelayMs?: 0..=60_000 (默认 500), maxDelayMs?: 0..=300_000 (默认 30_000), retryOnMidStream?: boolean (默认 true) }`；校验按缺省回填后的有效值强制 `effectiveMaxDelayMs >= effectiveInitialDelayMs`（即使 `maxAttempts === 1`），非法字段、同键 camelCase/snake_case 混传、非法类型或越界值在 `defineProfile` / `createAgentServer` / `updateSurface` 装配期均以 `400 invalid-profile` 拒绝；省略 `modelRetry`、空对象 `{}` 与显式全默认值 MUST 在规范表面描述符中归一化为同一 4 字段规范对象；`limits.modelRetry` 属于软运行参数，不进入 `implementationHash` v7，但纳入规范表面描述符使 `updateSurface` 可感知变更；`session.updateLimits` 仅接纳既有标量限额键，传入未知键或非标量键（含 `modelRetry`）MUST 以 `400 invalid-limits` 拒绝。
3. **可选会话累计安全水位（Session Cumulative Watermark，确认下界口径）**：当宿主配置 `maxSessionTokens`（三语言全路径含 `resume()` / `resumeAll()` / `directive()` / `BoundaryCommit` 统一按显式会话覆写优先［显式 `null` 清除 Profile 限额；未设覆写时回落目标对话所属 `profile.limits.maxSessionTokens`］解析有效上限）时，三语言 MUST 独立计算整会话全部物理分支唯一 `attempt` 上**仅由 `finalFields` 最终确认的 `input` 与 `output` 之和**（`confirmedSessionTokensLowerBound`，绝不直接读取 `totals.tokens.total`［因为任一不完整尝试会将其置为 `null`］，亦不被未确认的临时流式快照误触发；安全整数求和溢出报 `503 usage-overflow`）。当该确认下界达到或超过有效 `maxSessionTokens` 时，对话 SHALL 在安全边界转入 `'paused'`（原因标记为 `quota_paused`）；在未通过 `updateLimits` 提升或清除上限前，对 `quota_paused` 对话调用 `resume()`、`resumeAll()` 或任何唤醒性 `directive()`（除 `cancel` 与空 `interrupt([])`）均 MUST 在三语言统一以 **`429 session-token-quota-reached`**（`details: { limit, actual }`）零副作用拒绝，提升上限后再调用 `resume()` 或 `resumeAll()` 从原断点继续推进；对 `closed`/关闭屏障目标调 `resume()` 报 `409 conversation-closed`，对存在待排空 `pending-directive` 或无挂起 `ask_user` 的 `wake: 'always'` 收件箱的 `idle` 对话调 `resume()` 执行排空，其余 `idle`/`active` 目标三语言统一报 **`409 not-paused`**。

#### Scenario: 长驻对话跨多轮交互不因单轮步数预算累积耗尽
- **WHEN** 对话配置 `maxTurnSteps = 5`，第 1 轮交互消耗 4 步后回到 `'idle'`，宿主随后发起第 2 轮输入并需要执行 4 步
- **THEN** 第 2 轮开始时单轮步数计数从 `0` 重新起算并顺利完成全部 4 步，不会因两轮合计 8 步而报错

#### Scenario: 会话级 Token 水位触发可恢复暂停与提额续跑
- **WHEN** 会话通过 `Profile.limits.maxSessionTokens = 50000` 配置上限，同时存在一次缺 `output` 的不完整尝试（使 `totals.tokens.total === null`）且已确认下界累计达 `50200`；宿主先直接调用 `resume()` 与 `resumeAll()`，再调用 `updateLimits({ maxSessionTokens: 100000 })` 后调用 `resume()`
- **THEN** 即使 `totals.tokens.total === null` 且未通过 `updateLimits` 写入覆写，确认下界仍准确触发 `'paused'`（`quota_paused`）；提额前 `resume()` 与 `resumeAll()` 在三语言统一报 `429 session-token-quota-reached { limit: 50000, actual: 50200 }`；提额后 `resume()` 成功继续执行并返回 `{ conversationId, turnId, status: "resumed" }`

#### Scenario: 非法 modelRetry 配置被装配期拒绝，合法调整不触发旧会话实现漂移
- **WHEN** 宿主声明 `limits.modelRetry: { maxAttempts: 0 }`、`{ initialDelayMs: 40000 }`（违反默认 `maxDelayMs = 30000`）或向 `updateLimits` 传入 `modelRetry`；另将既有 v7 会话所属 Profile 的 `limits.modelRetry` 由默认值调整为 `{ maxAttempts: 2, initialDelayMs: 100 }`
- **THEN** 非法 Profile 配置在 `defineProfile`/`createAgentServer`/`updateSurface` 立即以 `400 invalid-profile` 拒绝，向 `updateLimits` 传 `modelRetry` 以 `400 invalid-limits` 拒绝；合法调整对既有 v7 会话零 `409 implementation-incompatible` 且经 `updateSurface` 返回 `changed: true`（而将省略项显式补全为等价默认值返回 `changed: false`）

### Requirement: 对话级自定义隔离元数据（Conversation Metadata）与工具上下文只读透传
宿主侧编程接口 `CreateSessionOptions`（根对话）与 `CreateConversationOptions`（派生对话）SHALL 支持可选结构化 JSON 对象 `metadata`（上限 `16 KiB`；非对象或超限输入以 `400 invalid-input` 拒绝；该字段严格属宿主权威控制面，严禁向模型工具入参开放写入）：
- 该 `metadata` MUST 原样持久化于对应 `conv:<conversationId>` 记录并在对话视图中可读；当模型通过 `conversation_spawn` 派生子对话时，若宿主在 `AgentServerOptions` 配置了统一派生解析钩子 `resolveSpawn`（`v0.9.0` 已彻底移除 `resolveSpawnMetadata`，不保留兼容别名），运行时 SHALL 依据其返回的 `SpawnResolution.metadata` 绑定子对话元数据（省略时默认只读继承父对话绑定的宿主 `metadata`，返回 `null` 时显式清空）；
- 每次在该对话上调度执行领域工具、评估动态工具审批策略（`ApprovalEvaluationContext`）、执行结构化交付校验（`TurnValidationContext`）或执行轮次结算门控（`TurnSettleContext`）时，运行时 MUST 在对应上下文对象上只读暴露该对话绑定的 `conversationMetadata`，使宿主回调可据此隔离工作目录、沙盒或租户上下文而无需在 SDK 内置领域概念。

#### Scenario: 为子对话绑定工作树隔离元数据并在领域工具上下文读取
- **WHEN** 宿主以 `metadata: { worktree: '/tmp/wt-1', branch: 'feat/x' }` 创建子对话 `C1` 并在 `C1` 内触发领域工具执行
- **THEN** `C1` 的持久化对话记录包含该 `metadata`，且领域工具收到的 `ToolContext.conversationMetadata` 精确等于 `{ worktree: '/tmp/wt-1', branch: 'feat/x' }`

#### Scenario: 为子对话绑定工作树隔离元数据并在工具及审批与完成门控上下文一致读取
- **WHEN** 宿主配置 `resolveSpawn` 为每个派生子对话返回 `{ metadata: { worktree: '/tmp/wt-child-1' } }`，子对话触发动态 `approvalPolicy`、领域工具执行、`CompletionPolicy.validate` 及 `onBeforeSettle`
- **THEN** 子对话持久化记录保存 `{ worktree: '/tmp/wt-child-1' }`，且 `ApprovalEvaluationContext`、`ToolContext`、`TurnValidationContext` 与 `TurnSettleContext` 中读取到的 `conversationMetadata` 均精确等于该对象

### Requirement: 对话出生固定技能与指令预设的对称入口、单一事实源与轮次技能快照锁定
SDK SHALL 在根对话创建（`createSession`）、宿主创建子对话（`conversations.create`）与模型委派派生（`conversation_spawn` + `resolveSpawn`）三个对话出生入口对称支持初始化规范化 `ActiveBinding` 字段 `loadedSkills` 与 `instructionPreset`：
- `activeBinding.loadedSkills` SHALL 为当前对话 Layer 3 系统提示词固定技能的**唯一事实源**（出生时按入口规则完成初始化：显式传入 `skills` 时逐项校验存在于实时 `HostSurface.skills` 且在 Profile 允许集内，否则分别报 `400 skill-not-registered` / `400 skill-not-allowed`；省略时取 `Profile.knowledge.defaultSkills` 与实时 `HostSurface.skills` 的交集，不再因磁盘删除某默认技能而崩溃创建），通过 `Directive({ type: 'skills', skills })` 可精确替换该列表（传入 `[]` 显式清空全部固定技能；活跃轮中 `steer`/`interrupt` 对齐 Turn-Start 锁定的 `pinnedSurface.skills` 校验；已排队技能指令在事后 drain 遇技能刚被删除时按已持久化列表落盘并由渲染期安全跳过）；
- Layer 3 系统提示词渲染 `activeBinding.loadedSkills` 时，MUST 从本轮锁定的内存 `HostSurfaceSnapshot.skills` 中按 **`liveCatalog ∩ profileAllowed`** 实时解析正文；已被删除或撤权的技能 ID 在渲染期安全省略（绝不改写 `journal.jsonl` 亦不触发错误，若后续恢复存在且仍被允许则自动重新生效）；
- `activeBinding.instructionPreset` SHALL 持久化指令预设键名，且三语言 MUST 停止在对话出生时将 `profile.instructions` 拷贝固化进 `activeBinding.instructions`；轮次装配时实时从 `profile.instructionPresets[instructionPreset]` 或 `profile.instructions` 解析 Layer 2 指令（`Directive({ type: 'instructions', preset: null })` 统一清空预设回归 `profile.instructions`）；
- 三语言 `TurnDriver` MUST 在轮次接纳（Turn Start）与恢复待决交互时同步捕获并锁定不可变内存 **`HostSurfaceSnapshot`**（零磁盘技能文件读取）贯穿整轮，防止轮内 `SkillLoader` 重载或 `updateSurface({ skills })` 改变本轮 Layer 3 破坏 Prefix KV Cache；同时 `load_skill` 等控制车道内置工具 SHALL NOT 写入 `call.schedule.content` 调度缓存，确保开启 `toolScheduling` 时内联技能回执绝不触发 `503 corrupt-session`。

#### Scenario: 出生显式传空 skills 清空默认技能、热更预设文案立即生效且轮内刷新技能不破坏在途轮次 KV Cache
- **WHEN** `Profile` 声明 `defaultSkills: ['core/base']`、`allowedSkills: ['core/*', 'domain/*']` 与 `instructionPresets: { strict: 'v1 strict' }`，并启用 `toolScheduling`；宿主以 `skills: []`、`instructionPreset: 'strict'` 创建会话 S1，在 S1 第 1 轮工具执行中途通过 `SkillLoader` / `updateSurface` 更新 `strict` 为 `'v2 strict'` 并修改 `domain/a` 正文、删除 `core/base`，同时第 1 轮加载 20 KiB 技能
- **THEN** S1 第 1 轮全程保持 Turn-Start 锁定的 `HostSurfaceSnapshot`（`v1 strict` 与原技能正文，Layer 3 逐字节不变）且 20 KiB `load_skill` 回执在开启 `toolScheduling` 下完整落盘零损坏；第 2 轮自动采用 `'v2 strict'` 与最新内存技能目录，零 `skills.json` / `.skill-blobs/` 写入且零实现漂移
