# conversation-delegation Specification

共同 Schema：`conversation-delegation@0.12.0`。

## Purpose

为统一会话树内的父子 Conversation 提供受监督的派生、观测、问答、线索投递、拓扑迁移与显式恢复协作机制，支持并行、有界递归与运行中协调。

## Requirements

### Requirement: 内建生命周期与通信工具
SDK SHALL 将跨 `Conversation` 编排能力拆分为职责正交的**八个**内置运行时工具：`conversation_spawn`、`conversation_configure`（可选受控开关，默认关闭）、`conversation_cancel`、`conversation_terminate`、`conversation_observe`、`conversation_ask`、`conversation_delegate` 与 `conversation_send`（取代单一多态动作包装，彻底以 `conversation_terminate` 替代旧名 `conversation_close`），且仅在 `Profile.delegation` 已启用时根据当前 `Conversation` 的委派、配置许可、通信与活跃分支子对话归属按严格同源规则挂载工具 Schema 与 Layer 4a 系统提示词：
- `conversation_spawn` 严格按 `canSpawn`（`profile.delegation != None && remainingDepth > 0 && maxOpenChildren > 0 && !allowedProfiles.isEmpty()`）挂载；
- `conversation_cancel` 与 `conversation_terminate` 按**单调粘性 `canManageChildren = (profile.delegation != None) && (canSpawn || hasAnyDescendants)`** 挂载（`hasAnyDescendants` 以 O(N_convs) 零盘读判定活跃分支工作集中是否存在至少一条 `parentId === self.conversationId` 的 `conversation:*` 记录［含已关闭］；未声明 `delegation` 的 Profile 即使宿主为其创建子对话亦不挂载），既保持从未派生过子对话的纯叶节点零暴露，又避免父对话经 `reparent` 降深度或 `updateSurface` 清空 `allowedProfiles` 后丧失管理既有后代的能力，且终结后代时不缩减 `tools[]` 以保护 Prefix KV Cache；
- `conversation_configure` 按**受控单调粘性 `canConfigure = (profile.delegation != None) && (delegation.allowConfigure === true) && (canSpawn || hasAnyDescendants)`** 挂载（`Profile.delegation.allowConfigure` 默认 `false`；未显式开启或无派生能力且无后代的纯叶节点绝不挂载）；
- `conversation_observe`、`conversation_ask`、`conversation_delegate` 与 `conversation_send` 按 `canComm = (profile.delegation != None) && (delegation.allowCommunication === true || canManageChildren)` 挂载；
- **精确同源 Layer 4a 提示词**：`canSpawn === true` 挂载完整派生+管理+通信协作提示词；`!canSpawn && canManageChildren` 挂载管理+通信提示词（严禁提及未挂载的 `conversation_spawn`）；`!canManageChildren && canComm` 挂载纯通信提示词（严禁提及未挂载的 `conversation_spawn`/`conversation_configure`/`conversation_cancel`/`conversation_terminate`）；通信提示词须清晰区分 `conversation_delegate`（结果型正式委派：1 份委派对应目标 1 个独立承办 Turn，计入本轮 `CompletionGate` 等待并通过 `delegation_settled` 交付结局）与 `conversation_send`（fire-and-forget 异步信箱投递，不进入 `CompletionGate`）；`conversation_configure` 指引句 MUST 严格仅在 `canConfigure === true` 时追加，未开启时零提示词泄漏。

#### Scenario: 仅开启观测与通信而不允许继续派生的叶节点对话
- **WHEN** 处于最大深度且从未派生过子对话的叶节点对话允许跨对话通信但 `remainingDepth = 0`（即使 Profile 声明 `allowConfigure: true`）
- **THEN** 请求中不挂载 `conversation_spawn`、`conversation_configure`、`conversation_cancel` 或 `conversation_terminate`，仅按配置正常挂载并使用被允许的观测、问答、委派与通信工具（`conversation_observe`、`conversation_ask`、`conversation_delegate`、`conversation_send`），且其提示词与错误回执均不推荐未挂载的 `conversation_spawn` 或 `conversation_configure`

#### Scenario: 已有子对话的父节点经 reparent 降为叶深度后仍保留取消与关闭后代能力且不击穿 KV Cache
- **WHEN** 配置了 `delegation: { ..., allowConfigure: true }` 的对话 `A` 派生持久化子对话 `B` 后，宿主经 `reparent` 将 `A` 移至 `remainingDepth = 0`（或经 `updateSurface` 清空 `A` 的 `allowedProfiles`），随后 `A` 调用 `conversation_configure({ targetId: 'B', effort: 'low' })` 与 `conversation_terminate({ targetId: 'B' })`
- **THEN** `A` 的出站 `tools[]` 与 Layer 4a 提示词均不包含 `conversation_spawn`，但单调粘性保留 `conversation_configure`、`conversation_cancel` 与 `conversation_terminate` 并成功调整与终结 `B`；`B` 终结后 `A` 的 `tools[]` 保持不变而不击穿 Prefix KV Cache；未开启 `allowConfigure` 时 `conversation_configure` 全程缺席

### Requirement: 稳定创建与并发上限
调用 `conversation_spawn` SHALL 在 `ConversationRegistry` 中分配稳定的 `conversationId`，显式绑定目标 `Profile` 与 `retention: 'persistent' | 'ephemeral'`，校验父对话当前处于非 `'closed'` 状态的直接子对话数（含在途派生预留）严格小于 `maxOpenChildren`（越界报 `409 max-open-children { parentId, limit }`），并在三语言使用完全一致的参数 Schema（`required: ['profileId']`、`additionalProperties: false`；可选 `prompt?: string` 若提供须为非空非纯空白字符串［`trim().length === 0` 报 `400 invalid-arguments`］、可选 `conversationId`、`retention`、`remainingDepth`、`tools`、`skills`、`allowAskUser`、`model?: string`［非空，不做 `.trim()`］与 `effort?: ReasoningEffort | null`［不开放 `maxOutputTokens` 或 `metadata`］）：
- 子对话出生绑定 MUST 经三语言统一绑定解析规则落盘（模型须处于子 `Profile.models.allowed ?? [default]` 内，否则 `400 model-not-allowed` 并附 `details: { model, allowedModels }`；显式 `effort` 字符串须处于目标模型 `reasoningEfforts` 内，否则 `400 effort-not-allowed` 并附 `details: { effort, model, supportedEfforts }`；显式 `effort: null` 清除努力度不回退 `defaultEffort`；省略 `effort` 时若 `profile.models.defaultEffort` 不被所选模型支持则显式写入 `null` 而非崩溃首轮采样；继承的 `profile.models.maxOutputTokens` 超出所选模型上限时自动钳位至 `entry.maxOutputTokens`；目标 Profile 不在允许集报 **`403 profile-not-allowed`**，超深度报 **`409 max-depth-exceeded`**）；
- **单批次原子提交与正式委派绑定**：
  - 当提供非空白 `prompt` 时，三语言 MUST 在同一原子提交批次内落盘子对话（`lifecycle: 'active'`、`activeTurnId: childTurnId`、`messageCount: 1`、`createdBy: { kind: 'delegation', callerId, turnId, callRef }`）、首轮 `msg:0`（`role: 'user'`）、子首轮 `turn:<childTurnId>`（`status: 'running'`）以及持久化正式委派记录 **`delegation:<callRef>`**（`kind: 'spawn'`, `status: 'running'`, `delegatorConversationId`, `delegatorTurnId`, `targetConversationId`, `targetTurnId: childTurnId`），按锁序 `commitMutex -> waitGraph` 同步登记镜像委派边，彻底消除先 `idle` 放锁再启轮的瞬态窗口；成功回执 MUST 返回 `acceptsSend: true`、`model: string`、可选 `effort?: string`、`turnId: childTurnId` 与 `delegationRef: callRef`；
  - 当省略 `prompt` 时，单批次原子创建 `lifecycle: 'idle'` 子对话（带 `createdBy`），不创建 `turn:*` 或 `delegation:*` 记录，不向发起方 `CompletionGate` 或 `DependencyWaitGraph` 添加等待边；回执省略 `turnId` 与 `delegationRef`；
- 当已有子对话通过 `ephemeral` 自动收敛或显式 `terminate` 转入 `'closed'` 时，其占用的 `maxOpenChildren` 名额 SHALL 立即释放。

#### Scenario: 幂等恢复与槽位动态周转
- **WHEN** 父对话在 `maxOpenChildren = 1` 下以 `model` 与 `effort` 派生 `ephemeral` 子对话 `C1`（同时测试省略 `prompt` 空创建 `idle` 子对话不阻塞 `CompletionGate`、在非默认模型上省略 `effort` 时自动清理不兼容 `defaultEffort` 与钳位 `maxOutputTokens`，以及请求越界模型/档位），待 `C1` 收敛为 `'closed'` 后再次派生 `C2`；另派生 `persistent` 子对话 `C3` 完成后调用 `conversation_terminate({ targetId: 'C3' })` 并随即派生 `C4`
- **THEN** 合法带 `prompt` 派生单批原子落盘并回执包含 `acceptsSend: true`、`model`、有效 `effort?`、`turnId` 与 `delegationRef`，空创建不建立委派等待边；越界模型、档位、Profile 与深度分别返回统一的 `400 model-not-allowed`、`400 effort-not-allowed`、`403 profile-not-allowed` 与 `409 max-depth-exceeded`；`C2` 与 `C4` 均创建成功获得独立 `conversation:<id>` 记录且历史互不覆盖

### Requirement: 代数双重边界
根 `Conversation` 的拓扑深度 `depth` SHALL 固定为 `0`，由父对话派生的子对话 `depth` 为 `parent.depth + 1`，且 `remainingDepth` 按 `min(parent.remainingDepth - 1, childProfile.maxSubtreeDepth)` 单调递减。当 `depth >= maxDepth` 或 `remainingDepth === 0` 时，SDK SHALL NOT 在工具 Schema 或 Layer 4a 系统提示词中挂载 `conversation_spawn`；创建提交边界 MUST 再次核验深度与活跃槽位，越界返回结构化深度限制错误。模型参数 SHALL NOT 覆盖父身份、深度或突破父对话的 `toolPool` 能力边界。

#### Scenario: 达到最大深度边界的子对话不再暴露派生工具
- **WHEN** 会话配置 `maxDepth = 2`，深度为 `2` 的孙对话启动采样
- **THEN** 其工具列表与系统提示词均不包含 `conversation_spawn`，且尝试伪造调用时被拒绝

### Requirement: 权限单向收紧与控制归属
跨 `Conversation` 控制边界 SHALL 完全由对话树拓扑与工具池策略决定，不依赖宿主三态鉴权，并与“轮次级委派等待归属”严格正交解耦：
1. 模型经 `conversation_spawn` 派生子对话时，子对话的 `toolPool` MUST 严格基于父对话工具池边界（绝不混入内存覆盖层、临时 `activeBinding` 收窄或准入状态）单调收敛：① 若父为 `locked`、或子 Profile 为 `locked`、或调用显式传入 `tools` 收窄数组，子对话强制为 `locked` 且 `tools = parentBoundaryTools ∩ childCapTools ∩ requestedTools?`；② 若父与子 Profile 均为 `dynamic` 且未传入 `tools` 收窄，子对话为 `dynamic` 且 MUST 显式物化 `allowedTools = parentStaticBoundary ∩ childProfile.tools` 及经确定性前缀交集代数 `intersectGroupPatterns(parentGroups, childProfile.toolPool.groups)` 计算并规范化的 `allowedGroups`；
2. `conversation_cancel`、`conversation_terminate` 与 `conversation_configure`（当 Profile 开启 `delegation.allowConfigure: true` 时）仅允许严格祖先节点对后代节点发起，且必须在单写串行锁内**原子核验严格后代关系**（防并发 `reparent` TOCTOU，非后代报 `403 not-descendant`，不存在报 `404 conversation-not-found`）：
   - `conversation_terminate` 参数严格要求 `{ targetId: non-empty string }` 且 `additionalProperties: false`（非法参数统一报 `400 invalid-arguments`），返回 `{ conversationId, lifecycle: "closed", closedAt, closedSubtreeCount, alreadyClosed }`（其中 `alreadyClosed === (closedSubtreeCount === 0)`，对已全关闭后代子树保持幂等）；`conversation_cancel` 与 `conversation_terminate` 遍历后代子树时均 MUST 穿透已关闭的中间节点以覆盖其下仍活跃的持久化孙对话；
   - `conversation_configure` 参数严格要求 `{ targetId: non-empty string, model?: non-empty string, effort?: ReasoningEffort | null }` 且 `additionalProperties: false`（不做 `.trim()`，至少提供 `model` 或 `effort` 之一，不开放 `maxOutputTokens`，非法参数报 `400 invalid-arguments`）；目标已处于 `'closed'` 或正处于关闭屏障中时 MUST 以 `409 target-closed`（`details: { conversationId, retention, canAsk: true, closedAt? }`）拒绝；校验通过后复用 `conversations.configure()` 统一语义（`idle` 零幽灵轮、`paused` 原位静默更新绝不唤醒、`active` 经队列投影与双表面校验后排队非中断安全边界配置 `steer`）并返回 `{ conversationId, lifecycle, applied: "immediate" | "queued", model, effort? }`；
3. 当通过 `reparent(conversationId, newParentId)` 调整父子归属后（形成树环统一报 **`409 reparent-cycle`**，超深度报 **`409 max-depth-exceeded`**，满额三语言统一报 **`409 max-open-children { parentId, limit }`**，非法根/关闭状态三语言统一报 **`409 invalid-reparent`**），后续祖先取消/终结/配置链与开放子对话槽位统计立即对齐新父节点，而目标子树既有的 `toolPool` 及单调 `remainingDepth` 保持永不扩张；**同时，目标对话上已受理的任何在途正式委派 `delegation:<callRef>` 保持其不可变的原委派发起方 `(delegatorConversationId, delegatorTurnId)` 归属不变，结案结果仍回传给原发起轮次而非转交新父节点**，`reparent` 不再检查隐式父子等待边。

#### Scenario: locked 父对话与 dynamic 父对话委派派生严格执行单调收敛与前缀交集代数
- **WHEN** 用例 A：`locked` 父对话 `[read_file]` 委派派生引用 `dynamic` Profile 的子对话；用例 B：`dynamic` 父对话（`allowedTools: ['read_file']`, `allowedGroups: ['mcp:*']`）在临时内存禁用 `mcp:github` 期间，委派派生声明 `Profile.tools = ['read_file', 'exec_shell']` 与 `groups: ['mcp:gh*', '*']` 的 `dynamic` 子对话
- **THEN** 用例 A 子对话强制收敛为 `locked: ['read_file']`；用例 B 子对话物化 `allowedTools: ['read_file']`（不含 `exec_shell`）与 `allowedGroups: ['mcp:*']` 规范前缀交集，且内存禁用不被永久固化进子对话池边界

#### Scenario: reparent 后新父获得取消权而原父失去后代取消权
- **WHEN** 根对话 `R` 下有并列子对话 `A`、`B`（均开启 `allowConfigure: true`），`A` 派生了孙对话 `C` 并启动首轮委派任务 `T_c`，随后宿主在 `T_c` 运行期间执行 `reparent('C', 'B')`
- **THEN** 此后 `B` 获得 `C` 的管理权与开放槽位归属（可取消、配置、终结 `C`），`A` 失去对 `C` 的树管理权（`not-descendant`），但在途委派 `T_c` 完成后其 `delegation_settled` 仍精确交付回原委派者 `A` 的发起轮次而非 `B`

### Requirement: 无采样的 IDLE 观测
内置 `conversation_observe` 工具 SHALL 支持非阻塞快照读取（`wait: false`）与零模型采样挂起等待（`wait: true`，运行于 `SuspendWait` 车道）：
- 当 `wait: false` 时，立即返回目标对话当前已提交生命周期状态（含 `acceptsSend: boolean`［`lifecycle !== 'closed'` 且目标不在 `closingConversations` 或未完成 `subtree-close:*` 屏障内，其中 `'paused'` 为 `true`］、`model: string`、存在非空生效推理强度时的可选 `effort?: string`、已关闭时的 `closedAt`、最新轮次标识 **`lastTurnId?: string`**、最新轮次状态 `lastTurnStatus` 与结构化输出/错误）；
- 当 `wait: true` 时，观察者对话进入 `SuspendedWait` 相位且期间新增模型请求数为 `0`，一旦触发以下五类唤醒源之一即刻唤醒并写入真实终态 `role: 'tool'` 回执：
  1. 目标对话到达 `'idle'`、`'paused'`、`'closed'` 或发生 `reparent`；
  2. 存在归属观察者当前轮次 `(callerId, callerTurnId)`、指向任一观察目标且已结案未见（`status ∉ { 'queued', 'running' } && !deliveredToDelegator && !observedByDelegator`）的 `delegation:*` 记录（即使目标在结案瞬间已启动下一轮重回 `'active'` 亦立即唤醒，绝不陷入误沉睡）；
  3. 目标对话向当前观察者投递了 `conversation_send` 消息；
  4. 观察者对话自身收到外部宿主的含消息中断性 `steer`、`interrupt` 或 `cancel` 指令（纯配置 `steer` 与 `conversations.configure()` SHALL NOT 唤醒挂起观察）；
  5. 达到 `timeoutMs` 等待上限（返回包含目标当前实时状态的超时快照回执而非未捕获异常）；
- **观测去重精准边界**：仅当 `conversation_observe` 成功生成回执并于 `PairReceipts` 落盘时，对归属 `(callerId, callerTurnId)` 且已结案的 `delegation:*`，当且仅当 `delegation.targetTurnId !== null` 且对应 `ObserveItem` 精确满足 `item.lastTurnId === delegation.targetTurnId && (item.lastTurnStatus !== 'running' || item.lifecycle === 'paused')`，在同一原子批次内将其标记为 `observedByDelegator = true`；若目标已进入下一轮导致 `item.lastTurnId !== delegation.targetTurnId` 或 `observe` 超时/被取消，绝不标记 `observedByDelegator`，留待后续 `BoundaryCommit` 投递 `delegation_settled`。

#### Scenario: 挂起等待子对话期间父对话收到宿主 steer 指令立即唤醒响应
- **WHEN** 父对话调用 `conversation_observe({ conversationIds: ['C1'], wait: true })` 进入挂起等待，而 `C1` 仍在运行，此时宿主向父对话发送 `steer` 新指示
- **THEN** 父对话立即结束挂起并为 `conversation_observe` 写入包含中断原因与 `C1` 当前运行态（含 `acceptsSend`、`model`、`effort?` 与 `lastTurnId?`）的配对回执，随即在 `BoundaryCommit` 吸收宿主 `steer` 进入新一轮采样

### Requirement: Ask 使用冻结上下文的独立问答
内置 `conversation_ask` 工具 SHALL 基于目标对话的 `conversation.sideband` 原语执行跨对话咨询，并强制执行双端留痕：
- 严禁向自身发起 `conversation_ask`（自指调用立即返回 `400 self-target-forbidden`）；只要目标对话未处于不可读损坏态（含 `'idle'`、`'active'`、`'paused'` 或已 `'closed'`），均可基于其最新闭合边界快照与 `lockedTools`（`tool_choice: 'none'`）独立生成回答；
- 回答生成后，除了作为调用方的工具结果返回外，还 MUST 通过 `SidebandCommit.recordEvent` 在被询问的目标未关闭对话侧登记一条原生 `role: 'event'`（`event: 'conversation_consulted'`）记录（包含提问方 `conversationId`、问题与本次给出的答复；`'idle'` 目标直接物化入主历史，`'active'`/`'paused'` 目标暂存于 `stagedEvents` 并在下次 `BoundaryCommit` 或回归 `'idle'` 时原子物化清空），防止目标对话在后续推理或连续咨询中产生前后矛盾。

#### Scenario: 向活跃子对话发起咨询后子对话自身后续推理感知已给出的承诺
- **WHEN** 协调对话对正在执行的子对话 `C1` 调用 `conversation_ask` 询问接口约定并收到答复 `V2`
- **THEN** 调用方获得 `V2` 回执，同时 `C1` 在下一步 `BoundaryCommit` 吸收 `role: 'event'` `conversation_consulted` 原生运行事件记录，后续采样上下文中完整保留其曾答复 `V2` 的事实

### Requirement: Send 的接纳与消费
内置 `conversation_send` 工具 SHALL 提供面向会话内其他非关闭对话的无损异步信箱投递（纯 fire-and-forget OTP `cast` 语义，**绝不创建 `delegation:*` 记录，亦绝不向发送方 `CompletionGate` 或 `DependencyWaitGraph` 注入等待边**），三语言统一参数 Schema `{ targetId: non-empty string, content: non-empty non-whitespace string, autoWake?: boolean (默认 true), artifactRefs?: string[] }`（`additionalProperties: false`），并彻底废除因目标当前轮次已结束而丢弃或拒绝消息的行为：
1. **目标 `'idle'`**：消息原子写入目标持久信箱（`wake = autoWake === false ? 'if_active' : 'always'`）；当 `autoWake !== false`（默认开启）且目标无挂起 `ask_user` 时，自动激活目标对话进入 `BoundaryCommit` 消费信箱并开启新一轮推理；若显式传入 `autoWake: false` 则保持 `'idle'` 留待下次唤醒一并消费（绝不在后续轮末排空中错误唤醒）；
2. **目标 `'active'` 或 `'paused'`**：消息原子写入目标持久信箱排队（持久化精确 `wake` 字段），目标对话在下一个 `BoundaryCommit`（或从 `'paused'` 恢复后）按 FIFO 顺序批量吸收；
3. **目标 `'closed'`（或自指投递）**：自指报 `400 self-target-forbidden`，已关闭或处于关闭屏障拒绝接纳并返回结构化错误 `409 target-closed`，绝不静默黑洞丢弃。`target-closed` 的错误 `details` MUST 仅包含纯结构化机器可读字段 `{ conversationId, retention, canAsk: true, closedAt? }`（严禁携带散文 `hint` 键）；协作工具调度层在封装全部协作工具错误回执与 `CallRecord.error` 时 MUST 保留有界且经脱敏（模型错误过 `publicDiagnostics`）的 `details`，并仅在工具回执 `error.message` 中按调用方能力（是否具备 `canSpawn`）生成精简无重复说明（超限时优先按 UTF-8 码点截断 `message` 以保全结构化 `details`），严禁向无 `canSpawn` 叶节点推荐 `conversation_spawn` 或向宿主管理 API 泄露模型工具名。

所有被目标消费的信箱消息 MUST 物化为单条原生 `role: 'event'`（`event: 'conversation_inbox_delivery'`）记录并携带发送方 `conversationId`，严禁注入为 `role: 'user'` 或旧版 `synthetic: true` 工具对。

#### Scenario: 向已处于 idle 的持久协作者对话发送消息自动唤醒新一轮处理
- **WHEN** 持久子对话 `Reviewer` 已完成上一轮回到 `'idle'`，主对话调用 `conversation_send({ targetId: 'Reviewer', content: '请复核补丁 #2' })`
- **THEN** 消息原子入箱（`wake: 'always'`）并自动唤醒 `Reviewer` 在 `BoundaryCommit` 以原生 `role: 'event'` `conversation_inbox_delivery` 吸收该消息启动新一轮复核，且不向主对话当前轮 `CompletionGate` 注入等待边

#### Scenario: 向已 closed 的一次性子对话发送消息明确返回 target-closed
- **WHEN** `ephemeral` 子对话已完成并进入 `'closed'`，父对话（有 `canSpawn`）与纯通信叶对话（无 `canSpawn`）分别向其调用 `conversation_send`
- **THEN** 两者均立即收到 `target-closed` 错误回执与 `CallRecord.error`，`details` 精确包含 `{ conversationId, retention: 'ephemeral', canAsk: true, closedAt }`（不含 `details.hint`），父对话 `message` 提示只读用 `conversation_ask` 或新任务用 `conversation_spawn`，叶对话 `message` 仅提示 `conversation_ask` 而不泄露未挂载的 `conversation_spawn`，且不产生悬空未读信箱垃圾

### Requirement: 局部停止与父级收尾
对子 `Conversation` 执行取消或子对话自身异常终止 SHALL 仅收敛该子对话（及可选级联的其自身后代子树），在同批原子结算其所承接的未结案 `delegation:*` 记录（含 `cancel`/`interrupt` 回收含 `delegationRef` 排队项时的 `status: 'cancelled'`）并按原生 `delegation_settled` 事件回传发起方（或由观测方读取），SHALL NOT 连带损毁父对话的运行状态；当父对话收到级联停止或会话关闭时，其名下所有未 `'closed'` 后代对话 MUST 在有限时间内完成收口配对并落盘，且发起轮次终止后符合 QNX 迟到回复隔离，任何在途委派的迟到完结绝不唤醒已 `'idle'` 的原发起方或串入其后续新轮次。

#### Scenario: 单个子对话超时失败不影响父对话采纳其余子对话成果
- **WHEN** 父对话并发派生 `C1` 与 `C2`，其中 `C1` 被局部取消而 `C2` 正常产出结论
- **THEN** 父对话即时收到 `C1` 的 `delegation_settled(status: 'cancelled')` 与 `C2` 的 `delegation_settled(status: 'completed')` 结局，正常整合其余成果并收敛

### Requirement: 等待依赖必须无环
运行时 SHALL 维护会话级实时等待有向图 `DependencyWaitGraph`，由两类边在同一互斥锁内统一镜像维护（严格遵守固定锁序 **`commitMutex -> waitGraph`**，杜绝多线程并发 `observe(wait=true)` 与 `conversation_delegate` 的跨锁 TOCTOU 成环竞态）：① 显式同步等待边（活跃 `conversation_observe(wait=true)` 与同步 `conversation_ask`）；② 活跃未结案正式委派镜像边（`(delegatorConversationId -> targetConversationId, callRef)`，严格对齐活动分支上 `delegation.status ∈ { 'queued', 'running' }` 且 `delegator.lifecycle === 'active' && delegator.activeTurnId === delegation.delegatorTurnId` 的记录；随委派创建/结案/发起轮终止/`rewind`/`recover`/`terminate`/`close` 同步维护）——**严禁将对话树 `parentId -> activeChild` 作为隐式等待边**。每次在 `BatchAdmit` 或委派提交边界接纳新的阻塞等待前，MUST 同步检测成环（含自环、二元互等及多元传递环）：
- `conversation_observe(wait=true)` 与 `conversation_delegate` 在 `explicit ∪ activeDelegation` 并集图上于 `waitGraph` 锁内原子检环并插边（日志提交失败时回滚移除）；
- `conversation_ask` 在 `explicit` 显式图上执行可达性检环（保持跨对话显式观测/问答混合环拦截，同时允许受委派子对话无阻塞只读咨询其委派方）；
- 一旦成环，三语言 MUST 立即拒绝该调用并返回统一结构化错误 **`409 deadlock-detected`**，保持原等待链正常推进而不发生死锁挂起。

#### Scenario: 三方传递等待环路在 BatchAdmit 被即时拦截
- **WHEN** `A` 正在等待 `B`、`B` 正在等待 `C`，此时 `C` 调用 `conversation_observe({ conversationIds: ['A'], wait: true })`（另测 `P` 向 `C` 发起正式委派期间 `C` 调用 `conversation_observe({ conversationIds: ['P'], wait: true })` 或 `conversation_delegate({ targetId: 'P', prompt: '...' })`，以及 `P` 无对 `C` 未结委派但宿主独立唤醒 `C` 期间 `C` 调用 `conversation_observe({ conversationIds: ['P'], wait: true })`）
- **THEN** 前两者在三语言均同步拦截并返回 `409 deadlock-detected`；而后者因 `P -> C` 不存在未结案委派边，零假死锁并正常等待

### Requirement: 同树内显式附件引用交接
跨 `Conversation` 消息与正式委派投递（`conversation_send`、`conversation_delegate` 与宿主 `postToInbox`）携带可选附件引用（格式 `p1.<sha256>` 或内容寻址 `<sha256>`，拒绝裸 UUID 报 `400 invalid-input`）时，运行时 SHALL 校验该引用隶属于同一 `Session` 且对发送方当前分支可达的已闭合（含已产出证据/续读句柄的 `backgrounded`）工具产出记录（覆盖 `call.evidence.artifactRef`、`call.continuation.p1` 与 `call.continuation.digest`，或发送方经 `inbox:*` / `delegation:*` 已合法接收的同会话交接引用），跨会话、不存在或不可达引用统一返回 `404 artifact-not-found`。校验通过后，投递记录（`conv:<cid>:inbox:*` 或 `delegation:<callRef>`）SHALL 持久绑定每项引用最初真实原生产者的 `callRef`（`producerCallRefs`，多跳转发不覆盖原生产者身份），接收方（含经 `conversation_delegate` 接收附件的无领域工具对话）无需拥有原生产工具即可自动挂载并通过统一 `read_artifact({ artifactRef, offset?, limit? })` 确定性分页读取，且不再执行宿主业务 `sources` 血缘重授权。

#### Scenario: 子对话产出大载荷产物并通过多跳转发由根对话直接分页读取
- **WHEN** 孙对话产出超 8 KiB 的 `p1.<sha256>` 产物引用交接给父对话，父对话再经 `conversation_send` 或 `conversation_delegate` 转发给未注册原采集工具的对话
- **THEN** 交接记录保留孙对话原 `callRef` 与 `p1.<sha256>` 续读身份，接收方在 `content` 中直接获知 `artifactRefs`、自动挂载并调用 `read_artifact({ artifactRef })` 成功读取完整原字节内容

### Requirement: 跨对话任务黑板拓扑可见性与零采样观测摘要
对话级任务黑板（`TaskBoard`）SHALL 按目标对话声明的 `visibility`（`'self' | 'ancestors' | 'tree'`，开启黑板时缺省为 `'tree'`）实施纯拓扑只读隔离，且每个对话仅允许修改自身黑板：
- `'self'` 仅允许目标对话自身读取；`'ancestors'` 仅允许目标对话自身及其严格祖先节点读取；`'tree'` 允许同一 `Session` 对话树内所有未隔离对话读取；跨对话越权调用 `task_board({ action: 'read', conversationId })` 时 MUST 以 `board-access-denied`（403）拒绝；
- 调用 `conversation_observe` 观测目标对话时，对满足上述读权限的目标，返回的 `ObserveItem` SHALL 自动携带 `activeHeadline`（当前正在进行的事务标题）与 `taskBoard` 进度计数摘要，使父对话或协作者无需发起 `conversation_ask` 模型采样即可实时获知下游事务进展。

#### Scenario: 父对话通过 conversation_observe 零采样读取子对话当前正在进行的黑板事务与 visibility 隔离
- **WHEN** 子对话 `C_tree`（`visibility: 'tree'`）与私密子对话 `C_self`（`visibility: 'self'`）各自更新了黑板 `in_progress` 项，父对话调用 `conversation_observe` 另有一兄弟对话尝试 `task_board({ action: 'read', conversationId: 'C_self' })`
- **THEN** 父对话从 `C_tree` 的观测项直接获得 `activeHeadline` 与完成度计数，而对 `C_self` 的跨对话读取返回 `board-access-denied` 且不泄漏私密黑板内容

### Requirement: 统一子对话派生解析钩子、声明式技能继承与受控模型技能传递
`AgentServerOptions` SHALL 提供单一子对话派生解析钩子 `resolveSpawn(ctx) -> SpawnResolution | null | undefined`（彻底取代并移除 `resolveSpawnMetadata`，不保留兼容别名），严格沿用两阶段短锁槽位预留并发协议（Phase 1 锁内预检拓扑/权限、模型/推理强度合法性并预留 `childConversationId`、`maxOpenChildren` 槽位、`pendingSpawnProfiles` 与 `pendingSpawnModels` → 锁外异步调用 `resolveSpawn` 并与调用/批次/会话取消信号竞态，在 `finally` 中重新持锁原子释放全部预留 → Phase 2 锁内基于实时不可变内存 `HostSurfaceSnapshot` 二次核验状态与返回值并在**单次原子提交批次**内完成子对话出生落盘、首轮消息与 `delegation:<callRef>` 创建，零 `skills.json` 或 `.skill-blobs/` 读写）：
1. **严禁模型伪造宿主元数据**：`conversation_spawn` 参数 Schema SHALL NOT 暴露 `metadata` 或 `maxOutputTokens` 字段（`additionalProperties: false`，模型传入 MUST 以 `invalid-arguments` 拒绝）；
2. **受控模型技能与模型参数传递**：`conversation_spawn` SHALL 支持可选参数 `skills?: string[]`（允许 `[]` 作为无操作；上限 64 项、元素均为非空合法 `SKILL_ID`，格式非法报 `400 invalid-arguments`）、`model?: string` 与 `effort?: ReasoningEffort | null`，Phase 1 与 Phase 2 MUST 校验技能存在于实时 `HostSurfaceSnapshot.skills`（缺失报 `400 skill-not-registered`）且属于 `parentVisibleSkills ∩ childAllowedSkills`（越权早于 `resolveSpawn` 即以 `400 skill-not-allowed` 拒绝），并预检 `requestedModel`/`requestedEffort` 合法性（非法早于 `resolveSpawn` 立即以带 `allowedModels`/`supportedEfforts` 的 `400` 失败）；
3. **声明式技能继承**：`Profile.delegation` SHALL 支持可选 `inheritSkills?: 'none' | 'intersect'`（默认 `'none'`）；Phase 2 基于实时内存快照保序去重计算基础固定技能 `(childDefaultSkills ∩ liveCatalog) + (inheritSkills === 'intersect' ? parentPinnedSkills ∩ liveCatalog ∩ childAllowedSkills : []) + (requestedSkills ?? [])`；
4. **宿主权威覆盖（`SpawnResolution` 严格的 `null` 与省略区分）**：`resolveSpawn(ctx)` 接收只读上下文 `{ sessionId, parentConversationId, parentProfileId, parentMetadata?, parentPinnedSkills, parentInstructionPreset, parentModel, parentEffort, childConversationId, profileId, requestedSkills?, requestedModel?, requestedEffort?, signal }`（其中 `parentModel` 与 `parentEffort` 反映父对话此刻实时生效绑定）：
   - 钩子顶层返回 `null` / `None` / `undefined` 表示全部沿用默认规则；返回非对象或非法字段类型（含 `model: null`）时以 `400 invalid-spawn-resolution` 失败该工具调用并原子释放预留；
   - `model`、`effort`、`maxOutputTokens`、`metadata`、`skills`、`instructionPreset`、`initialTasks` 维持既有三态解析与校验语义，且锁外可安全调用 `updateSurface({ skills })` 或 `skillLoader.reload()`。

#### Scenario: 父对话按 inheritSkills='intersect' 派生子对话并由 resolveSpawn 注入隔离元数据、预设与初始任务
- **WHEN** 父对话当前生效绑定为 `model: 'p/big', effort: 'high'`、`metadata: { tenant: 't1' }`、`activeBinding.loadedSkills: ['core/audit', 'domain/jvm', 'domain/deleted']`、`delegation.inheritSkills: 'intersect'`；父对话调用 `conversation_spawn({ profileId: 'verifier', model: 'p/mid', effort: 'medium', prompt: '...' })`；宿主配置 `resolveSpawn` 读取 `ctx.parentModel`/`ctx.parentEffort`/`ctx.requestedModel`/`ctx.requestedEffort`，返回 `{ metadata: { worktree: '/tmp/wt-' + ctx.childConversationId }, model: 'p/fast', effort: null, maxOutputTokens: 2048, instructionPreset: 'poc', initialTasks }`
- **THEN** `resolveSpawn` 准确收到父级实时绑定与调用方请求值，Phase 1 预留的 `pendingSpawnModels` 保护 `p/mid` 免于并发 `updateSurface` 误删并在 `finally` 释放；子对话单批次原子持久化 `activeBinding.{model: 'p/fast', effort: null, maxOutputTokens: 2048, loadedSkills: ['verifier/rubric', 'domain/jvm'], instructionPreset: 'poc'}`、独立 `worktree` 元数据、初始任务黑板及 `delegation:<callRef>`，且模型伪造 `metadata`/`maxOutputTokens` 或越权模型/技能均在 Phase 1 拦截

#### Scenario: resolveSpawn 抛错、被取消或锁外并发 updateSurface 时保持槽位与技能一致性并拒绝 resolveSpawnMetadata
- **WHEN** 宿主传入已移除的 `resolveSpawnMetadata` 选项；另在合法配置 `maxOpenChildren = 1` 下：① 首次 `resolveSpawn` 阻塞期间取消对话，② 第二次 `resolveSpawn` 返回 `{ model: null }`，③ 第三次返回顶层 `null` 且期间并发 `updateSurface({ skills })` 移除了某非固定候选技能
- **THEN** 传入 `resolveSpawnMetadata` 在装配期以配置错误拒绝；① 立即响应取消并原子释放槽位与模型预留不挂起；② 以 `400 invalid-spawn-resolution` 失败并释放全部预留；③ Phase 2 按实时内存快照复核并沿用父 `metadata` 成功派生且不持久化已移除技能

### Requirement: 正式结果型委派（1 delegation = 1 dedicated Turn）与按子 Turn 终态结案
SDK SHALL 通过内置工具 `conversation_delegate` 与带非空白 `prompt` 的 `conversation_spawn` 统一承载结果型正式委派，并严格执行 **`1 delegation = 1 dedicated Turn`**、按持久化 `delegation:<callRef>` 子 Turn 终态结案、POSIX `WUNTRACED` / `SIGTTIN` 暂停感知、OTP `DOWN` 兜底与 QNX 迟到回复隔离（并且 `CompletionGate` Step ② 查询归属 `(delegatorConversationId, delegatorTurnId)` 的委派记录 MUST 基于按 `(delegatorCid, delegatorTurnId)` 索引化的定向查询完成，在存在大量历史已结案委派且当前轮零委派时免于全量扫描或盘读历史委派正文）：
1. **`conversation_delegate({ targetId, prompt, artifactRefs? })` 独立专责 Turn 轨道**：
   - 严格校验 `prompt` 非空非纯空白（否则 `400 invalid-arguments`）；在单写串行锁与固定锁序 `commitMutex -> waitGraph` 下按序校验：自指报 **`400 self-target-forbidden`**（`details: { conversationId }`）、不存在报 `404 conversation-not-found`、已关闭或处于关闭屏障报 `409 target-closed`、已处于 `'paused'` 报 **`409 target-paused`**（`details: { conversationId, pauseReason }`）、`artifactRefs` 合法与分支可达性及原生产者解析（`400 invalid-input`/`404 artifact-not-found`）、`DependencyWaitGraph` 原子无环检并预插镜像边（`409 deadlock-detected`）；
   - 目标 `'idle'` 且无更早排队 `pending-directive` 且无挂起 `ask_user` 时，单批次原子开启专属 Turn、写入 `role: 'event'`（`event: 'delegation_assigned'`，`content` 为含 `{ delegationRef, fromConversationId, prompt, artifactRefs? }` 的确定性 JSON）及 `delegation:<callRef>`（`status: 'running', targetTurnId, artifactRefs?, producerCallRefs?`），返回 `{ delegationRef, targetConversationId, status: 'running', turnId }`；
   - 目标 `'active'`（或已有排队项/挂起 `ask_user`）时，单批次原子落盘 `delegation:<callRef>`（`status: 'queued', targetTurnId: null, artifactRefs?, producerCallRefs?`）并排入目标 FIFO 指令队列（**绝不混入 `inbox` 批量吸收**），返回 `{ delegationRef, targetConversationId, status: 'queued' }`；目标排空前序轮次后按严格 FIFO 每次仅开启 1 个专属 Turn 并原子将对应 `delegation:<callRef>` 推进为 `status: 'running', targetTurnId`；
2. **按目标子 Turn 持久化终态结案（抗 `C` 立即启动下一轮）**：
   - 每条正式委派的权威真相是 `journal.jsonl` 中的 `delegation:<callRef>` 与目标 `targetTurnId` 已提交终态（普通文本完成仅填有界 `summary` 省略 `output`，`submit_turn_output` 完成填有界 `output` 及可选短 `summary`）；目标 `targetTurnId` 终结（`completed`/`failed`/`cancelled`）、目标被终结关闭（OTP `DOWN`，`ephemeral` 当轮真实终态优先保留，其余结案为 `closed`）、或目标队列被 `cancel`/`interrupt(reclaimQueuedInputs: true)` 回收（结案为 `cancelled`）时，必须在同一原子提交批次内将对应 `delegation:<callRef>` 推进为已结案并同步移除 `waitGraph` 镜像边；
   - `recover()` 同步完整覆盖 4 类遗留委派：已失败目标轮次的 `running` 委派结案为 `failed`；恢复期自动关闭 `ephemeral` 目标的 `queued` 委派结案为 `closed`；因漂移停泊为 `paused(implementation-drift)` 的目标其 `running` 与 `queued` 委派按 `WUNTRACED` 结案为 `paused(implementation-drift)`；发起轮已终止的未启 `queued` 委派结案为 `cancelled` 并回收排队项；
   - `pointReady()` 仅阻塞于 `status ∈ { 'queued', 'running' }` 的未结案委派（已结案但因 QNX 隔离未交付的记录不阻塞 `pointReady()`）；即使目标 `C` 在提交 `targetTurnId` 终态后极短时间内由宿主启动了下一轮 `T_{c+1}`（原委派方 `P` 从未观察到 `C` 为 `'idle'`），`P` 仍直接依据 `delegation:<callRef>` 持久化终态结案，绝不被 `T_{c+1}` 阻塞；宿主独立唤醒 `C` 对 `P` 的其他轮次零阻塞；
3. **原生事件 `delegation_settled` 交付与已观测去重**：
   - 若 `P` 在生成完成候选前尚未观测到某条已结案委派的结局（`!deliveredToDelegator && !observedByDelegator`），`BoundaryCommit` MUST 为其写入单条原生 `role: 'event'`（`event: 'delegation_settled'`）消息并置 `deliveredToDelegator = true`，作废旧候选给 `P` 一次整合修订机会；
   - 若 `P` 在 `delegatorTurnId` 内已通过 `conversation_observe` 读到 `delegation.targetTurnId !== null && item.lastTurnId === delegation.targetTurnId && (item.lastTurnStatus !== 'running' || item.lifecycle === 'paused')`，运行时在 `PairReceipts` 原子标记 `observedByDelegator = true`，后续 `CompletionGate` 直接放行且零额外模型采样；
4. **QNX 迟到回复隔离**：
   - `delegation:<callRef>` 不可变绑定原发起轮 `(delegatorConversationId, delegatorTurnId)`；若该发起轮已因 `408 turn-duration-exceeded`、取消、终结或崩溃恢复而结束，此后 `targetTurnId` 迟到结案仅记录持久化结局用于审计，**严禁唤醒已 `'idle'` 的 `P`，亦严禁串入 `P` 的后续新轮次**；
5. **POSIX `WUNTRACED` 与 `SIGTTIN` 暂停感知**：
   - **`WUNTRACED`（目标进入 `'paused'`：`quota_paused`/`host_pause`/`user_interrupt`/`implementation-drift`）**：即使目标 `turn.status` 仍为 `'running'`，运行时 MUST 在同一原子提交中将目标当前运行的 `running` 委派结案为 `status: 'paused'`（含 `pauseReason`），并仅选择性取消回收目标队列中携带 `delegationRef` 的 `queued` 委派项结案为 `status: 'paused'`（保留普通宿主 `followUp` 不受影响），立即唤醒发起方 `P` 交付 `delegation_settled(status: 'paused', pauseReason)`；此后即便宿主 `resume(C)` 使原 `targetTurnId` 最终完成，亦绝不二次交付或唤醒 `P`；
   - **`SIGTTIN`（严格非空传递 HITL 阻塞时钟冻结与双向唤醒）**：定义 `isDelegationHitlBlocked(d, visited)`（`d.status ∈ { 'queued', 'running' }`，目标 `C`）为真当且仅当 `C.lifecycle === 'active'` 且满足：① `C` 自身存在至少 1 条 `pending` `interaction:*`；或 ② `C` 当前处于 `CompletionGate` Step ② 等待态，其当前活跃轮 `(C, C.activeTurnId)` 的未结案子委派集合**非空**且每一条均递归满足 `isDelegationHitlBlocked`；当且仅当 `P` 本轮全部未结案委派均满足该谓词时冻结 `P` 的 `turnDurationMs` 活跃计时时钟，且三语言在 `interaction:*` 生命周期变化、`delegation:*` 状态变更及进出 `CompletionGate` Step ② 时均触发 `stateChange` 通知以保障双向即时冻结/解冻。

#### Scenario: 黄金交错验收——C 提交 R 后宿主立刻启下一轮且 P2 无阻塞交付，另验证多委派独立 Turn 排队、WUNTRACED、SIGTTIN 与 QNX 隔离
- **WHEN** 用例 A：`P` 的 Turn 1 经 `conversation_spawn(prompt)` 委派任务 `R` 给长驻子对话 `C`，`C` 提交 `R` 后宿主立刻在 `C` 上启动独立新轮 `T_host`（`C` 全程未呈 `idle`），随后 `P` Turn 1 结案后宿主再向 `P` 提交 Turn 2（期间 `C` 仍在运行 `T_host` 且 `C` 调用 `conversation_observe({ conversationIds: ['P'], wait: true })`）；用例 B：`A` 与 `B` 先后经 `conversation_delegate` 向同一忙碌长驻专家 `E` 委派两项独立任务（含 `artifactRefs` 交接）；用例 C：受委派子对话 `C_hitl` 触发 `ask_user` 阻塞超过父 `turnDurationMs` 后人类回复（另测 `P -> C -> G(ask_user)` 当 `C` 仍在计算 vs 进入 Step ②），另受委派子对话 `C_quota` 触发 `quota_paused`；用例 D：`P` Turn 1 因 `turnDurationMs` 超时失败后，其未完委派子对话 `C_late` 迟到完成，随后宿主启动 `P` Turn 2
- **THEN** 用例 A 中 `P` Turn 1 通过 `delegation_settled` 整合 `R` 后立即交付（不被 `T_host` 阻塞），`P` Turn 2 在 1 秒内无阻塞交付，`C` 仍占 `P` 的 `maxOpenChildren` 槽位与树管理权，且 `C` 观察 `P` 零假死锁；用例 B 中 `E` 严格以 2 个独立连续 Turn 分别承办（能直接看见并经 `read_artifact` 读取交接附件）并各自精准向 `A` 与 `B` 交付 `delegation_settled`（绝不混批）；用例 C 中仅当全部未结案委派真正 HITL 阻塞时冻结父轮时钟不 408，`C_quota` 立即以 `delegation_settled(status: 'paused', pauseReason: 'quota_paused')` 唤醒父轮且后续 `resume(C_quota)` 不二次唤醒父对话；用例 D 中 `C_late` 迟到完成不唤醒 `'idle'` 的 `P` 且绝不泄漏进 `P` Turn 2
