# conversation-delegation Specification

共同 Schema：`conversation-delegation@0.10.0`。

## Purpose

为统一会话树内的父子 Conversation 提供受监督的派生、观测、问答、线索投递、拓扑迁移与显式恢复协作机制，支持并行、有界递归与运行中协调。

## Requirements

### Requirement: 内建生命周期与通信工具
SDK SHALL 将跨 `Conversation` 编排能力拆分为职责正交的七个内置运行时工具：`conversation_spawn`、`conversation_configure`（可选受控开关，默认关闭）、`conversation_observe`、`conversation_ask`、`conversation_send`、`conversation_cancel` 与 `conversation_close`（取代单一多态动作包装），且仅在 `Profile.delegation` 已启用时根据当前 `Conversation` 的委派、配置许可、通信与活跃分支子对话归属按严格同源规则挂载工具 Schema 与 Layer 4a 系统提示词：
- `conversation_spawn` 严格按 `canSpawn`（`profile.delegation != None && remainingDepth > 0 && maxActiveChildren > 0 && !allowedProfiles.isEmpty()`）挂载；
- `conversation_cancel` 与 `conversation_close` 按**单调粘性 `canManageChildren = (profile.delegation != None) && (canSpawn || hasAnyDescendants)`** 挂载（`hasAnyDescendants` 以 O(N_convs) 零盘读判定活跃分支工作集中是否存在至少一条 `parentId === self.conversationId` 的 `conversation:*` 记录［含已关闭］；未声明 `delegation` 的 Profile 即使宿主为其创建子对话亦不挂载），既保持从未派生过子对话的纯叶节点零暴露，又避免父对话经 `reparent` 降深度或 `updateSurface` 清空 `allowedProfiles` 后丧失管理既有后代的能力，且关闭后代时不缩减 `tools[]` 以保护 Prefix KV Cache；
- `conversation_configure` 按**受控单调粘性 `canConfigure = (profile.delegation != None) && (delegation.allowConfigure === true) && (canSpawn || hasAnyDescendants)`** 挂载（`Profile.delegation.allowConfigure` 默认 `false`；未显式开启或无派生能力且无后代的纯叶节点绝不挂载）；
- `conversation_observe`、`conversation_ask` 与 `conversation_send` 按 `canComm = (profile.delegation != None) && (delegation.allowCommunication === true || canManageChildren)` 挂载；
- **精确同源 Layer 4a 提示词**：`canSpawn === true` 挂载完整派生+管理+通信协作提示词；`!canSpawn && canManageChildren` 挂载管理+通信提示词（严禁提及未挂载的 `conversation_spawn`）；`!canManageChildren && canComm` 挂载纯通信提示词（严禁提及未挂载的 `conversation_spawn`/`conversation_configure`/`conversation_cancel`/`conversation_close`）；`conversation_configure` 指引句 MUST 严格仅在 `canConfigure === true` 时追加，未开启时零提示词泄漏。

#### Scenario: 仅开启观测与通信而不允许继续派生的叶节点对话
- **WHEN** 处于最大深度且从未派生过子对话的叶节点对话允许跨对话通信但 `remainingDepth = 0`（即使 Profile 声明 `allowConfigure: true`）
- **THEN** 请求中不挂载 `conversation_spawn`、`conversation_configure`、`conversation_cancel` 或 `conversation_close`，仅按配置正常挂载并使用被允许的观测与通信工具，且其提示词与错误回执均不推荐未挂载的 `conversation_spawn` 或 `conversation_configure`

#### Scenario: 已有子对话的父节点经 reparent 降为叶深度后仍保留取消与关闭后代能力且不击穿 KV Cache
- **WHEN** 配置了 `delegation: { ..., allowConfigure: true }` 的对话 `A` 派生持久化子对话 `B` 后，宿主经 `reparent` 将 `A` 移至 `remainingDepth = 0`（或经 `updateSurface` 清空 `A` 的 `allowedProfiles`），随后 `A` 调用 `conversation_configure({ targetId: 'B', effort: 'low' })` 与 `conversation_close({ targetId: 'B' })`
- **THEN** `A` 的出站 `tools[]` 与 Layer 4a 提示词均不包含 `conversation_spawn`，但单调粘性保留 `conversation_configure`、`conversation_cancel` 与 `conversation_close` 并成功调整与关闭 `B`；`B` 关闭后 `A` 的 `tools[]` 保持不变而不击穿 Prefix KV Cache；未开启 `allowConfigure` 时 `conversation_configure` 全程缺席

### Requirement: 稳定创建与并发上限
调用 `conversation_spawn` SHALL 在 `ConversationRegistry` 中分配稳定的 `conversationId`，显式绑定目标 `Profile` 与 `retention: 'persistent' | 'ephemeral'`，校验父对话当前处于非 `'closed'` 状态的直接子对话数严格小于 `maxActiveChildren`，并支持三语言统一的可选 `model?: string`（非空字符串，不做 `.trim()`）与 `effort?: ReasoningEffort | null`（`string | null`，不开放 `maxOutputTokens`；严格 `additionalProperties: false`）：
- 子对话出生绑定 MUST 经三语言统一绑定解析规则落盘（模型须处于子 `Profile.models.allowed ?? [default]` 内，否则 `400 model-not-allowed` 并附 `details: { model, allowedModels }`；显式 `effort` 字符串须处于目标模型 `reasoningEfforts` 内，否则 `400 effort-not-allowed` 并附 `details: { effort, model, supportedEfforts }`；显式 `effort: null` 清除努力度不回退 `defaultEffort`；省略 `effort` 时若 `profile.models.defaultEffort` 不被所选模型支持则显式写入 `null` 而非崩溃首轮采样；继承的 `profile.models.maxOutputTokens` 超出所选模型上限时自动钳位至 `entry.maxOutputTokens`）；
- 成功回执中 MUST 返回 `acceptsSend: true`、`model: string` 以及存在非空生效推理强度时的可选 `effort?: string`（`null`/未设置时省略）。当已有子对话通过 `ephemeral` 自动收敛或显式关闭转入 `'closed'` 时，其占用的并发槽位 SHALL 立即释放。

#### Scenario: 幂等恢复与槽位动态周转
- **WHEN** 父对话在 `maxActiveChildren = 1` 下以 `model` 与 `effort` 派生 `ephemeral` 子对话 `C1`（同时测试在非默认模型上省略 `effort` 时自动清理不兼容 `defaultEffort` 与钳位 `maxOutputTokens`，以及请求越界模型/档位），待 `C1` 收敛为 `'closed'` 后再次派生 `C2`；另派生 `persistent` 子对话 `C3` 完成后调用 `conversation_close({ targetId: 'C3' })` 并随即派生 `C4`
- **THEN** 合法派生成功且回执包含 `acceptsSend: true`、`model` 与有效 `effort?`，非默认模型出生不因不兼容 `defaultEffort` 或较大默认 `maxOutputTokens` 在出生或首轮采样崩溃；越界模型与档位分别返回带 `allowedModels` 与 `supportedEfforts` 的结构化 `400`；`C2` 与 `C4` 均创建成功获得独立 `conversation:<id>` 记录且历史互不覆盖

### Requirement: 代数双重边界
根 `Conversation` 的拓扑深度 `depth` SHALL 固定为 `0`，由父对话派生的子对话 `depth` 为 `parent.depth + 1`，且 `remainingDepth` 按 `min(parent.remainingDepth - 1, childProfile.maxSubtreeDepth)` 单调递减。当 `depth >= maxDepth` 或 `remainingDepth === 0` 时，SDK SHALL NOT 在工具 Schema 或 Layer 4a 系统提示词中挂载 `conversation_spawn`；创建提交边界 MUST 再次核验深度与活跃槽位，越界返回结构化深度限制错误。模型参数 SHALL NOT 覆盖父身份、深度或突破父对话的 `toolPool` 能力边界。

#### Scenario: 达到最大深度边界的子对话不再暴露派生工具
- **WHEN** 会话配置 `maxDepth = 2`，深度为 `2` 的孙对话启动采样
- **THEN** 其工具列表与系统提示词均不包含 `conversation_spawn`，且尝试伪造调用时被拒绝

### Requirement: 权限单向收紧与控制归属
跨 `Conversation` 控制边界 SHALL 完全由对话树拓扑与工具池策略决定，不依赖宿主三态鉴权：
1. 模型经 `conversation_spawn` 派生子对话时，子对话的 `toolPool` MUST 严格基于父对话工具池边界（绝不混入内存覆盖层、临时 `activeBinding` 收窄或准入状态）单调收敛：① 若父为 `locked`、或子 Profile 为 `locked`、或调用显式传入 `tools` 收窄数组，子对话强制为 `locked` 且 `tools = parentBoundaryTools ∩ childCapTools ∩ requestedTools?`；② 若父与子 Profile 均为 `dynamic` 且未传入 `tools` 收窄，子对话为 `dynamic` 且 MUST 显式物化 `allowedTools = parentStaticBoundary ∩ childProfile.tools` 及经确定性前缀交集代数 `intersectGroupPatterns(parentGroups, childProfile.toolPool.groups)` 计算并规范化的 `allowedGroups`；
2. `conversation_cancel`、`conversation_close` 与 `conversation_configure`（当 Profile 开启 `delegation.allowConfigure: true` 时）仅允许严格祖先节点对后代节点发起，且必须在单写串行锁内**原子核验严格后代关系**（防并发 `reparent` TOCTOU，非后代报 `403 not-descendant`，不存在报 `404 conversation-not-found`）：
   - `conversation_close` 参数严格要求 `{ targetId: non-empty string }` 且 `additionalProperties: false`（非法参数统一报 `400 invalid-arguments`），返回 `{ conversationId, lifecycle: "closed", closedAt, closedSubtreeCount, alreadyClosed }`（其中 `alreadyClosed === (closedSubtreeCount === 0)`，对已全关闭后代子树保持幂等）；`conversation_cancel` 与 `conversation_close` 遍历后代子树时均 MUST 穿透已关闭的中间节点以覆盖其下仍活跃的持久化孙对话；
   - `conversation_configure` 参数严格要求 `{ targetId: non-empty string, model?: non-empty string, effort?: ReasoningEffort | null }` 且 `additionalProperties: false`（不做 `.trim()`，至少提供 `model` 或 `effort` 之一，不开放 `maxOutputTokens`，非法参数报 `400 invalid-arguments`）；目标已处于 `'closed'` 或正处于关闭屏障中时 MUST 以 `409 target-closed`（`details: { conversationId, retention, canAsk: true, closedAt? }`）拒绝；校验通过后复用 `conversations.configure()` 统一语义（`idle` 零幽灵轮、`paused` 原位静默更新绝不唤醒、`active` 经队列投影与双表面校验后排队非中断安全边界配置 `steer`）并返回 `{ conversationId, lifecycle, applied: "immediate" | "queued", model, effort? }`（其中 `applied === "immediate"` 返回已落盘生效的 `model`/`effort?`，`applied === "queued"` 返回本次排队投影后的预期目标 `model`/`effort?`）；
3. 当通过 `reparent(conversationId, newParentId)` 调整父子归属后，后续祖先取消/关闭/配置链与活跃子对话槽位统计立即对齐新父节点，而目标子树既有的 `toolPool`（含 `locked` 锁止态与 `allowedTools`/`allowedGroups` 上限）及单调 `remainingDepth` 保持永不扩张。

#### Scenario: locked 父对话与 dynamic 父对话委派派生严格执行单调收敛与前缀交集代数
- **WHEN** 用例 A：`locked` 父对话 `[read_file]` 委派派生引用 `dynamic` Profile 的子对话；用例 B：`dynamic` 父对话（`allowedTools: ['read_file']`, `allowedGroups: ['mcp:*']`）在临时内存禁用 `mcp:github` 期间，委派派生声明 `Profile.tools = ['read_file', 'exec_shell']` 与 `groups: ['mcp:gh*', '*']` 的 `dynamic` 子对话
- **THEN** 用例 A 子对话强制收敛为 `locked: ['read_file']`；用例 B 子对话物化 `allowedTools: ['read_file']`（不含 `exec_shell`）与 `allowedGroups: ['mcp:*']` 规范前缀交集，且内存禁用不被永久固化进子对话池边界

#### Scenario: reparent 后新父获得取消权而原父失去后代取消权
- **WHEN** 根对话 `R` 下有并列子对话 `A`、`B`（均开启 `allowConfigure: true`），`A` 派生了孙对话 `C`，随后宿主执行 `reparent('C', 'B')`
- **THEN** 此后 `B` 可合法取消、通过 `conversation_configure` 调整绑定（`idle`/`paused` 返回 `applied: 'immediate'` 且不唤醒 `paused`，`active` 返回 `applied: 'queued'`）或通过 `conversation_close` 关闭 `C`（关闭后再调 `conversation_configure` 报 `409 target-closed`），而 `A` 再对 `C` 调用 `conversation_cancel`、`conversation_configure` 或 `conversation_close` 均被原子拒绝并返回 `not-descendant`

### Requirement: 无采样的 IDLE 观测
内置 `conversation_observe` 工具 SHALL 支持非阻塞快照读取（`wait: false`）与零模型采样挂起等待（`wait: true`，运行于 `SuspendWait` 车道）：
- 当 `wait: false` 时，立即返回目标对话当前已提交生命周期状态（含 `acceptsSend: boolean`［`lifecycle !== 'closed'`，其中 `'paused'` 为 `true`］、`model: string`、存在非空生效推理强度时的可选 `effort?: string` 以及已关闭时的 `closedAt`）、最新轮次摘要与结构化输出；
- 当 `wait: true` 时，观察者对话进入 `SuspendedWait` 相位且期间新增模型请求数为 `0`，一旦触发以下四类唤醒源之一即刻唤醒并写入真实终态 `role: 'tool'` 回执：
  1. 目标对话到达 `'idle'`、`'paused'`、`'closed'` 或发生 `reparent`；
  2. 目标对话向当前观察者投递了 `conversation_send` 消息；
  3. 观察者对话自身收到外部宿主的含消息中断性 `steer`、`interrupt` 或 `cancel` 指令（纯配置 `steer` 与 `conversations.configure()` SHALL NOT 唤醒挂起观察）；
  4. 达到 `timeoutMs` 等待上限（返回包含目标当前实时状态的超时快照回执而非未捕获异常）。

#### Scenario: 挂起等待子对话期间父对话收到宿主 steer 指令立即唤醒响应
- **WHEN** 父对话调用 `conversation_observe({ targetId: 'C1', wait: true })` 进入挂起等待，而 `C1` 仍在运行，此时宿主向父对话发送 `steer` 新指示
- **THEN** 父对话立即结束挂起并为 `conversation_observe` 写入包含中断原因与 `C1` 当前运行态（含 `acceptsSend`、`model` 与有效 `effort?`）的配对回执，随即在 `BoundaryCommit` 吸收宿主 `steer` 进入新一轮采样

### Requirement: Ask 使用冻结上下文的独立问答
内置 `conversation_ask` 工具 SHALL 基于目标对话的 `conversation.sideband` 原语执行跨对话咨询，并强制执行双端留痕：
- 严禁向自身发起 `conversation_ask`（自指调用立即返回结构化错误）；只要目标对话未处于不可读损坏态（含 `'idle'`、`'active'`、`'paused'` 或已 `'closed'`），均可基于其最新闭合边界快照与 `lockedTools`（`tool_choice: 'none'`）独立生成回答；
- 回答生成后，除了作为调用方的工具结果返回外，还 MUST 通过 `SidebandCommit.recordSyntheticExchange` 在被询问的目标未关闭对话侧登记一条 `conversation_consulted` 成对合成记录（包含提问方 `conversationId`、问题与本次给出的答复），防止目标对话在后续推理或连续咨询中产生前后矛盾。

#### Scenario: 向活跃子对话发起咨询后子对话自身后续推理感知已给出的承诺
- **WHEN** 协调对话对正在执行的子对话 `C1` 调用 `conversation_ask` 询问接口约定并收到答复 `V2`
- **THEN** 调用方获得 `V2` 回执，同时 `C1` 在下一步 `BoundaryCommit` 吸收 `conversation_consulted` 合成记录，后续采样上下文中完整保留其曾答复 `V2` 的事实

### Requirement: Send 的接纳与消费
内置 `conversation_send` 工具 SHALL 提供面向会话内其他非关闭对话的无损异步信箱投递，彻底废除因目标当前轮次已结束而丢弃或拒绝消息的行为：
1. **目标 `'idle'` 且 `retention: 'persistent'`**：消息原子写入目标持久信箱；当 `autoWake !== false`（默认开启）时，自动激活目标对话进入 `BoundaryCommit` 消费信箱并开启新一轮推理；若显式传入 `autoWake: false` 则保持 `'idle'` 留待下次唤醒一并消费；
2. **目标 `'active'` 或 `'paused'`**：消息原子写入目标持久信箱排队，目标对话在下一个 `BoundaryCommit`（或从 `'paused'` 恢复后）按 FIFO 顺序批量吸收；
3. **目标 `'closed'`（或自指投递）**：拒绝接纳并明确返回结构化错误 `409 target-closed`（或自指错误），绝不静默黑洞丢弃。`target-closed` 的错误 `details` MUST 仅包含纯结构化机器可读字段 `{ conversationId, retention, canAsk: true, closedAt? }`（严禁携带散文 `hint` 键）；协作工具调度层在封装全部协作工具错误回执与 `CallRecord.error` 时 MUST 保留有界且经脱敏（模型错误过 `publicDiagnostics`）的 `details`，并仅在工具回执 `error.message` 中按调用方能力（是否具备 `canSpawn`）生成精简无重复说明（超限时优先按 UTF-8 码点截断 `message` 以保全结构化 `details`），严禁向无 `canSpawn` 叶节点推荐 `conversation_spawn` 或向宿主管理 API 泄露模型工具名。

所有被目标消费的信箱消息 MUST 封装为 `conversation_inbox_delivery` 成对 `synthetic: true` 工具记录并携带发送方 `conversationId`，严禁注入为 `role: 'user'`。

#### Scenario: 向已处于 idle 的持久协作者对话发送消息自动唤醒新一轮处理
- **WHEN** 持久子对话 `Reviewer` 已完成上一轮回到 `'idle'`，主对话调用 `conversation_send({ targetId: 'Reviewer', message: '请复核补丁 #2' })`
- **THEN** 消息原子入箱并自动唤醒 `Reviewer` 在 `BoundaryCommit` 以 `conversation_inbox_delivery` 合成记录吸收该消息启动新一轮复核

#### Scenario: 向已 closed 的一次性子对话发送消息明确返回 target-closed
- **WHEN** `ephemeral` 子对话已完成并进入 `'closed'`，父对话（有 `canSpawn`）与纯通信叶对话（无 `canSpawn`）分别向其调用 `conversation_send`
- **THEN** 两者均立即收到 `target-closed` 错误回执与 `CallRecord.error`，`details` 精确包含 `{ conversationId, retention: 'ephemeral', canAsk: true, closedAt }`（不含 `details.hint`），父对话 `message` 提示只读用 `conversation_ask` 或新任务用 `conversation_spawn`，叶对话 `message` 仅提示 `conversation_ask` 而不泄露未挂载的 `conversation_spawn`，且不产生悬空未读信箱垃圾

### Requirement: 局部停止与父级收尾
对子 `Conversation` 执行取消或子对话自身异常终止 SHALL 仅收敛该子对话（及可选级联的其自身后代子树），将该结构化结果返回观测方，SHALL NOT 连带损毁父对话的运行状态；当父对话收到级联停止或会话关闭时，其名下所有未 `'closed'` 后代对话 MUST 在有限时间内完成收口配对并落盘。

#### Scenario: 单个子对话超时失败不影响父对话采纳其余子对话成果
- **WHEN** 父对话并发派生 `C1` 与 `C2`，其中 `C1` 被局部取消而 `C2` 正常产出结论
- **THEN** 父对话观测到 `C1` 的已取消状态与 `C2` 的成功结果，正常继续自身推理并收敛

### Requirement: 等待依赖必须无环
运行时 SHALL 维护会话级实时等待有向图 `DependencyWaitGraph`，覆盖所有活跃的 `conversation_observe(wait=true)` 与在途同步跨对话等待边。每次在 `BatchAdmit` 接纳新的阻塞等待请求前，MUST 同步检测加入边 `Caller -> Target` 后是否形成有向环（含自环、二元互等 `A <-> B` 及多元传递环 `A -> B -> C -> A`）；一旦成环，SHALL 立即拒绝该调用并返回结构化错误 `deadlock-detected`，保持原等待链正常推进而不发生死锁挂起。

#### Scenario: 三方传递等待环路在 BatchAdmit 被即时拦截
- **WHEN** `A` 正在等待 `B`、`B` 正在等待 `C`，此时 `C` 调用 `conversation_observe({ targetId: 'A', wait: true })`
- **THEN** `DependencyWaitGraph` 在 `BatchAdmit` 检出 `A -> B -> C -> A` 环路并立即向 `C` 返回 `deadlock-detected` 错误回执，`C` 继续执行不挂起从而使整条链路顺利解开

### Requirement: 同树内显式附件引用交接
跨 `Conversation` 消息投递（`conversation_send` 与宿主 `postEvent`）携带可选附件引用（格式 `p1.<sha256>` 或内容寻址 `<sha256>`，拒绝裸 UUID 报 `400 invalid-input`）时，运行时 SHALL 校验该引用隶属于同一 `Session` 且对发送方当前分支可达的已闭合（含已产出证据/续读句柄的 `backgrounded`）工具产出记录（覆盖 `call.evidence.artifactRef`、`call.continuation.p1` 与 `call.continuation.digest`，或发送方已合法接收的同会话交接引用），跨会话、不存在或不可达引用统一返回 `artifact-not-found`。校验通过后，投递记录 SHALL 持久绑定最初真实原生产者的 `callRef`（多跳转发不覆盖原生产者身份），接收方无需拥有原生产工具即可通过统一 `read_artifact({ artifactRef, offset?, limit? })` 确定性分页读取，且不再执行宿主业务 `sources` 血缘重授权。

#### Scenario: 子对话产出大载荷产物并通过多跳转发由根对话直接分页读取
- **WHEN** 孙对话产出超 8 KiB 的 `p1.<sha256>` 产物引用交接给父对话，父对话再转发给未注册原采集工具的根对话
- **THEN** 交接记录保留孙对话原 `callRef` 与 `p1.<sha256>` 续读身份，根对话自动挂载并调用 `read_artifact({ artifactRef })` 成功读取完整原字节内容

### Requirement: 跨对话任务黑板拓扑可见性与零采样观测摘要
对话级任务黑板（`TaskBoard`）SHALL 按目标对话声明的 `visibility`（`'self' | 'ancestors' | 'tree'`，开启黑板时缺省为 `'tree'`）实施纯拓扑只读隔离，且每个对话仅允许修改自身黑板：
- `'self'` 仅允许目标对话自身读取；`'ancestors'` 仅允许目标对话自身及其严格祖先节点读取；`'tree'` 允许同一 `Session` 对话树内所有未隔离对话读取；跨对话越权调用 `task_board({ action: 'read', conversationId })` 时 MUST 以 `board-access-denied`（403）拒绝；
- 调用 `conversation_observe` 观测目标对话时，对满足上述读权限的目标，返回的 `ObserveItem` SHALL 自动携带 `activeHeadline`（当前正在进行的事务标题）与 `taskBoard` 进度计数摘要，使父对话或协作者无需发起 `conversation_ask` 模型采样即可实时获知下游事务进展。

#### Scenario: 父对话通过 conversation_observe 零采样读取子对话当前正在进行的黑板事务与 visibility 隔离
- **WHEN** 子对话 `C_tree`（`visibility: 'tree'`）与私密子对话 `C_self`（`visibility: 'self'`）各自更新了黑板 `in_progress` 项，父对话调用 `conversation_observe` 另有一兄弟对话尝试 `task_board({ action: 'read', conversationId: 'C_self' })`
- **THEN** 父对话从 `C_tree` 的观测项直接获得 `activeHeadline` 与完成度计数，而对 `C_self` 的跨对话读取返回 `board-access-denied` 且不泄漏私密黑板内容

### Requirement: 统一子对话派生解析钩子、声明式技能继承与受控模型技能传递
`AgentServerOptions` SHALL 提供单一子对话派生解析钩子 `resolveSpawn(ctx) -> SpawnResolution | null | undefined`（彻底取代并移除 `resolveSpawnMetadata`，不保留兼容别名），严格沿用两阶段短锁槽位预留并发协议（Phase 1 锁内预检拓扑/权限、模型/推理强度合法性并预留 `childConversationId`、`maxActiveChildren` 槽位、`pendingSpawnProfiles` 与 `pendingSpawnModels` → 锁外异步调用 `resolveSpawn` 并与调用/批次/会话取消信号竞态，在 `finally` 中重新持锁原子释放全部预留 → Phase 2 锁内基于实时不可变内存 `HostSurfaceSnapshot` 二次核验状态与返回值并经统一出生绑定解析原子落盘后派发首轮输入，零 `skills.json` 或 `.skill-blobs/` 读写）：
1. **严禁模型伪造宿主元数据**：`conversation_spawn` 参数 Schema SHALL NOT 暴露 `metadata` 或 `maxOutputTokens` 字段（`additionalProperties: false`，模型传入 MUST 以 `invalid-arguments` 拒绝）；
2. **受控模型技能与模型参数传递**：`conversation_spawn` SHALL 支持可选参数 `skills?: string[]`（允许 `[]` 作为无操作；上限 64 项、元素均为非空合法 `SKILL_ID`，格式非法报 `400 invalid-arguments`）、`model?: string` 与 `effort?: ReasoningEffort | null`，Phase 1 与 Phase 2 MUST 校验技能存在于实时 `HostSurfaceSnapshot.skills`（缺失报 `400 skill-not-registered`）且属于 `parentVisibleSkills ∩ childAllowedSkills`（越权早于 `resolveSpawn` 即以 `400 skill-not-allowed` 拒绝），并预检 `requestedModel`/`requestedEffort` 合法性（非法早于 `resolveSpawn` 立即以带 `allowedModels`/`supportedEfforts` 的 `400` 失败）；
3. **声明式技能继承**：`Profile.delegation` SHALL 支持可选 `inheritSkills?: 'none' | 'intersect'`（默认 `'none'`）；Phase 2 基于实时内存快照保序去重计算基础固定技能 `(childDefaultSkills ∩ liveCatalog) + (inheritSkills === 'intersect' ? parentPinnedSkills ∩ liveCatalog ∩ childAllowedSkills : []) + (requestedSkills ?? [])`；
4. **宿主权威覆盖（`SpawnResolution` 严格的 `null` 与省略区分）**：`resolveSpawn(ctx)` 接收只读上下文 `{ sessionId, parentConversationId, parentProfileId, parentMetadata?, parentPinnedSkills, parentInstructionPreset, parentModel, parentEffort, childConversationId, profileId, requestedSkills?, requestedModel?, requestedEffort?, signal }`（其中 `parentModel` 与 `parentEffort` 反映父对话此刻实时生效绑定）：
   - 钩子顶层返回 `null` / `None` / `undefined` 表示全部沿用默认规则（继承 `parentMetadata`、采用实时基础固定技能、沿用请求/默认模型与 `effort`、无预设、无初始任务）；返回非对象或非法字段类型（含 `model: null`）时以 `400 invalid-spawn-resolution` 失败该工具调用并原子释放预留；
   - `model` 省略沿用 `requestedModel ?? childProfile.models.default`，传入非空字符串由宿主权威覆写并经 Phase 2 校验；
   - `effort` 省略沿用请求值或 Profile 默认解析规则，显式 `null`（`Clear`）清空 `effort`，字符串由宿主权威覆写并经 Phase 2 校验；
   - `maxOutputTokens` 省略或显式 `null` 按规则回退并钳位，正整数由宿主权威覆写并严检 `<= entry.maxOutputTokens`；
   - `metadata` 省略（键缺席 / `Inherit`）继承 `parentMetadata`，显式 `null`（`Clear`）清空元数据，对象校验 `<= 16 KiB` 绑定；
   - `skills` 省略沿用实时基础固定技能，传入数组时由宿主权威替换（每项须为合法 `SKILL_ID` 且存在于实时 `HostSurfaceSnapshot.skills`［否则 `400 skill-not-registered`］并处于实时 `childAllowedSkills` 中［否则 `400 skill-not-allowed`］；传入 `[]` 清空 `defaultSkills`）；
   - `instructionPreset` 校验存在于实时 `childProfile.instructionPresets`（否则 `400 invalid-instruction-preset`）；
   - `initialTasks` 须目标 `childProfile.taskBoard` 已启用且项合法（否则 `400 invalid-input`），在派发首轮输入前即写入子对话初始黑板；
   - 因 `resolveSpawn` 运行于 `commitMutex` 之外，宿主回调内可安全调用 `server.updateSurface({ skills })`（未绑定 `skillLoader` 时）或 `skillLoader.reload()` 而不触发 `409 reentrant-surface-update`。

#### Scenario: 父对话按 inheritSkills='intersect' 派生子对话并由 resolveSpawn 注入隔离元数据、预设与初始任务
- **WHEN** 父对话当前生效绑定为 `model: 'p/big', effort: 'high'`、`metadata: { tenant: 't1' }`、`activeBinding.loadedSkills: ['core/audit', 'domain/jvm', 'domain/deleted']`、`delegation.inheritSkills: 'intersect'`；父对话调用 `conversation_spawn({ profile: 'verifier', model: 'p/mid', effort: 'medium', task: '...' })`；宿主配置 `resolveSpawn` 读取 `ctx.parentModel`/`ctx.parentEffort`/`ctx.requestedModel`/`ctx.requestedEffort`，返回 `{ metadata: { worktree: '/tmp/wt-' + ctx.childConversationId }, model: 'p/fast', effort: null, maxOutputTokens: 2048, instructionPreset: 'poc', initialTasks }`
- **THEN** `resolveSpawn` 准确收到父级实时绑定与调用方请求值，Phase 1 预留的 `pendingSpawnModels` 保护 `p/mid` 免于并发 `updateSurface` 误删并在 `finally` 释放；子对话原子持久化 `activeBinding.{model: 'p/fast', effort: null, maxOutputTokens: 2048, loadedSkills: ['verifier/rubric', 'domain/jvm'], instructionPreset: 'poc'}`、独立 `worktree` 元数据与初始任务黑板，且模型伪造 `metadata`/`maxOutputTokens` 或越权模型/技能均在 Phase 1 拦截

#### Scenario: resolveSpawn 抛错、被取消或锁外并发 updateSurface 时保持槽位与技能一致性并拒绝 resolveSpawnMetadata
- **WHEN** 宿主传入已移除的 `resolveSpawnMetadata` 选项；另在合法配置 `maxActiveChildren = 1` 下：① 首次 `resolveSpawn` 阻塞期间取消对话，② 第二次 `resolveSpawn` 返回 `{ model: null }`，③ 第三次返回顶层 `null` 且期间并发 `updateSurface({ skills })` 移除了某非固定候选技能
- **THEN** 传入 `resolveSpawnMetadata` 在装配期以配置错误拒绝；① 立即响应取消并原子释放槽位与模型预留不挂起；② 以 `400 invalid-spawn-resolution` 失败并释放全部预留；③ Phase 2 按实时内存快照复核并沿用父 `metadata` 成功派生且不持久化已移除技能
