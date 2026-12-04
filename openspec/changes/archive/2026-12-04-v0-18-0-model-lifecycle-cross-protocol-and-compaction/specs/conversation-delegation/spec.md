## MODIFIED Requirements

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
