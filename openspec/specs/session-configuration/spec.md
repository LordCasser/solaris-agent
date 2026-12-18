# session-configuration Specification

共同 Schema：`session-configuration@2.0.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.zh-CN.md#版本与兼容性)。配置能力只开放宿主声明的 Profile 与资源选择，不暴露底层内部状态或任意宿主路径。

## Purpose

调用方可以选择会话后续输入使用的 conversation 指令、模型、输出预算、工具、执行预算、委派限制和 skills；宿主保留能力上限、实现及私密装配信息。

## Requirements

### Requirement: 显式声明的配置面
SDK SHALL 通过统一的服务器级不可变版本化资源目录（`HostSurfaceSnapshot`：Providers、Models、核心注册领域工具 `registeredTools`［固定归属 `'default'` 组］、可选动态工具组 `toolGroups`［键符合 `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$` 且禁止 `'default'`，声明结构 `{ tools, kind?, delivery?, enabled? }`］、服务器级内存技能目录 `skills`［来自 `AgentServerOptions.skills` 或统一内存 `SkillLoader`，每项含合法 ASCII `SKILL_ID`、`description`、`body` 与可选 `name`/`whenToUse`/`license`/`compatibility`/`metadata`/`allowedTools`/`resources`，自动剥离宿主磁盘路径并完整纳入 `canonicalSurfaceDescriptor`］与 `workspaceInstructions`）与声明式 `Profile` 集合构建配置面，SHALL NOT 要求宿主按固定通道重复声明隔离配置。每个 `Profile` SHALL 显式声明模型引用、系统指令、静态核心工具子集 `tools`（含可选 `deferredTools` 与 `toolScheduling.serialTools`，均仅允许引用 `'default'` 核心工具）、可选中性工具池策略 `toolPool`（`{ mode?: 'locked' | 'dynamic' (默认 'locked'), groups?: string[], dynamicDelivery?: 'deferred' | 'eager' (默认 'deferred'), discovery?: 'auto' | 'always' (默认 'auto') }`）、可选纯声明式知识选择器 `knowledge`（`{ staticText?, defaultSkills?, allowedSkills?, disclosure?: 'auto' | 'inline' | 'search_only' (默认 'auto'), catalogBudgetTokens?: number | null (默认 2048) }`）、`CompletionPolicy`、上下文策略 `context`（含可选 `headroomTokens`、`compaction`、统一嵌套 **`recall?: { maxPageBytes?: number (默认 16_384, 合法区间 [2_048, 65_536]), spineMaxBytes?: number (默认 2_048, 合法区间 [0, 8_192]) }`**、`toolOutputContextRatio` 与 `maxToolOutputBytes`；四语言统一移除旧 `recall.synthesis` / `recall_synthesis` / `RecallSynthesis`，越界、非安全整数、Python `bool` 或未知键在装配期与热更新预检期一律以 `400 invalid-profile` 拒绝；`recall` 纳入 `canonicalSurfaceDescriptor` 且排除于 `implementationHash` v8 之外）、子对话派生配额（含 **`maxOpenChildren`**）与三维执行预算。所有未注册的模型、未注册或引用非核心组的 `Profile.tools`/`deferredTools`/`serialTools`、非法 `toolGroups` 键或非法 `toolPool.groups` 模式、非法 `SKILL_ID`/`SKILL_PATTERN` 语法或已废弃的磁盘字段 `skillsDirectory` MUST 在装配期与热更新预检期立即拒绝；`Profile.knowledge.defaultSkills` 与 `allowedSkills` 作为纯声明式选择器仅校验 `SKILL_ID`/`SKILL_PATTERN` 语法，不要求其引用的技能在装配或重载当下必须存在于 `skills` 目录中。

**不可变只读目录投影隔离**：`AgentServer` 与 `Session` 对外提供的任意只读配置/目录视图（覆盖 `modelDefaults()`、`profiles()`/`profiles`、`providers`、`listTools()`、`listSkills()` 等）MUST 与服务器活动 `HostSurfaceSnapshot` 内存隔离（返回深度冻结视图或独立深拷贝，严禁把活动内部可变 `dict` / `ProfileDefinition` / `HostSurfaceSnapshot` 直接交出给宿主代码导致原地修改绕过 `updateSurface` 的引用完整性校验与代次推进）。

`AgentServer` SHALL 同时暴露零副作用、按 `HostSurfaceSnapshot` 代次缓存实现真 O(1) 内存、零密钥泄露的全局实时默认配置观测原语 **`modelDefaults()`**（Python/Rust `model_defaults()`），直接从当前不可变 `HostSurfaceSnapshot` 投影并返回 `{ generation, defaultProfileId, profiles, models }`（其中 `profiles[id]` 包含 `{ profileId, defaultModel, defaultEffort, fallbackEffort, defaultMaxOutputTokens, allowedModels }`，`models[key]` 包含 `{ model, providerId, protocol, contextTokens, maxOutputTokens, reasoningEfforts, inputModalities }`；**`fallbackEffort` 严格定义为“内置回落策略针对该 Profile 默认模型推导出的档位”**——不预测自定义回调决策，且绝不改变新对话出生省略 `effort` 的既有规则［若 Profile 配置了兼容 `defaultEffort` 则采用之，否则不发送 `effort` 交由上游决定，即使模型仅支持唯一 1 档亦不自动带档位］），使宿主在任意时刻（尤其是错误处理、监控或自定义兜底策略内）均能真 O(1) 读取当前实时权威默认模型与推理档位配置；同时 `AgentServerOptions` SHALL 支持开放式绑定失效兜底策略 **`bindingFallback?: 'fallback' | 'strict' | ResolveBindingFallback`**（缺省为 `'fallback'`，非法配置在装配期以 `400 invalid-server-config` 拒绝）。

#### Scenario: 装配期拦截引用未注册业务工具的 Profile
- **WHEN** 宿主声明的 `Profile` 在 `tools` 列表中包含未在核心工具表注册（或位于动态 `toolGroups` 内）的工具名
- **THEN** SDK 在服务装配期或热更新预检期立即抛出 `400 tool-not-registered`，拒绝启动或发布无效配置

#### Scenario: 装配期拦截非法 toolPool.groups 通配模式与非法 toolGroups 键
- **WHEN** 宿主声明的 `Profile.toolPool.groups` 包含非法多通配符模式 `mcp:*:foo`，或尝试在 `toolGroups` 中使用保留键 `'default'` 或非法字符键
- **THEN** SDK 在服务装配期或热更新预检期立即以结构化 400 错误拒绝

#### Scenario: 装配期拦截引用未注册技能或非法 knowledge.allowedSkills 通配模式
- **WHEN** 宿主声明的 `Profile` 在 `knowledge.defaultSkills` 或 `knowledge.allowedSkills` 包含非法 `SKILL_ID`/`SKILL_PATTERN`（如 `../secret`、`domain/*/card`、`**`）或已废弃磁盘字段 `skillsDirectory`；另声明语法合法但当前磁盘尚未落盘的 `defaultSkills: ['domain/pending']`
- **THEN** 非法语法或废弃 `skillsDirectory` 在服务装配期与热更新预检期立即以 `400 invalid-profile` / `400 invalid-skill-id` 拒绝；语法合法但尚未加载的声明式选择器正常通过装配并在该技能后续经 `SkillLoader` 落盘后自动生效

#### Scenario: 修改宿主从 AgentServer 或 Session 读出的目录投影绝不污染活动快照或既有会话
- **WHEN** 宿主通过 `AgentServer` / `Session` 读取 `modelDefaults()`、`profiles()` 及目录属性（如 Python `server.providers` / `server.profiles`、TS `server.profiles()`）并尝试在本地原地改写返回对象及其嵌套模型/委派/端点字段
- **THEN** 活动 `HostSurfaceSnapshot`、代次 `generation` 与已打开会话所见目录保持 100% 不变，绝不绕过 `updateSurface`

### Requirement: 会话默认选择的公开资源
创建 `Session`（`createSession`）或派生子 `Conversation`（`conversations.create` / `conversation_spawn`）时，宿主或父对话 SHALL 通过具名 `profileKey` 指定目标对话的初始运行配置，并支持在三个对话出生入口对称初始化模型绑定（`model`、`effort` 及宿主入口可选 `maxOutputTokens`）、固定技能与指令预设：
- 目标对话的模型绑定经三语言统一的出生绑定解析原语落盘：`model` 缺省取 `profile.models.default` 并校验属于 `profile.models.allowed ?? [default]`（否则 `400 model-not-allowed`，附 `details: { model, allowedModels }`）；`entry.reasoningEfforts` 省略时三语言统一视为 `[]`，显式 `effort` 字符串须处于目标模型 `reasoningEfforts`（否则 `400 effort-not-allowed`，附 `details: { effort, model, supportedEfforts }`），显式 `effort: null` 清除努力度不回退 `defaultEffort`，省略 `effort` 时若 `profile.models.defaultEffort` 不被目标模型支持则显式写入 `null`；显式 `maxOutputTokens` 须在 `[1, entry.maxOutputTokens]` 内（否则 `400 invalid-sampling`），省略或 `null` 时若 `profile.models.maxOutputTokens` 存在则自动钳位并写入 `min(profile.models.maxOutputTokens, entry.maxOutputTokens)`，否则省略该键；
- 目标对话的工具池 `toolPool` 按对应 `Profile.toolPool.mode`（缺省 `'locked'`）初始化：
  - `'locked'` 模式在创建时刻一次性冻结允许的工具名白名单快照，后续服务器热更新 SHALL NOT 自动扩张该对话的工具池；
  - `'dynamic'` 根对话在创建时对称省略 `allowedTools` 与 `allowedGroups`，在每次 `BoundaryCommit` 实时跟随绑定 `Profile.tools` 与 `Profile.toolPool.groups` 匹配当前 `HostSurfaceSnapshot` 解析有效工具；
- 模型经 `conversation_spawn` 派生子对话时，子对话的 `toolPool` MUST 基于父对话工具池边界（不含内存覆盖与临时收窄）严格单调求交（`'locked'` 父对话或显式 `tools` 收窄强制为 `'locked'`；`'dynamic'` 子对话必须物化 `allowedTools` 与 `allowedGroups`）；
- `createSession` 与 `conversations.create` 接受可选 `skills?: string[]`（省略时取 `profile.knowledge.defaultSkills ∩ surface.skills`，传入 `[]` 显式清空；显式传入的每一项须为合法 `SKILL_ID`［格式非法报 `400 invalid-skill-id`］、存在于实时 `surface.skills`［否则 `400 skill-not-registered`］且处于该 Profile 允许集内［否则 `400 skill-not-allowed`］）与 `instructionPreset?: string`（须存在于 `profile.instructionPresets`，否则报 `400 invalid-instruction-preset`），持久化至三语言统一的 `activeBinding.loadedSkills` 与 `activeBinding.instructionPreset`；通过 `Directive({ type: 'skills', skills })` 传入非数组报 `400 invalid-input`，传入非法 `SKILL_ID` 元素统一报 `400 invalid-skill-id`，不在当前生效快照（空闲取实时 `surface.skills`，活跃轮内 `steer`/`interrupt` 取本轮锁定的 `pinnedSurface.skills`）报 `400 skill-not-registered`，不在允许集报 `400 skill-not-allowed`；`Directive({ type: 'instructions', preset: null })` 统一清空预设回归 `profile.instructions`，无效预设统一报 `400 invalid-instruction-preset`，无效结算预设统一报 `400 invalid-settle-preset`。

#### Scenario: 具名 Profile 同时复用于根对话与受限子对话
- **WHEN** 全局定义具名 `Profile` `analyst`（声明工具 `A, B, C`，默认 `mode: 'locked'`），父对话仅拥有锁止工具池 `[A, B]` 并以 `analyst` 派生子对话
- **THEN** 子对话成功绑定 `analyst` 的指令与完成策略，且其锁止的 `toolPool.tools` 精确收敛为 `[A, B]`

#### Scenario: 具名 Profile 按出生参数注入不同固定技能与指令预设
- **WHEN** 全局定义具名 `Profile` `analyst`（`models: { default: 'p/big', allowed: ['p/big', 'p/fast'], defaultEffort: 'high', maxOutputTokens: 16_384 }`，其中 `p/fast` 不支持推理且上限 `4_096`；`defaultSkills: ['core/base']`、`allowedSkills: ['core/*', 'domain/*']`、`instructionPresets: { strict: '...' }`），根对话以 `skills: ['core/base', 'domain/jvm']` 创建，子对话以 `model: 'p/fast'`（省略 `effort` 与 `maxOutputTokens`）、`skills: ['domain/native']` 与 `instructionPreset: 'strict'` 创建
- **THEN** 根对话与子对话各自持久化独立的 `activeBinding`，其中子对话自动将 `activeBinding.effort` 设为 `null` 并将 `maxOutputTokens` 钳位至 `4_096`（出生及首轮采样均零报错），同时持久化 `loadedSkills: ['domain/native']` 与 `instructionPreset: 'strict'`

#### Scenario: locked 与 dynamic 两种 Profile 同服务并存且各自恪守边界
- **WHEN** 同一服务定义 `main`（`toolPool: { mode: 'dynamic', groups: ['mcp:*'] }`）与 `sandbox`（默认 `mode: 'locked'`），在两对话创建后宿主通过 `updateSurface` 异步注入工具组 `mcp:github`
- **THEN** `main` 在下一次 `BoundaryCommit` 自动获得 `mcp:github` 组工具（默认延迟发现），而 `sandbox` 工具池保持锁止不变

### Requirement: 接纳边界固定配置
每当 `Conversation` 从 `'idle'` 接纳新一轮输入并冻结模型请求时，运行时 SHALL 原子固定本轮激活的 `Profile` 快照、模型目录身份、已准入工具集合（`activeBinding.tools`）与可见技能目录快照；运行途中外部重绑配置 SHALL NOT 污染已在途采样的冻结请求。

#### Scenario: 接纳后修改全局默认配置不影响当前在途轮次
- **WHEN** 对话接纳输入进入 `'active'` 采样后，宿主更新会话默认 `Profile` 指向另一模型
- **THEN** 当前在途采样保持接纳边界冻结的原模型与工具集直至安全边界切换

### Requirement: 配置选择基于有效工具交集
`ConversationRecord.activeBinding.tools` SHALL 为可选显式收窄清单（省略时直接采用当前对话 `toolPool` 经三层覆盖栈解析得到的全部有效工具；通过 `Directive({ type: 'tools', tools: [...] })` 基于当前对话工具池边界［不含内存覆盖层］校验后可收窄为子集，运行时再与覆盖层求交；传 `null` 解除收窄恢复跟随 `toolPool`）。若请求收窄的工具名超出该对话工具池边界，运行时 MUST 拒绝并以 `403 tool-outside-pool` 报错，且 SHALL NOT 开放由外部参数直接伪造或越权开启系统保留内置工具。

#### Scenario: 对话级工具覆盖自动收敛于 Profile 与 toolPool 交集
- **WHEN** 锁止子对话 `toolPool.tools` 为 `[A, B]`，宿主先请求覆盖选择 `[B]`，再尝试越界请求 `[B, C]`
- **THEN** `[B]` 成功收窄并固定供后续排队与恢复沿用，`[B, C]` 因 `C` 超出工具池边界被以 `403 tool-outside-pool` 拒绝

#### Scenario: dynamic 对话显式收窄动态工具并支持 null 解除收窄
- **WHEN** `dynamic` 对话工具池含 `[A, B, mcp_gh_pr]`，宿主先提交 `Directive({ type: 'tools', tools: ['A', 'mcp_gh_pr'] })`，再提交 `Directive({ type: 'tools', tools: null })`
- **THEN** 第一次成功收窄为 `['A', 'mcp_gh_pr']`；第二次清除收窄并恢复跟随完整动态工具池

### Requirement: 单一原子热更新入口与不可变版本化 HostSurface
`AgentServer` SHALL 仅暴露单一原子热更新入口 `updateSurface(patch)`（内部按唯一锁序 `update_mutex -> 全部已打开及正在打开会话的 commitMutex(按 sessionId 升序) -> 短暂快照写锁` 串行化，并由任务级重入守卫拦截回调重入 `commitMutex` 返回 `409 reentrant-surface-update`，防止死锁与 TOCTOU），允许宿主原子更新 `providers`、`profiles`、`defaultProfileId`、`registeredTools`（仅全量替换非 `mcpSources` 的宿主静态核心工具并保留装配期已连接 `mcpSources` 工具，禁止非 `'default'` 组）、`toolGroups`（按组键局部 upsert `ToolGroupUpdate` 或传 `null` 删除整组；省略 `ToolGroupUpdate.kind` 时按组内工具一致 `kind` 自动推导，无显式声明取 `'custom'`，混杂报 `400 invalid-tool`）、`skills`（当未绑定 `skillLoader` 时全量替换服务器级内存技能目录，立即对全部会话生效且无需任何磁盘技能快照写入；当已绑定 `skillLoader` 时宿主直接传 `skills` MUST 以 `409 skill-loader-managed` 拒绝以保证单一写入源）与 `workspaceInstructions`：
- **活跃分支与排队工作引用完整性防护及开放式 `bindingFallback` 策略**：每次调用 MUST 在副本上完成全量预检（保留名 `400 reserved-tool-name`、跨组或同组重名 `409 tool-name-conflict`）；`surfaceShrunk` MUST 同时覆盖 Profile / Provider / Model / `models.allowed` / **`entry.reasoningEfforts`** / `instructionPreset` / `settlePreset` 任一删减或收紧；当 `surfaceShrunk === true` 时，仅对已打开会话的**当前活跃分支（`session:meta` 与活跃分支可见 `conversation:*`，含活跃分支已关闭对话）、活跃分支排队未消费 `pending-directive` 与在途 `pendingSpawn` 预留（三语言统一扩展为 `{ profileKey, model, effort? }`）**执行零盘读引用完整性核验：
  - 删除在用 `Profile`、`instructionPreset` 或 `settlePreset` 始终返回 `409 surface-in-use`（`Profile` 本身缺失无默认可回落）；
  - **在途 `pendingSpawn` 属在途显式创建调用而非既有持久化绑定**：若热更新移除了在途 `pendingSpawn` 预留的 `model` 或收窄了其预留的 `effort`，**无论 `bindingFallback` 策略为何**均 MUST 直接以 `409 model-in-use` / **`409 effort-in-use`** 拒绝（绝不调用 `bindingFallback`）；
  - 当某活跃分支既有持久化对话绑定（`conversation:<cid>.activeBinding`）或已持久化排队 `pending-directive` 绑定（`nextBinding`）因模型移除/移出 `models.allowed`（`reason: 'model-unavailable'`）或同键模型 `reasoningEfforts` 收窄（`reason: 'effort-unsupported'`）而失效时，严格依据服务器配置的 **`bindingFallback`** 策略裁决：
    1. **`'strict'`（或自定义回调返回 `{ action: 'reject' }`）**：分别以 `409 model-in-use`（模型不可用）或 **`409 effort-in-use`**（`details: { sessionId, conversationId, profileId, model, effort, supportedEfforts }`）拒绝热更新，保持原快照完好无损；
    2. **`'fallback'`（缺省内置兜底）**：只要所属 `Profile` 仍存在且其 `profile.models.default` 在候选快照中合法，允许热更新通过，并在计算已打开兼容会话的新 `availableHash` 与推进 `BINDING_KEY` 时按回落后的有效模型参与指纹对账（确保兼容会话热更新后继续保持 `compatible === true` 且跨关停冷开幂等）；各写入口与全部读/辅助消费入口按统一规则兜底——`effort` 失效时保持当前模型，`model` 失效时回落至实时 `profile.models.default` 并将 `maxOutputTokens` 钳位至目标模型上限；两种情况下目标模型上的内置兜底 `effort`（`resolveFallbackEffort(profile, targetEntry)`，**仅用于 `bindingFallback` 内置回落与 `modelDefaults().profiles[id].fallbackEffort` 观测，绝不改变新对话出生省略 `effort` 的既有规则［有可用配置默认则采纳之，无可用配置默认时即使目标模型仅 1 档亦不传 `effort` 交由上游决定］**）均严格遵守统一**三级回落顺序**：① 若 `profile.models.defaultEffort` 已配置且属于 `targetEntry.reasoningEfforts` 则采用之；② 否则若 `targetEntry.reasoningEfforts` 恰好仅含 1 个档位则采用该唯一档位；③ 否则（无支持档位或存在多个档位且未配置合法默认）回落为终极兜底 **`null`（出站不传 `effort`，交由上游 LLM 服务自身默认档位决定）**；
    3. **自定义同步回调 `resolveBindingFallback(ctx)`**：传入只读上下文 `{ reason: 'effort-unsupported' | 'model-unavailable', phase: 'surface_update' | 'open' | 'rebind' | 'rewind' | 'execution', sessionId, conversationId, profileId, currentBinding, liveDefaults }`（其中 `liveDefaults` 反映当前被校验/目标 `HostSurfaceSnapshot` 的实时默认配置快照——**在 `phase === 'surface_update'` 中回调应读取 `ctx.liveDefaults` 而非尚未切换的 `server.modelDefaults()`**；且 `phase` 必须如实反映操作语义：仅真实冷开 `openSession` 及冷开已漂移会话使用 `'open'`，在线 `updateSurface` 提交与已打开兼容活会话后续兼容性/执行检查使用 `'surface_update'` / `'execution'`，确保允许在线回落但拒绝冷开的回调不会在 `updateSurface` 成功后反令活句柄失效）；回调返回 `{ action: 'fallback', model?, effort?, maxOutputTokens? }`（省略字段沿用 `liveDefaults` 对所选模型的默认值，SDK 在候选/目标快照上严格校验返回值合法性：非法形状、未授权模型/档位、越界 `maxOutputTokens` 或回调异常在 `surface_update`/`rebind`/`rewind`/`execution` 均 fail-closed 报 **`400 invalid-fallback-binding`**，在只读 `open` 阶段记为 `compatible: false` 并在三语言统一以 `invalidFallbackBindings` 诊断键暴露而不破坏只读检视与通用取消）或 `{ action: 'reject' }`；
  - 仅在已持久化继承绑定（含已持久化的排队 `pending-directive`）因配置变更失效时触发 `bindingFallback`；任何调用方当次显式传入非法 `model`/`effort`/`maxOutputTokens` 参数（`createSession`、`conversations.create`、`conversation_spawn`、`configure`、`directive`、`probe`、`sideband`、`compact`）MUST 继续严格以 `400 model-not-allowed` / `400 effort-not-allowed` / `400 invalid-sampling` 拒绝；
  - 所有入口对同一失效持久化绑定 MUST 给出 100% 一致结论：
    - **写边界（仅对未 `'closed'` 对话物化写回，已 `'closed'` 对话永不改写）**：`directive`（含 `Joint Preflight` 重放既有排队 `pending-directive` 投影）、`configure`（仅对未显式覆写的已失效继承字段与既有排队投影）、`BoundaryCommit`（含吸收排队 `steer`/`interrupt` 增量后）、`drainNextFollowUp`（含弹出排队 `followUp` 增量后）、`rewind`（仅对目标分支 `lifecycle !== 'closed'` 对话）与 `rebind`（仅对活跃分支 `lifecycle !== 'closed'` 对话）原子持久化回落后的 `activeBinding`、对账 `BINDING_KEY` 并发射携带可选 `fallbackReason: 'effort-unsupported' | 'model-unavailable'` 的 `conversation_binding` 事件；
    - **全部只读与辅助消费点（内存等效解析，零盘写）**：`probe()`、`sideband()`、`conversation_ask()`、`context()`/`contextBudget()`、继承主模型的 `compact()` 与工具输出限幅 `resolveToolOutputLimit`/`recoveryContextTokens` 均按同一策略在内存解析等效绑定（并统一对继承 `maxOutputTokens` 执行钳位），严禁崩溃或将已失效 `effort` 透传至线协议网关；纯观测快照 `conversations()`/`activity()`/`ObserveItem`/`SessionInspector` 忠实反映已持久化 `activeBinding`（待写边界落盘与 `conversation_binding` 事件同步推进，零事件分裂）；在途活跃轮次保持 Turn-Start 锁定的 `pinnedCoreSurface` 不中途崩溃，于下一安全边界平滑切换（若同轮工具回执后发生模型回落，自然注入 `route_handoff`）；
  - 纯增量更新（`!surfaceShrunk`）三语言统一走 O(1) 快路径跳过扫描；删除磁盘或目录中的某个技能 SHALL NOT 阻断 `updateSurface({ skills })`；
- **执行体闭包刷新与规范等价解耦**及**两档生效粒度、排空与受影响会话通知**维持既有契约不变。

#### Scenario: 多个后台 MCP 协程并发按组热注入互不覆盖，同 Schema 重连刷新新连接且不发噪音通知
- **WHEN** 两个后台异步协程并发调用 `updateSurface({ toolGroups: { 'mcp:github': ... } })` 与 `updateSurface({ toolGroups: { 'mcp:slack': ... } })`，随后 `mcp:github` 断连并以完全相同 Schema 但绑定新连接的 `execute` 闭包再次调用 `updateSurface`
- **THEN** 并发注入无丢更新且同时保留两组；同 Schema 重连返回 `changed: false` 且不发出 `tools_changed`/`skills_changed`/`<tool_changes>`，但后续工具调用实际执行新连接闭包且旧连接 `retired` 在在途调用完成后 resolve

#### Scenario: 两阶段原子技能刷新与全分支引用完整性防护
- **WHEN** 在 `bindingFallback: 'strict'` 下，已打开会话在分支 A 上使用了 Profile/Model/Preset `X`（及 `effort: 'high'`），随后 `rewind` 切回不含 `X` 的分支 B 使其成为当前活跃分支（A 变为冻结分支）；宿主调用 `updateSurface` 尝试删除当前活跃分支 B 仍在用的模型/收窄在用 `effort`（与排队指令引用的预设），再调用 `updateSurface` 退役仅被冻结分支 A 引用的 `X` 并合法更新 `skills`，最后尝试调用 `session.rewind()` 回退至冻结分支 A 的安全点
- **THEN** 删除活跃分支 B 或排队指令在用资源分别以 `409 model-in-use` / `409 effort-in-use` / `409 surface-in-use` 被拒绝；退役仅存于冻结分支 A 的 `X` 与合法更新 `skills` 成功放行（零盘读、零 `skills.json` 落盘），受影响未关闭对话收到 `skills_changed`；随后尝试 `rewind` 至冻结分支 A 时三语言统一以 `409 implementation-incompatible` 原子拒绝且当前分支 B 保持完好

#### Scenario: 热更新增删改技能零磁盘快照写入、不因在用技能报 409 并仅向受影响对话发射 skills_changed
- **WHEN** 会话 S1（允许 `domain/*`）与 S2（仅允许 `ops/*`）同时打开，且 S1 正在执行第 1 轮；宿主调用 `updateSurface({ skills })` 新增 `domain/new`、修改 `domain/a` 正文或 `description` 并删除 `domain/old`（即使 S1 历史曾固定 `domain/old`）；另当服务已绑定 `skillLoader` 时直接调用 `updateSurface({ skills })`
- **THEN** 未绑定 `skillLoader` 的更新原子成功且零 `skills.json` / `.skill-blobs/` 磁盘写入，S1 第 1 轮全程使用 Turn-Start 锁定的旧快照不变，仅 S1 收到携带 `addedSkills`/`updatedSkills`/`removedSkills` 的 `skills_changed` 事件（S2 零噪音），S1 第 2 轮自动使用更新后的内存技能目录；已绑定 `skillLoader` 时直接调用 `updateSurface({ skills })` 被以 `409 skill-loader-managed` 拒绝

### Requirement: 会话级三态覆盖层与三层配置解析栈
`Session` SHALL 提供会话级配置覆盖入口 `setOverrides(patch, { scope?: 'memory' | 'session' })`（缺省 `'memory'`，单调递增会话 `overridesRev`）及只读查询 `overrides()`，支持对 `toolGroups` 与单 `tools` 设置三态值 `'disabled' | 'enabled' | 'inherit'`（传入系统保留工具名或 `'default'` 组键时以 `400 invalid-override` 拒绝；允许尚未注册的未来组/工具名），并与 `HostSurfaceSnapshot` 构成确定性三层解析栈：`Layer 3 (Session 纯内存覆盖)` > `Layer 2 (Session Journal 持久覆盖)` > `Layer 1 (Server HostSurface)`：
- `scope: 'memory'` 仅驻留当前 `Session` 实例内存，不写 `SessionJournal` 也不触碰宿主全局文件；在全局 `updateSurface` 热重载时完整保留不被覆盖；不受 `rewind(pointId)` 影响，不被 `forkSession` 继承，`close()` 或重启后自动归零回归全局基底；
- `scope: 'session'` 将覆盖记录原子持久化至当前 `SessionJournal` 分支（`session:overrides`，绝不触碰宿主全局文件）；在全局 `updateSurface` 热重载时完整保留；在 `openSession`/`recover` 后原样恢复，随 `rewind(pointId)` 精确回退至目标安全点状态，并在 `forkSession(sourceId, { pointId })` 时精确继承至分叉新会话；
- **统一组/工具优先级**：`locked` 与 `dynamic` 对话均 MUST 遵守服务器级组开关 `S.toolGroups[g].enabled`；`locked` 对话中覆盖层仅可收窄禁用，SHALL NOT 借 `'enabled'` 突破白名单或启用已禁用的组；`dynamic` 对话中，匹配 `allowedGroups` 的服务器待命组（`enabled: false`）允许经会话覆盖层设为 `'enabled'` 在当前会话启用；工具级 `'enabled'` 仅抵消下层工具级 `'disabled'`，SHALL NOT 绕过已关闭的整组。

#### Scenario: 全局热重载不洗掉会话内存禁用，且待命组可仅在当前 dynamic 会话启用，session 作用域精确随 rewind 与 forkSession 演进
- **WHEN** `AgentServer` 以 `enabled: true` 加载 `mcp:github`、以 `enabled: false` 加载待命组 `mcp:beta`；会话 S1（`dynamic`）以 `scope: 'memory'` 禁用 `mcp:github` 并启用 `mcp:beta`，随后全局 `updateSurface` 更新指令与新增 `mcp:jira`；另在会话 S2 于安全点 P1 前以 `scope: 'session'` 禁用 `mcp:github`，在 P1 后恢复 `'inherit'`，再对 P1 执行 `forkSession` 与 `rewind`
- **THEN** S1 热重载后仍保持 `mcp:github` 禁用与 `mcp:beta` 启用且新增 `mcp:jira` 可见，关闭重开 S1 后回归全局配置；S2 分叉出的新会话及回退到 P1 后均精确保持 `mcp:github` 禁用且零触碰外部配置文件

### Requirement: 独立 Agent Skills 磁盘发现与解析器
SDK SHALL 提供独立于 `AgentServer` 的纯同步解析与磁盘发现原语（`parseSkillMarkdown`、`parseSkillDir` 与 `discoverSkills(roots, options?)`，各语言按惯例命名），完整遵循 [Agent Skills Specification](https://agentskills.io/specification) 目录结构且不引入任何新增第三方依赖：
- **标准目录与 frontmatter 解析**：`parseSkillMarkdown` 返回 `{ skill: ParsedSkill | null, diagnostics }`（不因损坏 YAML 抛异常），识别 `<skill-dir>/SKILL.md` 的 YAML frontmatter（支持 UTF-8 BOM 剥离、CRLF 归一化、块标量 `|`/`>` 缩进体内安全保留 `---`、`name`、`description`、`license`、`compatibility`、`metadata` 字符串标量映射［非标量值记 `invalid-metadata`］、括号深度感知切分的 `allowed-tools`、及含冒号的未加引号标量）与去除 frontmatter 后的 Markdown `body`；`allowed-tools` 严格作为宿主可读参考元数据，SDK 运行时 SHALL NOT 据其自动授予工具权限；
- **资源清单枚举（零预读正文）**：`parseSkillDir`（目录自身不存在/非目录/符号链接时抛 `400 invalid-skill`，其余缺精确 `"SKILL.md"` 或解析失败返回 `{ skill: null, diagnostics }`）与 `discoverSkills` SHALL 枚举技能目录内的非符号链接普通文件（按相对 POSIX 路径码点序排序，归类 `scripts/` → `'script'`、`references/` → `'reference'`、`assets/` → `'asset'`、其余 → `'other'`，默认每技能上限 `128` 项），SHALL NOT 预读随附资源文件内容，且一旦目录包含精确 `"SKILL.md"` 即停止向其子目录递归发现嵌套技能；
- **安全与有界遍历**：严禁跟随任何目录或文件符号链接（跳过并记录 `symlink-skipped` 诊断）；跳过 `.git`、`node_modules`、`__pycache__`、`.venv`、`target` 等忽略目录；受 `maxDepth`（默认 `6`）与 `maxDirectories`（默认 `2000`）有界保护；不存在的根目录记录 `warning` `root-not-found` 并继续扫描其余根目录；根目录直接含 `SKILL.md` 时记录 `root-skill-ignored` 并跳过；
- **ID 策略、多根优先级与两档校验**：支持 `idStrategy: 'relative-path' | 'name'`（默认 `'relative-path'`）、可选 `idPrefix`（非法 `idPrefix` 立即抛 `400 invalid-skill-id`）、多根目录冲突策略 `onDuplicate: 'first-wins' | 'last-wins' | 'error'`（默认 `'first-wins'`）以及 `validation: 'lenient' | 'strict'`（默认 `'lenient'`：轻微规范偏差记 `warning` 仍加载，缺失或空白 `description`、空白正文 `empty-skill-body`、`discoverSkills` 中非 ASCII/非法最终 `SKILL_ID` 及损坏 YAML 均记 `error` 并跳过）；返回 `{ skills: DiscoveredSkill[], diagnostics }` 供宿主自由筛选、改写后再注入 `AgentServer`。

#### Scenario: 独立解析器按 agentskills.io 发现多根嵌套与扁平技能、拦截符号链接并交由宿主筛选注册
- **WHEN** 宿主调用 `discoverSkills([projectDir, userDir, missingDir])`，其中 `projectDir` 含 `domain/jvm/SKILL.md`（带块标量 `description`、`allowed-tools: Bash(git status) Read`、`scripts/check.py` 与 `references/guide.md`）、同 ID 覆盖项与一个指向外部目录的符号链接，`userDir` 含 `pdf-processing/SKILL.md` 与一个缺失 `description` 的损坏技能；宿主过滤掉 `metadata.tier === 'draft'` 后传入 `createAgentServer({ skills })`
- **THEN** 解析器零报错中断返回全部合法 `DiscoveredSkill`（含完整保留括号参数的 `allowedTools`、相对资源清单与 `sha256`）及结构化 `diagnostics`（含 `symlink-skipped`、`duplicate-skill-id`、`missing-description` 与 `root-not-found`），且 `AgentServer` 注册时自动剥离 `rootDir`/`skillDir`/`filePath`，公开接口与会话磁盘文件零宿主路径泄漏

### Requirement: 统一内存 SkillLoader、目录变动监控与按权限实时选取
SDK SHALL 提供零新增第三方依赖的统一内存技能加载与监控组件 `SkillLoader`（TS `createSkillLoader`、Python `SkillLoader` / `create_skill_loader`、Rust `SkillLoader::new`），与 `AgentServer` 通过单向 `SkillSurfaceSink` 协同维护全服唯一的内存技能目录（彻底消除 `<dataDir>/.skill-blobs/` 与 `<session>/skills.json`）：
- **统一 ASCII `SKILL_ID`、`SKILL_PATTERN`、1-to-1 绑定与单一写入源**：三语言统一校验安全 `/` 相对命名空间 `SKILL_ID`（`1..=8` 段、UTF-8 `<= 128` 字节、每段 `^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`、禁止 `.`/`..`/首尾 `/`/`\`/`*`）与 `SKILL_PATTERN`（`'*'`、精确 `SKILL_ID` 或单尾通配 `'domain/*'`/`'domain-*'`）；`AgentServerOptions` 接受 `skills` 或 `skillLoader`（二选一互斥，同时传入、传入已关闭或已绑定其他服务的 `skillLoader` 均报 `400 invalid-server-config`），且仅在 `createAgentServer` 全部校验/布局/锁/MCP 就绪后完成绑定；绑定期间直接调用 `server.updateSurface({ skills })` 报 `409 skill-loader-managed`；`server.listSkills(filter?)` 与 `loader.skills(filter?)` 按 `id` 码点序返回内存摘要且剥离全部宿主磁盘路径（`prefix` 非法报 `400 invalid-skill-id`，`loader.get(id)` 对非法或缺失 ID 返回 `null`/`None`）；
- **多根确定性加载与错误语义**：`SkillLoader` 接受有序 `roots`、可选 `staticSkills`、可选同步 `transform(discovered, diagnostics)` 与 `discoverOptions`，固定按 `[...transformedDiscovered, ...staticSkills]` 结合 `onDuplicate`（默认 `'first-wins'`）合并规范化；`root-not-found` 为非致命诊断；`'lenient'`（默认）下仅跳过单个坏文件，致命批错误（`transform` 异常/非法返回、非法 `staticSkills`、`onDuplicate: 'error'` 冲突；`'strict'` 下任意 `error` 诊断）在构造期直接失败，在显式 `reload()` 中抛错且保持旧快照完整，在后台监控中捕获并保留旧快照且回调 `onReload({ error })`；
- **零依赖防抖目录变动监控、合并单飞重载与无锁回调**：`SkillLoader` 提供合并单飞异步 `reload()`（锁外扫描解析磁盘、并发调用至多触发 1 次尾随重扫、仅在规范技能描述符实际变化时更新内存快照并推送给已绑定 `AgentServer`，释放内部 `reloadMutex` 并完成表面应用后再触发 `onReload`，已关闭后调用报 `503 loader-closed`）与可选内置防抖监控 `watch: { enabled?, pollIntervalMs? (>= 50), debounceMs? (>= 0) }`（非法参数报 `400 invalid-server-config`；Rust 同步构造启用 `watch.enabled: true` 须在 Tokio 运行时内调用，否则报 `400 invalid-server-config`；轻量 `lstat` 指纹覆盖目录项、`SKILL.md` 及附属资源文件 `(relPath, size, mtimeNs)`，独立未绑定与已绑定均可运行，亦允许关闭轮询由宿主自有 watcher 驱动 `reload()`）；
- **确定性权限选取与干净生命周期关闭**：各 `Conversation` 严格按 `Profile.knowledge` 动态计算可见集合 `liveCatalog ∩ profileAllowed`，删去磁盘技能文件后，未调用的 `defaultSkills` 自动跳过、已固定在 `activeBinding.loadedSkills`（含事后被 drain 的排队指令）中的失效 ID 在渲染期安全省略（零日志改写，文件恢复即自动重新生效）；`server.close()` 先解绑 `skillLoader`、停止监控并排空在途 `reload()`（静默吸收 `503 server-closed`）再关闭会话与释放卷锁；`loader.close()` 幂等停止监控并排空在途重载，关闭后只读查询返回最后冻结内存快照。

#### Scenario: SkillLoader 监控多目录及资源文件增删改自动防抖热更并通知受影响会话，半编辑损坏不崩监控循环
- **WHEN** 宿主以 `createSkillLoader({ roots: [dir], watch: { enabled: true, pollIntervalMs: 50, debounceMs: 50 } })` 绑定 `AgentServer` 并打开会话 S1（`allowedSkills: ['domain/*']`）；随后依次向 `dir` 写入新技能 `domain/a/SKILL.md`、修改其正文及附属 `references/guide.md`、写入半截损坏 YAML 的 `domain/broken/SKILL.md`、尝试直接调用 `server.updateSurface({ skills: [] })`、以及删除 `domain/a/SKILL.md`
- **THEN** 磁盘会话目录零 `skills.json` 与 `.skill-blobs/` 生成；新增、修改正文与修改附属资源均触发防抖热更并仅向 S1 推送 `skills_changed`，S1 下一轮立即读到最新内容；损坏文件被记录在 `loader.diagnostics()` 中且不影响有效技能与监控存活；直接 `updateSurface({ skills })` 返回 `409 skill-loader-managed`；删除 `domain/a/SKILL.md` 平滑触发 `removedSkills: ['domain/a']` 而零 `400`/`409` 卡死；调用 `server.close()` 后后台监控完全停止零句柄残留且不再对后续 `loader.reload()` 写入已关服务

### Requirement: 全局实时默认模型快照（modelDefaults）与开放式绑定失效兜底（bindingFallback）
SDK SHALL 在 `AgentServer` 上暴露 `modelDefaults()` 实时只读观测原语，并在 `AgentServerOptions.bindingFallback`（支持 `'fallback'`［默认］、`'strict'` 与开放回调 `ResolveBindingFallback`）上统一治理因 `updateSurface`、冷重启或 `rewind` 导致的既有持久化 `(model, effort)` 绑定失效：
- **实时可观察**：`server.modelDefaults()` 零磁盘 I/O 实时反映最新 `HostSurfaceSnapshot` 的 `generation`、`defaultProfileId`、全量 Profile 默认绑定与全量目录模型能力；
- **内置 `'fallback'` 与开放策略全入口一致**：`effort` 失效时保持当前模型，`model` 失效时回落至实时 `profile.models.default` 并钳位 `maxOutputTokens`；两种情况下的兜底 `effort` 均统一按三级顺序解析：① 已配置且被目标模型支持的 `profile.models.defaultEffort`；② 目标模型仅支持唯一 1 个 `reasoningEfforts` 档位时采用该唯一档位；③ 其余情况（0 个或多个档位且无合法配置默认）回落为终极兜底 `null`（出站不传 `effort`，交由上游 LLM 服务自身默认决定）；自定义回调可覆写降档/替代模型或返回 `{ action: 'reject' }`；写路径原子落盘回落绑定并推送带 `fallbackReason` 的 `conversation_binding` 事件，只读 `probe`/`sideband`/`ask` 与主轮 `submit`/`directive('followUp', ...)`/`steer` 结论 100% 一致；当次显式传入非法参数仍严格报 `400`。

#### Scenario: 默认 fallback 与自定义策略在模型退役与 effort 收窄时保持全入口一致且 server.modelDefaults 实时可查
- **WHEN** 用例 A（默认 `bindingFallback: 'fallback'`）：会话绑定 `model: 'p/m2', effort: 'high'`（`profile.models.defaultEffort` 未配置），宿主先后调用 `updateSurface` 将 `p/m2` 的 `reasoningEfforts` 收窄为多个档位 `['low', 'medium']`（测终极兜底不传 `effort`）、收窄为唯一档位 `['low']`（测单档位自动选用 `'low'`）、再移除 `p/m2`（`profile.models.default: 'p/m1'`，测试有/无 `defaultEffort` 回落），期间查询 `server.modelDefaults()` 并分别调用 `probe()` 与 `submit()`（或 `directive('followUp', ...)`）；用例 B（自定义回调）：将失效 `'xhigh'` 降档为 `'high'` 或对指定 Profile 返回 `{ action: 'reject' }`；用例 C：在 `'fallback'` 模式下显式调用 `configure({ effort: 'high' })`（已不支持）
- **THEN** 用例 A 每次 `updateSurface` 均成功，`server.modelDefaults()` 实时反映最新目录与默认值，`probe()` 与 `submit()`/`directive('followUp', ...)` 均按三级规则一致解析（多档位无默认 -> `null` 不传 `effort`、唯一档位 -> `'low'`、模型移除 -> `'p/m1'`，绝不向线层发失效 `'high'`），写边界原子落盘并推送携带 `fallbackReason` 的 `conversation_binding` 事件；用例 B 按自定义策略精准降档或拒绝；用例 C 显式传入不支持的 `effort` 仍严格以 `400 effort-not-allowed` 拒绝
