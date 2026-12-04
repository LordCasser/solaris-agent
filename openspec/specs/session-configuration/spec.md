# session-configuration Specification

共同 Schema：`session-configuration@0.8.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.md#版本与兼容性)。配置能力只开放宿主声明的 Profile 与资源选择，不暴露底层内部状态或任意宿主路径。

## Purpose

调用方可以选择会话后续输入使用的 conversation 指令、模型、输出预算、工具、执行预算、委派限制和 skills；宿主保留能力上限、实现及私密装配信息。

## Requirements

### Requirement: 显式声明的配置面
SDK SHALL 通过统一的服务器级不可变版本化资源目录（`HostSurfaceSnapshot`：Providers、Models、核心注册领域工具 `registeredTools`［固定归属 `'default'` 组］、可选动态工具组 `toolGroups`［键符合 `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$` 且禁止 `'default'`，声明结构 `{ tools, kind?, delivery?, enabled? }`］、服务器级内存技能目录 `skills`［来自 `AgentServerOptions.skills` 或统一内存 `SkillLoader`，每项含合法 ASCII `SKILL_ID`、`description`、`body` 与可选 `name`/`whenToUse`/`license`/`compatibility`/`metadata`/`allowedTools`/`resources`，自动剥离宿主磁盘路径并完整纳入 `canonicalSurfaceDescriptor`］与 `workspaceInstructions`）与声明式 `Profile` 集合构建配置面，SHALL NOT 要求宿主按固定通道重复声明隔离配置。每个 `Profile` SHALL 显式声明模型引用、系统指令、静态核心工具子集 `tools`（含可选 `deferredTools` 与 `toolScheduling.serialTools`，均仅允许引用 `'default'` 核心工具）、可选中性工具池策略 `toolPool`（`{ mode?: 'locked' | 'dynamic' (默认 'locked'), groups?: string[], dynamicDelivery?: 'deferred' | 'eager' (默认 'deferred'), discovery?: 'auto' | 'always' (默认 'auto') }`）、可选纯声明式知识选择器 `knowledge`（`{ staticText?, defaultSkills?, allowedSkills?, disclosure?: 'auto' | 'inline' | 'search_only' (默认 'auto'), catalogBudgetTokens?: number | null (默认 2048) }`）、`CompletionPolicy`、上下文压缩策略、子对话派生配额与三维执行预算。所有未注册的模型、未注册或引用非核心组的 `Profile.tools`/`deferredTools`/`serialTools`、非法 `toolGroups` 键或非法 `toolPool.groups` 模式、非法 `SKILL_ID`/`SKILL_PATTERN` 语法或已废弃的磁盘字段 `skillsDirectory` MUST 在装配期与热更新预检期立即拒绝；`Profile.knowledge.defaultSkills` 与 `allowedSkills` 作为纯声明式选择器仅校验 `SKILL_ID`/`SKILL_PATTERN` 语法，不要求其引用的技能在装配或重载当下必须存在于 `skills` 目录中。

#### Scenario: 装配期拦截引用未注册业务工具的 Profile
- **WHEN** 宿主声明的 `Profile` 在 `tools` 列表中包含未在核心工具表注册（或位于动态 `toolGroups` 内）的工具名
- **THEN** SDK 在服务装配期或热更新预检期立即抛出 `400 tool-not-registered`，拒绝启动或发布无效配置

#### Scenario: 装配期拦截非法 toolPool.groups 通配模式与非法 toolGroups 键
- **WHEN** 宿主声明的 `Profile.toolPool.groups` 包含非法多通配符模式 `mcp:*:foo`，或尝试在 `toolGroups` 中使用保留键 `'default'` 或非法字符键
- **THEN** SDK 在服务装配期或热更新预检期立即以结构化 400 错误拒绝

#### Scenario: 装配期拦截引用未注册技能或非法 knowledge.allowedSkills 通配模式
- **WHEN** 宿主声明的 `Profile` 在 `knowledge.defaultSkills` 或 `knowledge.allowedSkills` 包含非法 `SKILL_ID`/`SKILL_PATTERN`（如 `../secret`、`domain/*/card`、`**`）或已废弃磁盘字段 `skillsDirectory`；另声明语法合法但当前磁盘尚未落盘的 `defaultSkills: ['domain/pending']`
- **THEN** 非法语法或废弃 `skillsDirectory` 在服务装配期与热更新预检期立即以 `400 invalid-profile` / `400 invalid-skill-id` 拒绝；语法合法但尚未加载的声明式选择器正常通过装配并在该技能后续经 `SkillLoader` 落盘后自动生效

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
`AgentServer` SHALL 仅暴露单一原子热更新入口 `updateSurface(patch)`（内部按唯一锁序 `update_mutex -> 全部已打开及正在打开会话的 commitMutex(按 sessionId 升序) -> 短暂快照写锁` 串行化，并由任务级重入守卫拦截回调重入 `commitMutex` 返回 `409 reentrant-surface-update`，防止死锁与 TOCTOU），允许宿主原子更新 `providers`、`profiles`、`defaultProfileId`、`registeredTools`（仅全量替换非 `mcpSources` 的宿主静态核心工具并保留装配期已连接 `mcpSources` 工具，禁止非 `'default'` 组）、`toolGroups`（按组键局部 upsert `ToolGroupUpdate` 或传 `null` 删除整组；省略 `ToolGroupUpdate.kind` 时按组内工具一致 `kind` 自动推导，无显式声明取 `'custom'`，混杂报 `400 invalid-tool`）、`skills`（当未绑定 `skillLoader` 时全量替换服务器级内存技能目录，立即对全部会话生效且无需任何磁盘技能快照写入；当已绑定 `skillLoader` 时宿主直接传 `skills` MUST 以 `409 skill-loader-managed` 拒绝以保证单一写入源）与 `workspaceInstructions`（彻底移除 `refreshOpenSessionSkills`、`skillsRefreshed`、`skillRefreshFailures` 与 `409 skill-in-use`）：
- **活跃分支与排队工作引用完整性防护（允许退役仅存在于历史冻结分支的资源，冻结分支推迟至 `rewind` 时核验）**：每次调用 MUST 在副本上完成全量预检（保留名 `400 reserved-tool-name`、跨组或同组重名 `409 tool-name-conflict`）；当候选快照相对旧快照发生 Profile / Provider / Model / `models.allowed` / `instructionPreset` / `settlePreset` 删减或收紧（`surfaceShrunk === true`）时，仅对已打开会话的**当前活跃分支（`session:meta` 与活跃分支可见 `conversation:*`，含活跃分支已关闭对话）、活跃分支排队未消费 `pending-directive` 与在途 `pendingSpawn` 预留（含 `pendingSpawnProfiles` 与 `pendingSpawnModels`）**执行零盘读引用完整性校验：禁止删除上述在用 Profile 返回 `409 surface-in-use`、禁止删除上述在用模型或使上述在用模型脱离新 `models.allowed` 返回 `409 model-in-use`、禁止删除上述在用 `instructionPreset` 或 `settlePreset` 返回 `409 surface-in-use`；**不再因仅存于历史冻结分支的旧记录阻止在线退役资源**（后续若尝试 `rewind()` 回退至引用已退役资源的冻结分支，由 `rewind()` 原子以 `409 implementation-incompatible` 拦截）；纯增量更新（`!surfaceShrunk`）三语言统一走 O(1) 快路径跳过扫描；任一校验失败 MUST 保持原快照完好无损；`Profile.knowledge.defaultSkills` 与 `allowedSkills` 仅校验 `SKILL_ID` / `SKILL_PATTERN` 语法，删除磁盘或目录中的某个技能 SHALL NOT 阻断 `updateSurface({ skills })`；
- **执行体闭包刷新与规范等价解耦**：仅当候选快照的声明规范描述符（含按 `id` 排序的 `skills` 完整规范元数据与 `sha256`）完全等价**且**所有可执行函数引用均相同时，作为真正 no-op 返回 `{ generation, changed: false }`；当规范描述符等价但函数引用变化（如 MCP 断线后以相同 Schema 重连或热换回调）时，MUST 仍原子替换快照以安装新执行体并返回 `retired` 排空 Promise，同时返回 `changed: false` 且不递增 `generation`、不发 `tools_changed` / `skills_changed` 事件与 `<tool_changes>` 通知；
- **两档生效粒度、排空与受影响会话通知**：核心配置与内存技能目录在每个对话**轮次接纳（Turn Start）时**锁定不可变 `HostSurfaceSnapshot` 贯穿全轮（在途轮次不受轮内热更新影响），动态 `toolGroups` 与会话覆盖层在每次 `BoundaryCommit` 生效；在任意规范变更（`changed: true`，涵盖 `skills` 更新及 `profiles` 权限/默认选择器变更）导致任一未关闭对话（含 `ephemeral`、不含 `closed`）的有效可见技能完整规范描述符集合发生变化时，MUST 零磁盘写入地通过 `WatchStream` 按受影响对话发射 `skills_changed` 事件（`addedSkills`/`removedSkills`/`updatedSkills` 均按 ASCII 码点序排列）通知其在下一安全边界重读最新内存快照；返回值 MUST 包含 `retired` 排空 Promise（当被替换/删除旧组工具无在途调用且无已批准待派发调用时 resolve）。

#### Scenario: 多个后台 MCP 协程并发按组热注入互不覆盖，同 Schema 重连刷新新连接且不发噪音通知
- **WHEN** 两个后台异步协程并发调用 `updateSurface({ toolGroups: { 'mcp:github': ... } })` 与 `updateSurface({ toolGroups: { 'mcp:slack': ... } })`，随后 `mcp:github` 断连并以完全相同 Schema 但绑定新连接的 `execute` 闭包再次调用 `updateSurface`
- **THEN** 并发注入无丢更新且同时保留两组；同 Schema 重连返回 `changed: false` 且不发出 `tools_changed`/`skills_changed`/`<tool_changes>`，但后续工具调用实际执行新连接闭包且旧连接 `retired` 在在途调用完成后 resolve

#### Scenario: 两阶段原子技能刷新与全分支引用完整性防护
- **WHEN** 已打开会话在分支 A 上使用了 Profile/Model/Preset `X`，随后 `rewind` 切回不含 `X` 的分支 B 使其成为当前活跃分支（A 变为冻结分支）；宿主调用 `updateSurface` 尝试删除当前活跃分支 B 仍在用的模型（与排队指令引用的预设），再调用 `updateSurface` 退役仅被冻结分支 A 引用的 `X` 并合法更新 `skills`，最后尝试调用 `session.rewind()` 回退至冻结分支 A 的安全点
- **THEN** 删除活跃分支 B 或排队指令在用资源仍以 `409 model-in-use` / `409 surface-in-use` 被拒绝；退役仅存于冻结分支 A 的 `X` 与合法更新 `skills` 成功放行（零盘读、零 `skills.json` 落盘），受影响未关闭对话收到 `skills_changed`；随后尝试 `rewind` 至冻结分支 A 时三语言统一以 `409 implementation-incompatible` 原子拒绝且当前分支 B 保持完好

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
