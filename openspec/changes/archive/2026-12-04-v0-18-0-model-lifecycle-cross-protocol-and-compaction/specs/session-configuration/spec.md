## MODIFIED Requirements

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
