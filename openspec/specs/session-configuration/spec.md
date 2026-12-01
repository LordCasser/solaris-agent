# session-configuration Specification

共同 Schema：`session-configuration@0.6.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.md#版本与兼容性)。配置能力只开放宿主声明的 Profile 与资源选择，不暴露底层内部状态或任意宿主路径。

## Purpose

调用方可以选择会话后续输入使用的 conversation 指令、模型、输出预算、工具、执行预算、委派限制和 skills；宿主保留能力上限、实现及私密装配信息。

## Requirements

### Requirement: 显式声明的配置面
SDK SHALL 通过统一的服务器级不可变版本化资源目录（`HostSurfaceSnapshot`：Providers、Models、核心注册领域工具 `registeredTools`［固定归属 `'default'` 组］、可选动态工具组 `toolGroups`［键符合 `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$` 且禁止 `'default'`，声明结构 `{ tools, kind?, delivery?, enabled? }`］、服务器级注册技能表 `skills`［每项含合法 ASCII `SKILL_ID`、`description`、`body` 与可选 `name`/`whenToUse`/`license`/`compatibility`/`metadata`/`allowedTools`/`resources`，自动剥离宿主磁盘路径并完整纳入 `canonicalSurfaceDescriptor`］与 `workspaceInstructions`）与声明式 `Profile` 集合构建配置面，SHALL NOT 要求宿主按固定通道重复声明隔离配置。每个 `Profile` SHALL 显式声明模型引用、系统指令、静态核心工具子集 `tools`（含可选 `deferredTools` 与 `toolScheduling.serialTools`，均仅允许引用 `'default'` 核心工具）、可选中性工具池策略 `toolPool`（`{ mode?: 'locked' | 'dynamic' (默认 'locked'), groups?: string[], dynamicDelivery?: 'deferred' | 'eager' (默认 'deferred'), discovery?: 'auto' | 'always' (默认 'auto') }`）、可选纯声明式知识选择器 `knowledge`（`{ staticText?, defaultSkills?, allowedSkills?, disclosure?: 'auto' | 'inline' | 'search_only' (默认 'auto'), catalogBudgetTokens?: number | null (默认 2048) }`）、`CompletionPolicy`、上下文压缩策略、子对话派生配额与三维执行预算。所有未注册的模型、未注册或引用非核心组的 `Profile.tools`/`deferredTools`/`serialTools`、非法 `toolGroups` 键或非法 `toolPool.groups` 模式、非法 `SKILL_ID`/`SKILL_PATTERN` 或引用未注册技能的精确 `defaultSkills`/`allowedSkills` MUST 在装配期与热更新预检期立即拒绝。

#### Scenario: 装配期拦截引用未注册业务工具的 Profile
- **WHEN** 宿主声明的 `Profile` 在 `tools` 列表中包含未在核心工具表注册（或位于动态 `toolGroups` 内）的工具名
- **THEN** SDK 在服务装配期或热更新预检期立即抛出 `400 tool-not-registered`，拒绝启动或发布无效配置

#### Scenario: 装配期拦截非法 toolPool.groups 通配模式与非法 toolGroups 键
- **WHEN** 宿主声明的 `Profile.toolPool.groups` 包含非法多通配符模式 `mcp:*:foo`，或尝试在 `toolGroups` 中使用保留键 `'default'` 或非法字符键
- **THEN** SDK 在服务装配期或热更新预检期立即以结构化 400 错误拒绝

#### Scenario: 装配期拦截引用未注册技能或非法 knowledge.allowedSkills 通配模式
- **WHEN** 宿主声明的 `Profile` 在 `knowledge.defaultSkills` / 精确 `knowledge.allowedSkills` 中引用未在 `AgentServerOptions.skills` 注册的技能 ID，或在 `allowedSkills` 包含 `../secret`、`domain/*/card`、`**` 或已废弃磁盘字段 `skillsDirectory`
- **THEN** SDK 在服务装配期或热更新预检期立即分别以 `400 skill-not-registered` 或 `400 invalid-profile` 拒绝

### Requirement: 会话默认选择的公开资源
创建 `Session`（`createSession`）或派生子 `Conversation`（`conversations.create` / `conversation_spawn`）时，宿主或父对话 SHALL 通过具名 `profileKey` 指定目标对话的初始运行配置，并支持在三个对话出生入口对称初始化固定技能与指令预设：
- 目标对话的工具池 `toolPool` 按对应 `Profile.toolPool.mode`（缺省 `'locked'`）初始化：
  - `'locked'` 模式在创建时刻一次性冻结允许的工具名白名单快照，后续服务器热更新 SHALL NOT 自动扩张该对话的工具池；
  - `'dynamic'` 根对话在创建时对称省略 `allowedTools` 与 `allowedGroups`，在每次 `BoundaryCommit` 实时跟随绑定 `Profile.tools` 与 `Profile.toolPool.groups` 匹配当前 `HostSurfaceSnapshot` 解析有效工具；
- 模型经 `conversation_spawn` 派生子对话时，子对话的 `toolPool` MUST 基于父对话工具池边界（不含内存覆盖与临时收窄）严格单调求交（`'locked'` 父对话或显式 `tools` 收窄强制为 `'locked'`；`'dynamic'` 子对话必须物化 `allowedTools` 与 `allowedGroups`）；
- `createSession` 与 `conversations.create` 接受可选 `skills?: string[]`（省略时取 `profile.knowledge.defaultSkills ?? []`，传入 `[]` 显式清空，传入任意非该 Profile 允许集或不在会话快照内的 ID 报 `400 skill-not-allowed`）与 `instructionPreset?: string`（须存在于 `profile.instructionPresets`，否则报 `400 invalid-instruction-preset`），持久化至三语言统一的 `activeBinding.loadedSkills` 与 `activeBinding.instructionPreset`；通过 `Directive({ type: 'skills', skills })` 传入非法或不在允许集的 ID 统一报 `400 skill-not-allowed`，`Directive({ type: 'instructions', preset: null })` 统一清空预设回归 `profile.instructions`，无效预设统一报 `400 invalid-instruction-preset`，无效结算预设统一报 `400 invalid-settle-preset`。

#### Scenario: 具名 Profile 同时复用于根对话与受限子对话
- **WHEN** 全局定义具名 `Profile` `analyst`（声明工具 `A, B, C`，默认 `mode: 'locked'`），父对话仅拥有锁止工具池 `[A, B]` 并以 `analyst` 派生子对话
- **THEN** 子对话成功绑定 `analyst` 的指令与完成策略，且其锁止的 `toolPool.tools` 精确收敛为 `[A, B]`

#### Scenario: 具名 Profile 按出生参数注入不同固定技能与指令预设
- **WHEN** 全局定义具名 `Profile` `analyst`（`defaultSkills: ['core/base']`、`allowedSkills: ['core/*', 'domain/*']`、`instructionPresets: { strict: '...' }`），根对话以 `skills: ['core/base', 'domain/jvm']` 创建，并创建子对话显式指定 `skills: ['domain/native']` 与 `instructionPreset: 'strict'`
- **THEN** 根对话与子对话各自持久化独立的 `activeBinding.loadedSkills` 与 `activeBinding.instructionPreset`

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
`AgentServer` SHALL 仅暴露单一原子热更新入口 `updateSurface(patch)`（内部按唯一锁序 `update_mutex -> 全部已打开及正在打开会话的 commitMutex(按 sessionId 升序) -> 短暂快照写锁` 串行化，并由任务级重入守卫拦截回调重入 `commitMutex` 返回 `409 reentrant-surface-update`，防止死锁与 TOCTOU），允许宿主原子更新 `providers`、`profiles`、`defaultProfileId`、`registeredTools`（仅全量替换非 `mcpSources` 的宿主静态核心工具并保留装配期已连接 `mcpSources` 工具，禁止非 `'default'` 组）、`toolGroups`（按组键局部 upsert `ToolGroupUpdate` 或传 `null` 删除整组；省略 `ToolGroupUpdate.kind` 时按组内工具一致 `kind` 自动推导，无显式声明取 `'custom'`，混杂报 `400 invalid-tool`）、`skills`（全量替换服务器级技能目录）、`workspaceInstructions` 与可选 `refreshOpenSessionSkills`：
- **全分支引用完整性校验**：每次调用 MUST 在副本上完成全量预检（保留名 `400 reserved-tool-name`、跨组或同组重名 `409 tool-name-conflict`、禁止删除被任意已打开会话全分支 `conversation:*` 或在途 `pendingSpawn` 引用的 Profile 返回 `409 surface-in-use`、禁止删除被全分支 `activeBinding.model` 或已排队指令模型覆盖引用的模型或使 `activeBinding.model` 脱离新 `models.allowed` 返回 `409 model-in-use`、禁止删除被全分支对话或排队指令正在引用的 `instructionPreset` 或 `settlePreset` 返回 `409 surface-in-use`）；任一校验失败 MUST 保持原快照完好无损；
- **执行体闭包刷新与规范等价解耦**：仅当候选快照的声明规范描述符（含按 `id` 排序的 `skills` 元数据与 `sha256`）完全等价**且**所有可执行函数引用均相同时（且未请求刷新技能），作为真正 no-op 返回 `{ generation, changed: false }`；当规范描述符等价但函数引用变化（如 MCP 断线后以相同 Schema 重连或热换回调）时，MUST 仍原子替换快照以安装新执行体并返回 `retired` 排空 Promise，同时返回 `changed: false` 且不递增 `generation`、不发 `tools_changed` 事件与 `<tool_changes>` 通知；
- **两档生效粒度与排空**：核心配置（含会话技能快照）在每个对话**轮次接纳（Turn Start）时**锁定快照贯穿全轮，动态 `toolGroups` 与会话覆盖层在每次 `BoundaryCommit` 生效；返回值 MUST 包含 `retired` 排空 Promise（当被替换/删除旧组工具无在途调用且无已批准待派发调用时 resolve）；
- **两阶段原子技能刷新**：若未传入 `refreshOpenSessionSkills: true`，`updateSurface({ skills })` 仅对之后新建会话或首次增量物化的 Profile 生效，既有已打开会话保持既有冻结清单不变（零磁盘写入）；若传入 `refreshOpenSessionSkills: true`，MUST 对每个已打开非孤儿会话扫描**全分支**对话的 `activeBinding.loadedSkills` 及已排队技能覆盖指令并按 `prev -> candidate` 增量核验（凡原快照有效而在新快照中消失或不再允许的在用技能一律以 **`409 skill-in-use`** 原子拒绝，已有冷开漂移坏引用不死锁无关更新），再将全部新技能正文经 `lstat` 无锁落盘至卷级 `<dataDir>/.skill-blobs/<sha256>.md` 并为所有已打开会话预写 `.skills-<ref>.tmp` + `fsync`（空清单亦写入空 v2 JSON 覆盖旧文件），任一失败即中止并清理临时文件不发布新快照；全部预写成功后再发布快照并在各会话 `commitMutex` 下原子 `rename` 与切换内存快照（在途轮次继续持用其 Turn-Start `pinnedSkillSnapshot` 至轮次结束；发布后单会话 `rename` 失败记入 `skillRefreshFailures`）。冷打开 `openSession` 与 `recover` 严禁隐式访问外部目录或当前 `HostSurface.skills` 补齐缺失快照。

#### Scenario: 多个后台 MCP 协程并发按组热注入互不覆盖，同 Schema 重连刷新新连接且不发噪音通知
- **WHEN** 两个后台异步协程并发调用 `updateSurface({ toolGroups: { 'mcp:github': ... } })` 与 `updateSurface({ toolGroups: { 'mcp:slack': ... } })`，随后 `mcp:github` 断连并以完全相同 Schema 但绑定新连接的 `execute` 闭包再次调用 `updateSurface`
- **THEN** 并发注入无丢更新且同时保留两组；同 Schema 重连返回 `changed: false` 且不发出 `tools_changed`/`<tool_changes>`，但后续工具调用实际执行新连接闭包且旧连接 `retired` 在在途调用完成后 resolve

#### Scenario: 两阶段原子技能刷新与全分支引用完整性防护
- **WHEN** 宿主尝试调用 `updateSurface` 删除某历史安全点分支对话或排队指令仍引用的 Profile/Model/Preset，或开启 `refreshOpenSessionSkills: true` 试图删除在用（含历史安全点分支）固定技能；随后改用合法补丁并开启 `refreshOpenSessionSkills: true`
- **THEN** 非法删除分别被以 `409 surface-in-use`、`409 model-in-use` 或 `409 skill-in-use` 原子拒绝；合法补丁将新正文写入 `.skill-blobs/` 并两阶段原子替换各已打开会话的 `skills.json` v2 清单，且在途轮次保持 Turn-Start `pinnedSkillSnapshot` 不变直至轮次结束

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

### Requirement: 服务器级技能注册与卷级 CAS 快照
`AgentServer` SHALL 接受纯数据 `SkillDefinition[]`（`AgentServerOptions.skills` 与 `updateSurface({ skills })`）并提供只读查询 `server.listSkills(filter?: { prefix?: string })`（按 `id` 码点序返回元数据摘要，不含正文与宿主路径）：
- **统一 ASCII `SKILL_ID` 与 `SKILL_PATTERN`**：三语言统一接受安全 `/` 相对命名空间 `SKILL_ID`（`1..=8` 段、UTF-8 `<= 128` 字节、每段 `^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`、禁止 `.`/`..`/首尾 `/`/`\`/`*`）；`Profile.knowledge.allowedSkills` 支持精确 `SKILL_ID` 或单尾通配模式（`'*'`、`'domain/*'`、`'domain-*'`）；
- **卷级无锁 CAS Blob 仓库与轻量会话清单**：新建会话，或任一 `conversations.create` / `conversation_spawn` 首次引入尚未在 `skills.json.profiles` 中物化的 Profile（含热更新新增的 `allowedProfiles`）时，SDK SHALL 经 `lstat` 核验非符号链接并以无锁幂等原子写入（`O_EXCL` 临时文件 + `fsync` + 原子 `rename`）将技能正文存入 `<dataDir>/.skill-blobs/<sha256>.md`（已存在同尺寸普通文件时零写入），并在会话目录落盘仅包含已物化 Profile 技能元数据与 `sha256` 指针的轻量 `skills.json`（`version: 2`）；若初始可达 Profile 解析出零技能则不创建 `skills.json`；
- **隔离、完整与多进程安全**：`deleteSession` SHALL NOT 删除 `.skill-blobs/` 中的共享 Blob；`forkSession` 仅复制轻量 `skills.json` 并共享卷级 Blob；冷打开 `openSession`、`recover` 与运行中技能读取 MUST 仅读取该会话的 `skills.json` 与 `.skill-blobs/<sha256>.md`，对损坏/非 v2 `skills.json`、缺失/符号链接 Blob 或字节 SHA-256 失配统一报 **`503 corrupt-session`**（绝不静默返回空快照），外部原磁盘目录修改或删除不得影响既有会话。

#### Scenario: 多个会话共享卷级 CAS Blob 消除写放大且外部删改原目录不影响冷开恢复，损坏清单一律报 503 corrupt-session
- **WHEN** 宿主注册 30 张合计 180 KiB 的技能卡，先后创建会话 S1、S2（后者使用 `lockScope: 'session'`），并在 S1 运行完成后修改或删除原始磁盘技能目录，随后冷开 S1 并对 S1 执行 `forkSession`；另将 S2 的 `skills.json` 篡改为非法 JSON 或篡改对应 Blob 字节后尝试冷开/读取
- **THEN** `.skill-blobs/` 仅存储去重后的 30 份不可变 Blob，S1 与 S2 的 `skills.json` 均为仅含元数据与 `sha256` 的轻量 v2 清单，无技能 Profile 创建的会话零 `skills.json` 写入；冷开 S1、读取技能及分叉新会话均校验 SHA-256 成功且零访问原磁盘目录；S2 损坏清单或篡改 Blob 明确返回 `503 corrupt-session`
