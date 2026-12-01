## MODIFIED Requirements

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

## ADDED Requirements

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

## REMOVED Requirements

### Requirement: skills 的目录选择器
**Reason**: 旧版将磁盘扫描直接耦合在 `configuration.knowledge` 与 `createSession` 内部且沿用已退役的通道与业务读授权语义；`v0.9.0` 拆分为独立的 `agentskills.io` 磁盘发现解析器（`discoverSkills`/`parseSkillDir`/`parseSkillMarkdown`）与服务器级纯数据注册表 `HostSurface.skills` + 卷级 CAS 存储。
**Migration**: 宿主在启动或热重载前调用 `discoverSkills(roots, options)` 发现并筛选技能，随后通过 `AgentServerOptions.skills` 或 `server.updateSurface({ skills })` 注册，并在 `Profile.knowledge` 中使用 `defaultSkills` / `allowedSkills` 选择。

### Requirement: 宿主独立声明可发现的技能目录
**Reason**: 旧版 `configuration.discoverableSkills` 手动维护 `{ directory, entries }` 且禁止从 `SKILL.md` YAML frontmatter 读取元数据，与 `agentskills.io` 标准及服务器级统一技能注册冲突。
**Migration**: 使用标准 `SKILL.md` frontmatter（`name`、`description` 及可选扩展字段）由独立解析器发现，或以编程方式构造 `SkillDefinition` 传入 `AgentServerOptions.skills`，在 `Profile.knowledge` 中以 `allowedSkills`、`disclosure` 与 `catalogBudgetTokens` 控制披露。

### Requirement: 输入冻结独立的可发现范围及技能快照
**Reason**: 旧版按通道输入冻结 `options.discoverableSkills` / `values.discoverableSkills` 并依赖已退役的三态业务 `read` 授权，已被统一 `Conversation` 级冻结会话技能清单 `skills.json` v2（卷级 CAS）与 `activeBinding.loadedSkills` 取代。
**Migration**: 在会话创建（`createSession`）、子对话创建（`conversations.create` / `conversation_spawn` / `resolveSpawn`）或 `Directive({ type: 'skills', skills })` 绑定固定技能，按需目录由 `Profile.knowledge.allowedSkills` 与会话冻结清单确定性投影。
