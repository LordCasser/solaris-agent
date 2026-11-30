# session-configuration Specification

共同 Schema：`session-configuration@0.5.0`（`0.2.0` 起向声明了期限的 workflow 开放 `limits.timeoutMs`）。配置能力只开放宿主声明的选择，不开放完整 channel 或任意 JSON 路径。

## Purpose

调用方可以选择会话后续输入使用的 conversation 指令、模型、输出预算、工具、执行预算、委派限制和 skills；宿主保留能力上限、实现及私密装配信息。

## Requirements

### Requirement: 显式声明的配置面
SDK SHALL 通过统一的服务器级不可变版本化资源目录（`HostSurfaceSnapshot`：Providers、Models、核心注册领域工具 `registeredTools`［固定归属 `'default'` 组］、可选动态工具组 `toolGroups`［键符合 `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$` 且禁止 `'default'`，声明结构 `{ tools, kind?, delivery?, enabled? }`］、可发现 `Skills`、`workspaceInstructions`）与声明式 `Profile` 集合构建配置面，SHALL NOT 要求宿主按固定通道重复声明隔离配置。每个 `Profile` SHALL 显式声明模型引用、系统指令、静态核心工具子集 `tools`（含可选 `deferredTools` 与 `toolScheduling.serialTools`，均仅允许引用 `'default'` 核心工具）、可选中性工具池策略 `toolPool`（`{ mode?: 'locked' | 'dynamic' (默认 'locked'), groups?: string[], dynamicDelivery?: 'deferred' | 'eager' (默认 'deferred'), discovery?: 'auto' | 'always' (默认 'auto') }`）、`CompletionPolicy`、上下文压缩策略、子对话派生配额与三维执行预算。所有未注册的模型、未注册或引用非核心组的 `Profile.tools`/`deferredTools`/`serialTools`、非法 `toolGroups` 键或非法 `toolPool.groups` 模式 MUST 在装配期与热更新预检期立即拒绝。

#### Scenario: 装配期拦截引用未注册业务工具的 Profile
- **WHEN** 宿主声明的 `Profile` 在 `tools` 列表中包含未在核心工具表注册（或位于动态 `toolGroups` 内）的工具名
- **THEN** SDK 在服务装配期或热更新预检期立即抛出 `400 tool-not-registered`，拒绝启动或发布无效配置

#### Scenario: 装配期拦截非法 toolPool.groups 通配模式与非法 toolGroups 键
- **WHEN** 宿主声明的 `Profile.toolPool.groups` 包含非法多通配符模式 `mcp:*:foo`，或尝试在 `toolGroups` 中使用保留键 `'default'` 或非法字符键
- **THEN** SDK 在装配期或热更新预检期立即以结构化 400 错误拒绝

### Requirement: skills 的目录选择器

`configuration.knowledge` SHALL 是 skills 选择器。宿主提供一个目录，SDK 递归发现其子目录内名为 `SKILL.md` 的 UTF-8 普通文件；ID 是文件所在目录相对该根目录的路径，分隔符为 `/`，保留原拼写和大小写。例如 `SKILLS/software-engineer/archtecture/SKILL.md` 的 ID 为 `software-engineer/archtecture`。根目录直接存在的 `SKILL.md` 没有相对目录 ID，新 session 初始化 SHALL 拒绝该布局。扫描 SHALL 不跟随子目录或文件符号链接；它们不进入目录。可选 `ids` 进一步限制公开目录，所有指定 ID 必须实际存在且不可重复；省略时开放全部发现的 ID。API 仅接受精确目录 ID，不接受文件路径、父目录、glob 或前缀匹配。

宿主装配时 SHALL 验证声明结构和模型目录，不读取 skills 文件。每个新 session 初始化时 SHALL 读取当前目录内容并保存其私有快照；同一服务中新建 session 可以采用文件更新后的内容。新的部署或磁盘文件变化不得替换既有 session 的技能正文；重新打开或恢复已有 session 不得访问原目录，目录被删除也不得阻断恢复。输入接纳固定选中 ID 对应的内容。所选 SKILL.md 作为带来源 `skill:<id>` 的参考材料进入模型上下文，不授予工具或委派权限；不自动读取其链接的文件。原 `channel.knowledge` 静态材料仍可由宿主使用，但不作为任意文件选择 API。公开目录只包含 ID，不能泄露根路径或正文。

所选技能的 `skill:<id>` SHALL 进入所属输入的材料来源检查，接纳、实际派发、读取衍生成果及恢复沿用 session-service 的当前授权规则；不能只在 PUT 时检查，也不能让未选技能要求额外权限。历史成果读取涉及多个输入时检查这些成果的原技能来源。

#### Scenario: 同名叶目录位于不同深度
- **WHEN** 目录同时包含 `a/review/SKILL.md` 和 `b/review/SKILL.md`
- **THEN** 分别使用 `a/review` 和 `b/review`，选择其中一个不会包含另一个或其父目录的技能

#### Scenario: 文件变化及显式恢复
- **WHEN** 输入接纳后技能文件被修改或删除，随后服务关闭并显式恢复
- **THEN** 恢复使用已保存的所选正文与原来源，不重读文件、不替换成新内容；当前材料授权仍须成立

### Requirement: 会话默认选择的公开资源
创建 `Session` 或派生子 `Conversation` 时，宿主或父对话 SHALL 通过具名 `profileKey` 指定目标对话的初始运行配置：
- 目标对话的工具池 `toolPool` 按对应 `Profile.toolPool.mode`（缺省 `'locked'`）初始化：
  - `'locked'` 模式在创建时刻一次性冻结允许的工具名白名单快照，后续服务器热更新 SHALL NOT 自动扩张该对话的工具池；
  - `'dynamic'` 根对话在创建时对称省略 `allowedTools` 与 `allowedGroups`，在每次 `BoundaryCommit` 实时跟随绑定 `Profile.tools` 与 `Profile.toolPool.groups` 匹配当前 `HostSurfaceSnapshot` 解析有效工具；
- 模型经 `conversation_spawn` 派生子对话时，子对话的 `toolPool` MUST 基于父对话工具池边界（不含内存覆盖与临时收窄）严格单调求交（`'locked'` 父对话或显式 `tools` 收窄强制为 `'locked'`；`'dynamic'` 子对话必须物化 `allowedTools` 与 `allowedGroups`）。

#### Scenario: 具名 Profile 同时复用于根对话与受限子对话
- **WHEN** 全局定义具名 `Profile` `analyst`（声明工具 `A, B, C`，默认 `mode: 'locked'`），父对话仅拥有锁止工具池 `[A, B]` 并以 `analyst` 派生子对话
- **THEN** 子对话成功绑定 `analyst` 的指令与完成策略，且其锁止的 `toolPool.tools` 精确收敛为 `[A, B]`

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

### Requirement: 宿主独立声明可发现的技能目录

SDK SHALL 接受可选宿主配置 `configuration.discoverableSkills`，结构为 `{directory?, entries, catalogBudgetTokens?}`。`entries` 是有序数组，每项恰含三个非空字符串 `{id, description, whenToUse}`。ID 是 `SKILL.md` 所在子目录的精确相对 ID，沿用 `knowledge` 的大小写、分隔符、UTF-8 普通文件及排除符号链接规则。简介与适用场景由宿主在 `entries` 中显式提供。不得从文件名、正文首段、YAML frontmatter 或模型生成内容推断元数据。`catalogBudgetTokens` 是宿主为目录与技能工具声明分配的正安全整数 token 上限，缺省 512。宿主只配置发现时须提供 `directory`。同时配置 `knowledge` 时共用 `knowledge.directory`，须省略发现声明的 `directory`，以保证一个 session 的同一 `skill:<id>` 只指向一个快照条目。

宿主装配 SHALL 校验结构、重复 ID、空白元数据、预算与未知字段。新 session 初始化时再将每个 ID 按原拼写对应到同一次扫描，任一声明 ID 无对应文件则整体以 `invalid-configuration` 失败，不发布部分 session。会话私有快照覆盖两种允许集的并集，固定元数据与完整正文，保存成功后才可发布初始化。`knowledge.ids` 只约束必备技能的可选项，发现声明可以列入另一 ID；重叠 ID 共用同一正文。公开选项、观察与错误不得输出宿主路径或正文。

#### Scenario: 一个普通 Markdown 文件只用于发现

- **WHEN** 宿主的 `knowledge.ids` 仅含 `policy`，发现条目仅含 `sales/refund`；后者是没有 frontmatter 的 UTF-8 文件
- **THEN** 新会话保留两份正文，`options.knowledge` 仍只有 `policy`，发现元数据逐字段取自宿主声明；配置 `knowledge: ["sales/refund"]` 被拒绝

#### Scenario: 相似 ID、缺项或多个根目录

- **WHEN** 宿主声明 `a/review` 和 `b/review`，磁盘只有 `a/review` 或 `b/review` 是符号链接
- **THEN** 创建失败，不按叶名、前缀或链接补齐；补上真实文件后新建会话才能固定两项
- **AND** 两个声明同时提供目录、重复准确 ID 或元数据缺项时，装配即拒绝，零文件扫描

### Requirement: 输入冻结独立的可发现范围及技能快照

公开配置 SHALL 在已声明时增加 `options.discoverableSkills` 与 `values.discoverableSkills` 两个准确 ID 数组。宿主默认是已声明 entries 的 ID 队列，省略发现声明时字段缺省、能力关闭。`configure` 沿用完整替换和分支检查，接受不重复的精确子集，`[]` 显式关闭，省略该字段恢复创建时的宿主默认。提交前检查配置动作，对形状合法的本次显式 ID 先复核请求主体对该 `skill:<id>` 的当前 `read`，再报告它是否属于可选项。无权主体不能通过不同错误探测隐藏 ID；拒绝或不可确认均零写入。读取配置或交付更新回执时，发现字段只投影当前 `read` 明确放行的 ID，隐去明确拒绝项的 ID、位置、数量及元数据；本次披露所需授权不可确认时返回 503，不发出部分视图。`knowledge` 的选项、默认空选择、显式更新和必备来源检查沿原合同。

每个输入 SHALL 在持久接纳时固定其两份选择及所属会话快照。必备清单沿用接纳与实际派发检查。发现范围只给本输入设置上限，接纳不以其全部条目可读为前提。重复 requestId、已排队输入和子项沿原输入选择，后续默认值仅用于后来接纳的输入。相同 ID 在两份输入清单相遇时，按必备语义提供一次正文，本输入的模型发现目录去掉该项。打开、重绑与显式恢复须使用该 session 的快照。旧 session 缺少发现声明时按原配置解释，发现范围为空；新版快照中必需的元数据、正文或身份失配时报持久数据损坏，禁止回读当前部署目录修补。

#### Scenario: 发现和预选的默认值互不扩张

- **WHEN** 宿主只声明发现目录 `a`、`b`，初始化后先提交 A，再显式配置 `discoverableSkills: []` 后提交 B
- **THEN** A 可在本输入的会话范围内发现 `a`、`b`，首轮没有这两项的正文；B 没有技能发现入口。恢复默认并再次接纳只影响后来的输入
- **AND** 如另一输入同时将 `a` 选为必备和可发现，其首轮有一次 `a` 正文，目录只可再列 `b`

#### Scenario: 文件变化与冷开

- **WHEN** S1 创建后磁盘上的技能被修改、宿主修改简介并创建 S2，继而删除整个目录，关闭服务并冷开 S1
- **THEN** S2 采用新版，S1 的读、重绑及显式恢复仍用旧简介、旧正文和原绑定。只读打开不执行技能调用，重复输入不重新扫描，缺失旧快照不能用 S2 的内容代替

#### Scenario: 分支继承默认选择

- **WHEN** 旧分支在安全点之后扩大可发现选择，再 rewind 至该安全点并接纳新输入
- **THEN** 新输入只继承安全点时的配置；旧输入继续绑定原选择，拿过期 branchId 更新返回 `stale-branch`，未发布的选项不能穿越分叉

### Requirement: 单一原子热更新入口与不可变版本化 HostSurface
`AgentServer` SHALL 仅暴露单一原子热更新入口 `updateSurface(patch)`（内部按唯一锁序 `update_mutex -> 全部已打开及正在打开会话的 commitMutex(按 sessionId 升序) -> 短暂快照写锁` 串行化，并由任务级重入守卫拦截回调重入 `commitMutex` 返回 `409 reentrant-surface-update`，防止死锁与 TOCTOU），允许宿主原子更新 `providers`、`profiles`、`defaultProfileId`、`registeredTools`（仅全量替换非 `mcpSources` 的宿主静态核心工具并保留装配期已连接 `mcpSources` 工具，禁止非 `'default'` 组）、`toolGroups`（按组键局部 upsert `ToolGroupUpdate` 或传 `null` 删除整组；省略 `ToolGroupUpdate.kind` 时按组内工具一致 `kind` 自动推导，无显式声明取 `'custom'`，混杂报 `400 invalid-tool`）、`workspaceInstructions` 与可选 `refreshOpenSessionSkills`：
- **全分支引用完整性校验**：每次调用 MUST 在副本上完成全量预检（保留名 `400 reserved-tool-name`、跨组或同组重名 `409 tool-name-conflict`、禁止删除被任意已打开会话全分支 `conversation:*` 或在途 `pendingSpawn` 引用的 Profile 返回 `409 surface-in-use`、禁止删除被全分支 `activeBinding.model` 或已排队 `PendingDirective.nextBinding.model` 引用的模型或使 `activeBinding.model` 脱离新 `models.allowed` 返回 `409 model-in-use`）；任一校验失败 MUST 保持原快照完好无损；
- **执行体闭包刷新与规范等价解耦**：仅当候选快照的声明规范描述符完全等价**且**所有可执行函数引用均相同时（且未请求刷新技能），作为真正 no-op 返回 `{ generation, changed: false }`；当规范描述符等价但函数引用变化（如 MCP 断线后以相同 Schema 重连或热换回调）时，MUST 仍原子替换快照以安装新执行体并返回 `retired` 排空 Promise，同时返回 `changed: false` 且不递增 `generation`、不发 `tools_changed` 事件与 `<tool_changes>` 通知；
- **两档生效粒度与排空**：核心配置在每个对话**轮次接纳（Turn Start）时**锁定快照贯穿全轮，动态 `toolGroups` 与会话覆盖层在每次 `BoundaryCommit` 生效；返回值 MUST 包含 `retired` 排空 Promise（当被替换/删除旧组工具无在途调用且无已批准待派发调用时 resolve）；
- **两阶段原子技能刷新**：若传入 `refreshOpenSessionSkills: true`，MUST 先严格验证全部声明技能文件存在可读并为所有已打开会话预写 `.skills-<ref>.tmp` + `fsync`（空技能集亦写入空 JSON 覆盖旧文件），任一失败即中止并清理临时文件不发布新快照；全部预写成功后再发布快照并在各会话 `commitMutex` 下原子 `rename` 与切换内存快照（发布后单会话 `rename` 失败记入 `skillRefreshFailures`）。冷打开 `openSession` 与 `recover` 严禁隐式访问原技能目录。

#### Scenario: 多个后台 MCP 协程并发按组热注入互不覆盖，同 Schema 重连刷新新连接且不发噪音通知
- **WHEN** 两个后台异步协程并发调用 `updateSurface({ toolGroups: { 'mcp:github': ... } })` 与 `updateSurface({ toolGroups: { 'mcp:slack': ... } })`，随后 `mcp:github` 断连并以完全相同 Schema 但绑定新连接的 `execute` 闭包再次调用 `updateSurface`
- **THEN** 并发注入无丢更新且同时保留两组；同 Schema 重连返回 `changed: false` 且不发出 `tools_changed`/`<tool_changes>`，但后续工具调用实际执行新连接闭包且旧连接 `retired` 在在途调用完成后 resolve

#### Scenario: 两阶段原子技能刷新与全分支引用完整性防护
- **WHEN** 宿主尝试调用 `updateSurface` 删除某已关闭历史分支对话或排队 `PendingDirective` 仍引用的 Profile/Model；随后改用合法补丁并开启 `refreshOpenSessionSkills: true`
- **THEN** 非法删除被以 `409 surface-in-use` 或 `409 model-in-use` 原子拒绝；合法补丁两阶段预写并原子替换各已打开会话的 `skills.json`，随后删除原磁盘技能目录仍不影响冷开与恢复

### Requirement: 会话级三态覆盖层与三层配置解析栈
`Session` SHALL 提供会话级配置覆盖入口 `setOverrides(patch, { scope?: 'memory' | 'session' })`（缺省 `'memory'`，单调递增会话 `overridesRev`）及只读查询 `overrides()`，支持对 `toolGroups` 与单 `tools` 设置三态值 `'disabled' | 'enabled' | 'inherit'`（传入系统保留工具名或 `'default'` 组键时以 `400 invalid-override` 拒绝；允许尚未注册的未来组/工具名），并与 `HostSurfaceSnapshot` 构成确定性三层解析栈：`Layer 3 (Session 纯内存覆盖)` > `Layer 2 (Session Journal 持久覆盖)` > `Layer 1 (Server HostSurface)`：
- `scope: 'memory'` 仅驻留当前 `Session` 实例内存，不写 `SessionJournal` 也不触碰宿主全局文件；在全局 `updateSurface` 热重载时完整保留不被覆盖；不受 `rewind(pointId)` 影响，不被 `forkSession` 继承，`close()` 或重启后自动归零回归全局基底；
- `scope: 'session'` 将覆盖记录原子持久化至当前 `SessionJournal` 分支（`session:overrides`，绝不触碰宿主全局文件）；在全局 `updateSurface` 热重载时完整保留；在 `openSession`/`recover` 后原样恢复，随 `rewind(pointId)` 精确回退至目标安全点状态，并在 `forkSession(sourceId, { pointId })` 时精确继承至分叉新会话；
- **统一组/工具优先级**：`locked` 与 `dynamic` 对话均 MUST 遵守服务器级组开关 `S.toolGroups[g].enabled`；`locked` 对话中覆盖层仅可收窄禁用，SHALL NOT 借 `'enabled'` 突破白名单或启用已禁用的组；`dynamic` 对话中，匹配 `allowedGroups` 的服务器待命组（`enabled: false`）允许经会话覆盖层设为 `'enabled'` 在当前会话启用；工具级 `'enabled'` 仅抵消下层工具级 `'disabled'`，SHALL NOT 绕过已关闭的整组。

#### Scenario: 全局热重载不洗掉会话内存禁用，且待命组可仅在当前 dynamic 会话启用，session 作用域精确随 rewind 与 forkSession 演进
- **WHEN** `AgentServer` 以 `enabled: true` 加载 `mcp:github`、以 `enabled: false` 加载待命组 `mcp:beta`；会话 S1（`dynamic`）以 `scope: 'memory'` 禁用 `mcp:github` 并启用 `mcp:beta`，随后全局 `updateSurface` 更新指令与新增 `mcp:jira`；另在会话 S2 于安全点 P1 前以 `scope: 'session'` 禁用 `mcp:github`，在 P1 后恢复 `'inherit'`，再对 P1 执行 `forkSession` 与 `rewind`
- **THEN** S1 热重载后仍保持 `mcp:github` 禁用与 `mcp:beta` 启用且新增 `mcp:jira` 可见，关闭重开 S1 后回归全局配置；S2 分叉出的新会话及回退到 P1 后均精确保持 `mcp:github` 禁用且零触碰外部配置文件
