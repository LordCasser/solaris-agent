## MODIFIED Requirements

### Requirement: 显式声明的配置面
SDK SHALL 通过统一的服务器级不可变版本化资源目录（`HostSurfaceSnapshot`：Providers、Models、核心注册领域工具 `registeredTools`［固定归属 `'default'` 组］、可选动态工具组 `toolGroups`［键符合 `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$` 且禁止 `'default'`，声明结构 `{ tools, kind?, delivery?, enabled? }`］、可发现 `Skills`、`workspaceInstructions`）与声明式 `Profile` 集合构建配置面，SHALL NOT 要求宿主按固定通道重复声明隔离配置。每个 `Profile` SHALL 显式声明模型引用、系统指令、静态核心工具子集 `tools`（含可选 `deferredTools` 与 `toolScheduling.serialTools`，均仅允许引用 `'default'` 核心工具）、可选中性工具池策略 `toolPool`（`{ mode?: 'locked' | 'dynamic' (默认 'locked'), groups?: string[], dynamicDelivery?: 'deferred' | 'eager' (默认 'deferred'), discovery?: 'auto' | 'always' (默认 'auto') }`）、`CompletionPolicy`、上下文压缩策略、子对话派生配额与三维执行预算。所有未注册的模型、未注册或引用非核心组的 `Profile.tools`/`deferredTools`/`serialTools`、非法 `toolGroups` 键或非法 `toolPool.groups` 模式 MUST 在装配期与热更新预检期立即拒绝。

#### Scenario: 装配期拦截引用未注册业务工具的 Profile
- **WHEN** 宿主声明的 `Profile` 在 `tools` 列表中包含未在核心工具表注册（或位于动态 `toolGroups` 内）的工具名
- **THEN** SDK 在服务装配期或热更新预检期立即抛出 `400 tool-not-registered`，拒绝启动或发布无效配置

#### Scenario: 装配期拦截非法 toolPool.groups 通配模式与非法 toolGroups 键
- **WHEN** 宿主声明的 `Profile.toolPool.groups` 包含非法多通配符模式 `mcp:*:foo`，或尝试在 `toolGroups` 中使用保留键 `'default'` 或非法字符键
- **THEN** SDK 在装配期或热更新预检期立即以结构化 400 错误拒绝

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

### Requirement: 配置选择基于有效工具交集
`ConversationRecord.activeBinding.tools` SHALL 为可选显式收窄清单（省略时直接采用当前对话 `toolPool` 经三层覆盖栈解析得到的全部有效工具；通过 `Directive({ type: 'tools', tools: [...] })` 基于当前对话工具池边界［不含内存覆盖层］校验后可收窄为子集，运行时再与覆盖层求交；传 `null` 解除收窄恢复跟随 `toolPool`）。若请求收窄的工具名超出该对话工具池边界，运行时 MUST 拒绝并以 `403 tool-outside-pool` 报错，且 SHALL NOT 开放由外部参数直接伪造或越权开启系统保留内置工具。

#### Scenario: 对话级工具覆盖自动收敛于 Profile 与 birthTools 交集
- **WHEN** 锁止子对话 `toolPool.tools` 为 `[A, B]`，宿主先请求覆盖选择 `[B]`，再尝试越界请求 `[B, C]`
- **THEN** `[B]` 成功收窄并固定供后续排队与恢复沿用，`[B, C]` 因 `C` 超出工具池边界被以 `403 tool-outside-pool` 拒绝

#### Scenario: dynamic 对话显式收窄动态工具并支持 null 解除收窄
- **WHEN** `dynamic` 对话工具池含 `[A, B, mcp_gh_pr]`，宿主先提交 `Directive({ type: 'tools', tools: ['A', 'mcp_gh_pr'] })`，再提交 `Directive({ type: 'tools', tools: null })`
- **THEN** 第一次成功收窄为 `['A', 'mcp_gh_pr']`；第二次清除收窄并恢复跟随完整动态工具池

## ADDED Requirements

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
