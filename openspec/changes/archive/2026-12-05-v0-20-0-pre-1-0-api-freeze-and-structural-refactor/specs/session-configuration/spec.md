## MODIFIED Requirements

### Requirement: 显式声明的配置面
SDK SHALL 通过统一的服务器级不可变版本化资源目录（`HostSurfaceSnapshot`：Providers、Models、核心注册领域工具 `registeredTools`［固定归属 `'default'` 组］、可选动态工具组 `toolGroups`［键符合 `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$` 且禁止 `'default'`，声明结构 `{ tools, kind?, delivery?, enabled? }`］、服务器级内存技能目录 `skills`［来自 `AgentServerOptions.skills` 或统一内存 `SkillLoader`，每项含合法 ASCII `SKILL_ID`、`description`、`body` 与可选 `name`/`whenToUse`/`license`/`compatibility`/`metadata`/`allowedTools`/`resources`，自动剥离宿主磁盘路径并完整纳入 `canonicalSurfaceDescriptor`］与 `workspaceInstructions`）与声明式 `Profile` 集合构建配置面，SHALL NOT 要求宿主按固定通道重复声明隔离配置。每个 `Profile` SHALL 显式声明模型引用、系统指令、静态核心工具子集 `tools`（含可选 `deferredTools` 与 `toolScheduling.serialTools`，均仅允许引用 `'default'` 核心工具）、可选中性工具池策略 `toolPool`（`{ mode?: 'locked' | 'dynamic' (默认 'locked'), groups?: string[], dynamicDelivery?: 'deferred' | 'eager' (默认 'deferred'), discovery?: 'auto' | 'always' (默认 'auto') }`）、可选纯声明式知识选择器 `knowledge`（`{ staticText?, defaultSkills?, allowedSkills?, disclosure?: 'auto' | 'inline' | 'search_only' (默认 'auto'), catalogBudgetTokens?: number | null (默认 2048) }`）、`CompletionPolicy`、上下文压缩策略、子对话派生配额（含 **`maxOpenChildren`**）与三维执行预算。所有未注册的模型、未注册或引用非核心组的 `Profile.tools`/`deferredTools`/`serialTools`、非法 `toolGroups` 键或非法 `toolPool.groups` 模式、非法 `SKILL_ID`/`SKILL_PATTERN` 语法或已废弃的磁盘字段 `skillsDirectory` MUST 在装配期与热更新预检期立即拒绝；`Profile.knowledge.defaultSkills` 与 `allowedSkills` 作为纯声明式选择器仅校验 `SKILL_ID`/`SKILL_PATTERN` 语法，不要求其引用的技能在装配或重载当下必须存在于 `skills` 目录中。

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

### Requirement: 全局实时默认模型快照（modelDefaults）与开放式绑定失效兜底（bindingFallback）
SDK SHALL 在 `AgentServer` 上暴露 `modelDefaults()` 实时只读观测原语，并在 `AgentServerOptions.bindingFallback`（支持 `'fallback'`［默认］、`'strict'` 与开放回调 `ResolveBindingFallback`）上统一治理因 `updateSurface`、冷重启或 `rewind` 导致的既有持久化 `(model, effort)` 绑定失效：
- **实时可观察**：`server.modelDefaults()` 零磁盘 I/O 实时反映最新 `HostSurfaceSnapshot` 的 `generation`、`defaultProfileId`、全量 Profile 默认绑定与全量目录模型能力；
- **内置 `'fallback'` 与开放策略全入口一致**：`effort` 失效时保持当前模型，`model` 失效时回落至实时 `profile.models.default` 并钳位 `maxOutputTokens`；两种情况下的兜底 `effort` 均统一按三级顺序解析：① 已配置且被目标模型支持的 `profile.models.defaultEffort`；② 目标模型仅支持唯一 1 个 `reasoningEfforts` 档位时采用该唯一档位；③ 其余情况（0 个或多个档位且无合法配置默认）回落为终极兜底 `null`（出站不传 `effort`，交由上游 LLM 服务自身默认决定）；自定义回调可覆写降档/替代模型或返回 `{ action: 'reject' }`；写路径原子落盘回落绑定并推送带 `fallbackReason` 的 `conversation_binding` 事件，只读 `probe`/`sideband`/`ask` 与主轮 `submit`/`directive('followUp', ...)`/`steer` 结论 100% 一致；当次显式传入非法参数仍严格报 `400`。

#### Scenario: 默认 fallback 与自定义策略在模型退役与 effort 收窄时保持全入口一致且 server.modelDefaults 实时可查
- **WHEN** 用例 A（默认 `bindingFallback: 'fallback'`）：会话绑定 `model: 'p/m2', effort: 'high'`（`profile.models.defaultEffort` 未配置），宿主先后调用 `updateSurface` 将 `p/m2` 的 `reasoningEfforts` 收窄为多个档位 `['low', 'medium']`（测终极兜底不传 `effort`）、收窄为唯一档位 `['low']`（测单档位自动选用 `'low'`）、再移除 `p/m2`（`profile.models.default: 'p/m1'`，测试有/无 `defaultEffort` 回落），期间查询 `server.modelDefaults()` 并分别调用 `probe()` 与 `submit()`（或 `directive('followUp', ...)`）；用例 B（自定义回调）：将失效 `'xhigh'` 降档为 `'high'` 或对指定 Profile 返回 `{ action: 'reject' }`；用例 C：在 `'fallback'` 模式下显式调用 `configure({ effort: 'high' })`（已不支持）
- **THEN** 用例 A 每次 `updateSurface` 均成功，`server.modelDefaults()` 实时反映最新目录与默认值，`probe()` 与 `submit()`/`directive('followUp', ...)` 均按三级规则一致解析（多档位无默认 -> `null` 不传 `effort`、唯一档位 -> `'low'`、模型移除 -> `'p/m1'`，绝不向线层发失效 `'high'`），写边界原子落盘并推送携带 `fallbackReason` 的 `conversation_binding` 事件；用例 B 按自定义策略精准降档或拒绝；用例 C 显式传入不支持的 `effort` 仍严格以 `400 effort-not-allowed` 拒绝
