# Change: v0.9.0 独立 Agent Skills 磁盘发现解析器、卷级 CAS 技能库、统一子对话派生解析（`resolveSpawn`）、保 KV Cache 的按需技能加载与结构化实现指纹

## Why

在真实业务宿主将 Solaris Agent SDK 用于多 Agent 深度调查与动态领域知识装配时，暴露出四个紧密关联的架构缺口与扩展瓶颈：

1. **缺乏面向 Agent Skills 标准（`https://agentskills.io/specification`）的独立磁盘发现解析器，且技能注册与会话创建强耦合**：
   - 旧版 `Profile.knowledge.skillsDirectory` / `discoverableSkills.directory` 将磁盘扫描硬耦合在 `Profile` 与 `createSession()` 内部，无法由上层业务先在磁盘发现标准 `SKILL.md` 目录（含 YAML frontmatter `name`/`description`/`license`/`compatibility`/`metadata`/`allowed-tools` 及 `scripts/`/`references/`/`assets/` 资源清单），再由宿主按业务策略筛选、分组、改写或与其他来源合并后注入运行时。
   - 每次 `createSession()` 将全部 Profile 声明的技能正文全量复制到该会话的 `skills.json`（~200 KB/会话），带来严重写放大；且 `SKILL_ID` 校验与命名空间路径 `/` 在三语言间互相矛盾（Python/Rust 正则拒绝 `/` 而磁盘解析尝试按 `/` 切分）。
2. **子对话出生时无法由宿主注入或声明式继承已固定技能与指令预设（Gap 1）**：
   - 子对话创建时 `activeBinding.loadedSkills` 被硬编码为空列表；`resolveSpawnMetadata` 仅能返回 `metadata`，无法为子对话动态注入 `skills`、`instructionPreset` 或 `initialTasks`；`conversation_spawn` 亦不接受受控的 `skills` 传递，且在返回前即自动触发 `submit(initialMessage)`，宿主无法插手。
   - 结果导致父对话已预加载的领域技能（如 `domain/jvm`）在派生验证子对话时立刻丢失，迫使宿主为同一角色复制大量“Profile × 领域”组合变体。
3. **运行时动态 `load_skill` 破坏整段历史 Prefix KV Cache 且三语言语义分裂（Gap 2）**：
   - Python 与 Rust 的 `load_skill({ skillId })` 在运行中途将技能正文追加进 `activeBinding.loadedSkills` 并插入 System Prompt Layer 3（位于全部历史消息之前），导致已累积数万 Token 历史的对话在调用一次 `load_skill` 后 Prefix KV Cache 100% 失效重算；而 TypeScript 使用参数名 `id` 并以工具回执返回却在 8 KiB 硬报错 `413 skill-too-large`。
4. **过宽的 `implementation_hash` 引发高频 `409 implementation-incompatible` 与静默目录截断（Gap 3）**：
   - `implementation_hash`（v5）将 `profile.knowledge`、`instructions`、`instructionPresets`、`workspaceInstructions`、`limits`、`context` 与新增 `models.allowed`/`settlePresets` 全部纳入硬兼容指纹，每新增一张技能卡或修改一行提示词就会阻断所有既有会话恢复。
   - 可发现技能目录默认仅 1024 tokens，在 Python/Rust 超过预算时静默截断，在 TypeScript 切换搜索模式时无命名空间摘要且需二次工具列表变更才挂载 `load_skill`。

## What Changes

- **前置依赖**：建立在 `v0.8.0` 动态 `HostSurface`、中性 `ToolPool`、三层会话覆盖栈与 `SESSION_SCHEMA_VERSION = 5`（[2026-11-30-v0-8-0-dynamic-host-surface-and-tool-pool](../archive/2026-11-30-v0-8-0-dynamic-host-surface-and-tool-pool/proposal.md)）之上。
- **1. 独立 `agentskills.io` 磁盘发现与解析器（零新增第三方依赖）**：
  - 提供独立于 `AgentServer` 的纯解析与磁盘发现原语：`parseSkillMarkdown`、`parseSkillDir` 与 `discoverSkills(roots, options?)`（各语言按惯例命名）。
  - 完整支持 [Agent Skills Specification](https://agentskills.io/specification) 目录结构（`<skill-dir>/SKILL.md` 及可选 `scripts/`、`references/`、`assets/` 资源清单枚举，绝不预读资源正文、严禁跟随符号链接、支持多根目录优先级与去重策略、支持 `lenient`（默认）与 `strict` 两档校验并返回结构化 `diagnostics`）。
  - 宿主在内存中自由筛选、改写或拼装 `SkillDefinition[]` 后传入 `AgentServerOptions.skills` 或 `server.updateSurface({ skills })`；`AgentServer` 侧彻底 stripping 宿主磁盘路径（`rootDir`/`skillDir`/`filePath`），零隐式磁盘扫描，绝不向模型或持久化文件泄漏宿主路径。
- **2. 服务器级 `HostSurface.skills`、声明式 `Profile.knowledge` 选择器与卷级 CAS 技能库**：
  - `HostSurfaceSnapshot` 新增不可变 `skills` 映射及只读查询 `server.listSkills(filter?)`；`updateSurface(patch)` 支持原子更新 `skills`。
  - 统一三语言 `SKILL_ID`（允许安全相对命名空间 `/` 路径，最多 8 段、UTF-8 `<= 128` 字节，禁止 `..`/首尾 `/`/`\`/控制字符）与 `SKILL_PATTERN`（精确 ID 或单尾通配 `*`，如 `domain/*`、`domain-*`、`*`）。
  - `Profile.knowledge` 收敛为纯声明式选择器：`{ staticText?, defaultSkills?, allowedSkills?, disclosure?: 'auto' | 'inline' | 'search_only', catalogBudgetTokens?: number | null }`，移除旧版耦合磁盘扫描的 `skillsDirectory`、`onDemandSkills` 与 `discoverableSkills`。
  - 存储层引入数据卷级无锁内容寻址不可变 Blob 仓库 `<dataDir>/.skill-blobs/<sha256>.md`（`O_EXCL` 临时文件 + `fsync` + 原子 `rename`，多进程 `lockScope: 'session'` 安全、跨会话去重、删除会话不删共享 Blob）与轻量会话级 `skills.json` v2 清单（仅含当前会话可达 Profile 的技能元数据与 SHA-256 指针；零技能时不写文件；冷开/恢复/分叉严格读清单与 `.skill-blobs/` 并校验 SHA-256，严禁回读外部目录）。
- **3. 统一子对话派生解析钩子 `resolveSpawn` 与三入口对称化（不保留 `resolveSpawnMetadata` 兼容别名）**：
  - **彻底移除 `resolveSpawnMetadata`**（不保留兼容别名），替换为 `AgentServerOptions.resolveSpawn(ctx) -> SpawnResolution | null | undefined`，严格保留既有的两阶段短锁槽位预留并发协议（加锁预留 ID 与 `maxActiveChildren` 槽位 → 锁外异步调用 `resolveSpawn` → 重新加锁二次核验与提交 → 触发子对话首轮输入，异常/取消保证 `finally` 释放预留）。
  - `SpawnResolveContext` 只读提供 `{ sessionId, parentConversationId, parentProfileId, parentMetadata?, parentPinnedSkills, parentInstructionPreset, childConversationId, profileId, requestedSkills?, signal }`；`SpawnResolution` 返回 `{ metadata?, skills?, instructionPreset?, initialTasks? }`。
  - `Profile.delegation` 新增声明式技能继承策略 `inheritSkills?: 'none' | 'intersect'`（默认 `'none'`）。
  - 对称补齐全部三个对话出生入口：`createSession` 与 `conversations.create` 均新增可选 `skills?` 与 `instructionPreset?`；`conversation_spawn` 新增受控可选参数 `skills?: string[]`（严格受限于 `parentVisibleSkills ∩ childAllowedSkills`，且可由宿主 `resolveSpawn` 覆写；仍严禁模型传入 `metadata`）。
  - 三语言统一以 `activeBinding.loadedSkills` 作为 Layer 3 固定技能的唯一事实源（出生时按解析结果初始化，`Directive({ type: 'skills', skills })` 精确替换且允许传 `[]` 清空），并统一在 `activeBinding.instructionPreset` 持久化指令预设键名。
- **4. 保 KV Cache 的 `load_skill({ id })` 与非静默两阶段渐进披露**：
  - 严格区分**出生/指令固定的 Prefix Skills**（`activeBinding.loadedSkills` → System Prompt Layer 3）与**运行中按需 `load_skill({ id })`**。
  - 三语言统一 `load_skill` 参数名为 **`id`**，且 **`load_skill({ id })` 严禁改写 `activeBinding.loadedSkills` 或 System Prompt Layer 3**：改为将技能正文（含可选相对 `resources` 清单与 `compatibility` 元数据，零宿主路径）直接以 `role: 'tool'` 尾部回执返回，保持历史 Prefix KV Cache **0% 失效**。
  - 为 `load_skill` 设定专用内联回执阈值 **`32 KiB`（UTF-8）**：不超过 32 KiB 一次完整内联返回；超过 32 KiB 自动经统一 `addressDisplay` 落盘为标准续读产物 `p1.<sha256>` 并返回严格 `<= 8192` 字节的预览与精确 `offset = previewUtf8Bytes` 的 `read_artifact` 分页续读指引（不再以 `413 skill-too-large` 阻断）。
  - **统一终态自封顶 `read_artifact`**：三语言全面统一参数 `{ artifactRef, offset?, limit? }`（移除 Python/Rust 历史 `callRef` 与 32,000 字符切片，超 8192 的 `limit` 自动限幅至 8192），统一经二分编码器 `encodeArtifactPage` 严格将最终序列化 JSON 回执封顶在 `<= 8192` UTF-8 字节并绕过通用截断管线，杜绝“超限续读又超限”与坐标漂移。
  - 默认目录预算提升至 **`2048` tokens**（支持 `null` 不限）；超出预算或 `disclosure: 'search_only'` 时**严禁静默截断**，改为输出含命名空间分组计数的明确 `<available_skills mode="search" total="N">` 摘要并从首轮起恒定挂载 `search_skills({ query, prefix?, limit? })` 与 `load_skill({ id })`（首轮即固定工具表前缀，跨重启无状态）。
- **5. 结构化 `implementation_hash`（descriptor `version: 6`）与 `SESSION_SCHEMA_VERSION = 6`**：
  - 将 `implementation_hash` 精确收敛为**结构契约不变量**（可达 Profile 标识、核心静态工具结构字段、工具池结构策略、完成门控结构、驻留/委派/调度/后台/HITL/TaskBoard 结构开关与默认模型绑定哈希），**彻底剔除**软文本与增量目录项（`workspaceInstructions`、`profile.instructions`、`profile.instructionPresets`、`profile.knowledge`、`profile.limits`、`profile.context`、`models.allowed`/`defaultEffort`/`maxOutputTokens`、`settlePresets`/`maxSettleBounces`、核心工具 `description`/`usagePrompt` 与 `server.skills`）。
  - `openSession` / `recover` / `rebind` 与 `updateSurface` 同步强化**精确引用完整性守卫**：检查会话现存对话的 `profileKey`、`activeBinding.model`、`activeBinding.instructionPreset`、`activeBinding.settlePreset`（及排队 `PendingDirective`），仅当实际引用的对象被删或模型脱离 `models.allowed` 时才标记漂移或以 `409` 拒绝。
  - `SESSION_SCHEMA_VERSION` 升至 **`6`**（打开非 v6 卷零副作用返回 `409 session-schema-unsupported { found, supported: 6 }`）。
- **破坏性变更与升级说明（`0.x.x` 阶段）**：
  - 移除 `resolveSpawnMetadata`（不保留兼容别名），全面升级为 `resolveSpawn`。
  - 移除 `Profile.knowledge.{skillsDirectory, onDemandSkills, discoverableSkills}`，改由独立 `discoverSkills` / `parseSkillDir` / `parseSkillMarkdown` 解析后注册至 `AgentServerOptions.skills` / `updateSurface({ skills })`，并在 `Profile.knowledge` 使用 `defaultSkills` / `allowedSkills` / `disclosure` / `catalogBudgetTokens`。
  - `load_skill` 参数统一为 `id`（Python/Rust 不再使用 `skillId` 且不再改写 Layer 3 System Prompt）；`read_artifact` 参数三语言统一为 `{ artifactRef, offset?, limit? }`（移除 Python/Rust 历史 `callRef` 参数与 32,000 字符切片）。
  - `SESSION_SCHEMA_VERSION` 与实现指纹 descriptor 均升至 `6`；`skills.json` 升级为卷级 CAS v2 清单。
  - 三语言包同步升版至 **`0.9.0`**；受影响的 5 份共同 schema 独立升版：`session-configuration@0.6.0`、`conversation-runtime@0.5.0`、`conversation-delegation@0.7.0`、`tool-conversations@0.8.0`、`session-service@0.9.0`。

## Impact

- Affected root specs:
  - `openspec/specs/session-configuration/spec.md`（`0.5.0 -> 0.6.0`）
  - `openspec/specs/conversation-runtime/spec.md`（`0.4.0 -> 0.5.0`）
  - `openspec/specs/conversation-delegation/spec.md`（`0.6.0 -> 0.7.0`）
  - `openspec/specs/tool-conversations/spec.md`（`0.7.0 -> 0.8.0`）
  - `openspec/specs/session-service/spec.md`（`0.8.0 -> 0.9.0`）
- Affected language implementations & specs: `typescript/`、`python/`、`rust/`（同步升版 `0.9.0`，保持各自 6 层无环 DAG 与语言惯例，零新增第三方依赖）
- Affected docs & checks: 根 `README.md`、`CHANGELOG.md`、`docs/manual/`、`docs/release.md`、`docs/implementation-matrix.md`、`scripts/check-release.py`、各模块目录 `README.md`
