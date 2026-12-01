# Design: v0.9.0 独立 Agent Skills 解析器、卷级 CAS 技能库、统一 `resolveSpawn`、保 KV Cache `load_skill`、统一 `read_artifact` 与结构化实现指纹

## 1. 架构目标与边界

`v0.9.0` 在保持三语言 6 层无环 DAG 分层与零新增外部依赖约束的前提下，确立清晰的**“发现 → 选择 → 注册 → 快照冻结 → 渐进披露 → 自封顶分页”**全链路契约，统一对话出生参数、消除 `read_artifact` 二次超限与坐标漂移，并收缩实现指纹至纯结构不变量：

```
  [宿主应用层 / Host App]
       │
       │ 1. 独立调用 discoverSkills(roots, opts) / parseSkillDir / parseSkillMarkdown
       │    (纯磁盘/文本解析，按 agentskills.io 规范输出 DiscoveredSkill[] + diagnostics)
       ▼
  [宿主按业务过滤、改写、合并内联技能 -> SkillDefinition[]]
       │
       │ 2. 注入 AgentServerOptions.skills 或热更新 server.updateSurface({ skills })
       │    (剥离 rootDir/skillDir/filePath，校验 SKILL_ID 与 Profile.knowledge 选择器)
       ▼
  [HostSurfaceSnapshot.skills (不可变版本化，纳入 canonicalSurfaceDescriptor)]
       │
       ├── createSession() / conversations.create() / conversation_spawn / updateSurface({ refreshOpenSessionSkills: true })
       │     ├─ 无锁写入去重正文至 <dataDir>/.skill-blobs/<sha256>.md (lstat 防符号链接 + O_EXCL tmp + fsync + atomic rename)
       │     └─ 落盘轻量 <session>/skills.json (version: 2, 元数据 + sha256 指针；零技能时不写文件)
       │
       └── Conversation 执行期（Turn Start 同步锁定 pinnedSkillSnapshot，严格零外部磁盘访问）
             ├─ Prefix 固定技能: activeBinding.loadedSkills -> Layer 3 System Prompt (稳定命中 KV Cache)
             ├─ 运行中按需加载: load_skill({ id }) -> role:'tool' 尾部回执 (<= 32 KiB 一次内联 / > 32 KiB p1. 产物预览，0% KV Cache 失效)
             └─ 终态自封顶分页: read_artifact({ artifactRef, offset?, limit? }) -> encodeArtifactPage 二分封顶 <= 8192 UTF-8 JSON 字节，零二次截断
```

---

## 2. 独立 Agent Skills 磁盘发现与解析器（遵循 `agentskills.io/specification`）

### 2.1 三大纯独立同步原语（不依赖 `AgentServer`，零新增第三方依赖）

1. **`parseSkillMarkdown(raw, options?)` / `parse_skill_markdown`**：
   - 纯字符串解析（无文件系统 I/O），返回 `{ skill: ParsedSkill | null, diagnostics: SkillDiscoveryDiagnostic[] }`（**永不对损坏的 YAML/frontmatter 抛出异常**，全部通过 `diagnostics` 结构化报告）。
   - **解析规范**：
     - 剥离可选 UTF-8 BOM（`\uFEFF`），归一化 `\r\n` / `\r` 为 `\n`。
     - 首行必须为 `---`（允许尾部空白），其后须出现顶层闭合分隔行 `---` 或 `...`（兼容 EOF 无尾换行）；**位于 YAML 块标量（`|`/`>`）缩进体内的 `---` 行绝不可提前截断 frontmatter**。
     - **零依赖 YAML frontmatter 子集解析器**：
       - 忽略空行与 `#` 注释行；
       - 顶层 `key: value` 标量仅按首个 `:` 切分（天然兼容真实技能中未加引号且含冒号的 `description: Use this skill when: ...`）；
       - 支持单引号 `'...'`（`''` 转义）、双引号 `"..."`（标准 JSON/YAML 转义）及多行块标量 `|`、`|-`、`|+`、`>`、`>-`、`>+`；
       - `metadata:` 一级缩进键值映射及内联 `{ k: v }` 流式映射，所有值须为标量字符串（若遇嵌套映射/数组等非标量值，发出 `invalid-metadata` 诊断，绝不隐式转成 `[object Object]`）；
       - `allowed-tools:` 支持空格分隔字符串（**采用括号深度感知切分**，例如 `Bash(git status) Read` 保留为 `["Bash(git status)", "Read"]`，绝不把括号内空格拆碎）及 YAML 列表形式；`allowed-tools` 严格为宿主参考元数据，**SDK 运行时永不据其自动授予工具权限**。
     - 闭合分隔线后的 Markdown 正文执行 `.trim()` 作为 `body`。
   - **字段校验（对齐 `https://agentskills.io/specification` 与零外部 crate 约束）**：
     - `name`：1–64 字符，Unicode 小写字母（TS `/\p{Ll}/u`、Python `str.islower()`、Rust `char::is_lowercase()`，不引入外部 NFKC crate）/ ASCII 数字与单个连字符 `-`，禁止首尾 `-` 及连续 `--`；若含非 ASCII 字符额外记录 `warning` `non-ascii-skill-name`（提示 Solaris `SKILL_ID` 为纯 ASCII）；目录解析时核对 `name === basename(dirPath)`。
     - `description`：必填非空（trim 后 1–1024 字符）。**在 `lenient` 与 `strict` 模式下，缺失或空白 `description` 均记录 `severity: 'error'` 且返回 `skill: null`**。
     - `body`：在 `parseSkillMarkdown` 中允许空字符串并附 `empty-skill-body` 诊断（`strict` 下为 `error` 返回 `skill: null`；`discoverSkills` 在两档下均要求 `body.trim().length > 0`，空白正文记 `error` `empty-skill-body` 并跳过，确保 `SkillDefinition` 非空正文契约一致）。
     - `license`：可选字符串；`compatibility`：可选 1–500 字符；`metadata`：可选 `Record<string, string>`；`allowed-tools`：可选 `string[]`。
     - 校验档位：`validation: 'lenient'`（默认：`name` 与父目录不符、`name` 字符集/超长、`description > 1024`、`compatibility` 超限或未知顶层键记 `warning` 并继续加载；缺失 `name` 在目录解析中回退父目录名并告警）与 `validation: 'strict'`（任一规范违例含未知顶层键均记 `error` 并返回 `skill: null`）。

2. **`parseSkillDir(dirPath, options?)` / `parse_skill_dir`**：
   - 返回 `{ skill: DiscoveredSkill | null, diagnostics: SkillDiscoveryDiagnostic[] }`。
   - **异常 vs 诊断边界**：若 `dirPath` 本身不存在、不是目录或为符号链接，抛出 `ServiceError('invalid-skill', 400)`；若 `dirPath` 存在为真实目录但缺少精确文件名为 `"SKILL.md"` 的普通非符号链接文件（在大小写不敏感文件系统如 macOS APFS/Windows NTFS 上通过目录项实际名称核对精确 `"SKILL.md"`）或 `SKILL.md` 为符号链接/解析失败，返回 `{ skill: null, diagnostics }`（含 `unreadable-file` / `symlink-skipped` / frontmatter 错误）。
   - **资源清单枚举（零预读文件内容）**：扫描 `dirPath` 下除 `SKILL.md` 外的非符号链接普通文件，跳过忽略目录（`.git`、`node_modules`、`__pycache__`、`.venv`、`target`），按相对 POSIX 路径码点序排序，默认上限 `maxResourcesPerSkill = 128`（超限时置 `resourcesTruncated: true`），归类 `scripts/*` → `'script'`、`references/*` → `'reference'`、`assets/*` → `'asset'`、其余 → `'other'`。
   - 计算 `sha256 = sha256(utf8(body))`（64 位小写 hex）；输出 `DiscoveredSkill`（含宿主私用 `rootDir`、`skillDir`、`filePath`）。

3. **`discoverSkills(roots, options?)` / `discover_skills`**：
   - 接受单个根目录路径或有序根目录列表，返回 `{ skills: DiscoveredSkill[], diagnostics: SkillDiscoveryDiagnostic[] }`。
   - 参数预检：若传入非法 `options.idPrefix`（规范化不得带首尾 `/` 且必须为合法 `SKILL_ID`），立即抛出 `ServiceError('invalid-skill-id', 400)`；若 `roots` 中某路径不存在，记录 `warning` `root-not-found` 并继续扫描其余根目录（适配 `[projectSkillsDir, userSkillsDir]` 惯例）。
   - 安全与有界递归：每层目录项按 UTF-8 码点序排序；严禁跟随任何符号链接（跳过并记 `symlink-skipped` warning）；根目录自身含 `SKILL.md` 记 `root-skill-ignored` 并跳过；子目录一旦直接包含精确 `"SKILL.md"` 即调用 `parseSkillDir` 并**停止向其内部继续发现嵌套技能**；受 `maxDepth`（默认 `6`）与 `maxDirectories`（默认 `2000`）约束（触顶记 `scan-limit-reached` warning）。
   - ID 生成：`idStrategy: 'relative-path' | 'name'`（默认 `'relative-path'`）+ 可选 `idPrefix`；拼接后的最终 `id` 须满足 ASCII `SKILL_ID`（`<= 8` 段、`<= 128` UTF-8 字节），不合法时记 `error` `invalid-skill-id` 并跳过该技能。
   - 冲突策略：`onDuplicate: 'first-wins' | 'last-wins' | 'error'`（默认 `'first-wins'`，记录 `duplicate-skill-id` 诊断）。

---

## 3. 统一 `SKILL_ID` / `SKILL_PATTERN`、`HostSurface.skills` 与卷级 CAS 存储

### 3.1 统一标识符与通配模式

- **`SKILL_ID`（纯 ASCII 安全命名空间路径）**：
  - 非空字符串，UTF-8 字节数 `1..=128`，按 `/` 分割 `1..=8` 段；
  - 每段严格匹配 `^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$`，禁止 `.`、`..`、首尾 `/`、`//`、`\`、`*`、控制字符与 `\0`。
- **`SKILL_PATTERN`**（用于 `Profile.knowledge.allowedSkills`）：
  - `'*'`；或不含 `*` 的合法 `SKILL_ID`；或恰含一个末尾 `*`（前缀 `p = pattern.slice(0, -1)` 长度 `1..=128`，若 `p.endsWith('/')` 则 `p.slice(0, -1)` 须为合法 `SKILL_ID`，否则 `p` 本身须为合法 `SKILL_ID`，如 `'domain/*'` 与 `'domain-*'`）。非法模式在装配/热更期一律报 `400 invalid-profile`。

### 3.2 `SkillDefinition`、`HostSurface.skills` 与 `Profile.knowledge`

- **`SkillDefinition`**：`{ id, name?, description, whenToUse?, body, license?, compatibility?, metadata?, allowedTools?, resources? }`。
  - 直接接受 `DiscoveredSkill`，规范化时**静默剥离已知宿主私用路径字段**（`rootDir`、`skillDir`、`filePath`、`sha256`、`resourcesTruncated`），绝不进入 `HostSurfaceSnapshot` 或任何持久化文件。
  - 校验：`id` 合法且唯一（否则 `400 invalid-skill`）；`description` 非空去空白；`body` 非空且 UTF-8 `<= 2 MiB`（`MAX_SKILL_BODY_BYTES`）；每项 `resource.path` 为安全相对 POSIX 路径。
- **`HostSurfaceSnapshot.skills` 与等价性**：
  - `canonicalSurfaceDescriptor` MUST 纳入按 `id` 排序的全部 `skills` 条目（含 `id`、`name`、`description`、`whenToUse`、`sha256`、`bytes`、`license`、`compatibility`、`metadata`、`allowedTools`、`resources`），保证仅修改技能正文（同 `id` 新 `sha256`）即可触发 `changed: true` 并递增 `generation`。
  - 提供只读查询 `server.listSkills(filter?: { prefix?: string })`（返回按 `id` 码点序排列的 `SkillSummary[]`，不含 `body` 与宿主路径）。
- **`Profile.knowledge`（纯声明式选择器）**：
  - `{ staticText?, defaultSkills?, allowedSkills?, disclosure?: 'auto' | 'inline' | 'search_only' (默认 'auto'), catalogBudgetTokens?: number | null (默认 2048) }`。
  - 拒绝已废弃旧键 `skillsDirectory`、`onDemandSkills`、`discoverableSkills`（`400 invalid-profile`）。
  - `defaultSkills` 与精确 `allowedSkills`（不含 `*`）须全部存在于 `server.skills`（否则 `400 skill-not-registered`）；通配模式允许匹配 0 项。
  - Profile 有效允许技能集 = `defaultSkills ∪ { s.id ∈ server.skills | matchesAny(s.id, allowedSkills) }`（按 `id` 码点序）。

### 3.3 卷级无锁 CAS Blob 仓库、轻量 `skills.json` v2 与并发刷新不变量

- **存储路径与布局防冲突**：
  - 卷级共享 Blob 目录固定为 `<dataDir>/.skill-blobs/<sha256>.md`（点号前缀，自动被 `listSessions()` 与 `detectLayoutMismatch()` 跳过）。
  - **`storage` 配置防线（TS/Python/Rust 三语言同步校验）**：
    1. 拒绝 `storage.sessionsDir` 首段等于 `.skill-blobs`（大小写不敏感，如 `'.skill-blobs'` 或 `'.skill-blobs/sub'`）→ `400 invalid-server-config`；
    2. 拒绝 `storage.lockFile` 与 `.skill-blobs` 及其 SQLite sidecar（`-journal`/`-wal`/`-shm`）大小写不敏感冲突（覆盖 `volume` 与 `session` 两种锁粒度）→ `400 invalid-server-config`。
- **无锁幂等 CAS 写入与安全读取**：
  1. 计算 `digest = sha256(utf8(body))`（64 位小写 hex），目标 `<dataDir>/.skill-blobs/<digest>.md`；
  2. 快路径命中检查 MUST 使用 **`lstat` / `symlink_metadata`**（绝不跟随符号链接！若目标为符号链接或非普通文件立即报 `503 storage-failed`）；若为普通文件且 `size === utf8Bytes.length` 则直接跳过写入（0 字节写放大）；
  3. 写入路径：`O_CREAT | O_EXCL | O_WRONLY` 创建 `.tmp-<digest>-<newRef()>` → 写全字节 → `fsync` → 关闭 → 原子 `rename`（Windows 并发重名且目标 `lstat` 尺寸匹配时清理 tmp 视为成功）→ 尽力 `fsync` 父目录；
  4. **不可变共享生命周期**：`deleteSession()` 与 Phase-1 回滚**绝不删除** `.skill-blobs/` 中的共享 Blob（允许良性不可达 Blob 驻留，避免误伤并发进程或其他会话）。
- **轻量 `skills.json`（`version: 2`）与完整性**：
  - 仅包含当前会话可达 Profile（创建时从 `rootProfileId` 沿 `delegation.allowedProfiles` BFS）的 `{ version: 2, skills: { id: { name, description, whenToUse?, sha256, bytes, license?, compatibility?, metadata?, allowedTools?, resources? } }, profiles: { profileId: { defaultSkills, allowedSkillIds, disclosure, catalogBudgetTokens } } }`。
  - 若初始可达 Profile 均无任何技能且创建未显式指定技能，**不写入 `skills.json`**（0 字节落盘）。
  - **损坏拒绝**：冷打开或读取 `skills.json` 遇非法 JSON、非 `version: 2` 或读写损坏时，三语言 MUST 一律报 **`503 corrupt-session`**（彻底禁止静默吞错返回空快照）；按 `sha256` 读取 `.skill-blobs/<sha256>.md` 时核验非符号链接且 `sha256(bytes) === entry.sha256`，缺失或失配报 **`503 corrupt-session`**。
  - **按需增量物化（覆盖 `conversations.create` 与热增 `allowedProfiles` 的 `conversation_spawn`）**：当任一入口创建的新对话引用了尚未出现在 `skills.json.profiles` 中的 `profileKey` 时，在同一 `commitMutex` 内按当前 `HostSurfaceSnapshot` 补写缺失 Blob 并原子创建或替换 `skills.json`；冷开/恢复严禁重扫 `HostSurface.skills` 补全缺失快照。
  - **`forkSession`**：仅复制源会话轻量 `skills.json`（若存在）至目标会话路径，零拷贝共享 `<dataDir>/.skill-blobs/`。
- **轮次级 `pinnedSkillSnapshot` 与两阶段原子刷新**：
  - **Turn-Start 锁定**：三语言 `TurnDriver` 必须在轮次接纳（Turn Start）及 `resumeRecoveredPendingInteractions` 时，与 `pinnedCoreSurface` 同步捕获不可变 **`pinnedSkillSnapshot`** 贯穿全轮（轮次结束释放），防止轮内 `updateSurface({ refreshOpenSessionSkills: true })` 篡改 Layer 3 破坏 KV Cache！
  - **`updateSurface({ refreshOpenSessionSkills: true })` 全分支增量防线**：
    - Phase 1：对每个已打开且非孤儿（根 Profile 仍存在）会话，扫描**全部分支**（当前活动分支 + 历史安全点可达分支的 `conversation:*` 的 `activeBinding.loadedSkills` 以及任意已排队 `PendingDirective` 中的技能覆盖项），采用 **`prev -> candidate` 增量规则**：若某引用技能在原 `skills.json` 中有效但在候选快照中消失或不再允许，整次 `updateSurface` 以 **`409 skill-in-use`** 原子拒绝（已冷开漂移的既有坏引用不会死锁无关更新）；否则先将新 Blob 无锁落盘至 `.skill-blobs/`，再为全部已打开会话预写 `.skills-<ref>.tmp` + `fsync`（空清单亦写空 v2 清单覆盖旧文件）；任一失败清理临时文件并中止发布。
    - Phase 2：发布新 `HostSurfaceSnapshot`，在各会话 `commitMutex` 下原子 `rename` 并替换会话内存 `skillSnapshot`（单会话 `rename` 失败记入 `skillRefreshFailures`；在途轮次继续持用其 `pinnedSkillSnapshot` 直至轮次结束）。

---

## 4. 统一子对话派生解析（`resolveSpawn`）、对称出生入口与 `ActiveBinding` 统一

### 4.1 彻底移除 `resolveSpawnMetadata`，引入 `resolveSpawn`

- 不保留 `resolveSpawnMetadata` 兼容别名；传入该已移除键时在 `createAgentServer` 装配期明确以配置错误拒绝。
- **`SpawnResolveContext`（只读快照）**：`{ sessionId, parentConversationId, parentProfileId, parentMetadata?, parentPinnedSkills, parentInstructionPreset, childConversationId, profileId, requestedSkills?, signal }`。
- **`SpawnResolution`（`null` / `undefined` 语义严格区分）**：
  - 钩子顶层返回 `null` / `None` / `undefined`：**全部沿用默认规则**（继承 `parentMetadata`、采用 Phase-2 实时计算的基础固定技能、不设 `instructionPreset`、无 `initialTasks`）。
  - 返回结构化对象时：
    - `metadata`：省略（Rust `MetadataOverride::Inherit` / Python 键缺席）→ 继承 `parentMetadata`；显式 `null`（Rust `MetadataOverride::Clear` / Python `{"metadata": None}`）→ 清空元数据；对象 → 校验 `<= 16 KiB` 绑定；
    - `skills`：省略 → 沿用基础固定技能；数组 → 宿主权威替换（元素须为合法 `SKILL_ID` 且属于实时 `childAllowedSkillsInSnapshot`，允许 `[]` 清空 `defaultSkills`，非法报 `400 skill-not-allowed`）；
    - `instructionPreset`：省略或 `null` → 不设预设；字符串 → 须存在于实时 `childProfile.instructionPresets`（否则 `400 invalid-instruction-preset`）；
    - `initialTasks`：非空时须 `childProfile.taskBoard` 已启用且合法（否则 `400 invalid-input`）。
  - 钩子返回非对象或字段类型非法时，以 **`400 invalid-spawn-resolution`** 优雅结束该次 `conversation_spawn` 调用并释放预留槽位，绝不导致主循环崩溃。

### 4.2 两阶段短锁协议、Phase-2 实时复核与取消竞态

1. **Phase 1（持有 `commitMutex`）**：
   - 校验拓扑深度、`allowedProfiles`、`maxActiveChildren`（计入 `pendingSpawnCountsByParent`）与 `childConversationId` 唯一性；
   - 校验模型传入的可选 `skills?: string[]`（允许 `[]` 作为合法无操作；上限 64 项，每项为非空合法 `SKILL_ID`，全部须 `∈ parentVisibleSkills ∩ childAllowedSkillsInSnapshot`，否则早于 `resolveSpawn` 以 `400 skill-not-allowed` 拒绝；`metadata` 仍严禁出现在 `conversation_spawn` Schema 中）；
   - 在锁内登记 `pendingSpawnIds`、`pendingSpawnCountsByParent` 与 `pendingSpawnProfiles`，构造只读 `SpawnResolveContext`，释放 `commitMutex`。
2. **锁外异步调用（支持取消竞态与锁外安全 `updateSurface`）**：
   - 若配置 `resolveSpawn`，**必须将 `resolveSpawn(ctx)` 与调用/批次/会话取消信号竞态**（三语言一致，防止宿主忽略 `signal` 导致 `cancel()`/`close()` 永久挂起），并在 `finally` 中**重新持有 `commitMutex` 原子释放预留**。
   - 因为 `resolveSpawn` 运行在 `commitMutex` 之外，宿主在 `resolveSpawn` 回调内调用 `server.updateSurface({ skills, refreshOpenSessionSkills: true })` 不会触发 `409 reentrant-surface-update` 死锁（同时 `pendingSpawnProfiles` 保护目标 `childProfile` 不被并发删除）。
3. **Phase 2（重新持有 `commitMutex`，杜绝 Phase-1/2 TOCTOU）**：
   - 复核会话未关闭、父对话未关闭、`childProfile` 仍存在，且（含兄弟预留槽位在内）满足并发上限；
   - 若 `childProfile` 尚未物化在会话 `skills.json.profiles` 中（如热更新新增的 `allowedProfiles`），先增量物化至 `.skill-blobs/` 与 `skills.json`；
   - **基于实时 `HostSurfaceSnapshot` 与实时 `skills.json` 重新计算基础固定技能** `baseSkills = dedup(childDefaultSkills + (inheritSkills === 'intersect' ? parentPinnedSkills ∩ childAllowedSkills : []) + (requestedSkills ?? []))`，并对 `requestedSkills` 与最终选定的 `loadedSkills`（无论来自 `resolution.skills` 还是重算后的 `baseSkills`）执行实时 `childAllowedSkillsInSnapshot` 复核（防止锁外期间 `updateSurface({ refreshOpenSessionSkills: true })` 移除技能造成陈旧持久化）；
   - 原子落盘子对话 `ConversationRecord`（含 `activeBinding.loadedSkills`、`activeBinding.instructionPreset`、`metadata`、`toolPool` 与 `initialTasks`；若首次引入新 `profileKey` 同批同步更新 `BINDING_KEY`），释放预留，随后派发首轮输入。

### 4.3 对称出生入口与三语言统一的 `ActiveBinding`

- **三个出生入口完全对称**：`createSession`、`conversations.create` 均支持可选 `skills?: string[]` 与 `instructionPreset?: string`；`conversation_spawn` 支持可选 `skills?: string[]`（与各语言既有提示参数衔接，且 `resolveSpawn.instructionPreset` 权威优先）。
- **规范 `ActiveBinding` 键名（`SESSION_SCHEMA_VERSION = 6` 统一）**：
  - **`loadedSkills: string[]`**（TS 由 `skills` 迁移为 `loadedSkills`，三语言统一！且作为 Layer 3 固定技能的**唯一事实源**，渲染期不再隐式拼接 `profile.knowledge.defaultSkills`）；
  - **`instructionPreset?: string`**（TS 由 `instructionsPreset` 迁移为 `instructionPreset`，Python/Rust 新增持久化键名并**彻底停止在出生时把 `profile.instructions` 正文拷贝进 `activeBinding.instructions`**！）；
  - **`settlePreset?: string`**。
- **Layer 2 指令解析与 `Directive({ type: 'instructions' })`**：
  - 提示词装配时按序解析：`activeBinding.instructionPreset` → 实时查 `profile.instructionPresets[key]`；否则若存在显式自定义 `activeBinding.instructions`（仅 Python/Rust 若保留自定义文本指令）→ 取之；否则实时取 `profile.instructions`。如此热更新 `profile.instructions` 或预设正文立即对既有对话下一轮生效！
  - `Directive({ type: 'instructions', preset: string | null })` 在三语言统一支持：`preset: string` 校验存在（否则 `400 invalid-instruction-preset`）并设 `instructionPreset`（同时清空任何自定义 `instructions`）；`preset: null` 清空 `instructionPreset`（及自定义 `instructions`）回归 `profile.instructions`。
  - `Directive({ type: 'skills', skills })` 在三语言统一校验合法 `SKILL_ID` 且属于当前 Profile 允许集与会话快照（否则 **`400 skill-not-allowed`**），精确替换 `activeBinding.loadedSkills`（允许 `[]` 清空）。

---

## 5. 保 KV Cache `load_skill({ id })`、非静默渐进披露与统一终态自封顶 `read_artifact`

### 5.1 严格隔离 Prefix Skills 与 Runtime `load_skill({ id })`

- **Prefix Skills（`activeBinding.loadedSkills`）**：渲染于 System Prompt Layer 3（`<skill id="...">...</skill>`），全对话稳定命中 Prefix KV Cache。
- **Runtime On-Demand `load_skill({ id })`**：
  - Schema 三语言统一：`{ type: "object", properties: { id: { type: "string" } }, required: ["id"], additionalProperties: false }`。
  - **绝对禁止修改 `activeBinding.loadedSkills` 或触发 Layer 3 变更**！
  - 权限校验：非法 `SKILL_ID` 报 `400 invalid-arguments`；不在当前 Profile 的会话冻结允许集内报 **`404 skill-not-found`**（不泄漏其他技能存在性）。若模型在 `load_skill` 挂载期间请求了已固定在 `activeBinding.loadedSkills` 的技能（其必属于允许集），幂等成功返回尾部回执。
  - **内联模式（最终序列化 JSON `<= SKILL_INLINE_RECEIPT_BYTES = 32,768` UTF-8 字节）**：
    - 规范 JSON 回执形状（三语言一致）：
      ```json
      {
        "id": "domain/jvm",
        "name": "jvm",
        "description": "...",
        "compatibility": "...",
        "resources": ["references/gadgets.md", "scripts/check.py"],
        "content": "<markdown body>"
      }
      ```
      （`compatibility` 与 `resources` 仅在非空时输出，严禁包含任何宿主磁盘路径）。
    - `call.evidence` 经 `storeEvidence(receiptObj, artifactsDir)` 持久化为合法 JSON（超过 `INLINE_EVIDENCE_BYTES` 时自动外置为 `<digest>.json`，保证 `toolFact`/`toolValue` 永不因非 JSON 崩溃）。
    - **TypeScript 调度器防损坏不变量**：`load_skill` 等 `nonAckRefs` 内置工具**绝不**写入 `call.schedule.content` 且不作为 `forceSerial` 屏障，保证 `parseCallSchedule` / `scheduleProjection.boundedResult`（8 KiB 上限）永远不会误判 `503 corrupt-session`！
  - **溢出模式（最终序列化 JSON `> 32,768` UTF-8 字节）**：
    1. 将**原始未二次 JSON 编码的 UTF-8 技能 `body`** 经统一 `addressDisplay` 持久化至 `<artifactsDir>/<bodySha256>.json`，并挂接标准 `call.continuation = { p1, kind: "projection", digest: bodySha256, bytes: bodyUtf8Bytes }`（确保 TS `admitSystemBuiltin`、Python 与 Rust 均将 `continuation` 持久化至 `call:<callRef>`）。
    2. 构造有界 JSON 预览对象（整体序列化后 **严格 `<= MODEL_OUTPUT_BYTES = 8192` UTF-8 字节**），其中 `preview` 精确切在 `body` 的 UTF-8 码点边界 `[0..previewUtf8Bytes]`（若固定元数据与 `resources` 导致剩余预览预算 `< 512` 字节，自动截断 `resources` 为可容纳前缀并标记 `resourcesTruncated: true`，确保溢出回执在任何情况下严格 `<= 8192` 字节）：
       ```json
       {
         "id": "domain/huge",
         "name": "huge",
         "description": "...",
         "compatibility": "...",
         "resources": ["..."],
         "truncated": true,
         "artifactRef": "p1.<64-hex>",
         "totalBytes": 48000,
         "nextOffset": 6812,
         "preview": "<exact UTF-8 prefix bytes 0..6812>",
         "hint": "Call read_artifact({\"artifactRef\":\"p1.<64-hex>\",\"offset\":6812,\"limit\":8192}) to read the rest."
       }
       ```
    3. `call.evidence` 仅存 `{ value: previewObj }`（合法 JSON 且 `<= 8192` 字节，绝不把原始 Markdown 塞进 `call.evidence.artifactRef`）。模型按 `offset: nextOffset` 调用 `read_artifact` 即可逐页无重叠、无缺口、逐字节拼出完整 `body`。

### 5.2 非静默两阶段渐进披露与 `search_skills({ query, prefix?, limit? })`

- **按需目录集**：`onDemandEntries` = 当前会话冻结快照（Turn Start 锁定的 `pinnedSkillSnapshot`）中属于 `profileAllowedSkills` 且**不在 `activeBinding.loadedSkills` 中**的技能，按 `id` ASCII 码点序排序。为空时不注入 `<available_skills>` 且不挂载 `load_skill` / `search_skills`。
- **两档判定**（默认 `catalogBudgetTokens = 2048`，`null` 表示不限；Token 估算 `ceil(utf8Bytes(inlineText) / 3)`）：
  1. **内联模式**（`disclosure === 'inline'`，或 `disclosure === 'auto'` 且 `catalogBudgetTokens === null || estimatedTokens <= catalogBudgetTokens`）：Layer 3 注入完整 `<available_skills>`（无 `whenToUse` 时省略 `(when: ...)`），挂载 `load_skill`（不挂载 `search_skills`）。
  2. **搜索模式**（`disclosure === 'search_only'`，或 `disclosure === 'auto'` 且超预算）：**严禁静默截断**，输出含 `total="N"` 与顶层 `/` 命名空间计数（无 `/` 归入 `(root)`）的 `<available_skills mode="search" total="N">` 摘要，并**从首轮起恒定同时挂载 `search_skills` 与 `load_skill`**（出站 `tools` 前缀跨轮恒定、跨重启无状态）。
- **`search_skills` 统一规范**：
  - 参数 `{ query: string (必填非空去空白，允许 "*"; 空白报 400 invalid-arguments), prefix?: string (拒绝首 "/"、".."、"\\"、"\0"), limit?: integer (默认 16，>= 1，> 50 限幅至 50；< 1 或非整数/bool 报 400 invalid-arguments) }`。
  - 搜索范围固定为 `onDemandEntries`（与摘要 `total="N"` 一致，排除已固定技能）；按 `(score DESC, id ASC)` 排序返回 `{ query, prefix?, totalMatched, matches: [{ id, name, description, whenToUse? }] }`。

### 5.3 统一终态自封顶 `read_artifact` 与全链路续读架构（杜绝二次超限）

为彻底消除“领域工具或技能超限由 `read_artifact` 续读，而 `read_artifact` 续读本身又超限、坐标错位或触发递归截断”的隐患，三语言在 `v0.9.0` 全面统一 `read_artifact` 与截断续读管道：

1. **统一参数与防打回限幅**（三语言同步移除旧 `callRef` 参数）：
   - Schema：`{ artifactRef: string (required), offset?: integer (default 0, >= 0), limit?: integer (default 8192, >= 1, > 8192 自动限幅至 8192) }`。
   - `artifactRef` 支持 `^p1\.[0-9a-f]{64}$`（生产者作用域续读句柄）与 `^[0-9a-f]{64}$`（内容寻址产物哈希）。缺失/非字符串 `artifactRef`、非法 `offset`（`< 0` / `> totalBytes` / 非整数 / `bool`）或非法 `limit`（`< 1` / 非整数 / `bool`）报 `400 invalid-arguments`；不可达或不存在的引用报 `404 artifact-not-found`（磁盘文件缺失或 SHA-256 损坏报 `503 artifact-unavailable`）。
2. **终态自封顶二分编码器 `encodeArtifactPage(data, artifactRef, offset, effectiveLimit, maxJsonBytes=8192)`**：
   - 返回统一 JSON 结构：`{ artifactRef, text, nextOffset, totalBytes, done }`。
   - **UTF-8 边界与严格推进**：`offset` 落于多字节字符内部时向前对齐至下一完整码点起点（`alignStart`）；`start === totalBytes` 返回 `{ artifactRef, text: "", nextOffset: totalBytes, totalBytes, done: true }`；当 `start < totalBytes` 且 `limit ∈ {1, 2, 3}` 小于起点处单个多字节字符宽度导致 `alignEnd === start` 时，自动将 `maxEnd` 推进至该完整单字符末尾（1–4 字节，仍受 `maxJsonBytes = 8192` 约束），保证**任意合法 `limit >= 1` 的非 EOF 页均严格推进至少 1 个完整 UTF-8 码点，永不零推进死循环**！
   - **真实 JSON 字节硬封顶**：在合法 UTF-8 码点边界上二分收敛，以**最终序列化 JSON 字符串的真实 UTF-8 字节数**（含字段名、`artifactRef`、`nextOffset`/`totalBytes` 数字宽度、引号与全部 `\n`/`\"`/`\\`/`\u00xx` 转义膨胀）严格满足 **`<= 8192` 字节**！
   - **终态旁路不变量**：`read_artifact` 成功页**绝对绕过**通用回执截断管线，**绝不二次截断、绝不生成二次产物文件、绝不挂接 `continuation`、绝不发出嵌套 `read_artifact` 提示**，其 `call.evidence` 直接内联存储 `{ value: page }`（恒 `<= 8192` 字节）。
3. **截断数据源 100% 同源（领域工具 `toModel` / `toModelParts` + `load_skill > 32 KiB`）**：
   - 三语言统一通用领域工具内联回执上限为 **`MODEL_OUTPUT_BYTES = 8192` UTF-8 字节**（`toModelParts` 多文本段统一以 `"\n"` 拼接并在超限时同样经 `addressDisplay` 落盘、保留全部 `image` 块并附 `continuation`）。
   - 超限时统一经 `addressDisplay` 落盘原始未二次 JSON 编码的展示 UTF-8 字节并记录标准 `CallContinuation = { p1, kind: "evidence" | "projection", digest, bytes }`（`p1 = "p1." + sha256("p1\0" + sessionId + "\0" + callRef + "\0" + kind)`），预览精确切在 UTF-8 码点边界 `previewUtf8Bytes` 并提示 `read_artifact({"artifactRef":"<p1>","offset":<previewUtf8Bytes>,"limit":8192})`。
4. **`forkSession` 与跨对话 `p1.` 交接一致性**：
   - `p1.` 查找 MUST 按 `call.continuation.p1` 存储字面值精确匹配，**严禁**按当前 `sessionId` 重算 `producerRef`（确保 `forkSession` 换新 `sessionId` 后历史 `p1.` 续读 100% 有效）。
   - 三语言 `forkSession`（含修复 Python `storage/fork.py`）MUST 将所有分支可达调用的 `continuation.digest + ".json"` 纳入 **`required_artifacts`**（缺失报 `503 artifact-unavailable`）。
   - Python `send.py`、Rust `send.rs` 与 Rust `events.rs` 同步补齐 `call.continuation.p1` / `continuation.digest` 授权与解析（拒绝裸 UUID 报 `400 invalid-input`，纳入已出证据的 `backgrounded` 生产者）。
5. **统一 `read_artifact` 同源挂载谓词**：
   - 三语言统一条件：`hasActiveDomainTools || hasDeferredPool || hasSearchTools || canComm || hasLoadSkill || hasCompactedHistory || hasInboxArtifacts || hasOwnPersistedArtifacts`（保证仅挂载 `load_skill`、经 `postEvent` 收到交接产物、或上一轮溢出后 `load_skill` 被热移除的对话均能稳定调用 `read_artifact`）。

---

## 6. 结构化 `implementation_hash`（Descriptor v6）与 `SESSION_SCHEMA_VERSION = 6`

### 6.1 实现指纹精确收缩（Descriptor `version: 6`）与活动分支对账

- **种子集合（三语言完全统一，消除 `rewind` + `spawn` 与模型切回 `M1 -> M2 -> M1` 误报 `409`）**：
  - `seedProfileIds` 恒为 **`{ rootProfileId } ∪ { 当前活动分支可见对话的 profileKey }`**（含活动分支已关闭对话；不扫描被 `rewind` 切出的冷冻分支）。
  - `boundModels` 恒为 **`{ p.models.default | p ∈ seedProfiles } ∪ { 当前活动分支对话的 activeBinding.model }`**（**不含**尚未生效的已排队 `PendingDirective` 模型——排队指令模型由 `referentialIntegrityOk` 与 `updateSurface` `409 model-in-use` 守卫，防止取消/回收排队输入造成 `BINDING_KEY` 假漂移），每项映射至其 `modelBindingHash`（彻底堵住改 `models.allowed` 中已绑定模型 provider 协议/endpoint 漏检漂移，同时新增未使用模型仍 0% 变更哈希！）。
  - **原子 `BINDING_KEY` 同步维护**：
    1. `conversations.create` / `conversation_spawn` 首次引入活动分支未见 `profileKey` 时，同批更新 `BINDING_KEY`；
    2. 任意原子提交变更了任一对话的 `activeBinding.model`（含立即 `Directive`、`BoundaryCommit` 与 `followUp` 消费）且重算后的 `nextHash !== currentAvailableHash` 时，同批更新 `BINDING_KEY` 与内存 `currentAvailableHash`（对称覆盖 `M1 -> M2` 与切回 `M2 -> M1`）；
    3. `rewind(pointId)`（修复 TS `timeline.ts` 与 Python/Rust 对齐）：先核验目标分支全部 Profile、绑定模型与预设在当前 `HostSurface` 上结构/引用有效，再在 `rewind` 提交批次同步对账更新 `BINDING_KEY` 与内存 `currentAvailableHash`（若目标分支已发生离线结构漂移，拒绝静默标记 `compatible: true`）。
- **纳入哈希的结构字段**：
  - `version: 6`、`rootProfileId`、`missingProfiles`、`boundModels`（`modelKey -> modelBindingHash`）；
  - 每个 `seedProfile`（按 `id` 排序）：`id`、`tools`（排序）、`deferredTools`（排序）、核心静态 `toolDefinitions`（仅结构字段：`name`、`parameters`、`kind`、`group`、`delivery`、`replay`、`idempotent`、`background`、`approvalPolicy`、`multimodal`；**剔除** `description`、`usagePrompt`）、`toolPool`、`completion`（仅 `mode`、`outputSchema`、`hasValidate`、`hasSettlePolicy`）、`retention`、`delegation`（仅 `maxDepth`、`maxActiveChildren`、`defaultRetention`、`allowCommunication`、`inheritSkills`；**剔除** 增量 `allowedProfiles`）、`toolScheduling`、`background`、`humanInteraction`（仅 `allowAskUser`、`onAskTimeout`、`onApprovalTimeout`、`approvalPolicy` 类型标签；**剔除** 软超时 `askTimeoutMs`/`approvalTimeoutMs`）、`taskBoard`。
- **明确剔除（绝不触发 `409 implementation-incompatible`）**：
  - `workspaceInstructions`、`profile.instructions`、`profile.instructionPresets`、`profile.knowledge`、`profile.limits`、`profile.context`、`profile.models.allowed`（新增未使用项）、`defaultEffort`、`maxOutputTokens`、`profile.completion.settlePresets`（新增项）、`maxSettleBounces`、核心工具 `description`/`usagePrompt`、`humanInteraction` 超时毫秒、`delegation.allowedProfiles`（新增未使用项）、`server.skills` 与动态 `server.toolGroups`。

### 6.2 精确引用完整性守卫与统一错误码表

- **冷开 / 恢复 / 重绑判定**：
  - `compatible = (boundHash === availableHash) && referentialIntegrityOk`。
  - `referentialIntegrityOk` 核验当前活动分支所有对话及已排队指令：`profileKey ∈ surface.profiles`、`activeBinding.model ∈ surface.modelCatalog` 且满足 `profile.models.allowed`、非空 `activeBinding.instructionPreset ∈ profile.instructionPresets`、非空 `activeBinding.settlePreset ∈ profile.completion.settlePresets`。
  - `implementationInfo()` / `session.view().implementation` 暴露可选诊断字段（`missingProfiles`、`invalidModels`、`missingInstructionPresets`、`missingSettlePresets`），并在 `rebind()` 时分别以精确错误码拒绝。
- **三语言统一错误码规范**：
  | 场景 | 统一 HTTP / Code |
  |---|---|
  | 缺失/非法指令预设（出生、`Directive`、`resolveSpawn`、`rebind`） | `400 invalid-instruction-preset` |
  | 缺失/非法结算预设（`Directive`、`rebind`） | `400 invalid-settle-preset` |
  | 出生/`Directive(skills)`/`conversation_spawn`/`resolveSpawn` 技能越权或非法 | `400 skill-not-allowed` |
  | `Profile.knowledge` 引用未注册精确技能 | `400 skill-not-registered` |
  | `load_skill` 请求不在允许集或快照的技能 | `404 skill-not-found` |
  | `resolveSpawn` 返回非法结构 | `400 invalid-spawn-resolution` |
  | `updateSurface({ refreshOpenSessionSkills: true })` 删除在用固定技能 | `409 skill-in-use` |
  | 缺失 Profile（出生、`rebind`） | `404 profile-not-found` |
  | `read_artifact` 引用不可达/不存在 | `404 artifact-not-found` |
  | 打开非 `SESSION_SCHEMA_VERSION = 6` 旧日志 | `409 session-schema-unsupported` (`{ found, supported: 6 }`) |
- **热更新预检（`updateSurface`）**：继续扫描**全分支**以保护安全点可回退性，拒绝删除任一已打开会话（全分支或排队指令）引用的 `profileKey`、`instructionPreset`、`settlePreset`（`409 surface-in-use`）或 `model`（`409 model-in-use`）。

---

## 7. 三语言分层落点与无环 DAG 约束

三语言沿用各自在 `v0.8.0` 确立的 6 层无环 DAG（`0` upward imports，`0` Tarjan SCCs），零新增第三方依赖：

| 职责 | TypeScript (`typescript/src/`) | Python (`python/src/solaris_agent/`) | Rust (`rust/src/`) |
|---|---|---|---|
| 独立 `agentskills.io` 解析与发现 | L1 `definitions/skill.ts` + L3 `surface/skillParser.ts`（`src/index.ts` 导出） | L1 `definitions/skill.py` + L3 `surface/skill_parser.py`（`__init__.py` 导出） | L1 `definitions/skill.rs` + L3 `surface/skill_parser.rs`（`lib.rs` 导出） |
| 卷级 CAS `.skill-blobs/` 与 `skills.json` v2 | L3 `surface/skills.ts` + L2 `storage/layout.ts` | L3 `surface/skills.py` + L2 `storage/layout.py` | L3 `surface/skills.rs` + L2 `storage/layout.rs` |
| `HostSurface.skills` & `listSkills()` | L3 `surface/snapshot.ts` + L6 `server/agentServer.ts` | L3 `surface/snapshot.py` + L6 `server/agent_server.py` | L3 `surface/snapshot.rs` + L6 `server/agent_server.rs` |
| `resolveSpawn`、`inheritSkills` 与 `ActiveBinding` | L5 `session/{conversation,registry,directive}.ts` + L1 `records/conversation.ts` | L5 `session/{registry,session,directive}.py` | L5 `session/{registry,directive}.rs` + L4 `runtime/host.rs` |
| 保 KV Cache `load_skill` + 统一 `read_artifact` + `pinnedSkillSnapshot` | L4 `runtime/context/{discovery,selection}.ts` + `runtime/tools/{evidence,projection}.ts` + `runtime/execution/{builtins,dispatch,turnDriver}.ts` | L4 `runtime/context/{messages,tool_assembly}.py` + `runtime/tools/{evidence,projection}.py` + `runtime/execution/{builtins,turn_driver}.py` + L2 `storage/fork.py` | L4 `runtime/execution/{sampling,dispatch/builtins,turn_driver}.rs` + `runtime/tools/{evidence,projection,builtin_catalog}.rs` + `runtime/collaboration/send.rs` + `session/events.rs` |
| 结构化 `implementation_hash` v6 + `rewind` 对账 | L3 `surface/implementation.ts` + L5 `session/timeline.ts` + L6 `server/{agentServer,surfaceUpdate}.ts` | L3 `surface/implementation.py` + L5 `session/timeline.py` | L3 `surface/implementation.rs` + L5 `session/timeline.rs` |
