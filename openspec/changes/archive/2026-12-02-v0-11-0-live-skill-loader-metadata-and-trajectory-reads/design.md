# Design: v0.11.0 统一内存 `SkillLoader`、`Session.updateMetadata` 与只读轨迹闭环

## 1. 核心架构不变量

1. **零跨会话共享技能目录、零每会话 `skills.json` 冗余拷贝**：彻底删除 `<dataDir>/.skill-blobs/`、`skills.json` 与 `refreshOpenSessionSkills`。单会话目录恢复 **100% 自包含**（`journal.jsonl` + `artifacts/` + 可丢弃 `index/` + 可选会话锁），`deleteSession` 删会话目录即 100% 物理清空（并保留对历史遗留 `skills.json` 的尽力清理），零孤儿垃圾、零 GC。
2. **统一内存 `SkillLoader` + 单一写入源 + 权限按需选取 + 零写放大热更新**：磁盘技能统一由 `SkillLoader` 解析至进程内不可变内存目录并随 `HostSurfaceSnapshot.skills` 分发；各 `Conversation` 按 `Profile.knowledge` 权限实时选取；技能文件增删改时通过内部 sink 原子替换内存快照并向受影响未关闭对话发射 `skills_changed`，**绝不因技能变更写入任何打开会话的 `journal.jsonl`**（0 次 `fsync`）。
3. **本轮稳定与下轮生效（KV Cache 零破坏）**：每个 `TurnDriver` 在轮次接纳（Turn Start）锁定不可变 `HostSurfaceSnapshot` 指针贯穿整轮；文件未变动时 Layer 3 逐字节恒定；`load_skill` 仍写入本会话 `role: "tool"` 回执（`> 32 KiB` 落本会话 `artifacts/<sha256>.json`），历史重放与冷读零外部依赖。
4. **`Session.metadata` 与 `Conversation.metadata` 严格解耦**：`Session.updateMetadata` 经标准时间线提交路径只修改 `session:meta.metadata`（会话级可变元数据），永不修改任何 `conversation:<cid>.metadata`（对话级宿主权威不可变隔离上下文）；`rewind()` 在 `forkNode` 批次内保留实时 `session:meta.{metadata, updatedAt, limitOverrides/maxSessionTokens}`，`forkSession` 仅覆盖新会话 `session:meta.metadata`。
5. **`SESSION_SCHEMA_VERSION = 6` 不变、派生 `INDEX_VERSION` 强制递增、零新增第三方依赖、严格 6 层无环 DAG**：不改变 `journal.jsonl` 物理格式，无缝打开 `0.9.0`/`0.10.x` 既有会话卷；强制递增派生索引版本（TS `3 -> 4`、Python `6 -> 7`、Rust `6 -> 7`）使既有暖索引自动重建；TS / Python (`dependencies = []`) / Rust (零新 crate) 维持 0 向上导入、0 SCC。

---

## 2. 统一内存 `SkillLoader` 与目录变动监控设计

### 2.1 数据模型、合并规则与边界契约（三语言同构）

- **构造入口**：
  - TypeScript：`createSkillLoader(options: SkillLoaderOptions): SkillLoader`
  - Python：`SkillLoader(options)` / `create_skill_loader(...)`
  - Rust：`SkillLoader::new(options: SkillLoaderOptions) -> Result<Arc<SkillLoader>>`
- **`SkillLoaderOptions`**：
  - `roots: string[]`（有序目录列表，复用 `discoverSkills` 零符号链接安全遍历与 `agentskills.io` 解析器；允许空列表 `[]`；构造期若某 root 暂不存在记为非致命 `root-not-found` 诊断）；
  - `staticSkills?: SkillDefinition[]`（可选宿主内联/代码生成技能）；
  - `transform?: (skills: DiscoveredSkill[], diagnostics: SkillDiscoveryDiagnostic[]) => SkillDefinition[]`（可选同步筛选/改写钩子）；
  - `discoverOptions?: DiscoverSkillsOptions`（透传 `idStrategy`、`idPrefix`、`onDuplicate`［默认 `'first-wins'`］、`ignoreDirs`、`maxDepth`、`maxDirectories`、`maxResourcesPerSkill`、`validation`［默认 `'lenient'`］）；
  - `watch?: { enabled?: boolean (默认 false); pollIntervalMs?: number (默认 1000，最小 50); debounceMs?: number (默认 150，最小 0) }`；
    - 非法参数（非布尔 `enabled`、`pollIntervalMs < 50`、`debounceMs < 0`、`NaN`/非有限/非整数）一律在构造期同步以 `400 invalid-server-config` 拒绝；
  - `onReload?: (event: SkillReloadEvent) => void`（可选纯观察回调，接收 `{ changed, generation?, added, updated, removed, diagnostics, error? }`；`generation` **仅当已绑定 `AgentServer` 且本次成功调用了 `updateSurface` 时出现**，独立 loader 或无变更/失败时省略；回调内重入安全且异常被隔离不杀监控循环）。
- **确定性合并与校验顺序**：
  1. 先对 `roots` 执行 `discoverSkills(roots, discoverOptions)` 得到 `(discovered, diagnostics)`；
  2. 若提供了 `transform`，以 `(discovered, diagnostics)` 调用得到 `transformedDiscovered`（否则直接使用 `discovered`）；
  3. 按确定顺序 **`[...transformedDiscovered, ...staticSkills]`** 合并，再依次校验每项合法性、剥离全部宿主磁盘路径（`sourceDir`/`skillFile`/`path` 等），并按 `discoverOptions.onDuplicate`（默认 `'first-wins'`，磁盘发现优先于回退 `staticSkills`；`'last-wins'` 允许 `staticSkills` 覆写磁盘；`'error'` 遇重名报 `400 invalid-skill` 中止本批）完成去重并按 `id` ASCII 码点序冻结快照。
- **`'lenient'` vs `'strict'` 与三类入口错误语义**：
  - `'lenient'`（默认）：单个 `SKILL.md` 解析损坏、缺失必需 frontmatter 或不可读仅跳过该损坏文件并记入 `diagnostics`；但**致命批错误**（`transform` 抛出异常、返回非数组或非法 `SkillDefinition`、`staticSkills` 含非法项、或 `onDuplicate: 'error'` 重名冲突）中止本批；
  - `'strict'`：除上述致命批错误外，任意 `severity === 'error'` 的发现诊断同样中止本批；
  - **三入口行为**：
    - **构造期**：`root-not-found` 为非致命警告；致命批错误直接使构造失败（`400 invalid-skill` / `400 invalid-skill-id` / `400 invalid-server-config`）；
    - **显式 `await loader.reload()`**：致命批错误向外抛出异常，同时**完整保留上一份有效内存快照不变**，仅更新最近 `diagnostics()`；
    - **后台 watcher**：捕获致命批错误，保留上一份有效内存快照不变，更新 `diagnostics()`，并通过 `onReload({ changed: false, added: [], updated: [], removed: [], diagnostics, error })` 通知宿主，绝不杀死监控循环或清空目录。
- **只读内存枚举与控制方法**：
  - `skills(filter?: { prefix?: string }): SkillSummary[]`：按 `id` ASCII 码点序返回内存摘要（不含 `body` 与宿主路径）；若 `prefix` 非法（含 `..`、`\`、`*`、控制字符等非法前缀语法），抛出 `400 invalid-skill-id`；
  - `get(id: string): SkillDefinition | null`：返回归一化独立副本（不含宿主路径）；非法 `id` 或不存在统一返回 `null` / `None`；
  - `snapshot(): SkillDefinition[]`：按 `id` ASCII 码点序返回全部已加载技能独立副本；
  - `diagnostics(): SkillDiscoveryDiagnostic[]`：返回最近一次加载/重载的诊断副本；
  - `reload(): Promise<SkillReloadResult>`：已关闭后调用一律以 **`503 loader-closed`** 拒绝；否则采用**单飞合并（coalescing single-flight）**模型执行：若已有在途 `reload()`，并发调用者共享合并并在当前轮结束后至多触发 1 次尾随重扫，彻底消除并发陈旧快照覆盖；仅当规范技能描述符实际变化时原子替换内存快照并调用已绑定 `AgentServer` 的内部 sink；释放内部 `reloadMutex` 并完成 sink 应用**之后**再调用 `onReload`；
  - `close(): Promise<void>`：幂等停止后台监控任务/定时器并排空在途 `reload()`（若已绑定 server，仅停止本 loader 的监控与后续推送，不关闭 server）；关闭后 `skills()`/`get()`/`snapshot()`/`diagnostics()` 继续返回最后一份冻结内存快照，保证进程退出零悬空句柄。

### 2.2 零依赖目录变动监控与资源指纹

1. **轻量指纹扫描（零第三方依赖，跨 macOS / Linux / Windows / NFS 一致）**：
   - 监控循环每隔 `pollIntervalMs` 在锁外（Rust `tokio::task::spawn_blocking`、Python `asyncio.to_thread`、TS `fs/promises`）对 `roots` 执行有界只读 `lstat` 指纹扫描（严禁跟随符号链接，遵守 `ignoreDirs`、`maxDepth`、`maxDirectories`、`maxResourcesPerSkill`）：
     - 纳入目录项名、`SKILL.md` 的 `(relPath, size, mtimeNs)` **以及** 技能包内附属资源文件（`references/`、`scripts/`、`assets/` 等，遵守相同深度/数量上限）的 `(relPath, size, mtimeNs)` 共同计算 SHA-256 指纹，确保编辑 `references/guide.md` 同样触发重载；
   - **仅当指纹连续变动并经过 `debounceMs` 稳定窗口后**才执行完整 `discoverSkills` 解析与 `reload()`，稳态下零文件正文读取；
   - 独立未绑定 `SkillLoader` 在 `watch.enabled === true` 时构造完成即启动监控循环（独立更新自身内存快照并回调 `onReload`）；
   - **Rust 同步构造器的 Tokio 运行时契约**：当 `watch.enabled === true` 时，`SkillLoader::new` 通过 `tokio::runtime::Handle::try_current()` 获取当前 Tokio 运行时句柄（若在 Tokio 运行时外构造启用 `watch.enabled: true` 的 loader，立即返回 `400 invalid-server-config` `{ reason: "tokio-runtime-required" }` 而不 panic），将轮询协程派发至该运行时并以 `spawn_blocking` 执行磁盘扫描。

### 2.3 与 `AgentServer` 的 1-to-1 绑定、单一写入源与严格 L3→L5 DAG

- **互斥与单一写入源**：
  - `AgentServerOptions` 接受 `skills?: SkillDefinition[]` 或 `skillLoader?: SkillLoader`（同时传入两者报 `400 invalid-server-config`）；
  - 单个 `SkillLoader` 同时至多绑定 1 个活跃 `AgentServer`；传入已绑定其他服务或已关闭的 `SkillLoader` 报 `400 invalid-server-config`；
  - 当 `AgentServer` 绑定了 `skillLoader` 时，宿主直接调用 `server.updateSurface({ skills })` MUST 以 **`409 skill-loader-managed`** 拒绝（仍允许不含 `skills` 字段的 `updateSurface({ profiles, toolGroups, ... })`），维持单一写入源不发生静默覆盖。
- **后置原子绑定与零 TOCTOU 启动**：
  - `createAgentServer` 先校验 `skillLoader` 未关闭/未绑定，并在异步启动步骤（存储布局检查、卷锁获取、`mcpSources` 连接等）全部成功后，在 `loader` 内部锁保护下执行 **`loader.bind(sink)` 原子注册 `sink` 并同步返回绑定时刻的最新 `snapshot()`**，随后由该绑定时刻快照构造最终发布的初始 `HostSurfaceSnapshot`（从而彻底消除独立 `watch.enabled: true` 的 loader 在 `mcpSources.connect()` 异步期间发生重载导致的初始快照永久脱节 TOCTOU；任一启动步骤失败均不占用 loader 绑定，调用方可重试或关闭）。
- **严格 6 层无环 DAG（零向上导入、零 `Arc` 循环引用）**：
  - `SkillLoader` 位于 L3 `surface/`（TS `src/surface/skillLoader.ts`、Python `surface/skill_loader.py`、Rust `surface/skill_loader.rs`），仅依赖 L0/L1/L3 已有 `skillParser` / `definitions`，通过 L3 抽象接口 `SkillSurfaceSink`（`applySkills(skills) -> Promise<{ changed, generation }>`）通知 L5 `AgentServer`；
  - L5 `AgentServer` 通过非拥有弱引用/显式解绑句柄（Rust 使用 `Weak` 引用内部共享状态，TS/Python 使用内部控制闭包并在 `server.close()` 显式 `unbind()`）注册 sink，保证 0 L3→L5 向上导入与 0 循环引用泄漏。
- **锁序、无锁回调与优雅关闭**：
  - 磁盘扫描与 `transform` 全程无锁；仅在规范描述符变化时调用 `sink.applySkills(nextSkills)`（内部沿用唯一锁序 `update_mutex -> commitMutex(按 sid 升序) -> snapshot`）；
  - `loader` 释放 `reloadMutex` 并完成 `sink.applySkills` 后再调用 `onReload`（因此 `onReload` 内调用 `loader.skills()`、`loader.reload()` 或 `server.updateSurface({ profiles })` 永不死锁）；
  - `server.close()` 的关闭序：**先解绑 `skillLoader`、停止其监控循环并等待在途 `reload()` 排空完成**（监控循环遇 `503 server-closed` 静默退出零未处理拒绝），随后再关闭所有打开会话并释放卷锁。

### 2.4 权限模型、删文件不卡死与 `skills_changed` 规范差异通知

1. **彻底移除 `409 skill-in-use` 与 `refreshOpenSessionSkills`**：
   - 删除 `UpdateSurfacePatch.refreshOpenSessionSkills`、`UpdateSurfaceResult.skillsRefreshed`、`UpdateSurfaceResult.skillRefreshFailures` 及错误码 `skill-in-use`；
   - `updateSurface({ skills })` / `SkillLoader.reload()` 总是立即更新内存 `HostSurfaceSnapshot.skills`，所有打开会话自动在下一轮（`Turn Start`）感知新版技能（在途活跃轮次保持 Turn-Start 锁定的旧 `HostSurfaceSnapshot` 指针不变至本轮结束）。
2. **`Profile.knowledge` 纯声明式选择器（删除磁盘文件永不阻断重载）**：
   - `Profile.knowledge.defaultSkills` 与 `allowedSkills` 在 `createAgentServer` / `updateSurface({ profiles })` 仅做 `SKILL_ID` / `SKILL_PATTERN` 语法校验（非法报 `400 invalid-skill-id` / `400 invalid-profile`），**不再因某 ID 当前未出现在 `skills` 中而以 `400 skill-not-registered` 拒绝 `buildHostSurfaceSnapshot` 或 `SkillLoader` 重载**；
   - 运行时对任意 `(profile, surface)` 动态计算 `effectiveAllowedSkillIds = { s.id ∈ surface.skills | s.id ∈ profile.defaultSkills || matchesAny(s.id, profile.allowedSkills) }`（按 `id` 码点序），`effectiveDefaultSkillIds = [id ∈ profile.defaultSkills | id ∈ surface.skills]`；
   - **显式请求仍严格区分 `400 skill-not-registered` 与 `400 skill-not-allowed`**：
     - 在 `createSession({ skills })`、`conversations.create({ skills })`、`conversation_spawn({ skills })`、`resolveSpawn().skills` 与空闲态 `Directive({ type: 'skills', skills })` 中，显式传入的每一个 `skillId` 须先存在于实时 `surface.skills`（否则 `400 skill-not-registered`）且处于目标允许集内（否则 `400 skill-not-allowed`；其中 `conversation_spawn` 为 `parentVisible ∩ childAllowed`）；
     - 活跃轮中 `steer` / `interrupt` `{ type: 'skills', skills }` 对齐校验 Turn-Start 锁定的 `pinnedSurface.skills`（缺失报 `400 skill-not-registered`，不在 `effectiveAllowedSkillIds(pinnedProfile, pinnedSurface)` 报 `400 skill-not-allowed`）；
     - 已排队的 `PendingDirective({ type: 'skills' })` 若在后续 `drain` 时某技能刚被从磁盘删除，仍按已持久化列表写入 `activeBinding.loadedSkills`，并由 Layer 3 渲染期平滑跳过失效 ID，绝不抛错卡死队列。
3. **Layer 3 与 `load_skill` 权限收敛**：
   - Layer 3 渲染 `conv.activeBinding.loadedSkills` 时，MUST 同时检查 **`skillId ∈ pinnedSurface.skills` 且 `skillId ∈ effectiveAllowedSkillIds(profile, pinnedSurface)`**；被删除或被新 Profile 撤权的技能 ID 在渲染期平滑跳过（不改写 `journal.jsonl`，不触发空转写盘；文件恢复即自动重新生效）；
   - 三语言统一 `load_skill({ id })` 权限校验：仅允许加载 **`id ∈ pinnedSurface.skills ∩ effectiveAllowedSkillIds(profile, pinnedSurface)`**（修复 TS 原先做并集 `allowed ∪ loadedSkills` 的不一致），非法格式返 `400 invalid-arguments`，不在允许集或已移除返 `404 skill-not-found`。
4. **第 15 类 `WatchStream` 事件：`skills_changed`（完整规范描述符对比）**：
   - 在任意 `updateSurface`（不仅限于 `skills` 更新，亦覆盖 `updateSurface({ profiles })` 修改 `allowedSkills`/`defaultSkills`）持有会话 `commitMutex` 期间，若候选快照产生规范变更（`changed: true`），对每个**未关闭对话**（含 `ephemeral`，不含 `closed`）计算 `before` 与 `after` 的 `Map<skillId, canonicalSkillDescriptor>`（与 `surfaceSkillCanonical` 对齐，覆盖 `id`/`name`/`description`/`whenToUse`/`license`/`compatibility`/`metadata`/`allowedTools`/`resources`/`sha256`，而非仅正文 `sha256`）；
   - 计算按 ASCII 码点序排序的 `addedSkills`、`removedSkills`、`updatedSkills`（同 ID 但规范描述符变化）；只要任一数组非空，立即通过 `WatchHub` 按对话发射：
     ```json
     {
       "type": "skills_changed",
       "conversationId": "<cid>",
       "generation": 2,
       "addedSkills": ["domain/new"],
       "removedSkills": ["domain/old"],
       "updatedSkills": ["domain/edited"]
     }
     ```
   - 仅当 `changed: true` 且该对话可见技能规范态确实变化时发射，零无关噪音；计入统一 `128 条 / 1 MiB` 观察缓冲预算。
5. **彻底清理 `.skill-blobs/` 与 `skills.json`（保留 `deleteSession` 遗留清理）**：
   - 删除 `storage/layout` 中的 `SKILL_BLOBS_DIR`、`skillsPath` 及 `skills.json`/`.skill-blobs` 文件名保留限制；
   - 删除 `storage/fork` 复制 `skills.json` 的逻辑；
   - `openSession` / `recover` 彻底不再读取 `skills.json` 或 `.skill-blobs/`（旧 v6 会话目录内若残留历史 `skills.json` 直接无害忽略）；
   - `deleteSession` 在 `'per-session-dir'` 删除整个会话目录（自然清理遗留 `skills.json`），在 `'flat'` 布局（及 `'per-session-dir'` 清理回退）保留对历史 `<sid>.skills.json` / `<sid>/skills.json` 的尽力 `unlink`（忽略 `ENOENT`），确保升级前旧会话删除同样不留垃圾。

---

## 3. `Session.updateMetadata` 设计（填平 `session-service/spec.md` 契约缺口）

### 3.1 API 签名、合并语义与时间线一致性

- **TypeScript**：`await session.updateMetadata(patch: Record<string, unknown>, options?: { touchUpdatedAt?: boolean }): Promise<Record<string, unknown> | undefined>`
- **Python**：`await session.update_metadata(patch: dict[str, Any], *, touch_updated_at: bool = False) -> dict[str, Any] | None`
- **Rust**：`session.update_metadata(&self, patch: Value, options: UpdateMetadataOptions) -> Result<Option<Value>>`（`#[derive(Debug, Clone, Default)] pub struct UpdateMetadataOptions { pub touch_updated_at: bool }`）

**精确语义**：
1. **输入校验（触盘前同步失败 `400 invalid-input`）**：
   - `patch` 必须是普通 JSON 对象（非 `null`/数组/标量），且所有值必须是可持久化有限 JSON（拒绝 `NaN`/`Infinity`/未配对代理项；TypeScript 显式拒绝属性值为 `undefined` 报 `400 invalid-input`）；
   - 仅支持**顶层键 Merge-Patch**（非递归 RFC 7396）：对 `patch` 中每个顶层 `(k, v)`：若 `v === null`，从当前 `metadata` 删除键 `k`；否则将 `metadata[k] = clone(v)`（嵌套对象整体替换，且嵌套对象内部的 `null` 键值如 `{ a: { b: null } }` 作为合法 JSON 值原样保留）；未出现在 `patch` 中的现有键原样保留；
   - 合并后若结果对象为空 `{}`，则 `session:meta` 省略 `metadata` 字段（返回 `undefined` / `None`）；否则校验合并后紧凑 UTF-8 JSON 字节长度 **`<= 16_384`（16 KiB）**（超限以 `400 invalid-input` 携带 `{ field: 'metadata', maxBytes: 16384 }` 拒绝，与 `createSession` / `forkSession` / `Conversation.metadata` 完全统一）。
2. **生命周期、锁守卫与提交路径**：
   - 仅限已打开的可写 `Session` 调用（已关闭报 `503 session-closed`，在获取 `commitMutex` **前后**均检查 `requireOpen()`；`SessionInspector` 不暴露此写方法）；
   - **允许在活跃轮次运行期间与 `implementationIncompatible` 漂移状态下调用**：获取短 `commitMutex` 原子读取当前 `session:meta`、应用 patch，并经**标准时间线提交路径**（`commitWithTimeline` / `emit_safe_point = false`，推进当前 `branch.head` 且**不产生新安全点**、**不发射任何 `WatchStream` 事件**）追加单条 `session:meta` 提交批次并更新内存态（`adoptMeta`）；
   - **空变更零落盘短路**：
     - 当合并后的 `metadata` 与当前 `session:meta.metadata` 规范等价（`sameJson`，若历史存有 `{}` 归一化为省略除外）且 `!touchUpdatedAt` 时，零日志写入直接返回当前快照副本；
     - 当 `touchUpdatedAt === true` 时，即使 `patch` 为 `{}` 或 `{ missingKey: null }`，仍写入单条 `session:meta` 提交以推进 `updatedAt`。
3. **`updatedAt` 与严格隔离**：
   - 默认 `touchUpdatedAt === false`：保持现有 `session:meta.updatedAt`（如有）不变，不把后台元信息同步误算为会话最近活跃时间；当 `touchUpdatedAt === true` 时，将 `session:meta.updatedAt = nowIso()` 随同一批次落盘；
   - **严禁触碰任何 `conversation:<cid>.metadata`**：`Conversation.metadata` 保持出生不可变安全隔离上下文。
4. **跨操作一致性修复（TS / Python / Rust 三语言齐平）**：
   - **三语言统一 `rewind(pointId)` 落盘 `forkNode` 并保留会话全局字段**：Python 与 Rust 的 `rewind(pointId)` 对齐 TypeScript，在 `next_seq` 写入显式 `forkNode`（`parent = targetNodeId`、`kind = "rewind"`、不发新 `point:` 安全点），并将保留的最新 `session:meta.{metadata, updatedAt, limitOverrides/maxSessionTokens}`、恢复的目标安全点 `foregroundConversationId` 以及对账后的 `binding` 合并写入该 `forkNode` 原子批次（从而 `head !== baseHead`、`headSeq === createdSeq > baseSeq` 且 `rewind` 后无 `pointId` 头部 `forkSession` 100% 保留最新 `metadata` 与 `updatedAt`）；
   - **`forkSession`**：省略 `options.metadata` 时继承切点处生效的 `session:meta.metadata`（因 `updateMetadata` 走标准时间线提交，头部 `forkSession` 自动包含最新 `updateMetadata`，而 `forkSession({ pointId: P1 })` 精确截断在 `P1` 之前状态）；传入 `options.metadata` 时（仍受 `16 KiB` 校验）仅覆写新会话的 `session:meta.metadata`，**不再覆写新会话 `conversation:<root>.metadata`**；
   - **`Session.view()` 齐平**：TS、Python、Rust 三语言 `Session.view()` 均返回最新 `metadata`（存在时）与派生 `updatedAt`（来自 `computeSummary()`）；
   - **TS `SessionMetaRecord.updatedAt` 与尾追 `null` 清理**：补齐 TypeScript `SessionMetaRecord.updatedAt`、在 `computeBranchSummary` 与 `tryAdvanceSummaryOverTailAsync` 正确折入 `updatedAt` 并在 `val.metadata === null || val.metadata === undefined` 时清空 `summary.metadata`。

---

## 4. `Session` 与 `SessionInspector` 完整只读轨迹闭环

### 4.1 分支拓扑枚举：`branches()`

- 在 `Session` 与 `SessionInspector` 同步暴露 `branches(): BranchSummary[]`（纯内存/索引同步投影，零 `journal.jsonl` 正文 `pread`）：
  ```ts
  type BranchSummary = {
    readonly branchId: string;
    readonly head: string;
    readonly baseHead: string;
    readonly headSeq: number;
    readonly baseSeq: number;
    readonly createdSeq: number;
    readonly frozen: boolean;
    readonly isCurrent: boolean;
  };
  ```
- **跨语言统一坐标不变量**：因 Python/Rust `rewind(pointId)` 已对齐 TS 在 `next_seq` 创建 `forkNode`（`parent = targetNodeId`, `kind = "rewind"`），三语言对任意 `rewind` 产生的新分支均严格满足 `head !== baseHead`、`headSeq >= createdSeq > baseSeq`；
- 排序契约：严格按 **`(createdSeq ASC, branchId ASCII ASC)`** 排列；所有字段均直接从 `timeline.branches`、`timeline.nodes` 与 `timeline.current` 确定性派生（不依赖 TS 私有的 `rewind:*` 记录），三语言逐字段一致。

### 4.2 `turns()` 与 `toolFacts()` 全分支对齐及三语言签名

- **省略 `conversationId` 语义统一**：
  - **`turns()`**：省略 `conversationId` 时三语言统一解析目标分支的 **`foregroundConversationId`**（显式传入不存在于目标分支的 `conversationId` 报 `404 conversation-not-found`；未知 `branchId` 报 `404 branch-not-found`），按物理接纳序返回该对话在目标分支可见的轮次列表；
  - **`toolFacts()`**：省略 `conversationId` 时三语言统一返回目标分支**全部对话**的工具事实（未知 `branchId` 报 `404 branch-not-found`）。
- **三语言明确方法签名**：
  - **TypeScript**：
    - `Session.turns(options?: string | { readonly conversationId?: string; readonly branchId?: string }): TurnListEntry[]`
    - `SessionInspector.turns(options?: string | { readonly conversationId?: string; readonly branchId?: string }): TurnListEntry[]`
    - `Session.toolFacts(options?: string | { readonly conversationId?: string; readonly branchId?: string; readonly includeValues?: boolean }): ToolFactView[]`（默认 `includeValues: true` 与既有行为一致）
    - `SessionInspector.toolFacts(options?: string | InspectorToolFactsOptions): ToolFactView[]`
  - **Python**：
    - `Session.turns(conversation_id: str | None = None, *, branch_id: str | None = None) -> list[dict[str, Any]]`
    - `SessionInspector.turns(conversation_id: str | None = None, *, branch_id: str | None = None) -> list[dict[str, Any]]`
    - `Session.tool_facts(conversation_id=None, *, turn_id=None, limit=None, cursor=0, branch_id=None)` / `SessionInspector.tool_facts(...)`（含 `toolFacts` 别名）
  - **Rust**：
    - `Session::turns(&self, conversation_id: Option<&str>) -> Result<Vec<Value>>`（保留向后兼容）+ `Session::turns_in_branch(&self, conversation_id: Option<&str>, branch_id: Option<&str>) -> Result<Vec<Value>>`
    - `SessionInspector::turns(&self, conversation_id: Option<&str>, branch_id: Option<&str>) -> Result<Vec<Value>>`
    - `Session::tool_facts(...)` + `Session::tool_facts_in_branch(&self, conversation_id: Option<&str>, turn_id: Option<&str>, branch_id: Option<&str>, limit: Option<usize>, cursor: usize) -> Result<Vec<Value>>`
    - `SessionInspector::tool_facts(...)` + `SessionInspector::tool_facts_in_branch(&self, conversation_id: Option<&str>, turn_id: Option<&str>, branch_id: Option<&str>, limit: Option<usize>, cursor: usize) -> Result<Vec<Value>>`

### 4.3 受控验签只读产物读取：`readArtifact(artifactRef, options?)`

- **三语言签名**：
  - TypeScript：`readArtifact(artifactRef: string, options?: ReadArtifactOptions): ArtifactSlice`（`ReadArtifactOptions = { readonly branchId?: string; readonly offset?: number; readonly limit?: number }`）
  - Python：`read_artifact(artifact_ref: str, *, branch_id: str | None = None, offset: int = 0, limit: int = 1_048_576) -> dict[str, Any]`（及 `readArtifact` 别名）
  - Rust：`read_artifact(&self, artifact_ref: &str, options: ReadArtifactOptions) -> Result<ArtifactSlice>`（`ReadArtifactOptions { pub branch_id: Option<String>, pub offset: u64, pub limit: Option<usize> }`，`Default`：`offset = 0, limit = None (1 MiB)`）
- **输入与分片校验**：
  - `artifactRef` 仅接受 `p1.<64-hex>` 或裸 `<64-hex>`（任何路径分隔符、相对路径或非法格式立即报 `400 invalid-arguments`）；
  - `branchId` 省略默认当前活动分支，未知返 `404 branch-not-found`；`offset < 0`（或非安全整数）、`limit < 1` 或 `limit > 20_971_520`（20 MiB）均报 `400 invalid-arguments`（默认 `offset = 0`、`limit = 1_048_576` = 1 MiB）。
- **确定性分支归属校验与 `<64-hex>` 优先级**：
  - 仅允许读取在目标分支内由**已提交记录**（`msg:`、`call:`、`request:`；**不含排队中的 `pending-directive` 附件**）引用的产物：
    1. **`p1.<64-hex>`**：严格字面匹配分支可见 `CallMeta.p1 === artifactRef` → 定位 `<artifactsDir>/<continuationDigest>.json`（`kind: 'text'`，校验整文件 SHA-256 === `continuationDigest`）；
    2. **`<64-hex>`**（若同一内容哈希碰巧以多种角色出现，按以下固定顺序确定性解析）：
       - (a) 分支可见 `CallMeta.{evidenceArtifactRef, argsArtifactRef, preparedArtifactRef}` → `<artifactsDir>/<ref>.json`（`kind: 'json'`）；
       - (b) 分支可见 `RequestMeta.resultBodyArtifactRef` → `<responseArtifactsDir>/<ref>.json`（`kind: 'json'`；TS `'flat'` 布局需将 `responseArtifactsDir` 注入 `Session` 与 `SessionInspector`，`'per-session-dir'` 与 Python/Rust 共用 `artifactsDir`）；
       - (c) 分支可见 `CallMeta.continuationDigest` → `<artifactsDir>/<ref>.json`（`kind: 'text'`）；
       - (d) 分支可见 `MessageMeta.imageArtifactRefs` / `CallMeta.receiptImageRefs`（仅真实外置 `artifactRef`，严禁混入 `<= 8 KiB` 内联图片 `sha256`）→ `<artifactsDir>/<ref>.bin`（`kind: 'binary'`）；
  - 不属于目标分支已提交引用一律返回 **`404 artifact-not-found`**。
- **先防符号链接与整文件验签，再切片**：
  - 命中归属后，**无论 `offset` 是否 `>= totalBytes` 或 `totalBytes === 0`**，MUST 先执行 `lstat` / `O_NOFOLLOW` 确认目标为普通非符号链接文件，并读取整文件校验 SHA-256 与期望摘要严格一致（文件缺失、为符号链接或哈希失配一律返回 **`503 artifact-unavailable`**）；
  - 校验通过后再切片：若 `offset >= totalBytes`，返回空字节与 `done: true`；否则返回 `raw[offset .. min(offset + limit, totalBytes)]`，`done = (offset + bytes.length >= totalBytes)`。
  - 返回结构 `ArtifactSlice`：`{ artifactRef, sha256, kind: 'json' | 'text' | 'binary', bytes, offset, totalBytes, done }`。
- **二级元数据索引补齐、预水合捕获与强制 `INDEX_VERSION` 递增**：
  - **三语言统一修复内联图片 `sha256` 污染**：修复 TS（`records/metaIndex.ts`）、Python 与 Rust 的 `extractMessageImageArtifactRefs` / `extractCallReceiptImageRefs`，仅采集显式外置的 `part.artifactRef`（不采集内联 `<= 8 KiB` 图片的 `part.sha256`），并同步对齐 `postEvent` / `inbox` 附件归属冷热两条路径；
  - **拆分 `CallMeta.preparedArtifactRef`**：TS 拆分 `rawArguments.argumentsRef`（`argsArtifactRef`）与 `prepared.preparedRef`（`preparedArtifactRef`），三语言齐平；
  - **预水合捕获 `RequestMeta.resultBodyArtifactRef` 与按 `seq` 时间线区间分支隔离**：因为 `decodeResponses` 在进入逻辑 `RowMeta` 提取前会剥离 `resultBody`，三语言 MUST 在**水合前**捕获 `request:<ref> -> resultBody.artifactRef`（在线追加时从 `encodeResponses` 输出捕获，冷重放/尾追时在 `decodeResponses` 前从原始 JSONL 捕获）并注入 `RowMeta`；Python 与 Rust 改为按 `seq` 索引 `RequestMeta`（禁止仅保留全局扁平表造成跨分支泄漏），对任意目标分支 `targetBranch` 与 `RequestMeta` 的写入序号 `seq`，采用零额外字段且天然向后兼容既有 `v0.9`/`v0.10` 日志的时间线区间规则判定可见性：
    - 若 `seq` 对应一个时间线节点：当且仅当 `seq ∈ visible(timeline, targetBranchId).seqs` 可见；
    - 若 `seq` 为无时间线节点的会计提交（`commit_accounting_changes`，如 `sideband` / `turn-tool-limit`）：因每次 `rewind` 均冻结旧分支并按严格递增 `createdSeq` 建立新分支，区间 `[B.createdSeq, nextCreatedSeq(B))` 唯一划分所有 `seq >= 1`，定义写入归属分支 `writeBranch(seq) = argmax_{B : B.createdSeq <= seq} B.createdSeq`；沿 `targetBranch` 向上回溯其分支谱系（每步从当前分支 `baseSeq` 跳至 `anc = writeBranch(baseSeq)` 并记录截断界 `cutSeq(anc) = baseSeq`，直至 `anc === curr`），当且仅当 **`writeBranch(seq) === targetBranch`**（覆盖当前分支含 `seq > targetBranch.headSeq` 的尾部会计提交）**或** **`writeBranch(seq)` 属于 `targetBranch` 的祖先分支且 `seq <= cutSeq(writeBranch(seq))`**（覆盖共享前缀内会计提交并拦截回退点之后的同枝泄漏）时可见；
  - **强制递增派生索引格式版本**：TS `INDEX_VERSION: 3 -> 4`、Python `INDEX_VERSION: 6 -> 7`、Rust `INDEX_VERSION: 6 -> 7`，确保既有 `v0.10.x` 暖 `index/` 在打开时自动失效重算而不丢失 `preparedArtifactRef`/`resultBodyArtifactRef` 或残留内联图片误索引。

---

## 5. Rust `dead_code` 清理与模块 DAG 纪律

- 删除未使用的 `rust/src/storage/journal_index.rs::canonical_json`；将 `rust/src/util/json.rs::canonical_json_string` 标记 `#[cfg(test)]`（移除 `rust/src/util.rs` 中未使用的 re-export），实现全量 `cargo test --all-targets --all-features` 零告警。
- `SkillLoader` 放置于 L3 `surface/`，通过 L3 `SkillSurfaceSink` 抽象回调/trait 与 L5 `AgentServer`（Rust 持 `Weak` 内部状态）解耦，维持三语言严格 6 层无环 DAG（0 向上导入、0 SCC）。
