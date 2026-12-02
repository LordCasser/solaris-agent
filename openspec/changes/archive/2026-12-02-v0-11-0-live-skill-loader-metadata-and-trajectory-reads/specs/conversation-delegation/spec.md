## MODIFIED Requirements

### Requirement: 统一子对话派生解析钩子、声明式技能继承与受控模型技能传递
`AgentServerOptions` SHALL 提供单一子对话派生解析钩子 `resolveSpawn(ctx) -> SpawnResolution | null | undefined`（彻底取代并移除 `resolveSpawnMetadata`，不保留兼容别名），严格沿用两阶段短锁槽位预留并发协议（Phase 1 锁内预检拓扑/权限并预留 `childConversationId`、`maxActiveChildren` 槽位与 `pendingSpawnProfiles` → 锁外异步调用 `resolveSpawn` 并与调用/批次/会话取消信号竞态，在 `finally` 中重新持锁原子释放预留 → Phase 2 锁内基于实时不可变内存 `HostSurfaceSnapshot` 二次核验状态与返回值并原子落盘后派发首轮输入，零 `skills.json` 或 `.skill-blobs/` 读写）：
1. **严禁模型伪造宿主元数据**：`conversation_spawn` 参数 Schema SHALL NOT 暴露 `metadata` 字段（`additionalProperties: false`，模型传入 `metadata` MUST 以 `invalid-arguments` 拒绝）；
2. **受控模型技能传递**：`conversation_spawn` SHALL 支持可选参数 `skills?: string[]`（允许 `[]` 作为无操作；上限 64 项、元素均为非空合法 `SKILL_ID`，格式非法报 `400 invalid-arguments`），Phase 1 与 Phase 2 MUST 校验每项均存在于实时 `HostSurfaceSnapshot.skills`（缺失报 `400 skill-not-registered`）且属于 `parentVisibleSkills ∩ childAllowedSkills`（越权早于 `resolveSpawn` 即以 `400 skill-not-allowed` 拒绝）；
3. **声明式技能继承**：`Profile.delegation` SHALL 支持可选 `inheritSkills?: 'none' | 'intersect'`（默认 `'none'`）；Phase 2 基于实时内存快照保序去重计算基础固定技能 `(childDefaultSkills ∩ liveCatalog) + (inheritSkills === 'intersect' ? parentPinnedSkills ∩ liveCatalog ∩ childAllowedSkills : []) + (requestedSkills ?? [])`；
4. **宿主权威覆盖（`SpawnResolution` 严格的 `null` 与省略区分）**：`resolveSpawn(ctx)` 接收只读上下文 `{ sessionId, parentConversationId, parentProfileId, parentMetadata?, parentPinnedSkills, parentInstructionPreset, childConversationId, profileId, requestedSkills?, signal }`：
   - 钩子顶层返回 `null` / `None` / `undefined` 表示全部沿用默认规则（继承 `parentMetadata`、采用实时基础固定技能、无预设、无初始任务）；返回非对象或非法字段类型时以 `400 invalid-spawn-resolution` 失败该工具调用并原子释放预留；
   - `metadata` 省略（键缺席 / `Inherit`）继承 `parentMetadata`，显式 `null`（`Clear`）清空元数据，对象校验 `<= 16 KiB` 绑定；
   - `skills` 省略沿用实时基础固定技能，传入数组时由宿主权威替换（每项须为合法 `SKILL_ID` 且存在于实时 `HostSurfaceSnapshot.skills`［否则 `400 skill-not-registered`］并处于实时 `childAllowedSkills` 中［否则 `400 skill-not-allowed`］；传入 `[]` 清空 `defaultSkills`）；
   - `instructionPreset` 校验存在于实时 `childProfile.instructionPresets`（否则 `400 invalid-instruction-preset`）；
   - `initialTasks` 须目标 `childProfile.taskBoard` 已启用且项合法（否则 `400 invalid-input`），在派发首轮输入前即写入子对话初始黑板；
   - 因 `resolveSpawn` 运行于 `commitMutex` 之外，宿主回调内可安全调用 `server.updateSurface({ skills })`（未绑定 `skillLoader` 时）或 `skillLoader.reload()` 而不触发 `409 reentrant-surface-update`。

#### Scenario: 父对话按 inheritSkills='intersect' 派生子对话并由 resolveSpawn 注入隔离元数据、预设与初始任务
- **WHEN** 父对话绑定 `metadata: { tenant: 't1' }`、`activeBinding.loadedSkills: ['core/audit', 'domain/jvm', 'domain/deleted']`、`delegation.inheritSkills: 'intersect'`；实时内存技能目录含 `['verifier/rubric', 'domain/jvm', 'core/audit']`（不含已删的 `domain/deleted`）；目标 `verifier` Profile 允许 `['verifier/*', 'domain/*']`、默认 `['verifier/rubric']` 且声明预设 `poc` 与 `taskBoard: true`；宿主配置 `resolveSpawn` 按 `ctx.childConversationId` 分配 `{ worktree: '/tmp/wt-' + ctx.childConversationId }`、设 `instructionPreset: 'poc'` 并返回 `initialTasks`，而未覆写 `skills`
- **THEN** 子对话在首轮推理启动前即原子持久化 `activeBinding.loadedSkills: ['verifier/rubric', 'domain/jvm']`（自动过滤非子允许的 `core/audit` 与已从内存目录移除的 `domain/deleted`）、`instructionPreset: 'poc'`、独立 `worktree` 元数据与初始任务黑板，且模型伪造 `metadata` 参数或越权请求父不可见/未注册技能均被在 Phase 1 拦截

#### Scenario: resolveSpawn 抛错、被取消或锁外并发 updateSurface 时保持槽位与技能一致性并拒绝 resolveSpawnMetadata
- **WHEN** 宿主传入已移除的 `resolveSpawnMetadata` 选项；另在合法配置 `maxActiveChildren = 1` 下：① 首次 `resolveSpawn` 阻塞期间取消对话，② 第二次 `resolveSpawn` 返回顶层 `null` 且期间并发 `updateSurface({ skills })` / `skillLoader.reload()` 移除了某非固定候选技能
- **THEN** 传入 `resolveSpawnMetadata` 在装配期以配置错误拒绝；① 立即响应取消并原子释放槽位预留不挂起；② Phase 2 按实时内存快照复核并沿用父 `metadata` 成功派生且不持久化已移除技能
