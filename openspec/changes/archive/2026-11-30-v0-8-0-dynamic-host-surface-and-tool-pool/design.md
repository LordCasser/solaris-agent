# Design: v0.8.0 动态 Host Surface 热更新、中性工具池（ToolPool）、三层会话覆盖栈与可配置 Sideband 工具模式

## 1. 设计原则与职责边界

1. **机制与策略分离**：内核提供中性的“工具池（`ToolPool`）”、不可变版本化快照（`HostSurfaceSnapshot`）与三层覆盖栈（`Overlay`）；工具池锁止还是动态、会话覆盖放纯内存还是写当前 `SessionJournal`、全局配置如何落盘与多终端同步，全部交由业务宿主决定。
2. **工具概念唯一与严格正交分区**：SDK 只有一套工具模型（`owner: 'system' | 'registered'`），MCP 是使用者注册工具中 `kind: 'mcp'` 的一类。核心静态工具（`group === 'default'`）与动态工具组（`toolGroups`，键不得为 `'default'`）严格正交，杜绝实现指纹冲突与引用悬空。
3. **单一原子热更新入口与确定性锁序**：`AgentServer` 仅暴露 `updateSurface(patch)` 一个原子热更新函数，三语言遵循同一锁序防止死锁与 TOCTOU。
4. **持久确定性与 KV Cache 真实性**：观测基准、准入顺序与 `layer7Notices` 均按持久事实确定性派生，跨越冷开/`recover`/`rewind`/`fork` 不失步；`usagePrompt` 保留既有 Layer 4b 注入，避免零缓存收益下沉引发的 8 KiB 超限与压缩失忆。

---

## 2. 统一工具本体论、核心/组分区与枚举视图

### 2.1 `ToolDefinition` 中性元数据与语法约束
使用者注册工具（`defineTool` / `defineMcpTools`）支持 3 个可选中性元数据字段：
- `owner`：内核只读派生，系统保留工具 `'system'`，使用者注册工具 `'registered'`。
- `kind?: string`：默认 `'custom'`；MCP 工具标为 `'mcp'`（`defineMcpTools` 自动标 `'mcp'`）。校验正则：`^[a-z][a-z0-9_.-]{0,63}$`（非法报 `400 invalid-tool`）。
- `group?: string`：核心静态工具固定 `'default'`；动态组工具归属所在 `groupId`。合法 `groupId` 严格限定为 ASCII 正则 `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`（杜绝跨语言空白歧义与 XML 特殊字符注入）。
- `delivery?: 'eager' | 'deferred'`：工具级投递提示（优先级见 §5.3）。

### 2.2 核心工具与动态工具组的严格分区
- **核心工具集合（`coreTools`）** = `startupMcpTools`（装配期 `mcpSources` 转换工具）`∪` `registeredTools`，所有条目 `group` 恒为 `'default'`：
  - 若 `registeredTools` 中任意条目显式声明非 `'default'` 的 `group`，以 `400 invalid-tool` 拒绝；
  - `updateSurface({ registeredTools })` 仅全量替换非 `mcpSources` 的宿主静态注册工具，并固定保留装配期已连接的 `mcpSources` 工具（`mcpSources` 部分不经 `updateSurface` 替换，杜绝误删与连接泄漏）；
  - `Profile.tools`、`Profile.deferredTools` 与 `Profile.toolScheduling.serialTools` **仅允许引用核心工具**，引用不存在或组内工具时以 `400 tool-not-registered` 拒绝；
  - 核心工具纳入核心 `implementationHash`。
- **动态工具组集合（`toolGroups`）**（`createAgentServer` 与 `updateSurface` 均支持）：
  - 键 `groupId` MUST 匹配 `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$` 且 **MUST NOT 为 `'default'`**（违规报 `400 invalid-tool`）；
  - 显式结构：
    ```text
    ToolGroupUpdate = {
      tools: readonly ToolDefinition[]
      kind?: string                   // 可选组级 kind；省略时按组内工具一致推导（见下）
      delivery?: 'eager' | 'deferred' // 组级默认 delivery（缺省沿用 Profile.toolPool.dynamicDelivery ?? 'deferred'）
      enabled?: boolean               // 组级全局开关，缺省 true；设为 false 时作为待命（standby）组存在
    }
    ```
  - 组内工具若显式声明 `group` 且不等于 `groupId` 报 `400 invalid-tool`；未声明时自动归属 `groupId`。
  - **组级 `kind` 唯一推导规则**：若显式声明了 `ToolGroupUpdate.kind`，组内未声明 `kind` 的工具继承该值，显式声明不同 `kind` 的工具报 `400 invalid-tool`；若省略 `ToolGroupUpdate.kind`，扫描组内显式声明了 `kind` 的工具——若全部一致（如全部为 `'mcp'`）则组级与未声明工具均取该值，若全未声明则取 `'custom'`，若组内混杂多个不同显式 `kind` 则报 `400 invalid-tool`。
  - 动态工具组**不纳入核心 `implementationHash`**，仅经 `Profile.toolPool.groups` 接入对话。
- **保留名与跨组冲突**：
  - `RESERVED_TOOL_NAMES` 新增 `'tool_changes_notice'`；任意核心工具或组内工具命中保留名均报 `400 reserved-tool-name`；
  - 任意跨组（含与 `'default'` 核心工具之间）或同组内同名工具冲突均报 `409 tool-name-conflict`（`details: { tool, existingGroup, incomingGroup }`）；同组整体替换允许组内工具自然更新。

### 2.3 只读枚举接口
- `server.listTools(filter?: { owner?: 'system' | 'registered'; kind?: string; group?: string })`：仅枚举服务器当前 `HostSurfaceSnapshot` 中的注册工具（返回 `name`, `owner: 'registered'`, `kind`, `group`, `delivery`, `enabled`, `description`, `fingerprint`；传入 `owner: 'system'` 返回空数组 `[]`，因为系统工具与具体对话能力开关同源绑定）。
- `session.listTools(conversationId?, filter?)`：省略 `conversationId` 时默认取当前前台对话 `foregroundConversationId`；列出当前已挂载的 `'system'` 工具及经三层覆盖栈解析的全部 `'registered'` 工具，每项含：
  - `name`, `owner`, `kind`, `group`, `delivery`, `description`, `fingerprint`
  - `status`: `'active' | 'deferred' | 'narrowed_by_binding' | 'disabled_by_session' | 'disabled_by_server' | 'outside_pool'`
  - `overrideScope`: `'memory' | 'session' | 'none'`（取起决定作用的键所在层，组键优先于工具键）
  - `admitted`: `boolean`

---

## 3. 中性 `ToolPool`（替代 `birthTools`）与持久化版本

### 3.1 `Profile.toolPool`（默认 `'locked'`）与模式语法
```text
Profile.toolPool?: {
  mode?: 'locked' | 'dynamic'            // 默认 'locked'
  groups?: readonly string[]             // 默认 []；模式允许 '*'、精确 groupId、或前缀 '<prefix>*'（prefix 仅含合法 group 字符）
  dynamicDelivery?: 'deferred' | 'eager' // 默认 'deferred'
  discovery?: 'auto' | 'always'          // 默认 'auto'
}
```
非法模式（空串、中间/多重 `*`、含非法字符）在装配期与 `updateSurface` 均以 `400 invalid-profile` 拒绝。

### 3.2 `ConversationRecord.toolPool` 与 Schema 版本 `5`
- `SESSION_SCHEMA_VERSION` 升至 **`5`**。`openSession`、`forkSession` 及未打开会话的只读 `deleteSession` 在加载 `Journal` 后 MUST **最先校验 `session:meta.schemaVersion !== 5`**（覆盖 `< 5` 如 v0.7 遗留日志及未来 `> 5` 版本），**严格早于任何 `conversation:*` 记录解析**；版本不匹配时立即返回独立结构化错误 **`409 session-schema-unsupported`**（`details: { found, supported: 5 }`），严禁误抛 `503 corrupt-session`。
- 实现指纹 descriptor 升至 **`version: 5`**，纳入 `profile.toolPool` 与核心工具的 `kind`/`group`/`delivery`，排除动态 `toolGroups`。
- `ConversationRecord` 以 `toolPool` 取代 `birthTools`：
  ```text
  ConversationToolPool =
    | { mode: 'locked';  tools: readonly string[] }
    | { mode: 'dynamic'; allowedTools?: readonly string[]; allowedGroups?: readonly string[] }
  ```
  - **对称性**：根 `dynamic` 对话创建时 `allowedTools` 与 `allowedGroups` 均省略（`undefined`），对称跟随绑定 `Profile` 实时的 `Profile.tools` 与 `Profile.toolPool.groups`；若经委派派生或宿主显式限制，则按 §3.3 显式物化为具体数组。
  - `activeBinding.tools?: readonly string[]`：省略（`undefined`）表示未显式收窄；`Directive({ type: 'tools', tools: [...] })` 按池边界（不含内存覆盖层）校验并设置显式收窄（越界报 `403 tool-outside-pool`），生效时再与当前覆盖层求交；`Directive({ type: 'tools', tools: null })` 清除收窄恢复跟随 `toolPool`（Rust 以三态枚举或 `Option<Option<Vec<String>>>` 表达）。

### 3.3 委派派生公式与 `intersectGroupPatterns` 精确代数
定义只依赖池边界（**绝不混入** `memory`/`session` 覆盖层、`activeBinding` 临时收窄或 `admitted` 状态）的纯函数：
- `parentStaticBoundary(P, S)`：`P.toolPool.mode === 'locked'` 为 `P.toolPool.tools ∩ S.coreTools`；`'dynamic'` 为 `(P.toolPool.allowedTools ?? S.profiles[P.profileKey].tools) ∩ S.coreTools`。
- `parentGroupPatterns(P, S)`：`P.toolPool.mode === 'locked'` 为 `[]`；`'dynamic'` 为 `P.toolPool.allowedGroups ?? S.profiles[P.profileKey].toolPool.groups`。
- `parentBoundaryTools(P, S)`：`P.toolPool.mode === 'locked'` 为 `P.toolPool.tools ∩ S.allTools`；`'dynamic'` 为 `parentStaticBoundary(P, S) ∪ ⋃{ S.toolGroups[g].tools | matchAny(parentGroupPatterns(P, S), g) }`。
- `childCapTools(childProfile, S)`：`(childProfile.tools ∪ ⋃{ S.toolGroups[g].tools | matchAny(childProfile.toolPool.groups, g) }) ∩ S.allTools`。

**模型委派派生（`conversation_spawn`，`createdBy.kind === 'delegation'`）**：
1. 若 `parent.toolPool.mode === 'locked'`，或 `childProfile.toolPool.mode === 'locked'`，或请求显式传入 `tools` 收窄数组 -> 子对话**强制 `'locked'`**，其 `tools = parentBoundaryTools(P, S) ∩ childCapTools(childProfile, S) ∩ requestedTools?`（若 `requestedTools` 含越界工具报 `400 tool-not-allowed`）。
2. 若父与子 Profile 均为 `'dynamic'` 且未传入 `tools` 收窄 -> 子对话为 `'dynamic'`，**必须物化**：
   - `allowedTools = parentStaticBoundary(P, S) ∩ childProfile.tools`（禁止为 `undefined`，防止子对话借更大 Profile 静态越权！）
   - `allowedGroups = intersectGroupPatterns(parentGroupPatterns(P, S), childProfile.toolPool.groups)`

**宿主显式创建（`conversations.create`，`createdBy.kind === 'host'`）**：未传自定义 `toolPool` 时默认沿用上述单调收敛；显式传入 `toolPool` 时复用 `400 invalid-profile` 校验规则并允许业务自主决定锁止或动态。

**`intersectGroupPatterns(A, B)` 精确前缀代数（三语言逐字一致）**：
对每对 `(a, b) ∈ A × B` 计算两两交集：
- `a === '*'` -> `b`；`b === '*'` -> `a`；
- 均以前缀通配结尾（`a = p*`, `b = q*`）：若 `p.startsWith(q)` 取 `a`；若 `q.startsWith(p)` 取 `b`；否则 `∅`；
- 一前缀一精确（`a = p*`, `b = e`）：若 `e.startsWith(p)` 取 `e`；否则 `∅`；
- 均精确：若 `a === b` 取 `a`；否则 `∅`。
收集全部非空结果，去重，移除被集合内更宽模式（如 `'*'` 或更短前缀 `p*`）包含的冗余项，最后按 ASCII 码点升序排序。

**`reparent(cid, newParentId)`**：永不将 `'locked'` 转为 `'dynamic'`，永不扩张 `tools` / `allowedTools` / `allowedGroups`（不变量保证单调不扩张，不要求事后与新父二次裁切）。

---

## 4. 单一原子热更新入口 `server.updateSurface(patch)`

### 4.1 不可变快照与统一锁序
`AgentServer` 持有单一不可变 `HostSurfaceSnapshot`（含 `generation` 与完整校验后的 `providers / modelCatalog / profiles / defaultProfileId / coreTools / toolGroups / allTools / workspaceInstructions`）。

**跨语言唯一锁序与重入检测（严防死锁与 TOCTOU）**：
`update_mutex` → 按 `sessionId` ASCII 码点升序依次获取全部**已打开及正在打开中（opening）会话**的 `commitMutex` → 执行全量预检与技能两阶段写盘 → 短暂持有快照写锁交换 `HostSurfaceSnapshot` 引用 → 推进合规会话 `BINDING_KEY` → 释放锁。
所有会话/轮次路径读取快照时仅短暂获取快照读锁（Rust 仅做 `Arc::clone`）即释放，**严禁在持有快照写锁期间获取任何会话锁**。三语言 `sideband.onComplete` 回调均 MUST 在 `commitMutex` **之外**执行（随后单次原子提交结果）；同时三语言 `commitMutex` 必须内置任务级重入守卫（TypeScript `AsyncLocalStorage`、Python `contextvars.ContextVar`、Rust `tokio::task_local!`），若任意宿主回调意外重入持有 `commitMutex` 的路径调用 `updateSurface` 或 `setOverrides({ scope: 'session' })`，立即以 **`409 reentrant-surface-update`** 快速失败而非死锁。

### 4.2 `updateSurface(patch)` 完整契约与返回值
```text
UpdateSurfacePatch = {
  providers?: readonly Provider[]
  profiles?: readonly ProfileDefinition[]
  defaultProfileId?: string
  registeredTools?: readonly ToolDefinition[]            // 全量替换 coreTools（group 恒为 'default'）
  toolGroups?: Readonly<Record<string, ToolGroupUpdate | null>> // 按组原子 upsert 或 null 删除
  workspaceInstructions?: string | null
  refreshOpenSessionSkills?: boolean
}

UpdateSurfaceResult = {
  generation: number
  changed: boolean
  retired: Promise<void>                                 // 被替换/删除旧组工具在途调用全部排空后 resolve
  skillsRefreshed?: boolean
  bindingFailures?: Readonly<Record<string, string>>     // 单会话 BINDING_KEY 写入失败诊断
  skillRefreshFailures?: Readonly<Record<string, string>>// 发布后单会话 rename 失败诊断
}
```
关键执行规则：
1. **全分支引用完整性校验（移除 `orphanModelPolicy`，一律严格拒绝）**：
   - 扫描全部已打开会话 `journal.records` 全分支中出现过的全部 `conversation:*` 的 `profileKey` 以及在途 `pendingSpawn` 目标 `profileId`，不得删除其中任一 Profile（否则 `409 surface-in-use`）；
   - 扫描全分支 `ConversationRecord.activeBinding.model` 与全部 `queued` 态 `PendingDirectiveRecord.nextBinding.model`，不得删除其中任一 Model，且既有 `activeBinding.model` 须仍属于对应新 Profile 的 `models.allowed`（否则 `409 model-in-use`）。
2. **规范等值与函数引用身份解耦（防吞 MCP 重连闭包）**：
   - 比较新旧快照的**纯声明规范描述符**（含核心/组元数据、Schema、指令、模型等）以及**所有可执行函数引用**（`execute`/`parse`/`toModel`/`toModelParts`/`approvalPolicy`/`completion.validate`/`onBeforeSettle`/`settlePresets`，TS 用 `===`、Python 用 `is`、Rust 用 `Arc::ptr_eq`）：
     - 若规范描述符完全等价**且**所有函数引用均相同（且未请求 `refreshOpenSessionSkills`）：真正 no-op，不换快照、不递增 `generation`，返回 `{ generation, changed: false, retired: resolved }`；
     - 若规范描述符完全等价但**存在函数引用变化**（如 MCP 断线后以相同 Schema 重连）：**必须原子替换底层 `HostSurfaceSnapshot` 以安装新执行体**，并构造 `retired` 排空 Promise；同时返回 `changed: false`、`generation` 不变，且**不发送 `tools_changed` 事件与 `<tool_changes>` 通知**、不改核心 hash！
     - 若规范描述符发生实质变更：原子发布 `generation + 1` 的新快照，计算各会话变化并推送 `tools_changed` 事件。
3. **`refreshOpenSessionSkills` 两阶段预写原子化**：
   - **Phase 1（快照发布前）**：以严格模式重扫所有声明的磁盘技能文件（缺失或权限错直接报错，禁止静默返回 `null`），为全部已打开会话写入 `.skills-<ref>.tmp` + `fsync`（空技能集同样写空 JSON 覆盖旧文件防冷开复活）；任一会话失败立即清理全部临时文件并中止，零状态变更。
   - **Phase 2（快照发布后）**：在各会话已持有的 `commitMutex` 下原子 `rename` 到位并更新内存 `skillSnapshot`（单会话 `rename` 失败保留旧文件并记入 `skillRefreshFailures`）。仅刷新技能而表面未变时 `generation` 不递增，返回 `skillsRefreshed: true`。
4. **两档生效粒度 + 同步推进 `BINDING_KEY` + 崩溃恢复边界**：
   - **核心配置（`providers`/`profiles`/`coreTools`/`workspaceInstructions`）**：在每个对话**轮次接纳（Turn Start）时锁定一份核心快照**贯穿整个轮次，轮次中途不切换 `completion.mode`/`outputSchema`/`limits`；
   - **动态 `toolGroups` 与会话 `overrides`**：在每次 **`BoundaryCommit`** 实时生效；
   - **`BINDING_KEY` 同步推进与恢复语义**：仅对更新前**已处于 `compatible === true`** 且可达核心指纹发生变化的已打开会话，在已持有的 `commitMutex` 下同步追加落盘新 `BINDING_KEY`（失败记入 `bindingFailures`）；冷开时原本处于 `compatible === false` 的漂移会话**绝不自动推进**；冷开引用了已删除 Profile 的会话保持 `compatible: false`（历史可读），`rebind` 返回 `404 profile-not-found`。若进程在核心热更同步推进 `BINDING_KEY` 后崩溃并冷重启，既有 `session.recover()` 会将普通中断的活跃轮次直接保守收口为 `failed(recovered-interrupted)`（不存在以新核心配置半途续跑普通轮次的问题）；仅存的未过期 HITL `pending` 交互按宿主显式热更新的当前核心快照恢复等待，并在派发前执行 §6.3 的 `toolFingerprint` 复核（若工具已禁用或 Schema 变化则拦截为 `tool-disabled` / `tool-changed`）。

---

## 5. 三层配置覆盖栈与统一有效工具解析代数

### 5.1 三层结构与 `setOverrides`
```text
Layer 3 (最高): Session Ephemeral Memory Overlay  ── 仅进程内存，零落盘，不受 rewind/fork 影响，close()/重启归零
Layer 2 (中间): Session Durable Overlay           ── 写入当前分支 `session:overrides`，不碰宿主全局文件，随 rewind/fork/recover 演进
Layer 1 (基底): AgentServer HostSurfaceSnapshot   ── 全局动态目录；宿主负责全局配置文件原子落盘与多终端同步
```
- `session.setOverrides(patch: { toolGroups?: Record<string, ToolOverrideState>; tools?: Record<string, ToolOverrideState> }, { scope?: 'memory' | 'session' })`（`scope` 默认 `'memory'`，单调递增会话 `overridesRev`）：
  - 传入系统保留工具名或 `'default'` 组键时以 `400 invalid-override` 拒绝；允许尚未注册的未来组/工具名（支持异步加载前预先禁用）；作用于整会话全部对话；
  - 写入 `'inherit'` 移除该层对应键。

### 5.2 统一有效工具解析公式
令合并覆盖 `O` 以 `Layer 3` 覆盖 `Layer 2`（逐键合并）：
1. **组开关 `groupOn(g)`**（`g === 'default'` 恒为 `true`）：
   - 取 `ovG = Layer3.toolGroups[g] ?? Layer2.toolGroups[g]`；
   - 若 `ovG === 'disabled'` -> `false`；
   - 若 `ovG === 'enabled'` -> 仅对 `mode === 'dynamic'` 且 `g` 匹配 `allowedGroups` 为 `true`（允许会话启用服务器 `enabled: false` 的待命组）；对 `mode === 'locked'` 不可突破，仍按 `S.toolGroups[g].enabled` 判定；
   - 若 `ovG` 缺省（`'inherit'`）-> `S.toolGroups[g]?.enabled === true`。
2. **单工具开关 `toolOn(t)`**：
   - 先要求 `groupOn(t.group) === true`（工具级 `'enabled'` **仅抵消下层工具级 `'disabled'`，绝不可绕过已关闭的整组**）；
   - 取 `ovT = Layer3.tools[t.name] ?? Layer2.tools[t.name]`；若 `ovT === 'disabled'` -> `false`，否则 `true`。
3. **有效池与收窄**：
   - `Pool(C)`：按 `C.toolPool`（`'locked'` 取 `toolPool.tools ∩ S.allTools`；`'dynamic'` 取核心 `allowedTools` ∪ 匹配 `allowedGroups` 的组工具）过滤满足 `toolOn(t)` 的集合；
   - 若 `C.activeBinding.tools !== undefined`，再与 `C.activeBinding.tools` 求交（被排除项在 `listTools` 标 `narrowed_by_binding`）。

### 5.3 `effectiveDelivery` 唯一优先级与四段稳定排序
- **`effectiveDelivery(t, profile)`**（唯一优先级，无歧义）：
  1. 若 `profile.deferredTools` 包含 `t.name` -> `'deferred'`；
  2. 否则若 `t.delivery` 已声明 -> `t.delivery`；
  3. 否则若 `t.group !== 'default'` 且 `S.toolGroups[t.group].delivery` 已声明 -> `group.delivery`；
  4. 否则核心工具为 `'eager'`，动态组工具为 `profile.toolPool?.dynamicDelivery ?? 'deferred'`。
- **准入纯推导（杜绝重启洗牌）**：`admittedDeferredTools(C)` 严格按当前分支成功 `search_tools` 调用的 **Journal 物理 `commitSeq`（同批按声明下标）顺序** 纯推导，并与当前有效延迟集求交（无脆弱内存删除，禁用时自然不出现在有效池中，重新启用后无缝按原序恢复或重搜）。
- **出站 `tools` 四段固定序**：
  1. 非延迟静态核心工具（按 `Profile.tools` 声明序）
  2. 系统内置工具（按固定常量表顺序）
  3. `eager` 动态组工具（按 `(group, name)` ASCII 码点序）
  4. 已准入延迟工具（含静态与动态，严格按 Journal 物理准入序）
- **Layer 4b `usagePrompt`**：保留 Solaris 既有 Layer 4b 策略，所有当前激活与已准入领域工具的 `usagePrompt` 按确定序注入 `system[0]`（不再下沉至 `search_tools` 回执）。

---

## 6. Layer 7 统一尾部通知管线（`<tool_changes>`）与在途竞态收口

### 6.1 统一 `layer7Notices` 与三协议保护
- `FrozenRequest` 将原 `taskBoardNotice` 统一升级为有序数组 `layer7Notices?: readonly { name: 'task_board_notice' | 'tool_changes_notice'; callId: string; content: string }[]`，固定顺序 `[task_board_notice, tool_changes_notice]`。
- `computeContextBudget` 与 `providerRequest` 共用单一投影函数，严禁两处手工拼装分叉；`sideband` 永不携带 `layer7Notices`。
- 三语言 `anthropic-messages` 协议适配器改为 **`while` 循环自尾向前剥离全部属于 `LAYER7_NOTICE_NAMES` 的连续合成对**，在完成 Breakpoint #3 安放与 `hasUnsignedTailAssistant` 检查（保护 Extended Thinking）之后，再按原顺序折叠进末尾 `user` 文本块；`openai-responses` 与 `chat-completions` 沿用统一尾部投影。

### 6.2 `<tool_changes>` 持久观测基准、简洁格式与严格 ACK
- `purpose === 'turn'` 的 `FrozenRequest` 持久化轻量 `announcedToolPool: { standalone: readonly string[]; groups: Readonly<Record<string, { readonly kind: string; readonly tools: readonly string[] }>> }`（排序后的可用独立 `'default'` 核心工具名 + 每个可用动态组的 `kind` 与排序后工具名列表，零描述、零 Schema），同时持久化 `toolFingerprints: Readonly<Record<string, string>>`（本冻结请求实际暴露给模型的每个领域工具的 `toolFingerprint`，供 §6.3 派发复核使用）。
- **观测基准**：取当前分支上最近一个**结果已持久提交**的 `purpose === 'turn'` 请求的 `announcedToolPool`。首轮（分支无历史已提交 `turn` 请求）不发 `<tool_changes>`；`sideband`/`probe`/`compaction`/`conversation_ask` 绝不携带 `<tool_changes>`、绝不推进基准；`openSession`/`rewind`/`forkSession` 天然对齐历史分支真实观测基准！
- **ACK 语义**：基准仅在 `turn` 请求结果持久提交（含 `stop: 'stop' | 'tools' | 'length'`）后生效；网络失败、流中断或提交前取消均不推进基准，下次重试自动重送。
- **格式与有界性（严格仅报名称/工具组级增减，绝不内联描述或 Schema）**：
  - **分组汇总规则**：
    - 整组新增（`g ∉ prev.groups && g ∈ curr.groups`）或整组移除/禁用（`g ∈ prev.groups && g ∉ curr.groups`）仅报告组级行 `Added groups: <g> [<kind>]` / `Removed groups: <g> [<kind>]`，绝不展开组内工具列表；
    - 存活组内部工具增减（`g ∈ prev.groups && g ∈ curr.groups`，例如单工具覆盖禁用、对话级收窄或同组热重载增删个别工具）将其增减的具名工具并入 `Added tools:` / `Removed tools:`，杜绝漏报！
  - 按固定行序输出（组与名称均按 ASCII 码点升序，XML 转义）：
    - `Added groups: <group> [<kind>], ...`
    - `Removed groups: <group> [<kind>], ...`
    - `Added tools: <name>, ...`
    - `Removed tools: <name>, ...`
    - **仅当本请求实际挂载了 `search_tools` 时**附尾行：`Use search_tools to discover and load deferred tools on demand.`
  - 严格按 **UTF-8 `<= 2048` 字节**有界控制，仅在条目边界截断并追加 `... and N more`。

### 6.3 派发前 3 处原子复核、`background_task` 保护与 `tools_changed` 事件
- `CallRecord` 持久化 `toolFingerprint`，其值 **MUST 取自发出该工具调用的 `FrozenRequest.toolFingerprints[call.name]`**（即模型实际看到的冻结 Schema 指纹，严禁在流结束后 `BatchAdmit` 时再从实时表面补算，彻底封堵流式采样期间 MCP 重连改 Schema 的竞态空窗）。
- 单一原子复核函数把守三处：**① `evaluateToolApproval` 弹窗前、② 普通/审批后派发写 `dispatchStarted: true` 的 `commitMutex` 内、③ `resumeRecoveredPendingInteractions` 崩溃恢复批准写 `dispatchStarted: true` 的 `commitMutex` 内**：
  - 工具不在当前有效池 -> `status: 'not-executed'`, `code: 'tool-disabled'`；
  - 工具仍在池内但 `currentFingerprint !== call.toolFingerprint` -> `status: 'not-executed'`, `code: 'tool-changed'`；
  - 两类拦截均零宿主执行并写入合法配对回执。
- `background_task` 内置工具挂载条件：`profile.background !== undefined || hasBackgroundTool || backgroundTasks.hasActiveForConversation(cid)`；禁用工具组不自动杀死已脱离的后台任务。
- `WatchStream` 第 14 类瞬态事件 `tools_changed`（按对话发出，计入 128 条 / 1 MiB 观察缓冲预算）：`{ type: 'tools_changed', conversationId, generation, overridesRev, addedGroups, removedGroups, disabledGroups, enabledGroups, addedTools, removedTools }`。

---

## 7. `sideband` 可配置双模式（`toolsMode: 'inherit' | 'disabled'`）

`SidebandSpec`、`ProbeOptions`、`SettleProbeOptions` 与 `CompactionOptions` 支持 `toolsMode?: 'inherit' | 'disabled'`（默认 `'inherit'`，`conversation_ask` 默认 `'inherit'`）：
- **`'inherit'`（默认）**：单次采样零工具执行，携带经统一三层覆盖栈解析的主对话有效 `tools` 数组及 `tool_choice: 'none'`（Surface 未变化时复用主对话 Breakpoint #1/#2/#3 KV Cache）。
- **`'disabled'`**：单次采样零工具执行，彻底省略出站请求中的 `tools` 与 `tool_choice`（预算不计入工具 Schema）；当闭合历史包含 `tool_use` / `tool_result` 消息时，在出站投影阶段将其确定性折叠为带标记的纯文本块（绝不发送无 `tools` 定义的裸 `tool_use`/`tool_result` 块），确保 Anthropic / OpenAI Responses / Chat Completions 三协议 100% 合法零 400。
