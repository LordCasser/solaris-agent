# `surface/` — 不可变宿主表面快照、实时内存 SkillLoader、中性 ToolPool 与实现指纹（L3）

`surface/` 统一管理宿主装配与运行期热更新的不可变能力表面（Layer 3），使底层声明目录（含实时内存 `skills`）、统一实时技能加载器 `SkillLoader`（零新增依赖去抖 `lstat` 监听与 `SkillSurfaceSink` 抽象解耦）、零依赖 `agentskills.io` 解析与发现、中性工具池求值、纯内存技能权限/两阶段披露，以及纯结构 `version: 7` 实现指纹与引用完整性检查归口至同一无环层。

## 架构位置与职责边界

本模块位于 **L3**：仅向下依赖 L0（[errors/](../errors/README.md)、[util/](../util/README.md)）与 L1（[definitions/](../definitions/README.md)、[records/](../records/README.md)），严格保持零向上导入 [runtime/](../runtime/README.md)、[session/](../session/README.md) 或 [server/](../server/README.md)（`SkillLoader` 通过 L3 `SkillSurfaceSink` 接口与 L5 `AgentServer` 解耦）。

- **不可变版本化快照（`snapshot.ts`）与并发守卫（`concurrency.ts`）**：`snapshot.ts` 构建并校验 `HostSurfaceSnapshot`（复用 L1 `validateProfileDelegation` 拒绝原始对象遗留 `maxActiveChildren` 与非法 `maxOpenChildren`、校验保留名［含 `conversation_terminate`、`conversation_delegate`、`conversation_configure` 与 12 类规范事件名］、工具指纹与双层差异比较 `diffHostSurfaceSnapshots`）；`concurrency.ts` 独立封装基于 `AsyncLocalStorage` 的重入检测 `CommitMutex`（`409 reentrant-surface-update`）、`assertNotReentrantForServer`、`runDetachedFromCommitLock` 与 `ToolRetirementTracker` 排空租约。
- **统一实时内存技能加载器（`skillLoader.ts`）**：导出 `createSkillLoader(options)`（`SkillLoader`、`SkillLoaderOptions`、`SkillWatchOptions`、`SkillReloadResult`、`SkillReloadEvent`、`SkillSurfaceSink`），按 `[...transformedDiscovered, ...staticSkills]` 合并去重并剥离一切宿主磁盘路径，支持 `'lenient'`/`'strict'` 语义、只读内存 API（`skills`/`get`/`snapshot`/`diagnostics`）、单飞合并 `reload()`（关闭后 `503 loader-closed`）、无锁重入安全 `onReload` 派发、零依赖去抖 `lstat` 指纹轮询监听（覆盖目录项、`SKILL.md` 及绑定资源 `(relPath, size, mtimeNs)`，独立与绑服共用）以及原子 1-to-1 延迟绑定/解绑排空（`bind`/`unbindAndDrain`）。
- **零依赖 `agentskills.io` 解析与发现（`skillParser.ts`）**：实现纯字符串 `parseSkillMarkdown`（BOM/CRLF 归一化、块标量内缩进 `---` 防提前闭合、一级 `metadata` 标量校验、括号深度感知 `allowed-tools` 切分、`lenient`/`strict` 两档校验）、单目录 `parseSkillDir`（精确 `"SKILL.md"` 大小写检查、不跟随符号链接、零预读资源枚举与 `sha256`）及有界多根 `discoverSkills`。
- **中性 `ToolPool` 与三层覆盖求值（`toolPool.ts`）**：统一解析 `memory > session > server` 三层覆盖、6 态会话工具视图、单一 `effectiveDelivery` 优先级、通过 `BranchMetaView` 零全表 `pread` 按纯 Journal 物理 `commitSeq` 序派生 `deriveAdmittedDeferredTools`，以及服务器只读枚举 `listServerTools`。
- **纯内存技能权限解析、显式校验与两阶段披露（`skills.ts`）**：彻底移除 `.skill-blobs/` 与每会话 `skills.json` 持久化，纯内存计算 `resolveProfileAllowedSkillIds`、`resolveProfileDefaultSkillIds`、`validateExplicitSkillIds`（严格区分 `400 invalid-input` / `400 invalid-skill-id` / `400 skill-not-registered` / `400 skill-not-allowed`）、`onDemandSkillEntriesFor` 以及非静默两阶段披露判定 `chooseSkillDisclosure`（默认 `2048` tokens，`null` 不限，含 `(root)` 命名空间计数）。
- **纯结构实现指纹 v7、全局实时默认观测与开放式绑定回落（`implementation.ts`、`bindingFallback.ts`）**：基于活动分支 `seedProfileIds` 与经 `resolveBindingWithFallback` 解析的有效 `boundModels` 计算 `version: 7` `implementationHash`；`bindingFallback.ts` 提供按 `HostSurfaceSnapshot` 键控 `WeakMap` 深度冻结的 O(1) 零副作用零密钥 `projectModelDefaults`、三级 `resolveFallbackEffort(profile, targetEntry)`（仅用于内置 `bindingFallback` 与 `modelDefaults().profiles[id].fallbackEffort` 观测，不改变出生或显式切模型 `effort: null` 语义）及跨 `surface_update`/`open`/`rebind`/`rewind`/`execution` 五阶段的单一纯解析器 `resolveBindingWithFallback` / `resolveExecutionBindingOrThrow`。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [concurrency.ts](concurrency.ts) | 实现基于 `AsyncLocalStorage` 的提交锁 `CommitMutex`、同服重入守卫 `assertNotReentrantForServer`、`runDetachedFromCommitLock` 与热替换工具排空租约追踪器 `ToolRetirementTracker` |
| [snapshot.ts](snapshot.ts) | 定义 `HostSurfaceSnapshot`、`ModelBinding`、`ToolGroupUpdate`、`ToolGroupSnapshot`、`UpdateSurfacePatch`、`UpdateSurfaceResult`，复用 `validateProfileDelegation` 校验原始 Profile 委派配置，提供模型目录构建、`toolFingerprint`、`surfaceProviderCanonical`、`surfaceSkillCanonical`、快照构建校验、`listServerSkills` 与双层差异比较 |
| [bindingFallback.ts](bindingFallback.ts) | 定义 `ModelDefaultsSnapshot`、`ProfileModelDefaults`（字段 `fallbackEffort`，无旧别名）、`ModelCapabilitySummary`、`BindingFallbackPolicy`、`BindingFallbackContext`、`BindingFallbackDecision`、`ResolveBindingFallback`、`BindingFallbackReason`、`BindingFallbackPhase`，实现 `validateBindingFallbackPolicy`、三级 `resolveFallbackEffort`、O(1) `WeakMap` 深度冻结缓存 `projectModelDefaults` 与统一纯回落解析器 `resolveBindingWithFallback`/`resolveExecutionBindingOrThrow` |
| [skillLoader.ts](skillLoader.ts) | 实现 L3 实时内存 `createSkillLoader`（`SkillLoader`/`SkillLoaderOptions`/`SkillWatchOptions`/`SkillReloadResult`/`SkillReloadEvent`/`SkillSurfaceSink`）：多根发现+`transform`+`staticSkills` 合并、单飞合并 `reload()`、零依赖去抖 `lstat` 资源指纹轮询、无锁 `onReload` 与 1-to-1 延迟绑定/解绑排空 |
| [skillParser.ts](skillParser.ts) | 零依赖 `agentskills.io` 解析与发现：`parseSkillMarkdown`、`parseSkillDir`、`discoverSkills` 与 `splitAllowedTools` |
| [toolPool.ts](toolPool.ts) | 定义 `ListToolsFilter`、`ServerToolView`、`SessionToolView`、`SessionToolStatus`、`OverrideScope`、`SessionOverridesPair`，实现服务器工具枚举、中性 `ToolPool` 边界计算、Journal 序延迟工具准入与三层 6 态解析 |
| [skills.ts](skills.ts) | 纯内存技能模块：定义 `SkillCatalogEntry`、`SkillDisclosureMode`，实现 `resolveProfileAllowedSkillIds`、`resolveProfileDefaultSkillIds`、`validateExplicitSkillIds`、`onDemandSkillEntriesFor`、`formatSkillCatalogLine` 与非静默两阶段披露 `chooseSkillDisclosure`（零磁盘 `.skill-blobs/` 与 `skills.json`） |
| [implementation.ts](implementation.ts) | 实现 `version: 7` 纯结构 `sessionImplementationDescriptor`（内部描述符键维持 `"maxActiveChildren"` 编码 `profile.delegation.maxOpenChildren` 保持既有 v0.19.0 v7 卷零误报兼容）、`implementationHash`、`extractActiveBranchImplementationSeeds` 与活动分支 `checkSessionReferentialIntegrity` |
