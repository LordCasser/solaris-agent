# `surface/` — 不可变宿主表面快照、实时内存 SkillLoader、中性 ToolPool 与实现指纹（L3）

`surface/` 统一管理宿主装配与运行期热更新的不可变能力表面（Layer 3），使底层声明目录（含实时内存 `skills`）、统一实时技能加载器 `SkillLoader`（零新增依赖去抖 `lstat` 监听与 `SkillSurfaceSink` 抽象解耦）、零依赖 `agentskills.io` 解析与发现、中性工具池求值、纯内存技能权限/两阶段披露，以及纯结构 `version: 6` 实现指纹与引用完整性检查归口至同一无环层。

## 架构位置与职责边界

本模块位于 **L3**：仅向下依赖 L0（[errors/](../errors/README.md)、[util/](../util/README.md)）与 L1（[definitions/](../definitions/README.md)、[records/](../records/README.md)），严格保持零向上导入 [runtime/](../runtime/README.md)、[session/](../session/README.md) 或 [server/](../server/README.md)（`SkillLoader` 通过 L3 `SkillSurfaceSink` 接口与 L5 `AgentServer` 解耦）。

- **不可变版本化快照与并发守卫（`snapshot.ts`）**：构建并校验 `HostSurfaceSnapshot`（核心/动态分区、保留名拦截［含 `conversation_configure` 与 `route_handoff`］、`409 tool-name-conflict`、内存 `skills` 规范化及 `surfaceSkillCanonical`、`Profile.limits.modelRetry` 有效默认值复核与规范 4 字段归一化、`Profile.delegation.allowConfigure` 校验与规范布尔归一化、`Profile.models.maxOutputTokens` 针对 `default` 模型边界校验、`Profile.context.{toolOutputContextRatio, maxToolOutputBytes}` 与 `Profile.context.compaction.{backgroundTriggerRatio, blockingLimitRatio, prompt, maxOutputTokens, effort}` 双入口校验［`0 < backgroundTriggerRatio < blockingLimitRatio < 1`、非空 `prompt`、`effort` 针对 `compaction.model ?? default`］及规范描述符归一化［零误报 `updateSurface.changed`，且全部排除于 `implementationHash` v6］、`Profile.knowledge` 仅在启动/热更新做纯语法校验［不阻断技能删改重载］、模型目录解析、工具规范签名 `toolFingerprint`、只读 `listServerSkills`），实现包含排序 `skills` 的双层 `diffHostSurfaceSnapshots`、基于 `AsyncLocalStorage` 的重入检测 `CommitMutex`（`409 reentrant-surface-update`）及 `ToolRetirementTracker` 排空租约。
- **统一实时内存技能加载器（`skillLoader.ts`）**：导出 `createSkillLoader(options)`（`SkillLoader`、`SkillLoaderOptions`、`SkillWatchOptions`、`SkillReloadResult`、`SkillReloadEvent`、`SkillSurfaceSink`），按 `[...transformedDiscovered, ...staticSkills]` 合并去重并剥离一切宿主磁盘路径，支持 `'lenient'`/`'strict'` 语义、只读内存 API（`skills`/`get`/`snapshot`/`diagnostics`）、单飞合并 `reload()`（关闭后 `503 loader-closed`）、无锁重入安全 `onReload` 派发、零依赖去抖 `lstat` 指纹轮询监听（覆盖目录项、`SKILL.md` 及绑定资源 `(relPath, size, mtimeNs)`，独立与绑服共用）以及原子 1-to-1 延迟绑定/解绑排空（`bind`/`unbindAndDrain`）。
- **零依赖 `agentskills.io` 解析与发现（`skillParser.ts`）**：实现纯字符串 `parseSkillMarkdown`（BOM/CRLF 归一化、块标量内缩进 `---` 防提前闭合、一级 `metadata` 标量校验、括号深度感知 `allowed-tools` 切分、`lenient`/`strict` 两档校验）、单目录 `parseSkillDir`（精确 `"SKILL.md"` 大小写检查、不跟随符号链接、零预读资源枚举与 `sha256`）及有界多根 `discoverSkills`。
- **中性 `ToolPool` 与三层覆盖求值（`toolPool.ts`）**：统一解析 `memory > session > server` 三层覆盖、6 态会话工具视图、单一 `effectiveDelivery` 优先级、通过 `BranchMetaView` 零全表 `pread` 按纯 Journal 物理 `commitSeq` 序派生 `deriveAdmittedDeferredTools`，以及服务器只读枚举 `listServerTools`。
- **纯内存技能权限解析、显式校验与两阶段披露（`skills.ts`）**：彻底移除 `.skill-blobs/` 与每会话 `skills.json` 持久化，纯内存计算 `resolveProfileAllowedSkillIds`、`resolveProfileDefaultSkillIds`、`validateExplicitSkillIds`（严格区分 `400 invalid-input` / `400 invalid-skill-id` / `400 skill-not-registered` / `400 skill-not-allowed`）、`onDemandSkillEntriesFor` 以及非静默两阶段披露判定 `chooseSkillDisclosure`（默认 `2048` tokens，`null` 不限，含 `(root)` 命名空间计数）。
- **纯结构实现指纹 v6 与引用完整性守卫（`implementation.ts`）**：基于活动分支 `seedProfileIds` 与 `boundModels`（不含软文案、技能、软配额、未使用白名单与排队指令）计算 `version: 6` `implementationHash`，并提供经 `BranchMetaView` 零全表 `pread` 扫描排队指令的活动分支引用完整性检查 `checkSessionReferentialIntegrity`。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [snapshot.ts](snapshot.ts) | 定义 `HostSurfaceSnapshot`、`ModelBinding`、`ToolGroupUpdate`、`ToolGroupSnapshot`、`UpdateSurfacePatch`、`UpdateSurfaceResult`、`CommitMutex`、`ToolRetirementTracker`，提供模型目录构建（`buildModelCatalog` 存入 `resolveEffectiveProvider` 有效配置与剥离传输覆写的能力条目）、`toolFingerprint`、`surfaceProviderCanonical`（归一化顶层及模型级 `endpoint.headers`/`auth.header` 大小写）、`surfaceSkillCanonical`、含纯语法 `Profile.knowledge` 与内存 `skills` 的快照构建校验、`listServerSkills` 与双层差异比较 |
| [skillLoader.ts](skillLoader.ts) | 实现 L3 实时内存 `createSkillLoader`（`SkillLoader`/`SkillLoaderOptions`/`SkillWatchOptions`/`SkillReloadResult`/`SkillReloadEvent`/`SkillSurfaceSink`）：多根发现+`transform`+`staticSkills` 合并、单飞合并 `reload()`、零依赖去抖 `lstat` 资源指纹轮询、无锁 `onReload` 与 1-to-1 延迟绑定/解绑排空 |
| [skillParser.ts](skillParser.ts) | 零依赖 `agentskills.io` 解析与发现：`parseSkillMarkdown`、`parseSkillDir`、`discoverSkills` 与 `splitAllowedTools` |
| [toolPool.ts](toolPool.ts) | 定义 `ListToolsFilter`、`ServerToolView`、`SessionToolView`、`SessionToolStatus`、`OverrideScope`、`SessionOverridesPair`，实现服务器工具枚举、中性 `ToolPool` 边界计算、Journal 序延迟工具准入与三层 6 态解析 |
| [skills.ts](skills.ts) | 纯内存技能模块：定义 `SkillCatalogEntry`、`SkillDisclosureMode`，实现 `resolveProfileAllowedSkillIds`、`resolveProfileDefaultSkillIds`、`validateExplicitSkillIds`、`onDemandSkillEntriesFor`、`formatSkillCatalogLine` 与非静默两阶段披露 `chooseSkillDisclosure`（零磁盘 `.skill-blobs/` 与 `skills.json`） |
| [implementation.ts](implementation.ts) | 实现 `version: 6` 纯结构 `sessionImplementationDescriptor`、`implementationHash`、`extractActiveBranchImplementationSeeds` 与活动分支 `checkSessionReferentialIntegrity` |
