# `surface/` — 不可变宿主表面快照、Agent Skills 发现/CAS、中性 ToolPool 与实现指纹（L3）

`surface/` 统一管理宿主装配与运行期热更新的不可变能力表面（Layer 3），使底层声明目录（含 `skills`）、零依赖 `agentskills.io` 解析与发现、工具池求值、卷级 CAS `.skill-blobs/` 与两阶段 `skills.json` v2 刷新，以及纯结构 `version: 6` 实现指纹与引用完整性检查归口至同一无环层。

## 架构位置与职责边界

本模块位于 **L3**：仅向下依赖 L0（[errors/](../errors/README.md)、[util/](../util/README.md)）、L1（[definitions/](../definitions/README.md)、[records/](../records/README.md)）与 L2 [storage/layout.ts](../storage/layout.ts)，不向上依赖 [runtime/](../runtime/README.md)、[session/](../session/README.md) 或 [server/](../server/README.md)。

- **不可变版本化快照与并发守卫（`snapshot.ts`）**：构建并校验 `HostSurfaceSnapshot`（核心/动态分区、保留名拦截、`409 tool-name-conflict`、`skills` 规范化与 `Profile.knowledge` 精确引用 `400 skill-not-registered` 校验、模型目录解析、工具规范签名 `toolFingerprint`、只读 `listServerSkills`），实现包含排序 `skills` 的双层 `diffHostSurfaceSnapshots`、基于 `AsyncLocalStorage` 的重入检测 `CommitMutex`（`409 reentrant-surface-update`）及 `ToolRetirementTracker` 排空租约。
- **零依赖 `agentskills.io` 解析与发现（`skillParser.ts`）**：实现纯字符串 `parseSkillMarkdown`（BOM/CRLF 归一化、块标量内缩进 `---` 防提前闭合、一级 `metadata` 标量校验、括号深度感知 `allowed-tools` 切分、`lenient`/`strict` 两档校验）、单目录 `parseSkillDir`（精确 `"SKILL.md"` 大小写检查、不跟随符号链接、零预读资源枚举与 `sha256`）及有界多根 `discoverSkills`。
- **中性 `ToolPool` 与三层覆盖求值（`toolPool.ts`）**：统一解析 `memory > session > server` 三层覆盖、6 态会话工具视图、单一 `effectiveDelivery` 优先级、通过 `BranchMetaView` 零全表 `pread` 按纯 Journal 物理 `commitSeq` 序派生 `deriveAdmittedDeferredTools`，以及服务器只读枚举 `listServerTools`。
- **卷级 CAS `.skill-blobs/` 与轻量 `skills.json` v2（`skills.ts`）**：实现无锁幂等 CAS 写入 `writeSkillBlob`（`lstatSync` 拒绝符号链接报 `503 storage-failed`、`O_EXCL` `.tmp-*` + `fsync` + `rename`）、SHA-256 核验读取 `readSkillBlob`（缺失/篡改/符号链接报 `503 corrupt-session`）、0 技能省略创建快照 `captureSessionSkillSnapshot`、增量物化 `materializeProfileIntoSkillSnapshot`、两阶段暂存/提交（`stageSkillSnapshotFile` / `commitStagedSkillSnapshot`）以及非静默两阶段披露判定 `chooseSkillDisclosure`（默认 `2048` tokens，`null` 不限，含 `(root)` 命名空间计数）。
- **纯结构实现指纹 v6 与引用完整性守卫（`implementation.ts`）**：基于活动分支 `seedProfileIds` 与 `boundModels`（不含软文案、技能、软配额、未使用白名单与排队指令）计算 `version: 6` `implementationHash`，并提供经 `BranchMetaView` 零全表 `pread` 扫描排队指令的活动分支引用完整性检查 `checkSessionReferentialIntegrity`。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [snapshot.ts](snapshot.ts) | 定义 `HostSurfaceSnapshot`、`ModelBinding`、`ToolGroupUpdate`、`ToolGroupSnapshot`、`UpdateSurfacePatch`、`UpdateSurfaceResult`、`CommitMutex`、`ToolRetirementTracker`，提供模型目录构建、`toolFingerprint`、含 `skills` 的快照构建校验、`listServerSkills` 与双层差异比较 |
| [skillParser.ts](skillParser.ts) | 零依赖 `agentskills.io` 解析与发现：`parseSkillMarkdown`、`parseSkillDir`、`discoverSkills` 与 `splitAllowedTools` |
| [toolPool.ts](toolPool.ts) | 定义 `ListToolsFilter`、`ServerToolView`、`SessionToolView`、`SessionToolStatus`、`OverrideScope`、`SessionOverridesPair`，实现服务器工具枚举、中性 `ToolPool` 边界计算、Journal 序延迟工具准入与三层 6 态解析 |
| [skills.ts](skills.ts) | 定义 `SessionSkillManifestV2`、`LoadedSkillSnapshot`、`SkillCatalogEntry`、`SkillDisclosureMode`，实现卷级 CAS `.skill-blobs/` 读写、轻量 `skills.json` v2 捕获/增量物化/严格校验加载、两阶段刷新与非静默两阶段披露 |
| [implementation.ts](implementation.ts) | 实现 `version: 6` 纯结构 `sessionImplementationDescriptor`、`implementationHash`、`extractActiveBranchImplementationSeeds` 与活动分支 `checkSessionReferentialIntegrity` |
