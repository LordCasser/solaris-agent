# `surface/` — 不可变宿主表面快照、中性 ToolPool、技能快照与实现指纹（L3）

`surface/` 统一管理宿主装配与运行期热更新的不可变能力表面（Layer 3），消除历史 `server/surface.ts` 与 `core/surface/` 的命名冲突，使所有底层声明目录、工具池求值、两阶段技能快照与可达核心实现指纹归口至同一无环层。

## 架构位置与职责边界

本模块位于 **L3**：仅向下依赖 L0（[errors/](../errors/README.md)、[util/](../util/README.md)）与 L1（[definitions/](../definitions/README.md)、[records/](../records/README.md)），不向上依赖 [runtime/](../runtime/README.md)、[session/](../session/README.md) 或 [server/](../server/README.md)。

- **不可变版本化快照与并发守卫（`snapshot.ts`）**：构建并校验 `HostSurfaceSnapshot`（核心/动态分区、保留名拦截、`409 tool-name-conflict`、模型目录解析、工具规范签名 `toolFingerprint`），实现规范等价与闭包引用双层 `diffHostSurfaceSnapshots`、基于 `AsyncLocalStorage` 的重入检测 `CommitMutex`（`409 reentrant-surface-update`）及 `ToolRetirementTracker` 排空租约。
- **中性 `ToolPool` 与三层覆盖求值（`toolPool.ts`）**：统一解析 `memory > session > server` 三层覆盖、6 态会话工具视图（`active | deferred | narrowed_by_binding | disabled_by_session | disabled_by_server | outside_pool`）、单一 `effectiveDelivery` 优先级、纯 Journal 物理 `commitSeq` 序的 `deriveAdmittedDeferredTools`，以及服务器只读枚举 `listServerTools`。
- **会话技能快照与两阶段刷新（`skills.ts`）**：实现创建期冻结快照（`captureSkillSnapshot`）、读取期加载（`loadSkillSnapshot`）、按预算披露决策（`chooseSkillDisclosure`）及 `updateSurface` 两阶段原子热刷新（`scanSkillSnapshotStrict` -> `stageSkillSnapshotFile` -> `commitStagedSkillSnapshot`）。
- **可达子图实现指纹（`implementation.ts`）**：基于从目标 Profile 集合出发通过 `delegation.allowedProfiles` 可达的核心 Profile、Provider/Model 与核心静态工具（排除动态 `toolGroups`）计算 `version: 5` 确定性 `implementationHash`。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [snapshot.ts](snapshot.ts) | 定义 `HostSurfaceSnapshot`、`ModelBinding`、`ToolGroupUpdate`、`ToolGroupSnapshot`、`UpdateSurfacePatch`、`UpdateSurfaceResult`、`CommitMutex`、`ToolRetirementTracker`，提供模型目录构建、`toolFingerprint`、快照构建校验与双层差异比较 |
| [toolPool.ts](toolPool.ts) | 定义 `ListToolsFilter`、`ServerToolView`、`SessionToolView`、`SessionToolStatus`、`OverrideScope`、`SessionOverridesPair`，实现服务器工具枚举、中性 `ToolPool` 边界计算、Journal 序延迟工具准入与三层 6 态解析 |
| [skills.ts](skills.ts) | 定义 `SkillCatalogEntry`、`SkillDisclosureMode`、`LoadedSkillSnapshot`，实现技能目录冻结快照读写、披露预算选择及两阶段原子刷新 |
| [implementation.ts](implementation.ts) | 实现 `version: 5` 的 `sessionImplementationDescriptor`、`implementationDescriptor` 与 `implementationHash` 可达子图指纹计算 |
