# `surface/` — 统一动态宿主表面与工具池代数层（L3）

本目录位于 L3 宿主表面层（父模块声明位于 [../surface.rs](../surface.rs)），仅依赖 L0–L2（`errors`、`util`、`definitions`、`records`、`storage`），完全不依赖 `runtime/`、`session/` 或 `server/`。它统一承载不可变版本化 `HostSurfaceSnapshot`、三层工具覆盖与 `ToolPool` 代数、每会话冻结技能快照及 `implementationHash` v5 可达子图计算。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../surface.rs](../surface.rs) | 父模块声明与内部导出聚合（供 `runtime/`、`session/`、`server/` 使用；公开配置/视图类型经 `server::surface` 与 crate 根重导出） |
| [snapshot.rs](snapshot.rs) | 不可变 `HostSurfaceSnapshot`、`EffectiveSurface`（轮次锁定核心 + 实时动态组）、`ToolGroupUpdate`/`UpdateSurfacePatch`/`UpdateSurfaceResult`、任务/线程级重入守卫（`CommitReentrancyGuard` + `IN_COMMIT_TASK_LOCAL` -> `409 reentrant-surface-update`）、快照构建校验、规范描述符比对、`Arc` 闭包身份判等与 `InFlightToolTracker` 线性 `retired` 排空追踪器 |
| [tool_pool.rs](tool_pool.rs) | `ToolListFilter`/`ServerToolEntry`/`SessionToolEntry` 与三层覆盖栈类型（`ToolOverrideState`/`OverrideScope`/`EffectiveOverrideScope`/`OverridesLayer`/`SessionOverridesPatch`/`SessionOverridesView`）、`server_list_tools`、通配组模式代数求交 `intersect_group_patterns`、对话工具池边界与子对话单调收敛、物理提交序延迟工具准入 `derive_admitted_deferred_order`、`AnnouncedToolPool`/`AssembledTools` 与 `tools_changed` 差异计算 |
| [skills.rs](skills.rs) | 每会话冻结技能快照 `LoadedSkillSnapshot`（`skills.json`）、严格读取采集、两阶段原子临时文件暂存与提交（`stage_skill_snapshot_tmp` / `commit_staged_skill_snapshot`）及可发现技能目录渲染与关键词检索 |
| [implementation.rs](implementation.rs) | 基于可达 Profile 子图与规范化 JSON 计算 `implementationHash`（descriptor `version = 5`，纳入 `workspaceInstructions`、模型、核心工具与策略，豁免动态 `tool_groups`），用于冷开漂移检测 |
