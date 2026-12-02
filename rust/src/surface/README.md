# `surface/` — 统一动态宿主表面、实时内存技能加载器与工具池代数层（L3）

本目录位于 L3 宿主表面层（父模块声明位于 [../surface.rs](../surface.rs)），仅依赖 L0–L2（`errors`、`util`、`definitions`、`records`、`storage`），完全不依赖 `runtime/`、`session/` 或 `server/`。它统一承载不可变版本化 `HostSurfaceSnapshot`（含纯内存 `skills`）、独立 `agentskills.io` 解析与发现、带零依赖 `lstat` 防抖监听器的统一内存 `SkillLoader`（通过 L3 `SkillSurfaceSink` trait 与 L5 `AgentServer` 解耦，零向上导入、零 `Arc` 环）、三层工具覆盖与 `ToolPool` 代数、纯内存技能解析与完整规范描述符差异对比，以及纯结构 `implementationHash` v6 计算。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../surface.rs](../surface.rs) | 父模块声明与内部导出聚合（供 `runtime/`、`session/`、`server/` 使用；解析、发现与 `SkillLoader` 原语在 crate 根重导出，公开表面配置/视图类型经 `server::surface` 与 crate 根重导出） |
| [snapshot.rs](snapshot.rs) | 不可变 `HostSurfaceSnapshot`（含规范化内存 `skills` 与带前缀校验的 `server_list_skills`）、`EffectiveSurface`（轮次锁定核心 + 实时动态组）、`ToolGroupUpdate`/`UpdateSurfacePatch`/`UpdateSurfaceResult`、任务/线程级重入守卫（`CommitReentrancyGuard` + `IN_COMMIT_TASK_LOCAL` -> `409 reentrant-surface-update`）、快照构建（`Profile.knowledge` 技能选择器仅做语法校验）、规范描述符比对、`Arc` 闭包身份判等与 `InFlightToolTracker` 线性 `retired` 排空追踪器 |
| [skill_parser.rs](skill_parser.rs) | 零新增依赖的独立 `agentskills.io` 解析与发现引擎：`parse_skill_markdown`（BOM/CRLF/缩进块标量 `|`/`>`/1 级 `metadata`/括号感知 `allowed-tools`）、`parse_skill_dir`（精确大小写敏感 `"SKILL.md"`、零符号链接跟随、零预读 4 类资源枚举与上限截断）与 `discover_skills`（多根有界遍历、忽略目录、去重策略与诊断） |
| [skill_loader.rs](skill_loader.rs) | 统一进程内实时技能加载器 `SkillLoader`（`SkillLoaderOptions`/`SkillWatchOptions`/`SkillReloadEvent`/`SkillReloadResult`/`SkillTransformFn`/`SkillReloadCallbackFn` 与 L3 `SkillSurfaceSink` trait）：多根 + `transform` + `static_skills` 合并、独立/绑定双态运行、Tokio 运行时非 panic 检查（`400 invalid-server-config { reason: "tokio-runtime-required" }`）、零新增依赖防抖 `lstat` 轮询监听器（覆盖 `SKILL.md` 与附属资源，损坏自容错保留旧快照）、合并单飞 `reload()`（关闭后报 `503 loader-closed`）、无锁 `on_reload` 派发与 1-to-1 原子 `bind`/`unbind` 生命周期 |
| [tool_pool.rs](tool_pool.rs) | `ToolListFilter`/`ServerToolEntry`/`SessionToolEntry` 与三层覆盖栈类型（`ToolOverrideState`/`OverrideScope`/`EffectiveOverrideScope`/`OverridesLayer`/`SessionOverridesPatch`/`SessionOverridesView`）、`server_list_tools`、通配组模式代数求交 `intersect_group_patterns`、对话工具池边界与子对话单调收敛、物理提交序延迟工具准入 `derive_admitted_deferred_order`、`AnnouncedToolPool`/`AssembledTools` 与 `tools_changed` 差异计算 |
| [skills.rs](skills.rs) | 纯内存规范化技能索引 `NormalizedSkill`（彻底零 `.skill-blobs/`、零 `skills.json`）、前缀校验 `validate_skill_list_prefix`、动态交集 `effective_allowed_skill_ids`/`effective_default_skill_ids`、显式技能严格错误码校验 `validate_explicit_skill_ids`（`invalid-skill-id`/`skill-not-registered`/`skill-not-allowed`）、按 `live_catalog ∩ profile_allowed` 的 Layer 3 固定技能解析 `load_active_skills`、非静默两阶段目录披露（`evaluate_skill_disclosure`）、`search_allowed_skills` 与完整规范描述符差异计算 `visible_skill_descriptors`/`diff_skill_descriptor_maps`（驱动 `skills_changed` 事件） |
| [implementation.rs](implementation.rs) | 基于当前活动分支 `seedProfileIds` + `boundModels` 计算纯结构 `implementationHash`（descriptor `version = 6`，剔除软文案/知识/技能/配额/未使用项）与精确引用完整性守卫 `check_active_branch_referential_integrity` |
