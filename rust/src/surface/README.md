# `surface/` — 统一动态宿主表面、技能库与工具池代数层（L3）

本目录位于 L3 宿主表面层（父模块声明位于 [../surface.rs](../surface.rs)），仅依赖 L0–L2（`errors`、`util`、`definitions`、`records`、`storage`），完全不依赖 `runtime/`、`session/` 或 `server/`。它统一承载不可变版本化 `HostSurfaceSnapshot`（含 `skills`）、独立 `agentskills.io` 解析与发现、三层工具覆盖与 `ToolPool` 代数、卷级 CAS `.skill-blobs/` 与每会话轻量 `skills.json` v2 及纯结构 `implementationHash` v6 计算。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../surface.rs](../surface.rs) | 父模块声明与内部导出聚合（供 `runtime/`、`session/`、`server/` 使用；解析与发现原语在 crate 根重导出，公开表面配置/视图类型经 `server::surface` 与 crate 根重导出） |
| [snapshot.rs](snapshot.rs) | 不可变 `HostSurfaceSnapshot`（含规范化 `skills` 与 `server_list_skills`）、`EffectiveSurface`（轮次锁定核心 + 实时动态组）、`ToolGroupUpdate`/`UpdateSurfacePatch`/`UpdateSurfaceResult`、任务/线程级重入守卫（`CommitReentrancyGuard` + `IN_COMMIT_TASK_LOCAL` -> `409 reentrant-surface-update`）、快照构建与技能引用校验（`400 skill-not-registered`）、规范描述符比对、`Arc` 闭包身份判等与 `InFlightToolTracker` 线性 `retired` 排空追踪器 |
| [skill_parser.rs](skill_parser.rs) | 零新增依赖的独立 `agentskills.io` 解析与发现引擎：`parse_skill_markdown`（BOM/CRLF/缩进块标量 `|`/`>`/1 级 `metadata`/括号感知 `allowed-tools`）、`parse_skill_dir`（精确大小写敏感 `"SKILL.md"`、零符号链接跟随、零预读 4 类资源枚举与上限截断）与 `discover_skills`（多根有界遍历、忽略目录、去重策略与诊断） |
| [tool_pool.rs](tool_pool.rs) | `ToolListFilter`/`ServerToolEntry`/`SessionToolEntry` 与三层覆盖栈类型（`ToolOverrideState`/`OverrideScope`/`EffectiveOverrideScope`/`OverridesLayer`/`SessionOverridesPatch`/`SessionOverridesView`）、`server_list_tools`、通配组模式代数求交 `intersect_group_patterns`、对话工具池边界与子对话单调收敛、物理提交序延迟工具准入 `derive_admitted_deferred_order`、`AnnouncedToolPool`/`AssembledTools` 与 `tools_changed` 差异计算 |
| [skills.rs](skills.rs) | 卷级 CAS `<dataDir>/.skill-blobs/<sha256>.md`（`symlink_metadata` 快路径 + `create_new` + `sync_all` + `rename`）、每会话轻量 `skills.json` v2 `LoadedSkillSnapshot`（损坏/篡改/缺失/符号链接报 `503 corrupt-session`）、按需增量物化、两阶段原子刷新、严格基于 `activeBinding.loadedSkills` 的固定技能加载、非静默两阶段目录披露（`evaluate_skill_disclosure`）及 `search_allowed_skills` |
| [implementation.rs](implementation.rs) | 基于当前活动分支 `seedProfileIds` + `boundModels` 计算纯结构 `implementationHash`（descriptor `version = 6`，剔除软文案/知识/技能/配额/未使用项）与精确引用完整性守卫 `check_active_branch_referential_integrity` |
