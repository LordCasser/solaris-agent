# `surface/` 模块

位于 L3（动态宿主能力表面层），收敛不可变版本化 `HostSurfaceSnapshot`、中性 `ToolPool` 与三层覆盖求值、会话冻结技能快照两阶段刷新及每会话实现指纹计算；仅依赖 L0–L2，不依赖 `runtime/`、`session/` 或 `server/`。

## 文件说明

- `__init__.py`：聚合导出表面快照、工具池/覆写求值、技能快照及实现哈希公开符号。
- `snapshot.py`：不可变 `HostSurfaceSnapshot` 与 `ToolGroupState` 数据结构、`IN_COMMIT_LOCK_SESSIONS` 重入防护上下文变量、`lookup_catalog_model`、`build_surface_snapshot` 交叉校验与构建、规范等价/闭包等价比对（`surface_descriptors_equal`、`surface_callables_equal`）、淘汰定义识别（`retired_tool_definitions`）以及 Turn Start 锁定核心表面与动态组组合（`compose_turn_surface`）。
- `tool_pool.py`：组模式通配代数与规范交集（`match_group_pattern`、`match_any_group_pattern`、`intersect_group_patterns`）、根/子对话中性 `ToolPool` 单调收敛（`profile_cap_tools`、`initial_root_tool_pool`、`parent_static_boundary`、`parent_group_patterns`、`pool_boundary_tool_names`、`derive_child_tool_pool`）、三层覆盖栈校验与 6 态工具解析（`validate_overrides_patch`、`effective_delivery`、`derive_admitted_deferred_tools`、`resolve_conversation_tool_states`）、派发前原子复核（`recheck_domain_tool_dispatch`）、Layer 7 `<tool_changes>` 有界通知（`find_last_announced_tool_pool`、`compute_tool_changes_notice`）、`tools_changed` 事件差分（`diff_tools_changed_event`）及服务级注册工具枚举（`list_registered_surface_tools`）。
- `skills.py`：会话级冻结技能目录快照（`LoadedSkillSnapshot`、`capture_skill_snapshot`、`load_skill_snapshot`）、两阶段原子刷新（`scan_skill_snapshot`、`stage_skill_snapshot`、`commit_staged_skill_snapshot`）以及技能目录渲染与检索（`load_skill_body`、`load_active_skills`、`render_skill_catalog`、`search_discoverable_skills`）。
- `implementation.py`：计算版本 `IMPLEMENTATION_DESCRIPTOR_VERSION = 5` 的每会话可达 Profile 实现哈希 `compute_session_implementation_hash`（覆盖根 Profile、`delegation.allowedProfiles` 闭包、持久化子对话 Profile、`toolPool`、核心池工具元数据与 `workspaceInstructions`，排除动态 `tool_groups`）。
