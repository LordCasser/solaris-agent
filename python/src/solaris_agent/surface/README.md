# `surface/` 模块

位于 L3（动态宿主能力表面层），收敛不可变版本化 `HostSurfaceSnapshot`、中性 `ToolPool` 与三层覆盖求值、会话冻结技能快照两阶段刷新及每会话实现指纹计算；仅依赖 L0–L2，不依赖 `runtime/`、`session/` 或 `server/`。

## 文件说明

- `__init__.py`：聚合导出表面快照、工具池/覆写求值、技能快照及实现哈希公开符号。
- `snapshot.py`：不可变 `HostSurfaceSnapshot`（含服务器级 `skills`/`skill_digests` 并纳入 `canonical_descriptor`）与 `ToolGroupState` 数据结构、`IN_COMMIT_LOCK_SESSIONS` 重入防护上下文变量、`lookup_catalog_model`、`build_surface_snapshot` 交叉校验与构建（含 `Profile.knowledge` 精确技能注册校验 `400 skill-not-registered`）、`list_registered_skills`、规范等价/闭包等价比对（`surface_descriptors_equal`、`surface_callables_equal`）、淘汰定义识别（`retired_tool_definitions`）以及 Turn Start 锁定核心表面与动态组组合（`compose_turn_surface`）。
- `tool_pool.py`：组模式通配代数与规范交集（`match_group_pattern`、`match_any_group_pattern`、`intersect_group_patterns`）、根/子对话中性 `ToolPool` 单调收敛（`profile_cap_tools`、`initial_root_tool_pool`、`parent_static_boundary`、`parent_group_patterns`、`pool_boundary_tool_names`、`derive_child_tool_pool`）、三层覆盖栈校验与 6 态工具解析（`validate_overrides_patch`、`effective_delivery`、`derive_admitted_deferred_tools`、`resolve_conversation_tool_states`）、派发前原子复核（`recheck_domain_tool_dispatch`）、Layer 7 `<tool_changes>` 有界通知（`find_last_announced_tool_pool`、`compute_tool_changes_notice`）、`tools_changed` 事件差分（`diff_tools_changed_event`）及服务级注册工具枚举（`list_registered_surface_tools`）。
- `skill_parser.py`：纯标准库 `agentskills.io` 解析与磁盘发现原语（`parse_skill_markdown`、`parse_skill_dir`、`discover_skills`），支持 BOM/CRLF/块标量（缩进体安全保留 `---`）、单层 `metadata` 映射、括号深度感知 `allowed-tools` 切分、`os.listdir` 大小写敏感 `"SKILL.md"` 检测、零符号链接跟随与零内容预读资源枚举、有界递归及多根冲突策略。
- `skills.py`：卷级无锁 CAS 正文仓库（`write_skill_blob`/`read_skill_blob`，`os.lstat` 防符号链接与 SHA-256 校验）、轻量每会话 `skills.json` v2 清单（`LoadedSkillSnapshot`、`capture_skill_snapshot`、`materialize_profile_into_snapshot`、`build_skill_snapshot_for_profiles`、`load_skill_snapshot` 严格报 `503 corrupt-session`、`stage_skill_snapshot`/`commit_staged_skill_snapshot`）、唯独读取 `activeBinding["loadedSkills"]` 的 `load_active_skills`、非静默两阶段渐进披露（`resolve_skill_disclosure`）及 `search_snapshot_skills`。
- `implementation.py`：活动分支种子提取（`extract_active_branch_seeds`）、精确引用完整性检查（`check_active_branch_referential_integrity`）与结构化实现指纹 `IMPLEMENTATION_DESCRIPTOR_VERSION = 6`（`compute_session_implementation_hash`，仅哈希活动分支 `seedProfileIds` + `boundModels` 结构不变量，剔除软文案、技能、限额及未使用的增量列表）。
