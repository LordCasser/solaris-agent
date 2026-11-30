# `server/` 模块

进程内宿主服务层，负责声明式存储布局、启动期布局错配防护、卷/会话排他锁管理、大小写不敏感文件系统别名防线、不可变动态宿主表面快照（`HostSurfaceSnapshot`）与单一原子更新（`update_surface`）、跨 Profile/Tool/Provider 交叉校验、Schema v5 前置校验、每会话实现指纹及会话打开/创建/分叉/删除生命周期。

## 文件说明

- `__init__.py`：导出 `AgentServer`、`create_agent_server`、`compute_session_implementation_hash` 及 `HostSurfaceSnapshot`、`ToolGroupState`、`intersect_group_patterns` 等表面工具。
- `surface.py`：`core/host_surface.py` 的无环重导出入口，供服务层与外部调用方统一引用不可变 `HostSurfaceSnapshot`、工具池/覆写求值及 `<tool_changes>` 变更差分工具。
- `agent_server.py`：`create_agent_server` 同步校验 `data_dir` 与 `storage`（先于触盘建目录/加锁，违规报 `400 invalid-server-config`，失败不泄漏锁），获取卷锁后执行零写入 `detect_storage_layout_mismatch`（错配立即释锁并报 `409 storage-layout-mismatch`），支持初始 `default_profile_id`、`tool_groups`、`workspace_instructions` 与启动期 `mcp_sources`（固定归入 `"default"` 核心池），默认挂载 `DefaultProtocol` 并支持 `resolve_spawn_metadata` 钩子；`AgentServer` 按 `lock_scope="volume" | "session"` 持有卷锁或每会话排他锁，维护 `_open_by_identity` 与 `_deleting_by_identity` 身份反查表并在 `open_session`/`fork_session`/未打开 `delete_session` 解析任何 `conversation:*` 前先执行 `SESSION_SCHEMA_VERSION == 5` 校验（报 `409 session-schema-unsupported`）；提供单一原子 `update_surface(...)`（严格 `update_mutex -> 按 session_id 升序所有已打开及打开中会话 commit_mutex` 锁序、任务级可重入防护 `409 reentrant-surface-update`、全分支 `409 surface-in-use` / `409 model-in-use` 引用完整性检查、闭包替换与规范等价区分 + `retired` 租约排空、仅对更新前已兼容会话同步推进 `BINDING_KEY` 及两阶段原子 `refresh_open_session_skills=True`）、`list_tools(...)`、`create_session`（含 `skills.json` 快照落盘与 `initial_tasks` 原子建板）、`open_session`、原生存储级 `fork_session`（含 `skills.json` 同步拷贝）、`list_sessions`、`delete_session`（含 `skills.json` 清理）与单飞 `close()`。
- `implementation.py`：计算实现指纹版本 `version: 5` 的 `implementationHash`，覆盖会话可达 Profile（根 Profile + `delegation.allowedProfiles` 闭包 + 会话已持久化子对话 Profile，含 `toolPool`）、核心池工具定义（含 `kind`/`group`/`delivery` 与参数 Schema）、`workspaceInstructions`、`completion` 结算声明与 `taskBoard` 配置（不含动态 `tool_groups`）。
