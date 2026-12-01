# `server/` 模块

位于 L5（进程内宿主服务门面），管理 `AgentServer` 启动装配、声明式存储布局与跨平台卷/会话排他锁、大小写不敏感文件系统底层身份反查（`(st_dev, st_ino)` / `realpath.casefold()`）、会话生命周期以及单一原子热更新 `update_surface`。通过 `contextlib.AsyncExitStack` 按 `session_id` 升序批量获取全部已打开会话的 `_commit_lock`，确保多会话热更新严格无死锁；存储分叉与表面求值分别下沉至 L2 `storage/fork.py` 与 L3 `surface/`。

## 文件说明

- `__init__.py`：导出本模块自身符号 `AgentServer` 与 `create_agent_server`（`HostSurfaceSnapshot`、`ToolGroupState`、`intersect_group_patterns` 由包根 `__init__.py` 直接从 L3 `surface/` 导出）。
- `agent_server.py`：`create_agent_server` 同步校验入口（支持服务器级 `skills` 与统一 `resolve_spawn`，显式拒绝已移除的 `resolve_spawn_metadata`）与精简 `AgentServer` 生命周期管理（卷/会话排他锁、卷级 CAS `.skill-blobs/` 目录、`_open_by_identity` / `_deleting_by_identity` 文件身份反查、Schema v6 前置检查、`list_tools`、`list_skills`、带 `skills`/`instruction_preset` 的 `create_session`、`open_session`、`fork_session` 编排、`list_sessions`、`delete_session`［保留 `.skill-blobs/`］与单飞 `close()`）。
- `surface_update.py`：单一原子热更新 `execute_update_surface`（`_update_lock -> AsyncExitStack 升序 _commit_lock -> 快照切换`、`IN_COMMIT_LOCK_SESSIONS` 重入防护、全分支引用完整性校验 `validate_open_sessions_referential_integrity`［含 `instructionPreset`/`settlePreset`］、基于 `asyncio.Future` 的闭包刷新租约排空器 `ToolLeaseTracker` 及全分支 `prev -> candidate` `409 skill-in-use` 守卫的卷级 CAS 两阶段原子技能刷新）。
