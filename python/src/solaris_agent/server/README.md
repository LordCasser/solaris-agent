# `server/` 模块

位于 L5（进程内宿主服务门面），管理 `AgentServer` 启动装配、声明式存储布局与跨平台卷/会话排他锁、大小写不敏感文件系统底层身份反查（`(st_dev, st_ino)` / `realpath.casefold()`）、细粒度 `asyncio.Condition` 非阻塞会话生命周期协调（`_opening_sessions`、`_surface_updating`、`_exclusive_ops`、`_fork_readers`、`_deleting_sessions`、`_inflight_readonly_ops`）、容错会话摘要枚举、100% 无锁只读会话检视以及单一原子热更新 `update_surface`。通过 `contextlib.AsyncExitStack` 按 `session_id` 升序批量获取全部已打开会话的 `_commit_lock`，确保多会话热更新严格无死锁；存储分叉与表面求值分别下沉至 L2 `storage/fork.py` 与 L3 `surface/`。

## 文件说明

- `__init__.py`：导出本模块自身符号 `AgentServer` 与 `create_agent_server`（`HostSurfaceSnapshot`、`ToolGroupState`、`intersect_group_patterns` 由包根 `__init__.py` 直接从 L3 `surface/` 导出）。
- `agent_server.py`：`create_agent_server` 同步校验入口（支持服务器级 `skills` 与统一 `resolve_spawn`，显式拒绝已移除的 `resolve_spawn_metadata`）与非阻塞 `AgentServer` 生命周期管理（细粒度 `asyncio.Condition` 状态机、强引用 `_bg_tasks` 不可取消门禁释放 `_finish_gate_release`、将 `open_session`/`fork_session`/冷 `delete_session`/`list_session_summaries`/`inspect_session` 阻塞 I/O 卸载至 `asyncio.to_thread`、两阶段 `handoff_lock` 保证工作线程错误/取消清理完毕后才置 `worker_finished` 并解除门禁、打开态 `delete_session` 跳过无谓索引落盘并在 `BaseException` 路径安全释锁、`_fork_readers` 保护源会话防并发删除及已关闭源头部分叉 `fork_source` 串行化、单飞 `close()` 严格等待在途打开/删除/只读工作线程退出）。
- `summaries.py`：零锁零写盘逐项容错会话摘要扫描（`format_ok_session_summary`、`scan_single_session_summary`：O(1) 首行 + `manifest.summary` + 尾部推进，任何尾部异常或 `current`/`branch:*`/`rewind:*` 均退化至只读 `Journal` 按权威日志精确判定，并发 `ENOENT` 静默跳过）以及钉死 `(fd, snapshot_limit_offset)`、容忍活写入残缺尾行与 `GENERATION_MISSING` 1 次重试的无锁只读打开 `open_session_inspector_sync`。
- `surface_update.py`：单一原子热更新 `execute_update_surface`（等待 `_opening_sessions == 0` -> `_surface_updating` -> `AsyncExitStack` 升序 `_commit_lock` -> 快照切换、`IN_COMMIT_LOCK_SESSIONS` 重入防护、带 O(1) 无收缩快速跳过的全分支引用完整性校验 `validate_open_sessions_referential_integrity`、基于 `asyncio.Future` 的闭包刷新租约排空器 `ToolLeaseTracker` 及全分支 `prev -> candidate` `409 skill-in-use` 守卫的卷级 CAS 两阶段原子技能刷新）。
