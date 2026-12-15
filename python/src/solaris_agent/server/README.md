# `server/` 模块

位于 L5（进程内宿主服务门面），管理 `AgentServer` 启动装配、声明式存储布局与跨平台卷/会话排他锁、大小写不敏感文件系统底层身份反查（`(st_dev, st_ino)` / `realpath.casefold()`）、细粒度 `asyncio.Condition` 非阻塞会话生命周期协调（`_opening_sessions`、`_surface_updating`、`_exclusive_ops`、`_fork_readers`、`_deleting_sessions`、`_inflight_readonly_ops`）、容错会话摘要枚举、100% 无锁只读会话检视以及单一原子热更新 `update_surface`。通过 `contextlib.AsyncExitStack` 按 `session_id` 升序批量获取全部已打开会话的 `_commit_lock`，确保多会话热更新严格无死锁；存储分叉与表面求值分别下沉至 L2 `storage/fork.py` 与 L3 `surface/`。

## 文件说明

- `__init__.py`：导出本模块自身符号 `AgentServer` 与 `create_agent_server`（`intersect_group_patterns` 由包根 `__init__.py` 直接从 L3 `surface/` 导出；`HostSurfaceSnapshot` 与 `ToolGroupState` 为内部快照类型，不从包根暴露）。
- `agent_server.py`：`create_agent_server` 同步校验入口（含触盘/加锁/MCP/`SkillLoader` 绑定前同步校验的进程级默认 `watch: WatchServerOptions | dict` 与纯运行期 `model_error_policy`［兼容 `modelErrorPolicy` XOR `model_error_policy`，拒绝 `None`/非可调用/类/`async def` 报 `400 invalid-server-config({field: "modelErrorPolicy"})`］参数，二者均不计入 `implementationHash` v7 且不随 `update_surface` 热更；自 L4 `runtime/tools/mcp_tool.py` 消费可选 stdio MCP 源）与精简 `AgentServer` 门面（私有 `_surface`，移除公开 `surface` 属性，公开只读目录属性 `profiles`/`providers`/`registered_tools`/`skills` 返回保留可调用引用的深拷贝隔离副本，并暴露只读 `watch` 与 `model_error_policy` 属性；提供 O(1) 缓存 `model_defaults()`、细粒度 `asyncio.Condition` 状态机、单飞 `close()`，并将只读查询与写路径会话生命周期分别委托至 `session_readonly.py` 与 `session_lifecycle.py`）。
- `session_readonly.py`：独立抽离的 100% 无锁、零副作用、支持协作取消的只读查询实现（`list_session_summaries_impl` 与 `inspect_session_impl`）。
- `session_lifecycle.py`：独立抽离的非阻塞、支持协作取消与失败回滚的会话生命周期实现（`create_session_impl`、`open_session_impl`、`fork_session_impl`、`delete_session_impl`）。
- `summaries.py`：共享 `SESSION_ID_RE` 与零锁零写盘逐项容错会话摘要扫描（`format_ok_session_summary`、`scan_single_session_summary`）以及钉死 `(fd, snapshot_limit_offset)` 的无锁只读打开 `open_session_inspector_sync`。
- `surface_update.py`：单一原子热更新 `execute_update_surface`（等待 `_opening_sessions == 0` -> `_surface_updating` -> `AsyncExitStack` 升序 `_commit_lock` -> 快照切换并在同同步轮次原子提交 `SkillLoader` 状态、以 `phase="surface_update"` 推进兼容活会话的 `BINDING_KEY`、`IN_COMMIT_LOCK_SESSIONS` 重入防护、零盘读引用完整性校验 `validate_open_sessions_referential_integrity`、基于 `asyncio.Future` 的闭包刷新租约排空器 `ToolLeaseTracker` 及 `tools_changed`/`skills_changed` 事件广播）。
