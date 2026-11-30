# `server/` 模块

进程内宿主服务层，负责声明式存储布局、启动期布局错配防护、卷/会话排他锁管理、大小写不敏感文件系统别名防线、跨 Profile/Tool/Provider 交叉校验、每会话实现指纹及会话打开/创建/分叉/删除生命周期。

## 文件说明

- `__init__.py`：导出 `AgentServer`、`create_agent_server`、`compute_session_implementation_hash`。
- `agent_server.py`：`create_agent_server` 同步校验 `data_dir` 与 `storage`（先于触盘建目录/加锁，违规报 `400 invalid-server-config`，失败不泄漏锁），获取卷锁后执行零写入 `detect_storage_layout_mismatch`（错配立即释锁并报 `409 storage-layout-mismatch`），默认挂载 `DefaultProtocol` 并支持 `resolve_spawn_metadata` 钩子；`AgentServer` 按 `lock_scope="volume" | "session"` 持有卷锁或每会话排他锁，维护 `_open_by_identity` 与 `_deleting_by_identity` 日志底层文件身份反查表并在冷读取时核验权威 `session:meta.sessionId`（大小写不敏感文件系统上已打开别名报 `409 session-already-open`，删除中别名报 `409 session-busy`，已关闭别名报 `404 session-not-found`）；提供 `create_session`（含 `initial_tasks` 原子建板与持锁原子回滚）、`open_session`（零孤儿目录/锁，等待在途关闭完成）、原生存储级 `fork_session`（静默校验、跨 `await` 重验关闭态与目标槽位、`lock_scope="session"` 下无 `point_id` 持源锁至附件复制完毕、历史 `point_id` 单次 `read_bytes()` + `Journal(..., read_only=True)` 无锁跨进程切分、按存储所有权 Schema 槽位校验必选 `<sha256>` 附件完整性、二进制 LF 写盘 + `fsync` + `os.replace` + 父目录 `fsync`、目标锁原子移交与覆盖打开阶段的持锁回滚）、`list_sessions`、`delete_session`（拒绝直接删除未打开的非静止崩溃会话报 `409 session-busy`，防并发删除与关闭期抢锁，POSIX 下严禁解锁后 `unlink` 原锁路径，持锁原子 rename 至 `.delete-*`/`.delete-lock-*` 后解锁清理）与同步置 `_closed = True` 的单飞 `close()`。
- `implementation.py`：按会话计算可达 Profile（根 Profile + `delegation.allowedProfiles` 闭包 + 会话中已持久化子对话 Profile）、完整工具参数 Schema、`completion` 结算策略声明（`hasSettlePolicy`、`settlePresetNames`、`maxSettleBounces`）与 `taskBoard` 配置的 `implementationHash`。
