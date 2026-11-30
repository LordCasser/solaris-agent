# `server/` — 服务装配、声明式存储与会话生命周期入口层

本目录实现 `AgentServer`：负责同步校验 `StorageOptions` 声明式存储布局与配置、校验与冻结 Profile/Tool/Provider 配置、计算确定性 `implementationHash`、按 `StorageLockScope::Volume | Session` 管理卷级或会话级排他 `VolumeLock`，以及协调会话的创建、冷开、跨进程安全点分叉、列举、持锁原子删除与单飞优雅关闭。对应模块入口为 [../server.rs](../server.rs)。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [agent_server.rs](agent_server.rs) | 实现 `AgentServerOptions`（含 `storage` 与 `.with_storage`/`.with_lock_scope`/`.with_lock_file`/`.with_layout`/`.with_sessions_dir`/`.with_journal_file` 构建器）、`CreateSessionOptions`、`ForkSessionOptions`、`AgentServer` 与 `create_agent_server`：启动期执行 `detect_storage_layout_mismatch`（错配即释锁返回 `409 storage-layout-mismatch`）；以 `ServerLifecycle`（`active_ops`/`closing`/`exclusive_ops`/`open_by_identity`/`deleting_by_identity`）+ RAII `ServerOpGuard`/`DeletingIdentityGuard` 串行化创建/打开/删除/分叉并拦截大小写不敏感 FS 活会话别名（冷读核对权威 `session:meta.sessionId` 返回 `404` 且不污染规范索引）；保障单飞 `close(&self)` 排空后再释放 `VolumeLock`、以 `HeldSessionLockGuard` 取消安全转移会话锁所有权（防 future 取消泄漏与无锁删盘）、以 `registered: AtomicBool` 隔离未注册回滚 `Session` 的宿主回调、实现持锁原子 `rename` 删除/回滚及双模式 `fork_session`（头部 fork 持源锁至附件复制完成；历史 `point_id` fork 走 `read_only: true` 零源锁单次快照并校验存储槽必选附件） |
| [implementation.rs](implementation.rs) | 基于规范化 JSON 计算 `implementationHash`（纳入 Profile 模型/工具/限制/完成策略与 `hasSettlePolicy`/`settlePresetNames`/`maxSettleBounces`/`taskBoard`、HITL 配置及每个注册工具属性），用于冷开时检测代码漂移 |
