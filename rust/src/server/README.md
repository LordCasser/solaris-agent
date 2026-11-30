# `server/` — `AgentServer` 服务门面层（L5 顶层）

本目录位于 L5 顶层（父模块 [../server.rs](../server.rs)，`pub mod server`），负责进程内宿主服务装配与会话生命周期编排：启动期存储配置校验与错配检测、卷/会话双粒度锁托管、会话创建/打开/列举/删除/分叉（存储层分叉委托 L2 [../storage/fork.rs](../storage/fork.rs)）、单飞优雅关闭，以及单一原子表面热更新入口 `update_surface` 编排（不可变表面数据结构与工具池代数位于 L3 [../surface/](../surface/README.md)）。[../server.rs](../server.rs) 同步保留 `solaris_agent::server::surface::*` 公开重导出路径。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../server.rs](../server.rs) | 父模块声明与公开导出聚合，提供向后兼容的 `pub mod surface` 重导出块并导出 `AgentServer*` 与 `Storage*` 公开类型 |
| [agent_server.rs](agent_server.rs) | 公开选项结构（`AgentServerOptions`、`CreateSessionOptions`、`ForkSessionOptions`，并重导出 L1 `definitions::profile` 中的 `ResolveSpawnMetadataContext`/`Fn`）、`AgentServer` 核心结构与 `create_agent_server` 工厂，实现 `generation`、`list_tools`、`list_sessions`、`create_session`、`open_session` 与 `fork_session` |
| [lifecycle.rs](lifecycle.rs) | 并发状态机 `ServerLifecycle` 与 4 个 RAII 守卫（`SurfaceUpdateGuard`、`DeletingIdentityGuard`、`ServerOpGuard`、`HeldSessionLockGuard`）、会话关闭回调钩子 `make_session_hooks`、既有/新建会话排他锁获取、冷开 Schema v5 校验与注册、`delete_session` 持锁原子删盘及单飞 `close`/`Drop` |
| [surface_update.rs](surface_update.rs) | `AgentServer::update_surface` 原子热更新编排：严守 `update_mutex -> lifecycle -> 升序 Session.state -> 短暂 surface.write()` 无环锁序、全分支 `409 surface-in-use`/`409 model-in-use` 校验、闭包身份解耦与 `retired` 排空、两阶段原子 `skills.json` 刷新、兼容会话 `BINDING_KEY` 同步与 `tools_changed` 广播 |
