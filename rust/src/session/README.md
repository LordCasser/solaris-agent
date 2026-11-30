# `session/` — 会话生命周期、多分支时间线与公开通道层

本目录承接单个持久化会话的全部运行时协调，包括 `Session` 顶层句柄、短锁 `SessionState` 与 JSONL 提交、时间线分叉/多分支回退、`Directive` 归一化与单飞幂等、多对话注册表 `ConversationRegistry`、持久化人机交互 `InteractionChannel` 及事件流 `WatchStream`。对应模块入口为 [../session.rs](../session.rs)。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [session.rs](session.rs) | `Session`、`SessionState` 与 `PostEventOptions` 核心：持有共享 `Arc<RwLock<Arc<HostSurfaceSnapshot>>>`、`InFlightToolTracker`、`skills_path`/`LoadedSkillSnapshot`、内存覆盖层 `memory_overrides`/`overrides_rev` 与 `pending_spawn_profiles`；在 `with_state` 中装入 `CommitReentrancyGuard` 防重入死锁；暴露 `set_overrides`（`Memory` / `Session` 双作用域并推送 `tools_changed`）、`overrides`、`list_tools`、`submit`/`submit_parts`/`post_event`/`directive`/`resume`/`rewind`/`compact`/`task_board`/`activity`/`cancel_conversation`/`recover`/`when_idle`/单飞 `close`、两阶段预留 `spawn_child` 与漂移重绑 `rebind`（缺引用 Profile 返回 `404 profile-not-found`） |
| [timeline_commit.rs](timeline_commit.rs) | 实现 `commit_with_timeline_point`、`commit_accounting_changes`（纯计费追加不推进 `branch.head`）、`safe_points` 与 `rewind_to_safe_point`（含 `session:overrides` 与 `conv:<cid>:board` 在内的全量分支作用域键还原/墓碑化 + 原子 `reconcile_binding` 回调 + 操作幂等与 CAS 校验） |
| [directive.rs](directive.rs) | 四控制动词（`followUp`/`steer`/`interrupt`/`cancel`）、强类型 `DirectiveBehavior` 枚举（支持 `Tools(None)` 清空收窄及纯工具池边界校验 `403 tool-outside-pool`）与九项单例配置槽及多模态图文 `message` 预检、锁外大图片落盘与可交换指纹哈希计算 |
| [registry.rs](registry.rs) | `ConversationRegistry`、`ConversationHandle` 与 `ProbeOptions`（支持 `SidebandToolsMode`）：树拓扑创建（含 `metadata` 持久化、`initial_tasks` 播种、`toolPool` 委派单调收敛代数及 `pending_spawn_ids`/`pending_spawn_profiles` 预留计入）、单焦点 `foreground`、父关闭重挂载（绝不扩宽或将 `locked` 转为 `dynamic`）及 `list_tools`/委派/旁路/`probe_with`/`task_board`/`post_event` 快捷入口 |
| [interactions.rs](interactions.rs) | `InteractionChannel` 与 `InteractionSubscription`：持久化 `ask_user`/`tool_approval` 创建（先提交后广播）、定时器超时结算、`resolve()` 幂等与 409 冲突防护、冷恢复重挂 |
| [watch.rs](watch.rs) | 每订阅者有界队列（128 条 / 1 MiB）异步 `WatchStream`（首帧 `snapshot`、全生命周期与进度事件、溢出返回 `503 slow-observer(lastCommitSeq)`） |
