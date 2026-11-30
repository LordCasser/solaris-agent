# `session/` 模块

单会话协调核心，串行化所有状态变更与 `Journal` 提交，统一暴露多对话注册表、正交指令事务、有界观察流、持久化 HITL 通道、分支时间线 `rewind` 与 `SIGKILL` 恢复。

## 文件说明

- `__init__.py`：导出 `Session`、`ConversationHandle`、`ConversationRegistry`、`InteractionChannel`、`WatchHub`、`WatchStream` 及指令/时间线辅助函数。
- `session.py`：`Session` 主协调器（动态读取 `HostSurfaceSnapshot` 与冻结 `LoadedSkillSnapshot`、在 `run_with_commit_lock` 内维护任务级 `IN_COMMIT_LOCK_SESSIONS` 可重入防护、支持三层工具覆写 `set_overrides(..., scope="memory"|"session")` / `overrides()`、6 态工具视图 `list_tools(...)`、单飞 `close()` 与 `try ... finally` 保底释放会话锁回调、单飞幂等 `directive`、多模态 `.bin` 落盘后单批原子提交、提交边界 14 类 `watch` 事件自动发射含 `tools_changed` / `task_board` / 带 `pauseNote` 的 `conversation_state`、`spawn_child` 并发预占登记待落盘 Profile/Model 供 `update_surface` 引用检查与取消防孤儿、`task_board()`/`activity()` 只读查询、`post_event`、`context()`/`context_budget()`、`compact(focus=..., model=..., tools_mode=...)`、`recover`、`cancel_conversation`、`rebind` CAS（缺失持久化 Profile 报 `404 profile-not-found`）、`rewind`、`update_limits` 与 `when_idle`）。
- `registry.py`：`ConversationHandle`（含 `list_tools()`、`task_board()`、`steer()`、`interrupt()`、`post_event()`、`context()`、`context_budget()`、`compact(tools_mode=...)`、`sideband(tools_mode=...)`、`probe(tools_mode=...)`）与 `ConversationRegistry`（支持 `<= 16 KiB` 自定义 `metadata` 与 `initial_tasks` 原子创建，按中性 `toolPool` 委托规则收敛子对话池并省略默认 `activeBinding.tools`，计入预占槽位的 `maxActiveChildren`、`reparent` 严禁放宽 `toolPool` 或将 `locked` 转为 `dynamic` 与后代树查询）。
- `directive.py`：`Directive = Control × BehaviorSet` 槽位去重（含 `tools: list[str] | None` 池边界内收窄与 `None` 清除收窄，越界报 `403 tool-outside-pool`、`allowAskUser`、`settlePolicy` 与多模态图文 `message`）、冲突检测（`conflicting-behaviors`）、`settlePresets` 存在性校验、目标态 `B_next` 与 `modality-not-supported` 联合预检及稳定指纹计算。
- `interactions.py`：持久化待回复 `InteractionChannel`（单批原子创建、有界在线/离线超时、幂等 `resolve`、`subscribe(replay_pending=...)` 全状态广播与原子批量取消）。
- `timeline_commit.py`：静默安全点判定 `point_ready`、分页 `list_safe_points` 与带 `CompactionView`、`conv:<cid>:board` 及 `session:overrides` 分支恢复/墓碑化的 `rewind_to_safe_point`。
- `watch.py`：每订阅者独立有界队列（最多 128 条或 1 MiB）的 `WatchStream` 与 `WatchHub`（首帧 `snapshot`、按 `conversation_id` 过滤、14 类事件含 `tools_changed`、慢消费清空缓冲并抛 `503 slow-observer(lastCommitSeq)`）。
