# `session/` 模块

位于 L5（`asyncio` 单事件循环会话协调门面），串行化单会话内的全部状态写入与 `Journal` 提交。并发读写协调依赖单事件循环与两项 Python 运行时不变量：

- **无 `await` 同步提交段**：所有落盘变更经 `Session.run_with_commit_lock(sync_fn)` 在 `self._commit_lock`（`asyncio.Lock`）内同步执行，并用 `contextvars.ContextVar`（`IN_COMMIT_LOCK_SESSIONS`）拦截回调内的可重入 `update_surface` / `set_overrides`。
- **单飞并发去重与幂等关闭**：同 `(conversationId, requestId)` 并发指令经 `asyncio.Future` + `asyncio.shield` 合并为单次落盘；`Session.close()` 同步置 `_closed = True` 并复用同一 `asyncio.Task` 排空驱动、压缩、后台任务与 HITL 通道后在 `finally` 中关闭日志并回调释放会话锁。

## 文件说明

- `__init__.py`：导出本模块自身符号 `Session`、`SessionInspector`、`ConversationHandle`、`ConversationRegistry` 及指令/时间线辅助函数（`InteractionChannel` 与 `WatchStream` 由包根 `__init__.py` 直接从 `runtime/interaction.py` 与 `observation/` 导出）。
- `session.py`：精简 `Session` 协调器，负责 `Journal`/表面/配额/卷级 CAS 技能快照生命周期、活动分支结构化 `implementation_info()` 与零拷贝 `OverlayRecords` `BINDING_KEY` 对账（`build_binding_reconciliation_change`）、`run_with_commit_lock`、提交边界 `WatchStream` 发射、只读视图与索引读入口（`messages_page`/`message_summaries`/`tool_facts_by_refs` 及分支感知 `tool_facts`/`tool_value`）、跨对话协作宿主钩子、`when_idle` 与单飞 `close()`。
- `inspector.py`：100% 无锁、零副作用、时间点钉死 `(fd, snapshot_limit_offset)` 的同步只读检视句柄 `SessionInspector`（支持 `view()`［11 字段 `InspectorSessionView`］、`conversations()`、`messages_page()`、`message_summaries()`、`tool_facts()`、`tool_facts_by_refs()`、`tool_value(call_ref, branch_id=...)`、`usage()`、`list_safe_points()`、上下文管理器及幂等 `close()` -> `503 session-closed`）。
- `conversation.py`：公开每对话句柄 `ConversationHandle`（`record`、`messages`、`messages_page`、`message_summaries`、`tool_facts_by_refs`、`turns`、`activity`、`context`、`context_budget`、`response`、`task_board`、`list_tools`、`submit`、`steer`、`interrupt`、`directive`、`cancel`、`resume`、`compact`、`post_event`、`sideband`、`probe`、`when_idle`、`close`）。
- `registry.py`：`ConversationRegistry`（根/子对话创建、对称 `skills`/`instruction_preset` 初始化、按需增量物化未物化 Profile 技能快照、中性 `toolPool` 单调收敛、`initial_tasks` 原子建板、`maxActiveChildren` 含预占守卫、`reparent` 单调深度收紧、前景切换与关闭）与统一两阶段短锁预占的 `spawn_child_conversation`（集成 `resolve_spawn`、取消信号竞态、`inheritSkills` 与锁内原子释放预留）。
- `directive.py`：正交 `Directive = Control × BehaviorSet` 校验（统一错误码 `skill-not-allowed`/`invalid-instruction-preset`/`invalid-settle-preset` 与 `preset=None` 清除）、联合 `B_next` 预检、交换指纹计算、原子 `BINDING_KEY` 对账、并发单飞执行（`execute_directive_entry`）、空闲后跟随排空（`drain_one_follow_up`）、暂停恢复（`resume_conversation`）与全子树单批原子取消（`cancel_session_conversation`）。
- `overrides.py`：三层工具覆写查询与更新（`get_session_overrides`、`set_session_overrides`，支持 `scope="memory"|"session"` 与 `tools_changed` 事件发射）及对话级 6 态工具枚举（`list_session_tools`）。
- `timeline.py`：零全表拷贝的时间线安全点提交（`commit_with_timeline`）、分页查询（`list_safe_points`，未知 `branch_id` 统一报 `404 branch-not-found`）、带目标分支引用/结构核验、`CompactionView`/`TaskBoard`/`session:overrides` 继承与 `BINDING_KEY` 对账的分支回退（`rewind_to_safe_point`、`rewind_session`）以及带精确引用错误码校验与 CAS 守卫的会话实现重绑（`rebind_session`）。
- `events.py`：宿主非人类异步事件投递（`post_session_event`），支持持久化 `Inbox` `coalesce_key` 原地合并、基于 `SecondaryMetaIndex` 零正文 `pread` 的产物可达校验与三态安全唤醒（`always` / `if_active` / `never`）。
