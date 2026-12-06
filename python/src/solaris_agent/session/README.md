# `session/` 模块

位于 L5（`asyncio` 单事件循环会话协调门面），串行化单会话内的全部状态写入与 `Journal` 提交。并发读写协调依赖单事件循环与两项 Python 运行时不变量：

- **无 `await` 同步提交段**：所有落盘变更经 `Session.run_with_commit_lock(sync_fn)` 在 `self._commit_lock`（`asyncio.Lock`）内同步执行，并用 `contextvars.ContextVar`（`IN_COMMIT_LOCK_SESSIONS`）拦截回调内的可重入 `update_surface` / `set_overrides`。
- **单飞并发去重与幂等关闭**：同 `(conversationId, requestId)` 并发指令经 `asyncio.Future` + `asyncio.shield` 合并为单次落盘；`Session.close()` 同步置 `_closed = True` 并复用同一 `asyncio.Task` 排空驱动、压缩、后台任务与 HITL 通道后在 `finally` 中关闭日志并回调释放会话锁。

## 文件说明

- `__init__.py`：导出本模块自身符号 `Session`、`SessionInspector`、`ConversationHandle`、`ConversationRegistry` 及指令校验/时间线辅助函数（`InteractionChannel` 与 `WatchStream` 由包根 `__init__.py` 直接从 `runtime/interaction.py` 与 `observation/` 导出）。
- `session.py`：精简 `Session` 协调器，内部持有私有 `_journal` 与 `_surface`（移除公开 `journal`/`records`/`surface`/`core_tools` 属性），公开只读目录属性（`profiles`/`providers`/`registered_tools`）及读入口 `get_conversation`（返回 `clone` 副本，内部热路径提供 `_peek_conversation`）与 `get_profile`（返回 `clone_preserving_callables` 副本，内部提供 `_peek_profile`）严格变更隔离；`cancel_conversation` 透传 `reclaim_queued_inputs` 并在带 `request_id` 时复用 `directive("cancel", ...)` 单飞与持久幂等/冲突路径；提供 `post_to_inbox`（无旧别名）、支持位置/关键字参数且默认前景的 `resume(conversation_id=None)` 与单锁原子 `resume_all()`、每对话在途 `sideband`/`probe` 追踪 `_in_flight_sidebands_by_conv`、以及同时覆盖驱动/压缩/在途旁路/关闭屏障/排队的 `when_idle()` 与 `when_conversation_idle(cid)`（不阻塞于兄弟对话且不因未恢复持久化 `subtree-close:*` 挂死）。
- `inspector.py`：100% 无锁、零副作用、时间点钉死 `(fd, snapshot_limit_offset)` 的同步只读检视句柄 `SessionInspector`（`usage(...)` 支持 `purpose` 过滤并严格实现 `usage-statistics@0.4.0` 暖冷等价）。
- `conversation.py`：公开每对话句柄 `ConversationHandle`（`record`、`messages`、`messages_page`、`message_summaries`、`tool_facts_by_refs`、`turns`、`activity`、`context`、`context_budget`、`response`、`task_board`、`list_tools`、统一五动词 `submit`/`steer`/`interrupt`/`directive`/`cancel`［`cancel` 经 `session.directive("cancel", ...)` 统一走请求指纹、单飞与持久幂等/409 冲突并透传 `reclaim_queued_inputs`］、`configure`、`resume`、`compact`、`post_to_inbox`、`sideband`、`probe`、`when_idle`、`terminate`；严禁暴露 `close()` 与 `post_event()`）。
- `registry.py`：`ConversationRegistry` 门面（`get`/`foreground`/`list`/`children_of`［返回 `clone` 副本隔离活动记录，内部提供 `_children_of_raw`］/`is_descendant`/`set_foreground`/`create`［校验 `maxOpenChildren` 报 `409 max-open-children({parentId, limit})`］/`reparent`［拒绝子树含任一已关闭后代报 `409 invalid-reparent(reason="subtree-contains-closed")`，补齐 `limit` 字段报 `409 max-open-children({parentId, limit})`，常规 `<= 512 KiB` 单批原子提交，超宽子树在单提交锁内通过 `subtree-reparent:<targetId>` 屏障与 `<= 512 KiB` BFS 分块可恢复提交］/`terminate`［取代 `close`］/`configure`［经 `format_host_configure_receipt` 返回结构化回执 `{conversation, applied, model, effort?, maxOutputTokens?}`］）。
- `configure.py`：宿主 `configure()` 与内置 `conversation_configure` 共享的安全边界模型/强度/最大输出配置内核（`parse_configure_patch`、`configure_conversation`、`format_host_configure_receipt`）。
- `spawn.py`：两阶段短锁预占 `_pending_spawn_bindings` 的受控子对话派生实现 `spawn_child_conversation`（校验 `maxOpenChildren` 报 `409 max-open-children({parentId, limit})`）。
- `directive_validate.py`：正交 `Directive = Control × BehaviorSet` 规范化、指纹计算（纳入 `reclaimQueuedInputs` 且容忍漂移缺档会话通用取消）与 Joint Preflight 预检（`idle` 下 `followUp` 按严格持久化 FIFO 顺序重放排队指令以与 `configure()`/`drain` 对齐，`active` 轮次保持 `interrupt > steer > followUp` 优先序）、以及恢复期未配对工具/HITL 收集辅助。
- `directive.py`：正交指令单飞并发去重入口 `execute_directive_entry`（含 `cancel` 透传 `reclaim_queued_inputs` 与单飞/持久重放冲突检验）与单批原子提交 `_execute_directive`（含 `paused(quota_paused)` `429` 零副作用预检与未过期 HITL 保护）。
- `drain_resume.py`：FIFO 顺序 `drain_one_follow_up`、前景默认 5 态 `resume_conversation(session, conversation_id=None)` 与单锁原子 `resume_all_conversations(session)`（先检验打开与 `ensure_compatible()`，锁内按 ASCII `conversationId` 升序全量预检配额与 `binding_fallback` 无半恢复态后统一提交并拉起驱动/排空）。
- `stop_settlement.py`：共享停机结算 `collect_conversation_stop_settlement_locked` / `settle_conversation_for_stop_locked`（非关闭取消支持 `reclaim_queued_inputs=False` 保留持久化 `followUp`、仅回收非 `followUp` 指令与内存 `steer`/`interrupt` 队列）、全子树取消 `cancel_session_conversation`（对目标与全部级联后代透传 `reclaim_queued_inputs` 并自动 `schedule_post_turn_drain` 排空保留的 `followUp`）与收敛式子树终止 `terminate_conversation_subtree`（经 `commit_bounded_settlement_batches` `<= 512 KiB` 可恢复分批提交）。
- `overrides.py`：三层工具覆写查询与更新（`get_session_overrides`、`set_session_overrides`）及对话级 6 态工具枚举（`list_session_tools`）。
- `timeline.py`：零全表拷贝的时间线安全点提交、`list_safe_points`、`rewind_to_safe_point`（分支键包含 `subtree-close:*` 与 `subtree-reparent:*`） / `rewind_session` 与 `rebind_session`。
- `events.py`：宿主非人类异步收件箱投递（`post_session_inbox`，保持 v7 `post_event_key` 幂等键兼容，产物校验扫描 `inbox:* ∪ delegation:*`、支持 `coalesce_key` 与三态唤醒）。
