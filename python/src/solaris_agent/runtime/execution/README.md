# `runtime/execution/` 模块

位于 L4 顶层子层（Layer 2 异步执行引擎），以单事件循环协调器 `ConversationTurnDriver` 编排 11 相位 ReAct 主循环。所有状态落盘经 `host.run_with_commit_lock` 同步执行，模型流式调用、工具协程、审批等待、压缩任务与取消收敛均在锁外异步推进，按自然执行阶段拆分为单职责模块。

## 文件说明

- `__init__.py`：聚合导出 `ConversationCompactor`、`ToolWatchdog` 与 `TurnQuotaTracker`。
- `turn_driver.py`：精简 11 相位 `ConversationTurnDriver` 协调器，负责 Turn Start 锁定不可变内存 `HostSurfaceSnapshot`、经 `binding_fallback` 在锁定表面上解析每步有效绑定、暴露 `in_delegation_gate_wait` 状态支撑 POSIX `SIGTTIN` 传递冻结判定、区分中断边界谓词、主循环 `asyncio.Task` 生命周期、异常收敛透传与取消收敛。
- `boundary.py`：单写者 `BoundaryCommit` 漏斗（`run_boundary_commit`）与共享 `project_and_validate_binding_with_fallback`，在叠加排队 `interrupt`/`steer` 增量前后均经 `binding_fallback` 物化回落绑定并透出 `conversation_binding.fallbackReason`（当次显式非法入参仍严格 `400`），原子吸收 `stagedEvents`、未投递且未观测的同轮 `delegation_settled` 事件、持久化 `Inbox`（单条 `role: "event"`）、晚到异步调度结果（单条 `role: "event"`）、以紧凑墓碑回收排队指令、触发 `BINDING_KEY` 原子对账、按 `confirmed_session_tokens_lower_bound` 执行 Tier 3 `maxSessionTokens` 水位暂停检查（触发 `WUNTRACED` 结案运行中与选择性回收排队委派），并在暂停/配额检查之后对实际路由变化（含回落切换模型）单次原子追加单条原生 `role: "event"` `route_handoff`。
- `sampling.py`：单步请求装配、O(1) 确认校准压缩触发（省略 `Profile.context.compaction` 时禁用全部自动压缩）与发送前超窗拒绝、模型有效配置物化与步内退避重试、上游 `context-overflow` 单次 `BlockingCompact` 全新冻结请求重发、接纳 `call:<ref>` 持久化 `replay: "safe" | "unsafe"` 属性，以及 Commit 1 物理行预算与分级工具参数摘要。
- `dispatch.py`：模型响应 `BatchAdmit` 批量准入（工具输出上限接入 `binding_fallback` 内存解析，终态 `write_call_terminal_locked` 保全 `call.replay`）、五车道调度编排与声明序配对落盘（`commit_batch_receipts` `PairReceipts` 仅在成功落盘、`targetTurnId is not None` 且 `item.lastTurnId == delegation.targetTurnId` 及终态/暂停匹配时标记 `observedByDelegator = True`）。
- `domain_dispatch.py`：领域工具执行管线（三处派发前原子复核并在 `dispatchStarted=True` 线性化点落盘 `call.replay`、非阻塞审批挂起与分离监控清理、工具租约、进度回调与动态上限投影）。
- `builtins.py`：全部保留内置系统工具的运行时分发执行（接入 `conversation_delegate`、`conversation_spawn(prompt?)`、`conversation_configure`、`conversation_terminate`、`conversation_observe`、`conversation_ask`、`conversation_send`、`read_artifact`、`recall_context`、`load_skill`、`search_skills`、`task_board`、`background_task` 与能力感知有界错误回执，匹配 `max-open-children` 并指引 `conversation_terminate`）。
- `commit_batches.py`：通用有界分批提交器（`CLOSE_BATCH_CAP_BYTES = 524_288`、`commit_bounded_settlement_batches` 与 `commit_bounded_changes`，为取消、子树终止、超宽子树重挂载、`ephemeral` 自动关闭与崩溃恢复共享，预留 `2048 B` 时间线信封确保物理行 `<= 512 KiB` 并严格维护原子不变量）。
- `settle.py`：五步通用 `CompletionGate`（`drain_scheduled_tools_for_gate`、按委派子 Turn 解耦的 `drain_delegations_for_gate`、O(当轮委派数) 零历史 `pread` 检查、`strict_mode_nudge`、`task_board_settle_reminder`、`completion_settle_feedback`、`Paused(host_pause)` 触发 `WUNTRACED` 结案、`complete_turn`/`fail_turn` 同批原子结算 `delegation:*`、物化清空 `stagedEvents = []` 与带根守卫及有界分批提交的 `ephemeral` 自动关闭 OTP `DOWN`）。
- `compaction.py`：单飞选择性压缩协调器 `ConversationCompactor`（提供 `running_task(cid)` 与 `all_running_tasks()` 供对话级与会话级 `when_idle` 等待，任务退出时触发 `host.notify_state_change()`；双水位与手动覆盖压缩、接入 `binding_fallback`、按 `availableInputTokens` 自动二分拟合最长闭合前缀、封闭 `compaction_settled` 报告与关闭态清理）。
- `recall.py`：按物理消息序检索已压缩历史原文的内置 `recall_context` 执行器（支持 `"event"` 角色并透传 `event` 字段；开启 `recall.synthesis` 时在发起 `purpose="recall"` 旁路采样前按 `availableInputTokens` 预检预算，超限时零模型请求平滑回退 verbatim / `p1.`）。
- `recovery.py`：冷打开后显式两阶段崩溃恢复主收敛（`pair_unpaired_calls_locked`、`recover_session`，优先按幂等 BFS 与 `<= 512 KiB` 分块收口未完成 `subtree-reparent:<targetId>` 并墓碑清除屏障，严格保留 `pauseReason != "implementation-drift"` 的用户/配额/宿主暂停态、对未关闭非暂停对话已落盘 `status == "resolved"` 的 `ask_user` / `tool_approval(approved=False)` 保留已确认人类回答与拒绝回执并完整配对 `role: "tool"`、结算遗留 `pending` `attempt:*` 与严格按持久化 `call.replay`［`is_persisted_call_replay_safe`］区分已派发非幂等调用 `interrupted-unknown` + `effectUncertain: True`、收口未完成 `subtree-close:<root>` 与已 `'closed'` 子树、覆盖 4 类委派恢复并重建 `wait_graph`）。
- `recovery_hitl.py`：独立抽离的未过期 HITL 交互续跑与中断竞速模块（`await_interaction_or_abort`、`commit_recovered_call_terminal`、`resume_recovered_interactions`，执行 Point 3 派发前原子复核与恢复后调用收口，单项依赖 `recovery.py` 保持零环路）。
- `quotas.py`：三维正交配额与看门狗（`TurnQuotaTracker`、`ToolWatchdog`）。
