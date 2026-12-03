# `runtime/execution/` 模块

位于 L4 顶层子层（Layer 2 异步执行引擎），以单事件循环协调器 `ConversationTurnDriver` 编排 11 相位 ReAct 主循环。所有状态落盘经 `host.run_with_commit_lock` 同步执行，模型流式调用、工具协程、审批等待、压缩任务与取消收敛均在锁外异步推进，按自然执行阶段拆分为单职责模块。

## 文件说明

- `__init__.py`：聚合导出 `ConversationCompactor`、`ToolWatchdog` 与 `TurnQuotaTracker`。
- `turn_driver.py`：精简 11 相位 `ConversationTurnDriver` 协调器，负责 Turn Start 锁定不可变内存 `HostSurfaceSnapshot`（`_pinned_core`，零磁盘技能快照读取）、主循环 `asyncio.Task` 生命周期、将受控模型诊断与 `ServiceError.details` 透传至 `fail_turn`、中断/转向入队与取消收敛。
- `boundary.py`：单写者 `BoundaryCommit` 漏斗（`run_boundary_commit`）、支持属性/字典双访问的 `CallbackContext`、`conv_meta_pair` 与 `apply_binding_behaviors`（支持 `instructionPreset` 与 `preset=None` 清除，并在跨模型切换未显式覆盖时自动将不兼容 `effort` 显式置 `None` 及按新模型上限钳位 `maxOutputTokens`），原子吸收 `stagedBackfills`、持久化 `Inbox`、晚到异步结果、转向/中断指令、触发 `BINDING_KEY` 模型切换原子对账并执行 Tier 3 会话 Token 门限暂停检查。
- `sampling.py`：单步请求装配（基于 Turn-Start 锁定的不可变 `HostSurfaceSnapshot` 渲染 Layer 3 技能）、压缩水位触发、同一冻结请求 `request:<ref>` 内的受控步内退避重试循环（按 `Profile.limits.modelRetry` 与封闭 4 码可重试集递增编号持久化 `attempt:<ref>:1, 2, ...`、每次重发前重新解析凭证、严格遵循 `cancel > interrupt > turnDurationMs > stream-idle-timeout` 抢占优先级与 0ms 退避睡眠抢占、退避唤醒后提交前递增 `maxTurnModelCalls`、实时重读 `effective_limits` 界定 `turnDurationMs` 并修复在途超时遗留 `pending` 泄漏且保留部分 `usage`/`finalFields`、发出三语言对齐 `delta`［含 `requestRef`/`attempt`/缺省 `blockIndex` 回退/1 基 `sequence`/空文本过滤］与第 17 类 `attempt_retry` 事件、经 `public_diagnostics` 净化持久化 `attempt.error.details` 与 `fail_turn` 详情、在超限参数 Commit 1 记录 `argumentsBytes`）与终态尝试记录（`build_step_payload`、`apply_compaction_watermarks`、`record_attempt_terminal`、`execute_sampling_step`）。
- `dispatch.py`：模型响应 `BatchAdmit` 批量准入、批量上下文跟踪、五车道调度编排与声明序配对落盘（`BatchContext`、`commit_batch_receipts`、`execute_tool_batch`，保留 `argumentsBytes` 且系统内置工具不往 `schedule["content"]` 重复写 20–32 KiB 载荷）。
- `domain_dispatch.py`：领域工具执行管线（`schedule_domain_tool_call`），含三处派发前原子复核（点 1 审批前、点 2 派发前 `tool-disabled`/`tool-changed` 零执行守卫）、非阻塞审批挂起（保留既有 `call:*` 的 `createdAt` 等持久字段）、工具租约跟踪、`reportProgress` 回调与证据/`continuation` 回执持久化。
- `builtins.py`：全部保留内置系统工具的运行时分发执行（`schedule_submit_output_call`、`schedule_ask_user_call`、`schedule_conversation_tool_call`、`schedule_builtin_call`、`execute_builtin_tool`，含保 KV Cache 且严格校验 `pinned_catalog ∩ effective_allowed` 的 `load_skill({ id })`［32 KiB 内联 / `> 32 KiB` 落盘 `p1.` + `<= 8192` B 预览］、`search_skills({ query, prefix?, limit? })` 及终态自封顶旁路 `read_artifact({ artifactRef, offset?, limit? })`）。
- `settle.py`：五步通用 `CompletionGate`（`drain_scheduled_tools_for_gate`、`drain_active_children_for_gate`、`execute_completion_gate`、`complete_turn`、`fail_turn`［持久化可选 `error.details` 供 `turns()` 与 `turn_failed` 投影］），含 `strict` 校验、`TaskBoard` 洁净守卫、`onBeforeSettle`/`settlePresets`、`ctx.probe()` 与 `Paused(host_pause)`。
- `compaction.py`：单飞选择性压缩协调器 `ConversationCompactor`，经 `runtime/sideband.py` 统筹 0.75 后台异步压缩、0.95 阻塞降级压缩、带 `focus`/`model`/`tools_mode` 的手动抢占压缩与 4096 紧凑输出预算钳位。
- `recall.py`：按物理消息序检索已压缩历史原文（0-call 原文召回或经 `runtime/sideband.py` 综合提炼）的内置 `recall_context` 执行器（`INLINE_RECALL_MAX_CHARS`、`parse_recall_arguments`、`run_recall_context`）。
- `recovery.py`：冷打开后显式两阶段崩溃恢复与未过期 HITL 交互续跑（`await_interaction_or_abort`、`pair_unpaired_calls_locked`、`recover_session`、`commit_recovered_call_terminal`、`resume_recovered_interactions`，含扫描并加载完整记录结算任意编号 `number >= 1` 遗留 `pending` `attempt:*` 为 `interrupted(interrupted-by-crash)`［含 `sec is None` 回退扫描］、点 3 批准派发前原子复核及 `idle` 对话在存在 `added_receipts` 时仍独立触发排队指令/`wake=="always"` 收件箱排空）。
- `quotas.py`：三维正交配额与看门狗（`TurnQuotaTracker`、`ToolWatchdog`）。
