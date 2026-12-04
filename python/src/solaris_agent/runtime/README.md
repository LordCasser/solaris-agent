# `runtime/` 模块

位于 L4（五层执行内核层），遵循 Python 扁平模块化原则：高内聚的 `taskboard.py`、`interaction.py`、`sideband.py` 直接作为单文件模块置于本目录，具备多职责切面的子系统组织为子包。所有内部依赖构成严格无环 DAG（零子包/模块 SCC）：

```text
{prompts/, tools/, scheduler/, taskboard.py, interaction.py}
    └──▶ {collaboration/, context/}
              └──▶ sideband.py
                        └──▶ execution/
```

仅向下依赖 L0–L3，不反向依赖 L5（`observation/`、`session/`、`server/`）；跨层宿主能力通过 duck-typed `host` 协议方法注入（如 `host.run_with_commit_lock`、`host.total_session_tokens`、`host.commit_changes`）。

## 文件说明

- `__init__.py`：声明 `runtime` 命名空间包（各调用方按职责显式导入，避免包初始化副作用与环路）。
- `taskboard.py`（叶子模块）：Layer 5 渐进式 `task_board` 内置工具声明与参数校验（`TASK_BOARD_TOOL_NAME`、`build_task_board_tool`、`parse_task_board_arguments`）、拓扑可见性判定（`can_read_conversation_task_board`）、瞬态 Layer 7 提醒构造（`build_task_board_layer7_notice`）、单 `rev` 有界 `requireCleanOnSettle` 守卫（`check_task_board_clean_on_settle`）与工具执行器（`execute_task_board_tool`，关闭/正在关闭态零写回）。
- `interaction.py`（叶子模块）：Layer 5 持久化人工交互层，收敛 `InteractionChannel`（基于 `Journal` 持久化、`asyncio.Future` 挂起与 `util.time.call_later` 有界计时，含关闭/正在关闭态防挂起与结算清理）、`ask_user` 内置工具与超时降级回执（`ASK_USER_TOOL_NAME`、`build_ask_user_tool`、`parse_ask_user_arguments`、`ask_user_timeout_receipt`、`ask_user_fail_timeout_receipt`）以及 fail-closed 三级工具审批门控（`evaluate_tool_approval`、`approval_denied_receipt`、`approval_timeout_receipt`）。
- `sideband.py`：Layer 3 非侵入旁路采样原语 `run_sideband` 与受控写回器 `SidebandCommit`（覆盖 `sideband`/`probe`/`compaction`/`recall` 四类用途；在单次同步 `_commit_lock` 内捕获闭合快照并先经 `resolve_effective_provider` / `strip_model_transport_overrides` 物化模型有效接入配置再读取有效 `credentialRef`，支持 `tools_mode="inherit"|"disabled"`；针对 `purpose == "compaction"` 解耦输出预算［移除旧版 `4096` 硬锁，默认 `default_compaction_max_output_tokens(entry)`］与推理强度［绝不盲目继承主对话 `effort`，Profile `compaction.effort` 不被活跃模型支持时安全省略降级］，在 `invalid-output` 详情附带 `stopReason`，并向 `build_wire_payload` / `request:<ref>` 透传 `activeModelKey`/`activeModelBindingHash`/`modelBindingHash` 与 `can_configure`；按 `Profile.limits.modelRetry` 在同一冻结请求内执行带凭据重解析的步内退避重试、发射省略 `turnId` 的 `attempt_retry` 事件并经 `in_flight_pending` 守卫保证退避睡眠取消绝不覆写已提交终态 `:k` 或写入幽灵 `:(k+1)`，在成功/失败/取消路径完整落盘 `usage`、协议确认 `finalFields` 与经 `public_diagnostics` 净化的 `error.details`，在锁外执行 `on_complete` 并立即 `seal()` 后 CAS 写回 `stagedBackfills`/`CompactionView`；对处于 `closing_conversations` 或 `lifecycle == "closed"` 的目标，只读 `sideband`/`probe` 采样不受阻断但 `SidebandCommit.record_synthetic_exchange` 与变更刷盘静默跳过目标写回）。

## 子模块

- [prompts/](prompts/README.md)：随 wheel 分发的 8 份系统提示词资产与缓存加载器（叶子层）。
- [tools/](tools/README.md)：纯叶子工具基础件——参数外化与校验、内容寻址证据存储、有界模型回执投影、调用记录、参数 Schema 校验与 `submit_turn_output`（叶子层）。
- [scheduler/](scheduler/README.md)：基于 `asyncio.Task` 的五车道重叠 `TurnScheduler`、异步调度状态机与有界后台任务管理器（叶子层）。
- [collaboration/](collaboration/README.md)：Layer 3 持久化 `Inbox`、四源唤醒 `observe`、防死锁 `DependencyWaitGraph` 与 `spawn` / `configure` / `ask` / `send` / `cancel` / `close` 跨对话协作工具。
- [context/](context/README.md)：Layer 4 四段工具装配（`tool_assembly.py`）、消息构建与历史工具折叠、闭合上下文单元、选择性压缩计划、冻结请求装配、统一出生绑定与 O(1) 校准模型选择（`selection.py`）及异步调度结果投影。
- [execution/](execution/README.md)：Layer 2 11 相位 `ConversationTurnDriver`、边界提交漏斗（含 `route_handoff`）、冻结请求采样（含发送前超窗拒绝与上游 `context-overflow` 单次 `BlockingCompact` 重发）、批量准入与领域/内置工具派发、五步 `CompletionGate`、三维配额、单飞选择性压缩、物理序历史召回与两阶段崩溃恢复。
