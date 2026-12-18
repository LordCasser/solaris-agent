# `runtime/` 模块

位于 L4（五层执行内核层），遵循 Python 扁平模块化原则：高内聚的 `taskboard.py`、`interaction.py`、`model_error_policy.py`、`sideband.py` 直接作为单文件模块置于本目录，具备多职责切面的子系统组织为子包。所有内部依赖构成严格无环 DAG（零子包/模块 SCC）：

```text
{prompts/, tools/, scheduler/, taskboard.py, interaction.py, model_error_policy.py}
    └──▶ {collaboration/, context/}
              └──▶ sideband.py
                        └──▶ execution/
```

仅向下依赖 L0–L3，不反向依赖 L5（`observation/`、`session/`、`server/`）；跨层宿主能力通过 duck-typed `host` 协议方法注入（如 `host.run_with_commit_lock`、`host.confirmed_session_tokens_lower_bound`、`host.commit_changes`）。

## 文件说明

- `__init__.py`：声明 `runtime` 命名空间包（各调用方按职责显式导入，避免包初始化副作用与环路）。
- `taskboard.py`（叶子模块）：Layer 5 渐进式 `task_board` 内置工具声明与参数校验（`TASK_BOARD_TOOL_NAME`、`build_task_board_tool`、`parse_task_board_arguments`）、拓扑可见性判定（`can_read_conversation_task_board`）、瞬态 Layer 7 提醒构造（`build_task_board_layer7_notice`）、单 `rev` 有界 `requireCleanOnSettle` 守卫（`check_task_board_clean_on_settle`）与工具执行器（`execute_task_board_tool`，关闭/正在关闭态零写回）。
- `interaction.py`（叶子模块）：Layer 5 持久化人工交互层，收敛 `InteractionChannel`（基于 `Journal` 持久化、`asyncio.Future` 挂起与 `util.time.call_later` 有界计时，含 `create_pending`/`resolve`/`_expire_interaction` 在同一提交锁内先核验已终态精确重放、再以 `closed` 及内存/持久化 `subtree-close:*` 祖先关闭屏障拦截未恢复答复与过期写入并清理结算）、`ask_user` 内置工具与超时降级回执（`ASK_USER_TOOL_NAME`、`build_ask_user_tool`、`parse_ask_user_arguments`、`ask_user_timeout_receipt`、`ask_user_fail_timeout_receipt`）以及 fail-closed 三级工具审批门控（`evaluate_tool_approval`、`approval_denied_receipt`、`approval_timeout_receipt`）。
- `model_error_policy.py`（叶子模块）：服务端级同步模型错误决策策略与统一求值器（`MODEL_ERROR_PURPOSES = ("turn", "sideband", "probe", "compaction")`、`ModelErrorPurpose` 封闭 4 枚举、冻结 slotted 数据类 `DefaultModelErrorDecision`、`ModelErrorDecision`［含 `.default()`/`.retry(delay_ms=None)`/`.compact_and_retry()`/`.fail()` 及严格白名单 `Mapping` 兼容］、未经 `public_diagnostics` 裁剪且递归 `MappingProxyType`/`tuple` 只读冻结的 `ModelErrorSnapshot`［附 `upstream_type`/`upstream_code`/`upstream_message`/`status`/`transport_source`/`invalid_stream_reason` 快捷属性与 `raw: UpstreamRawError | None`］与 `ModelErrorContext`、`DEFAULT_MODEL_ERROR_POLICY`、装配期同步校验 `normalize_model_error_policy`［含拒绝 `async def` 协程与异步生成器函数］、纯默认决策 `compute_default_model_error_decision` 与锁外统一求值+硬安全护栏 `evaluate_model_error_policy`，fail-closed 拦截回调及返回值属性/键读取抛错、可等待协程［调用 `.close()` 零 `RuntimeWarning`］与非法返回报 `400 invalid-model-error-policy`）。
- `sideband.py`：Layer 3 非侵入旁路采样原语 `run_sideband` 与受控写回器 `SidebandCommit`（仅覆盖 `sideband`/`probe`/`compaction` 三类用途，拒收已移除的 `purpose="recall"` 报 `400 invalid-sideband`；按 `Profile.context.recall.spineMaxBytes` 或 `purpose == "compaction"` 加载已压缩原文以投影 `<unit_spine>`，并在 `tools_mode="inherit"` 透传 Layer 4a `<recall_context>`、`tools_mode="disabled"` 省略；`SidebandCommit.record_event(spec)` 严格仅允许 `{event, content, meta?, parts?}`，拒绝宿主伪造 `createdAt`、未知键、瞬态专属事件与非法旧键报 `400 invalid-input`；在单次同步 `_commit_lock` 内维护全局不变量 **`lifecycle == "idle" => len(stagedEvents) == 0`**——`idle` 直接物化持久化 `role: "event"` 主历史消息，`active`/`paused` 暂存至 `stagedEvents`；接入 `binding_fallback` 内存解析，并在调用函数式 `directive_prompt` 前向其暴露 `budget` 与完整线载荷 `estimate_tokens` 以支持压缩前缀预算拟合，同时保证先原子提交 `request.result` + `attempt(succeeded)` 再于锁外调用 `on_complete`；每次失败模型尝试经 `model_error_policy.py` 在 `_commit_lock` 外统一评估服务端策略并在策略异常时仍按单批原子保留原始 `attempt:<ref>:<k>` `ModelError` 与部分用量；其余保持 `resolve_effective_provider` 物化、双模式 `tools_mode`、压缩预算/强度解耦、`modelRetry` 退避重试与关闭屏障安全跳过）。

## 子模块

- [prompts/](prompts/README.md)：随 wheel 分发的 8 份系统提示词资产与缓存加载器（叶子层）。
- [tools/](tools/README.md)：纯叶子工具基础件——参数外化与校验、内容寻址证据存储、物理多模态图片 `.bin` 附件 I/O（`image_artifact.py`）、按需延迟加载 stdio MCP 客户端与转换器（`mcp_client.py` / `mcp_tool.py`）、有界模型回执投影、调用记录、参数 Schema 校验与 `submit_turn_output`（叶子层）。
- [scheduler/](scheduler/README.md)：基于 `asyncio.Task` 的五车道重叠 `TurnScheduler`、异步调度状态机与有界后台任务管理器（叶子层）。
- [collaboration/](collaboration/README.md)：Layer 3 持久化 `Inbox`、四源唤醒 `observe`、统一 `DependencyWaitGraph`、委派原子结案内核 `settlement.py` 以及全部 8 个内置协作工具（`spawn` / `configure` / `cancel` / `terminate` / `observe` / `ask` / `delegate` / `send`）。
- [context/](context/README.md)：Layer 4 四段工具装配（`tool_assembly.py`）、消息构建与历史工具折叠（含 Layer 4a `<recall_context>` 与 `<unit_spine>` 透传）、Schema v8 原生 `role: "event"` 原子闭合上下文单元、选择性压缩计划、纯本地确定性 3 模式历史召回引擎（`recall.py`）、冻结请求装配（协议感知输入估值）、统一出生绑定与 O(1) 校准策略（`selection.py`）及单事件异步调度结果投影。
- [execution/](execution/README.md)：Layer 2 11 相位 `ConversationTurnDriver`、通用有界分批提交器（`commit_batches.py`）、边界提交漏斗、冻结请求采样、批量准入与领域/内置工具派发、`CompletionGate`、三维配额、单飞选择性压缩、纯本地历史召回适配（`recall.py`）以及拆分为主收敛 `recovery.py` 与 HITL 续接 `recovery_hitl.py` 的两阶段崩溃恢复。
