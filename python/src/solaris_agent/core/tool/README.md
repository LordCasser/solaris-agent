# `core/tool/` 模块

工具执行平面，承载参数边界与 Schema 校验、内容寻址取证、多模态回执投影、五车道 `TurnScheduler`、自适应聚拢 `SchedulingTurn`、HITL 门控、后台任务表、MCP 客户端运行时与能力门控注册表。

## 文件说明

- `__init__.py`：模块导出聚合。
- `schema.py`：轻量级 JSON Schema 参数校验（`argument_violation`）。
- `arguments.py`：1 MiB 原始参数字节上限校验与超 64 KiB 参数内容寻址落盘。
- `evidence.py`：工具结果取证落盘与严格归属隔离的 `read_artifact_slice`（仅限产出对话或已投递收件箱接收方）。
- `projection.py`：模型工具回执有界文本与多模态 `to_model_parts` 投影（含 `> 8 KiB` 图片 `.bin` 落盘与 `read_artifact` 续读提示）。
- `records.py`：`call:<ref>` 记录辅助、结构化错误回执 `error_content` 与调度终态序号分配。
- `scheduling_schema.py`：零污染 Schema 原样透传（`project_scheduling_schema`、`split_scheduling_arguments`）。
- `submit_turn_output.py`：`submit_turn_output` 动态内置工具定义与 Schema + 宿主 `validate(candidate, ctx)`（含 `conversation_metadata`）门控。
- `task_board.py`：零并发槽位 Lane 1 `ImmediateControl` 内置 `task_board` 工具定义、参数解析与 `tree | ancestors | self` 拓扑可见性判定 `can_read_conversation_task_board`。
- `ask_user.py`：`ask_user` 内置工具定义、参数解析及超时回执（`return_timeout_notice` / `fail_tool`）。
- `approval_gate.py`：`Tool > Profile > "never"` 审批策略求值（向动态回调传入含 `conversation_metadata` 的 `ApprovalEvaluationContext`）与 Fail-Closed 拒绝/超时回执。
- `background.py`：有界 `BackgroundTaskManager`（含实时 `reportProgress`、多模态 `to_model_parts`、`has_active_for_conversation` 活跃任务检测与 `on_release` 表面租约释放回调）与按需挂载的 `background_task` 内置工具。
- `turn_scheduler.py`：五车道异步 `TurnScheduler`（零槽位 `control`/`suspend`、并发池 `parallel`、独占 `serial`、HITL 槽位释放/高优重占与全取消）。
- `scheduling_turn.py`：自适应微批聚拢窗口（`quietWin`/`maxWin`/`errorWin`）、`non_ack_refs` 守卫与 `CompletionGate` 失败即时抢占。
- `registry.py`：内置工具工厂与按对话能力门控的工具装配 `assemble_conversation_tools`（严格 4 段出向序 `[eager core -> builtin -> eager dynamic -> admitted deferred]`、`discovery="always"` 恒定挂载 `search_tools`/`read_artifact` 保持首轮与后续 KV 前缀字节一致、存在活跃后台任务时保活 `background_task`、输出 `tool_fingerprints` 与 `announced_tool_pool` 及 `task_board` 渐进式挂载）。
- `mcp.py`：可选 `mcp` 依赖边界与 stdio `McpConnection` 客户端运行时。
