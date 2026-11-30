# `core/model/` 模块

模型目录校验、逻辑请求冻结、流式单次尝试执行、调度历史延迟结果投影与技能目录加载。

## 文件说明

- `__init__.py`：模块导出聚合。
- `selection.py`：`lookup_catalog_model`、`validate_model_for_profile`（含模型白名单与 `reasoningEfforts` 校验）及 `resolve_context_budget`。
- `request.py`：`build_wire_payload`（仅在 `tools` 非空时携带 `toolChoice`）与 `build_request_record`。
- `attempt.py`：`run_model_attempt` 流式消费、强制 `streamIdleTimeoutMs` 看门狗与 `stop == "tools"` 非空调用校验。
- `schedule_projection.py`：`collect_undelivered_late_settled`、`materialize_late_scheduling_results` 与 `build_scheduling_delivery_messages`，在 `BoundaryCommit` 时按 `terminalOrder` 将延迟完成结果持久物化到 `conv:<cid>:msg:*` 并标记 `schedule.delivered = True`，保持稳定 KV 前缀与故障恢复一致性。
- `skill_catalog.py`：默认/按需/可发现技能 Markdown 加载与预算截断目录渲染。
