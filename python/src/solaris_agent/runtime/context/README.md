# `runtime/context/` 模块

位于 L4 中间子层（Layer 4 纯函数上下文与工具装配），聚合叶子层（`prompts/`、`tools/`、`scheduler/`、`taskboard.py`、`interaction.py`）与 L3 `surface/`，构建四段稳定工具表、协议中性出站消息、闭合上下文单元、选择性压缩计划、冻结请求、模型选择及异步调度结果投影；所有函数均为纯同步变换，不持有 `asyncio` 任务且不依赖 `sideband.py` 或 `execution/`。

## 文件说明

- `__init__.py`：聚合导出四段工具装配、消息构建、历史工具折叠、单元切分、压缩计划、冻结请求、模型选择与调度投影辅助函数。
- `tool_assembly.py`：全部运行时内置系统工具构造器（`build_read_artifact_tool`、`build_recall_context_tool`、`build_search_tools_tool`、`build_search_skills_tool`、`build_load_skill_tool`、`build_conversation_spawn_tool`、`build_conversation_observe_tool`、`build_conversation_ask_tool`、`build_conversation_send_tool`、`build_conversation_cancel_tool`）与四段固定顺序工具装配入口 `assemble_conversation_tools`（非延迟核心 -> 固定内置系统 -> `eager` 动态组 -> 物理 `commitSeq` 准入延迟，含 `discovery="always"` 恒定挂载与活跃后台任务保活 `background_task`）。
- `messages.py`：分层系统提示词装配（`assemble_system_prompt`）、工具回执协议投影（`provider_tool_receipt_messages`）、持久化消息与 `CompactionView` 出站投影（`build_model_messages`，含纯文本模型图片降级）以及 `tools_mode="disabled"` 使用的历史工具调用/回执纯文本折叠（`fold_tool_history_to_text`）。
- `units.py`：闭合上下文单元（`u_<N>` 原子单元 / `c_<N>` 摘要锚点双命名空间）划分、有效历史投影、物理范围解析与分支 `rewind` 视图裁切（`segment_raw_units`、`build_logical_units`、`trim_compaction_view_to_messages`、`project_effective_messages`、`resolve_unit_physical_range`）。
- `compaction_plan.py`：`COMPACTION_PLAN_SCHEMA`、消息 Token 估值（`estimate_messages_tokens`）、压缩指令构造（`format_compaction_directive`）与选择性跨度校验物化（`validate_and_materialize_compaction_plan`）。
- `request.py`：不可变 `FrozenRequest` 装配（`collect_layer7_notices`、`append_layer7_notices`、`build_wire_payload`、`build_request_record`），承载 Layers 1–7 分层提示词、Layer 7 有序 `[task_board_notice, tool_changes_notice]` 瞬态注入、`announcedToolPool` 与 `toolFingerprints` 快照。
- `selection.py`：模型目录查找、Profile 允许列表校验与实时窗口预算解析（`lookup_catalog_model`、`validate_model_for_profile`、`resolve_context_budget`）。
- `schedule_projection.py`：将异步/后台晚到调度结果收集并物化为可注入上下文的合成工具交换（`collect_undelivered_late_settled`、`materialize_late_scheduling_results`、`build_scheduling_delivery_messages`）。
