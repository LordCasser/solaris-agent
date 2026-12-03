# `runtime/context/` 模块

位于 L4 中间子层（Layer 4 纯函数上下文与工具装配），聚合叶子层（`prompts/`、`tools/`、`scheduler/`、`taskboard.py`、`interaction.py`）与 L3 `surface/`，构建四段稳定工具表、协议中性出站消息、闭合上下文单元、选择性压缩计划、冻结请求、模型选择及异步调度结果投影；所有函数均为纯同步变换，不持有 `asyncio` 任务且不依赖 `sideband.py` 或 `execution/`。

## 文件说明

- `__init__.py`：聚合导出四段工具装配、消息构建、历史工具折叠、单元切分、压缩计划、冻结请求、模型选择与调度投影辅助函数。
- `tool_assembly.py`：全部运行时内置系统工具构造器（统一动态上下文感知页长的 `read_artifact({ artifactRef, offset?, limit? })`、`recall_context`、`search_tools`、`search_skills({ query, prefix?, limit? })`、`load_skill({ id })`、`conversation_spawn`［含可选 `skills`］、`conversation_observe`、`conversation_ask`、`conversation_send`、`conversation_cancel`）与四段固定顺序工具装配入口 `assemble_conversation_tools`（直接基于当前/锁定内存 `HostSurfaceSnapshot` 执行两阶段技能渐进披露挂载与完整 `read_artifact` 同源挂载谓词）。
- `messages.py`：分层系统提示词装配（`assemble_system_prompt`，Layer 2 实时解析 `activeBinding["instructionPreset"]` / 自定义 `instructions` / `profile.instructions`，Layer 3 唯独渲染 `activeBinding["loadedSkills"]` 与两阶段 `<available_skills>` 摘要）、工具回执协议投影（`provider_tool_receipt_messages`，跨模型非同源时自动剥离 `reasoningFormat`/`reasoningSummary`/`reasoningId`/`encryptedContent`/`signature`/`redactedData`）、持久化消息与 `CompactionView` 出站投影（`build_model_messages`，含纯文本模型图片降级）以及 `tools_mode="disabled"` 使用的历史工具调用/回执纯文本折叠（`fold_tool_history_to_text`，同步从被折叠工具调用的 `assistant` 消息过滤 `type == "reasoning"` 块以杜绝 `openai-responses` 孤儿推理项）。
- `units.py`：闭合上下文单元（`u_<N>` 原子单元 / `c_<N>` 摘要锚点双命名空间）划分、有效历史投影、物理范围解析与分支 `rewind` 视图裁切（`segment_raw_units`、`build_logical_units`、`trim_compaction_view_to_messages`、`project_effective_messages`、`resolve_unit_physical_range`）。
- `compaction_plan.py`：`COMPACTION_PLAN_SCHEMA`、消息 Token 估值（`estimate_messages_tokens`）、压缩指令构造（`format_compaction_directive`）与选择性跨度校验物化（`validate_and_materialize_compaction_plan`）。
- `request.py`：不可变 `FrozenRequest` 装配（`collect_layer7_notices`、`append_layer7_notices`、`build_wire_payload`、`build_request_record`），承载 Layers 1–7 分层提示词、Layer 7 有序 `[task_board_notice, tool_changes_notice]` 瞬态注入、`announcedToolPool` 与 `toolFingerprints` 快照。
- `selection.py`：模型目录查找、Profile 允许列表校验、当前对话活动模型 `contextTokens` 解析与实时窗口预算解析（`lookup_catalog_model`、`validate_model_for_profile`、`resolve_conversation_context_tokens`、`resolve_context_budget`）。
- `schedule_projection.py`：将异步/后台晚到调度结果收集并物化为可注入上下文的合成工具交换（`LATE_SCHEDULING_ROW_CAP_BYTES = 768 KiB`、`collect_undelivered_late_settled`、`materialize_late_scheduling_results`、`build_scheduling_delivery_messages`，优先兼容读取历史 `schedule.content`/`schedule.parts` 并在新写入省略冗余拷贝时回退至非 `running` 调用的权威 `receiptContent`/`receiptParts`，统一预算整条物理 Journal 行 `a_msg + t_msg[含双层转义与 parts] + 选中 call_updates <= 768 KiB` 且保证单项必前进并仅对本次选中项标记 `delivered = True`）。
