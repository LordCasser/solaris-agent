# `runtime/tools/` 模块

位于 L4 叶子子层（纯工具基础件），提供参数外化/解析、内容寻址证据存储、有界模型回执投影、调用记录构造、JSON Schema 校验与 `submit_turn_output` 校验；不依赖 `runtime/` 下任何其他子包。

## 文件说明

- `__init__.py`：聚合导出参数外化、证据存取、模型投影、调用记录、Schema 校验及 `submit_turn_output` 辅助函数。
- `arguments.py`：原始/预处理工具参数超限检测与内容寻址外化（`MAX_RAW_ARGUMENTS_BYTES`、`INLINE_ARGUMENT_BYTES`、`is_oversized_raw_arguments`、`persist_raw_arguments`、`reference_prepared`、`resolve_prepared_reference`）。
- `evidence.py`：领域工具原始结果内容寻址落盘与读取（`INLINE_EVIDENCE_BYTES`、`MODEL_OUTPUT_BYTES = 8192`、`compute_producer_ref`、`address_display`、`store_evidence`、`load_evidence_value`、`encode_artifact_page` 二分真实 JSON 字节自封顶编码器、`has_delivered_inbox_artifacts`、`has_own_persisted_artifacts`、`can_conversation_access_artifact`、`find_accessible_call_for_artifact_ref` 字面 `p1.` 匹配及 `read_artifact_page`）。
- `projection.py`：工具结果到模型回执的有界截断与摘要投影（`MODEL_OUTPUT_BYTES = 8192`、`to_model_parts` 文本段 `"\n"` 拼接、`projected_content` 及超大技能 `> 32 KiB` 预览编码器 `build_skill_overflow_preview`）。
- `schema.py`：面向工具参数子集的轻量 JSON Schema 校验器（`argument_violation`）。
- `records.py`：`call:<ref>` 持久化调用记录键、变更构造、错误回执文本与调度终态序号（`call_key`、`call_change`、`error_content`、`next_schedule_terminal_order`）。
- `submit_turn_output.py`：`strict` / `collaborative` 模式 `submit_turn_output` 内置声明构造与结构化输出校验（`SUBMIT_TURN_OUTPUT_NAME`、`build_submit_turn_output_tool`、`evaluate_turn_output`）。
