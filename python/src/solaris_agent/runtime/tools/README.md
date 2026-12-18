# `runtime/tools/` 模块

位于 L4 叶子子层（纯工具基础件），提供参数外化/解析、内容寻址证据存储、有界模型回执投影、调用记录构造、JSON Schema 校验与 `submit_turn_output` 校验；不依赖 `runtime/` 下任何其他子包。

## 文件说明

- `__init__.py`：聚合导出参数外化、证据存取、模型投影、调用记录、Schema 校验及 `submit_turn_output` 辅助函数。
- `arguments.py`：原始/预处理工具参数超限检测、内容寻址外化（`persist_raw_arguments` 基于序列化后 JSON 字节判定 `> INLINE_ARGUMENT_BYTES` 以彻底消除 `\u0000` 6× 膨胀越界并保持 `parse_offload_stub` 不变量）以及会话历史工具参数完整保真与有界分级摘要（`MAX_RAW_ARGUMENTS_BYTES`、`INLINE_ARGUMENT_BYTES`、`MESSAGE_TOOL_ARGUMENTS_INLINE_BYTES`、`MESSAGE_TOOL_ARGUMENTS_BATCH_CAP_BYTES`、`BATCH_ADMIT_ROW_CAP_BYTES`、`ARGUMENT_SUMMARY_MAX_BYTES`、`minimal_argument_summary`、`summarize_tool_arguments`、`select_message_tool_arguments`、`is_oversized_raw_arguments`、`persist_raw_arguments`、`reference_prepared`、`resolve_prepared_reference`）。
- `evidence.py`：领域工具原始结果内容寻址落盘与读取（`INLINE_EVIDENCE_BYTES`、`MODEL_OUTPUT_BYTES = 8192`、`DEFAULT_READ_ARTIFACT_LIMIT = 65_536`、`MAX_READ_ARTIFACT_LIMIT = 262_144`、`compute_producer_ref`、`address_display`、`store_evidence`、`load_evidence_value`、共享 `O_NOFOLLOW` + `fstat` 常规文件校验 + SHA-256 验签原语 `read_verified_artifact_bytes`［供 `read_artifact` 与 `recall_context` MessageSlice 复用，缺失/篡改/符号链接报 `503 artifact-unavailable`］、`encode_artifact_page`、`has_transferred_artifacts`［扫描 `inbox:* ∪ delegation:*`］、`has_own_persisted_artifacts`、`can_conversation_access_artifact`、`validate_and_resolve_transferred_artifacts`、`find_accessible_call_for_artifact_ref` 字面 `p1.` 匹配及动态上限钳位 `read_artifact_page`）。
- `projection.py`：工具结果到模型回执的上下文感知有界截断与摘要投影（`MODEL_OUTPUT_BYTES = 8192`、`binary_search_utf8_prefix` 基于 `serialized_inner_json_bytes` 保证转义后不超限、`to_model_parts` 文本段 `"\n"` 拼接并在双写 `content`+`parts` 时自动对半收紧文本预算至 `max(1024, effectiveLimit // 2)`、`projected_content(..., max_output_bytes=65_536)` 发出 `"limit": effectiveLimit` 续读提示及超大技能预览编码器 `build_skill_overflow_preview`）。
- `schema.py`：面向工具参数子集的轻量 JSON Schema 校验器（`argument_violation`）。
- `records.py`：`call:<ref>` 持久化调用记录键、变更构造、派发期重放安全属性解析 `resolve_call_replay(surface, call_name, tool_def)` / `is_call_idempotent(surface, call_name)` 与恢复/取消期持久化重放判定 `is_persisted_call_replay_safe(call_record)`（严格仅读持久化 `call.replay`，绝不回读热更/重启后 `host._surface`，遗留缺 `replay` 记录除内置安全只读工具外保守判 `'unsafe'`，支撑崩溃与活取消 `effectUncertain` 语义）、严格按 `ERROR_CONTENT_MAX_BYTES = 8192` 序列化内层字节封顶的错误回执与记录辅助以及 `next_schedule_terminal_order`。
- `submit_turn_output.py`：`strict` / `collaborative` 模式 `submit_turn_output` 内置声明构造与结构化输出校验（`SUBMIT_TURN_OUTPUT_NAME`、`build_submit_turn_output_tool`、`evaluate_turn_output`）。
- `image_artifact.py`：从 L1 `records/media.py` 迁入的物理多模态附件磁盘 I/O（`persist_binary_artifact`、`load_binary_artifact`、`persist_content_parts`、`project_parts_for_model`），负责 `> 8192` B 二进制附件 `artifacts/<sha256>.bin` 的临时文件 + `fsync` + `os.replace` 原子落盘与按模型能力读取水合或降级占位。
- `mcp_client.py`：从 L1 `definitions/` 迁入的可选 `mcp` 依赖边界（全部 `import mcp` 延迟位于函数体内，非 MCP 路径零加载），提供 `require_mcp`、`McpConnection` 与 stdio 预连接/工具列表分页拉取 `connect`。
- `mcp_tool.py`：从 L1 `definitions/` 迁入的 `define_mcp_tools`、`McpToolSource` 与远端 MCP 工具到统一 `ToolDefinition` 的转换 `convert_face`（经 `.mcp_client` 建连并自动标记 `kind="mcp"`，包根 `__init__.py` 直接导出 `McpToolSource` / `define_mcp_tools`）。
