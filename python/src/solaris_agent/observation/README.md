# `observation/` 模块

位于 L5（只读观测与事件流表面层），提供纯同步会话/对话/分支/轮次（含失败轮次读时派生 `retryable` 与顶层受控 `details`）/工具事实（含 `callId`、`schedule` 与按需验签 `include_arguments`）/零盘读产物溯源 `artifact_source`/受控产物切片/接入 O(1) 同路由向上校准的预算视图投影、五维 Token 用量聚合以及每订阅者独立有界的 **18 事件族** `WatchStream`（含 `skills_changed`、第 16 类步级 `usage`、第 17 类步内重试 `attempt_retry` 与第 18 类 `conversation_binding`）；独立于 L3 `surface/` 与 `session/` 写入路径。

## 文件说明

- `__init__.py`：聚合导出 `WatchHub`、`WatchStream`、`emit_commit_watch_events`、`MAX_WATCH_RAW_ARGUMENTS_BYTES`、`MODEL_RETRYABLE_MAP`、`model_retryable`、`project_turn_view`、各类只读投影函数、索引化读原语（`query_branches`/`query_turns`/`query_messages_page`/`query_message_summaries`/`query_tool_facts_by_refs`/`query_artifact_source`/`query_read_artifact`）、`project_usage` 与 `confirmed_session_tokens_lower_bound`。
- `indexed_reads.py`：只读轨迹索引查询与失败轮次读时投影实现——`VALID_MESSAGE_ROLES = {"user", "assistant", "tool", "event", "system"}`、`MessageSummary`、`MODEL_RETRYABLE_MAP` / `model_retryable(code)` 与 `project_turn_view`、`query_branches`、`query_turns`、`query_messages_page`、`query_tool_facts_by_refs`、`query_message_summaries` 及统一 `format_tool_fact`（复用 `.artifacts.read_verified_artifact_file`，保持单向 DAG `indexed_reads -> artifacts`）。
- `artifacts.py`：独立抽离的产物安全读取、零盘读溯源与有界切片模块（`read_verified_artifact_file`、`query_artifact_source`、`query_read_artifact` 及按分支隔离的产物引用校验）。
- `watch.py`：`WatchHub` 与每订阅者独立有界队列（最多 128 条或 1 MiB）的 `WatchStream`（首帧 `snapshot` 对话项补齐 `model`/`effort?`、18 事件族、溢出抛 `503 slow-observer(lastCommitSeq)`）以及三阶段有序 `emit_commit_watch_events`（补齐 `usage` 校验适配可空字段，并支持在 `conversation_binding` 上透出可选 `fallbackReason`）。
- `views.py`：基于工作集与 `SecondaryMetaIndex` 的只读同步视图投影（`project_session_view`、`project_inspector_session_view`、`project_conversation_activity`、`project_last_response`、`project_tool_facts`/`project_tool_value`、`project_watch_snapshot`、`project_conversation_context` 及接入 `binding_fallback` 内存解析与 O(1) 同路由向上校准的实时窗口预算 `project_live_conversation_budget_and_context`）。
- `usage.py`：实现 `usage-statistics@0.4.0`（`project_usage`，支持 `conversation_id`/`turn_id`/`purpose` 过滤，将全部唯一 `(requestRef, number)` 尝试含无用量非 `succeeded` 计入 `attempts`/`incompleteAttempts`，区分 `None` 与 `0`，输出 7 字段 `cache` 与 ASCII 升序分组，顶层 `usage`/`finalFields` 为 `None` 合法而内层 `None` 与形态冲突报 `503 corrupt-session`，超 `2**53-1` 报 `503 usage-overflow`，暖冷索引等价）与独立确认下界原语 `confirmed_session_tokens_lower_bound`（仅累加 `finalFields` 确认 `input`+`output`）。
