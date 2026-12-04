# `observation/` 模块

位于 L5（只读观测与事件流表面层），提供纯同步会话/对话/分支/轮次（含失败轮次读时派生 `retryable` 与顶层受控 `details`）/工具事实（含 `callId`、`schedule` 与按需验签 `include_arguments`）/零盘读产物溯源 `artifact_source`/受控产物切片/接入 O(1) 同路由向上校准的预算视图投影、五维 Token 用量聚合以及每订阅者独立有界的 **18 事件族** `WatchStream`（含 `skills_changed`、第 16 类步级 `usage`、第 17 类步内重试 `attempt_retry` 与第 18 类 `conversation_binding`）；独立于 L3 `surface/` 与 `session/` 写入路径。

## 文件说明

- `__init__.py`：聚合导出 `WatchHub`、`WatchStream`、`emit_commit_watch_events`、`MAX_WATCH_RAW_ARGUMENTS_BYTES`、`MODEL_RETRYABLE_MAP`、`model_retryable`、`project_turn_view`、各类只读投影函数、索引化读原语（`query_branches`/`query_turns`/`query_messages_page`/`query_message_summaries`/`query_tool_facts_by_refs`/`query_artifact_source`/`query_read_artifact`）与 `project_usage`。
- `indexed_reads.py`：完整只读轨迹索引查询与失败轮次读时投影实现（复用 L1 `records/timeline.py` 下沉的 `is_seq_visible_in_branch`）——单一权威 15 码模型可重试分类表 `MODEL_RETRYABLE_MAP` / `model_retryable(code)` 与 `project_turn_view`、`query_branches`、`query_turns`、`query_messages_page`、`query_tool_facts_by_refs`、`query_message_summaries`、`query_artifact_source`、`query_read_artifact` 及统一 `format_tool_fact` / `extract_call_id` / `extract_schedule_view` / `extract_call_arguments_meta`。
- `watch.py`：`WatchHub` 与每订阅者独立有界队列（最多 128 条或 1 MiB）的 `WatchStream`（首帧 `snapshot` 对话项补齐 `model`/`effort?`、18 事件族含 `skills_changed`、第 16 类 `usage`、第 17 类 `attempt_retry` 与第 18 类 `conversation_binding`［对既有对话按有效绑定三元组比对生成 ASCII 排序 `changedFields` 并省略 `None` 字段］、按 `conversation_id` 过滤、溢出抛 `503 slow-observer(lastCommitSeq)`）以及三阶段有序 `emit_commit_watch_events`。
- `views.py`：基于工作集与 `SecondaryMetaIndex` 的只读同步视图投影，统一经 `resolve_root_conversation_id` 解析根回退（不硬编码 `"main"`），包括 `project_session_view`（含 `metadata` 与派生 `updatedAt`）、11 字段无锁只读 `project_inspector_session_view`（省略运行期 `implementation`）、`project_conversation_activity`、`project_last_response`、分支感知懒加载 `project_tool_facts`（支持 `include_arguments=True`）/`project_tool_value`、`project_watch_snapshot`（对话项输出 `model` 与可选 `effort`）、`project_conversation_context` 及接入 O(1) 同路由向上校准的实时窗口预算 `project_live_conversation_budget_and_context`。
- `usage.py`：基于 `journal.iter_attempt_metas()`（零正文 `pread`）的五维 Token 用量与缓存命中率聚合（`project_usage`）。
