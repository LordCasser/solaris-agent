# `observation/` 模块

位于 L5（只读观测与事件流表面层），提供纯同步会话/对话/工具事实/预算视图投影、五维 Token 用量聚合以及每订阅者独立有界的 14 事件族 `WatchStream`；独立于 L3 `surface/` 与 `session/` 写入路径。

## 文件说明

- `__init__.py`：聚合导出 `WatchHub`、`WatchStream`、`emit_commit_watch_events`、各类只读投影函数与 `project_usage`。
- `watch.py`：`WatchHub` 与每订阅者独立有界队列（最多 128 条或 1 MiB）的 `WatchStream`（首帧 `snapshot`、按 `conversation_id` 过滤、溢出抛 `503 slow-observer(lastCommitSeq)`）以及 `emit_commit_watch_events` 提交边界事件发射器。
- `views.py`：只读同步视图投影，包括 `project_session_view`、`project_conversation_activity`、`project_last_response`、`project_tool_facts`、`project_tool_value`、`project_watch_snapshot`、`project_conversation_context` 及实时窗口预算 `project_live_conversation_budget_and_context`。
- `usage.py`：基于持久化 `attempt:*` 与 `request:*` 记录的五维 Token 用量与缓存命中率聚合（`project_usage`）。
