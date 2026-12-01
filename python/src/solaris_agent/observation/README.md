# `observation/` 模块

位于 L5（只读观测与事件流表面层），提供纯同步会话/对话/工具事实/预算视图投影、五维 Token 用量聚合以及每订阅者独立有界的 14 事件族 `WatchStream`；独立于 L3 `surface/` 与 `session/` 写入路径。

## 文件说明

- `__init__.py`：聚合导出 `WatchHub`、`WatchStream`、`emit_commit_watch_events`、各类只读投影函数、索引化读原语（`query_messages_page`/`query_message_summaries`/`query_tool_facts_by_refs`）与 `project_usage`。
- `indexed_reads.py`：索引化读路径三原语实现——`query_messages_page`（`latest`/`before`/`after`/`around` 四模式、紧凑 UTF-8 JSON `maxBytes`、无空洞连续 `around` 与单条保底、统一饱和 `hasOlder`/`hasNewer`、目标分支默认前景对话与 `404 branch-not-found`/`404 conversation-not-found`）、`query_tool_facts_by_refs`（上限 256、稳定去重、分支与对话作用域、默认零 `artifacts/` 读取，`include_values=True` 损坏/缺失报 `503 artifact-unavailable`）、`query_message_summaries`（热索引零正文 `pread`、Unicode 标量截断 `0..=512`、纯图片 `contentBytes=0` + `"[image]"`、`tool.createdAt=None`）及统一 `format_tool_fact`。
- `watch.py`：`WatchHub` 与每订阅者独立有界队列（最多 128 条或 1 MiB）的 `WatchStream`（首帧 `snapshot`、按 `conversation_id` 过滤、溢出抛 `503 slow-observer(lastCommitSeq)`）以及 `emit_commit_watch_events` 提交边界事件发射器。
- `views.py`：基于工作集与 `SecondaryMetaIndex` 的只读同步视图投影，包括 `project_session_view`、11 字段无锁只读 `project_inspector_session_view`（省略运行期 `implementation`）、`project_conversation_activity`、`project_last_response`、分支感知懒加载 `project_tool_facts`/`project_tool_value`、`project_watch_snapshot`、`project_conversation_context` 及实时窗口预算 `project_live_conversation_budget_and_context`。
- `usage.py`：基于 `journal.iter_attempt_metas()`（零正文 `pread`）的五维 Token 用量与缓存命中率聚合（`project_usage`）。
