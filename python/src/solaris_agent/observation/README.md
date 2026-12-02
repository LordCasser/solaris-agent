# `observation/` 模块

位于 L5（只读观测与事件流表面层），提供纯同步会话/对话/分支/轮次/工具事实/受控产物切片/预算视图投影、五维 Token 用量聚合以及每订阅者独立有界的 15 事件族 `WatchStream`（含 `skills_changed`）；独立于 L3 `surface/` 与 `session/` 写入路径。

## 文件说明

- `__init__.py`：聚合导出 `WatchHub`、`WatchStream`、`emit_commit_watch_events`、各类只读投影函数、索引化读原语（`query_branches`/`query_turns`/`query_messages_page`/`query_message_summaries`/`query_tool_facts_by_refs`/`query_read_artifact`）与 `project_usage`。
- `indexed_reads.py`：完整只读轨迹索引查询实现——`query_branches`（0 正文 `pread`，按 `(createdSeq ASC, branchId ASCII ASC)` 输出 8 字段 `BranchSummary`）、`query_turns`（物理接纳序、支持 `branch_id`、省略 `conversation_id` 解析目标分支 `foregroundConversationId`、未知报 `404`）、`query_messages_page`（`latest`/`before`/`after`/`around` 四模式、紧凑 UTF-8 JSON `maxBytes`、无空洞连续 `around` 与单条保底、统一饱和 `hasOlder`/`hasNewer`、目标分支默认前景对话与 `404 branch-not-found`/`404 conversation-not-found`）、`query_tool_facts_by_refs`（上限 256、稳定去重、分支与对话作用域、默认零 `artifacts/` 读取，`include_values=True` 损坏/缺失报 `503 artifact-unavailable`）、`query_message_summaries`（热索引零正文 `pread`、Unicode 标量截断 `0..=512`、纯图片 `contentBytes=0` + `"[image]"`、`tool.createdAt=None`）、`is_seq_visible_in_branch`（精确时间线区间与谱系 `cutSeq` 可见性判定，覆盖无节点会计请求）、`query_read_artifact`（分支作用域已提交归属校验、`p1.` 字面匹配与 `<64-hex>` 四级确定性优先级、`os.lstat` + `O_NOFOLLOW` + 切片前强制整文件 SHA-256 验签、`offset`/`limit` 有界分片）及统一 `format_tool_fact`。
- `watch.py`：`WatchHub` 与每订阅者独立有界队列（最多 128 条或 1 MiB）的 `WatchStream`（首帧 `snapshot`、15 事件族含 `skills_changed`、按 `conversation_id` 过滤、溢出抛 `503 slow-observer(lastCommitSeq)`）以及 `emit_commit_watch_events` 提交边界事件发射器。
- `views.py`：基于工作集与 `SecondaryMetaIndex` 的只读同步视图投影，包括 `project_session_view`（含 `metadata` 与派生 `updatedAt`）、11 字段无锁只读 `project_inspector_session_view`（省略运行期 `implementation`）、`project_conversation_activity`、`project_last_response`、分支感知懒加载 `project_tool_facts`/`project_tool_value`、`project_watch_snapshot`、`project_conversation_context` 及实时窗口预算 `project_live_conversation_budget_and_context`。
- `usage.py`：基于 `journal.iter_attempt_metas()`（零正文 `pread`）的五维 Token 用量与缓存命中率聚合（`project_usage`）。
