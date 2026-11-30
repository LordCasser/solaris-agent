# `core/surface/` — 只读外部投影视图与用量聚合

本目录把 `Journal` 中的持久化记录投影为对外公开的只读视图（会话、对话上下文/活动/末次响应、工具事实/证据及按对话或目的维度的 Token 用量统计），不产生任何副作用。对应模块入口为 [../surface.rs](../surface.rs)。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [views.rs](views.rs) | 实现 `project_session_view`、`project_conversation_context_full`、`project_context_budget`（基于统一 `evaluate_conversation_tools`、`LoadedSkillSnapshot` 与共享 `build_layer7_notices`［`task_board_notice` + `tool_changes_notice`］核算）、`project_conversation_activity`、`project_watch_snapshot`（均含 `pauseNote`、`activeHeadline` 与 `taskBoard` 摘要）、`project_last_response`、`project_tool_facts` 与 `project_tool_value` |
| [usage.rs](usage.rs) | 实现 `project_usage`：按总计、目的（`turn`/`sideband`/`compaction`）及模型聚合已持久化 `attempt:*` 的五项 Token 与尝试次数 |
