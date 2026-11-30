# `core/surface/` 模块

从已提交 `Journal` 记录派生的纯只读投影视图，绝不暴露可变内部状态。

## 文件说明

- `__init__.py`：模块导出聚合。
- `views.py`：会话总览（`project_session_view`，含会话 `metadata`、`maxSessionTokens`、`pauseNote` 与 `activeHeadline`/`taskBoard` 摘要）、观察流首帧活动快照（`project_watch_snapshot`）、对话活动（`project_conversation_activity`）、实时窗口预算与上下文视图（`project_live_conversation_budget_and_context` 基于实时宿主表面、三层覆写与冻结技能快照，复用 `collect_layer7_notices`/`append_layer7_notices` 核算瞬态 `task_board_notice` 与 `tool_changes_notice`、`project_conversation_context`）、最近完成响应（`project_last_response`）、工具事实分页（`project_tool_facts`）与工具原值读取（`project_tool_value`）。
- `usage.py`：Token 与尝试次数聚合（`project_usage`），汇总所有含用量记录的尝试（含失败/中断/限额前尝试，缺失 `purpose` 默认归入 `"turn"`），提供 `totals`、`byConversation`、`byModel`、`byPurpose`、`snapshot` 以及按 `conversation_id` / `turn_id` 过滤。
