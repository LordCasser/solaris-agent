# `core/context/` 模块

负责闭合上下文单元切分、选择性跨度压缩计划校验、以及保护 Prefix KV Cache 的系统提示词（Layer 1–4b）与多模态历史消息投影。

## 文件说明

- `__init__.py`：导出单元切分、压缩计划与消息装配入口。
- `units.py`：原子闭合单元 `u_<N>` 与压缩摘要锚点 `c_<N>` 双命名空间构建、`CompactionView + RawTail + stagedBackfills` 投影、`resolve_unit_physical_range` 与 `rewind` 视图裁剪。
- `compaction_plan.py`：`COMPACTION_PLAN_SCHEMA`、带可选 `<compaction_focus>` 的压缩提示词渲染、视觉瓦片感知单元 Token 估算与分区完整性/净 Token 缩减硬校验。
- `messages.py`：Layer 1–4b 能力同源门控系统提示词装配（含 Layer 2 `workspace_instructions`、Layer 4a `<deferred_tools>` 概览、`has_search_tools` 时挂载的发现指引、Layer 4b `usagePrompt` 及 `<task_board_guidance>`，动态任务板与 `<tool_changes>` 状态绝不进入系统提示词以保持 100% KV 前缀稳定）、`sideband(tools_mode="disabled")` 工具历史文本折叠 `fold_tool_history_to_text` 与主循环/旁路共享的 `provider_tool_receipt_messages` 投影（支持多模态 `.bin` 附件水合与纯文本模型 `[Image omitted: ...]` 降级）。
