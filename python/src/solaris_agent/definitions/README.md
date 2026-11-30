# `definitions/` 模块

负责公开声明工厂与静态配置校验，输出冻结的配置对象供 `AgentServer` 与运行时消费。

## 文件说明

- `__init__.py`：模块导出聚合。
- `config_options.py`：公共标量/标识符正则（`PROFILE_ID`、`CONVERSATION_ID`、`SKILL_ID`、`REASONING_EFFORTS`）及键白名单校验辅助。
- `provider.py`：模型 Provider/Gateway/Model 目录校验（支持 `chat-completions`、`openai-responses`、`anthropic-messages` 三种协议及协议专属 `outputLimitField`、模型 `inputModalities` 与 `thinkingBudgets`）与稳定兼容的 `model_binding_hash` 计算。
- `tool.py`：`define_tool`、`ToolDefinition`（含可选 `kind`/`group`/`delivery` 元数据与多模态投影 `to_model_parts`）、`ToolGroupUpdate`、动态分组/通配模式校验（`TOOL_KIND`、`TOOL_GROUP`、`is_valid_group_pattern`）、确定性描述与指纹计算（`tool_descriptor`、`tool_fingerprint`）、内置保留工具名表（`RESERVED_TOOL_NAMES`，含 `task_board`、`completion_settle_feedback`、`task_board_notice`、`tool_changes_notice` 与 `LAYER7_NOTICE_NAMES`）及后台/审批策略声明校验。
- `profile.py`：`define_profile`、`ProfileDefinition` 声明式配置校验（支持 `tool_pool` / `toolPool` 中性工具池与通配模式、`context.compaction.toolsMode`、全模式 `completion.onBeforeSettle`/`settlePresets`/`maxSettleBounces`、渐进式 `task_board`、`retention`、`delegation`、`tool_scheduling`、`background`、`human_interaction`、`knowledge`、`context` 与三维 `limits`）。
- `mcp_tool.py`：`define_mcp_tools`、`McpToolSource` 与远端 MCP 工具到统一 `ToolDefinition` 的转换（自动标记 `kind="mcp"`，零业务 IAM 断言）。
