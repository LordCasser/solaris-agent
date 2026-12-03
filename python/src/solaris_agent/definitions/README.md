# `definitions/` 模块

位于 L1（静态配置与声明模型层），负责公开声明工厂、冻结配置数据类校验与可选 stdio MCP 客户端连接边界；仅依赖标准库、L0（`errors.py`、`util/`）及在函数体内延迟导入的可选 `mcp` 依赖。

## 文件说明

- `__init__.py`：模块导出聚合。
- `config_options.py`：公共标量/标识符正则（`PROFILE_ID`、`CONVERSATION_ID`、统一 ASCII `SKILL_SEGMENT`/`SKILL_ID`、`REASONING_EFFORTS`）及键白名单校验辅助（`is_json_object`、`is_reasoning_effort`、`only_keys`）。
- `skill.py`：Agent Skills 数据模型与常量（`SkillDefinition`、`DiscoveredSkill`、`ParsedSkill`、`SkillResourceEntry`、`SkillDiscoveryDiagnostic`、`SkillMarkdownParseResult`、`SkillDirParseResult`、`SkillDiscoveryResult`、`SpawnResolution`、`INHERIT_METADATA`、`MAX_SKILL_BODY_BYTES`、`SKILL_INLINE_RECEIPT_BYTES`、`DEFAULT_SKILL_CATALOG_BUDGET_TOKENS`、`MAX_SPAWN_SKILLS`）、统一 ASCII `SKILL_ID`/`SKILL_PATTERN`/`SKILL_PREFIX` 校验与匹配（`is_valid_skill_id`、`is_valid_skill_prefix`、`is_valid_skill_pattern`、`match_skill_pattern`）、以及去宿主路径规范化（`normalize_skill_definition`、`skill_canonical_descriptor`、`skill_summary`）。
- `provider.py`：模型 Provider/Gateway/Model 目录校验（`validate_provider`、`split_model`、`model_supports_image`；支持 `chat-completions`、`openai-responses`、`anthropic-messages` 三种协议及协议专属 `outputLimitField`、模型 `inputModalities` 与 `thinkingBudgets`）与稳定兼容的 `model_binding_hash` 计算。
- `tool.py`：`define_tool`、`ToolDefinition`（含可选 `kind`/`group`/`delivery` 元数据与多模态投影 `to_model_parts`）、`ToolGroupUpdate`、动态分组/通配模式校验（`TOOL_KIND`、`TOOL_GROUP`、`is_valid_group_pattern`）、确定性描述与指纹计算（`tool_descriptor`、`tool_fingerprint`）、内置保留工具名表（`RESERVED_TOOL_NAMES`，含 `task_board`、`completion_settle_feedback`、`task_board_notice`、`tool_changes_notice` 与 `LAYER7_NOTICE_NAMES`）及后台/审批策略声明校验。
- `profile.py`：`define_profile`、`ProfileDefinition`（`limits: dict[str, Any]`）声明式配置校验与 `modelRetry` 规范化辅助（`default_model_retry`、`read_model_retry`、`resolve_model_retry`、`read_limits` 及 `DEFAULT_MODEL_RETRY_*`/`MAX_MODEL_RETRY_*` 常量），支持 `tool_pool` / `toolPool` 中性工具池与通配模式、纯声明式 `knowledge`［`staticText`/`defaultSkills`/`allowedSkills`/`disclosure`/`catalogBudgetTokens`，拒绝已移除磁盘字段］、`delegation.inheritSkills`、全模式 `completion.onBeforeSettle`/`settlePresets`/`maxSettleBounces`、渐进式 `task_board`、`retention`、`tool_scheduling`、`background`、`human_interaction`、`context` 与三维 `limits`（含步内重试 `limits.modelRetry` / `model_retry`，严格 `type(v) is int`/`bool` 校验、拒绝同键 camelCase+snake_case 混传、并按缺省回填后有效值强制 `effectiveMaxDelayMs >= effectiveInitialDelayMs`［即使 `maxAttempts == 1`］）。
- `mcp_client.py`：可选 `mcp` 依赖边界（全部 `import mcp` 延迟位于函数体内，非 MCP 路径零加载），提供 `require_mcp`、`McpConnection` 与 stdio 预连接/工具列表分页拉取 `connect`。
- `mcp_tool.py`：`define_mcp_tools`、`McpToolSource` 与远端 MCP 工具到统一 `ToolDefinition` 的转换 `convert_face`（经 `.mcp_client` 建连并自动标记 `kind="mcp"`，零业务 IAM 断言）。
