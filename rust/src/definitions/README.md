# `definitions/` — 声明与配置校验层

本目录定义宿主应用向 Rust SDK 注册的不可变业务配置（统一 `ProfileDefinition`、领域 `ToolDefinition`、Provider 模型目录及可选 `McpToolSource`），所有工厂函数在构建期执行严格静态校验。对应模块入口为 [../definitions.rs](../definitions.rs)。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [profile.rs](profile.rs) | 定义 `ProfileOptions`、`ProfileDefinition`、`ProfileModelsOptions`、`SidebandToolsMode`、`ToolPoolMode`、`ToolDiscoveryMode`、`ToolPoolConfig`（含 `groups` 通配模式校验 `400 invalid-profile`）、`CompletionPolicy`（`Open` / `Collaborative` / `Strict`）、`TurnValidationContext`（含 `conversation_metadata`）、通用结算门类型（`TurnSettleContext`、`SettleCandidate`、`SettleDecision`、`SettlePolicyFn`、`SettleProbeOptions`（含 `tools_mode`）、`SettleProbeResult`）、可选任务板配置（`TaskBoardConfig`、`TaskBoardVisibility`）、`ToolSchedulingOptions`、`BackgroundOptions`、`DelegationOptions`、`ContextOptions`、`CompactionOptions`（含 `tools_mode`）、`KnowledgeOptions`、`HumanInteractionOptions`、`ProfileLimits`、`RetentionPolicy` 与 `define_profile` 校验工厂 |
| [tool.rs](tool.rs) | 定义 `ToolOptions`、`ToolDefinition`（含可选 `kind`/`group`/`delivery` 与 SHA-256 `tool_fingerprint`）、`ToolOwner`、`ToolDelivery`、`ToolStatus`、`DEFAULT_TOOL_KIND`、`DEFAULT_TOOL_GROUP`、`LAYER7_NOTICE_NAMES`、`ToolContext`、`ApprovalEvaluationContext`（均含 `conversation_metadata`）、`ToolBackground`、`ApprovalPolicy`（`Never`/`Always`/`Dynamic`）、`ApprovalDecision`、`RESERVED_TOOL_NAMES`（含 `task_board`、`tool_changes_notice` 及合成交换保留名）与 `define_tool` 校验工厂 |
| [provider.rs](provider.rs) | 校验并索引 Provider 目录与 `providerId/modelId` 引用（含 `contextTokens`、`maxOutputTokens`、`wireModelId` 等） |
| [mcp_tool.rs](mcp_tool.rs) | 定义 `McpToolSource` 与 `define_mcp_tools`，在开启 `mcp` feature 时校验传输配置与工具前缀，并在转换工具定义时自动设置 `kind = "mcp"` |
