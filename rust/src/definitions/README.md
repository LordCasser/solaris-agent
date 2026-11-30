# `definitions/` — 声明与配置校验层

本目录定义宿主应用向 Rust SDK 注册的不可变业务配置（统一 `ProfileDefinition`、领域 `ToolDefinition`、Provider 模型目录及可选 `McpToolSource`），所有工厂函数在构建期执行严格静态校验。对应模块入口为 [../definitions.rs](../definitions.rs)。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [profile.rs](profile.rs) | 定义 `ProfileOptions`、`ProfileDefinition`、`ProfileModelsOptions`、`CompletionPolicy`（`Open` / `Collaborative` / `Strict`）、`TurnValidationContext`（含 `conversation_metadata`）、通用结算门类型（`TurnSettleContext`、`SettleCandidate`、`SettleDecision`、`SettlePolicyFn`、`SettleProbeOptions`、`SettleProbeResult`）、可选任务板配置（`TaskBoardConfig`、`TaskBoardVisibility`）、`ToolSchedulingOptions`、`BackgroundOptions`、`DelegationOptions`、`ContextOptions`、`CompactionOptions`、`KnowledgeOptions`、`HumanInteractionOptions`、`ProfileLimits`、`RetentionPolicy` 与 `define_profile` 校验工厂 |
| [tool.rs](tool.rs) | 定义 `ToolOptions`、`ToolDefinition`、`ToolContext`、`ApprovalEvaluationContext`（均含 `conversation_metadata`）、`ToolBackground`、`ApprovalPolicy`（`Never`/`Always`/`Dynamic`）、`ApprovalDecision`、`RESERVED_TOOL_NAMES`（含 `task_board` 及合成交换保留名）与 `define_tool` 校验工厂 |
| [provider.rs](provider.rs) | 校验并索引 Provider 目录与 `providerId/modelId` 引用（含 `contextTokens`、`maxOutputTokens`、`wireModelId` 等） |
| [mcp_tool.rs](mcp_tool.rs) | 定义 `McpToolSource` 与 `define_mcp_tools`，在开启 `mcp` feature 时校验传输配置与工具前缀 |
