# `definitions/` — 声明、回调类型与配置校验层（L1）

本目录位于 L1（父模块 [../definitions.rs](../definitions.rs)，`pub mod definitions`），仅依赖 L0 `errors`，绝不依赖 `storage`、`runtime`、`session` 或 `server`（即使启用 `--features mcp` 亦无任何上层依赖）。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [profile.rs](profile.rs) | 不可变 `ProfileDefinition`/`ProfileOptions`、模型/工具池/结算策略/任务板/调度/后台/委派/上下文/压缩/HITL 配置、`define_profile` 校验工厂，以及跨层共享回调类型 `CredentialResolverFn`、`ResolveSpawnMetadataContext`、`ResolveSpawnMetadataFn` |
| [tool.rs](tool.rs) | `ToolOptions`/`ToolDefinition`（含 `kind`/`group`/`delivery` 与 SHA-256 `tool_fingerprint`）、`ToolOwner`/`ToolDelivery`/`ToolStatus`、四回调共享 `conversation_metadata` 上下文、`ApprovalPolicy`、`RESERVED_TOOL_NAMES`、`LAYER7_NOTICE_NAMES` 与 `define_tool` 校验工厂 |
| [provider.rs](provider.rs) | Provider 目录索引与 `providerId/modelId` 校验查找 `lookup_catalog_model`、`split_model`、`model_binding_hash` |
| [mcp_tool.rs](mcp_tool.rs) | 纯 MCP 客户端契约类型（`McpClient` trait、`McpConnection`、`McpDeclaredSource`、`McpToolListing`/`Page`、`McpCallResult`/`McpContent`）、`McpToolSource`、`define_mcp_tools` 与 `#[cfg(feature = "mcp")]` 工具定义转换 `convert_face`（零 `rmcp` 或 `runtime/` 依赖） |
