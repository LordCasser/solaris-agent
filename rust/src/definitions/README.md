# `definitions/` — 声明、回调类型与配置校验层（L1）

本目录位于 L1（父模块 [../definitions.rs](../definitions.rs)，`pub mod definitions`），仅依赖 L0 `errors`，绝不依赖 `storage`、`runtime`、`session` 或 `server`（即使启用 `--features mcp` 亦无任何上层依赖）。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [profile.rs](profile.rs) | 不可变 `ProfileDefinition`/`ProfileOptions`、`ProfileLimits`（含 `ModelRetryOptions` 与 `DEFAULT_MODEL_RETRY_*`/`MAX_MODEL_RETRY_*` 范围及有效 `max_delay_ms >= initial_delay_ms` 校验）、`ContextOptions`（含 `tool_output_context_ratio`/`max_tool_output_bytes` 及双门禁校验 `validate_context_options`）、10 项工具输出限幅常量（`TOOL_OUTPUT_BYTES_PER_TOKEN`..`ERROR_CONTENT_MAX_BYTES`）与动态限幅计算器 `resolve_single_tool_output_limit`/`resolve_tool_output_limit`、声明式 `KnowledgeOptions`、模型/工具池/结算策略/任务板/调度/后台/委派（含 `InheritSkillsMode`）/上下文/压缩/HITL 配置、`define_profile` 校验工厂，以及跨层共享回调类型 `CredentialResolverFn`、`SpawnResolveContext`、`SpawnResolution`、`MetadataOverride`、`ResolveSpawnFn` |
| [skill.rs](skill.rs) | 统一 ASCII `SKILL_ID`/`SKILL_PATTERN`/资源路径校验器（`is_valid_skill_id`、`is_valid_skill_pattern`、`match_skill_pattern`、`is_valid_skill_resource_path`）、`SKILL_INLINE_RECEIPT_BYTES`（`32_768`）、`SkillDefinition`、`SkillSummary`、`SkillDisclosureMode`、`SkillResourceKind`/`Entry`、`ParsedSkill`、`DiscoveredSkill`（含 `From<DiscoveredSkill> for SkillDefinition` 路径剥离）、发现/解析选项与诊断类型 |
| [tool.rs](tool.rs) | `ToolOptions`/`ToolDefinition`（含 `kind`/`group`/`delivery` 与 SHA-256 `tool_fingerprint`）、`ToolOwner`/`ToolDelivery`/`ToolStatus`、四回调共享 `conversation_metadata` 上下文、`ApprovalPolicy`、`RESERVED_TOOL_NAMES`、`LAYER7_NOTICE_NAMES` 与 `define_tool` 校验工厂 |
| [provider.rs](provider.rs) | 多协议 Provider 目录声明校验（13 键 `MODEL_KEYS`、`provider.models[]` 可选 `type`/`auth`/`baseUrl`/`endpoint`/`outputLimitField` 覆写、严格显式 `null` 拒绝、跨层 `outputLimitField` 与 `auth.header` 冲突校验）、防御且幂等的 `resolve_effective_provider` / `strip_model_transport_overrides` / `default_output_limit_field`、索引查找 `lookup_catalog_model`、`split_model` 与按位零漂移 `model_binding_hash` |
| [mcp_tool.rs](mcp_tool.rs) | 纯 MCP 客户端契约类型（`McpClient` trait、`McpConnection`、`McpDeclaredSource`、`McpToolListing`/`Page`、`McpCallResult`/`McpContent`）、`McpToolSource`、`define_mcp_tools` 与 `#[cfg(feature = "mcp")]` 工具定义转换 `convert_face`（零 `rmcp` 或 `runtime/` 依赖） |
