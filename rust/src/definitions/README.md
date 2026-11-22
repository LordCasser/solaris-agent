# `definitions/` — 公开装配声明与静态校验

`definitions/` 定义宿主应用向 Rust SDK 声明的业务配置结构：四类通道（`GenerationChannel`、`InteractiveChannel`、`WorkflowChannel`、`LoopChannel` 及统一枚举 `Channel`）、模型服务商目录（`Provider`）、本机工具（`ToolDefinition`）与可选 MCP 工具源（`McpToolSource`）、受监督委派声明（`Delegation`）以及会话级有限配置选项（`configuration`）。

## 架构位置与职责边界

本目录的父模块声明位于 [../definitions.rs](../definitions.rs)。本模块处于纯声明与静态校验层，不持有任何运行时状态、文件句柄或网络连接：

- **构造期严格校验与快照隔离**：各 `define_*` 工厂函数在构造时立即校验名称格式、数值范围与 JSON Schema 结构，并对配置对象执行深拷贝冻结（私有指令预设正文与本地技能目录路径从公开持久化快照中剥离，通过自定义 `Debug` 隐藏敏感正文）。
- **单向被消费**：[server/](../server/README.md) 在 `AgentServer::create` 阶段组合校验本层声明并计算 `implementationHash`；[session/](../session/README.md) 与 [core/](../core/README.md) 在运行期消费冻结后的声明。

## 核心能力与校验规则

1. **四类通道声明与统一枚举（`channel.rs`）**：
   - `define_generation_channel`：声明无工具单次生成通道（校验 `name`、`version`、`providerId/modelId`、正整数 `max_output_tokens` 与可选 `timeout_ms`/`configuration`/`read_output`；显式声明 `recall` 时以 `invalid-channel` 拒绝）。
   - `define_interactive_channel`：声明持续多轮主对话通道，支持声明用户工具上限 `tools`、延迟展示名单 `deferred_tools`、`max_queued_inputs`、`max_model_calls`、`max_tool_calls`、`max_concurrent_tools`、内嵌 `delegation`、`configuration`、`recall: Option<RecallDeclaration>` 与 `read_output`。
   - `define_workflow_channel`：声明由宿主 `initial`、`advance` 与可选同步 `progress(checkpoint)` 驱动的分阶段工作流，包含命名配置映射表 `configurations`（每项含 `model`、`instructions`、三态 `tools`、延迟展示名单 `deferred_tools` 与调查必填的 `end` Schema）、通道级限额（含 `timeout_ms`、`max_model_calls`、`max_tool_calls`、`max_concurrent_tools`）、内嵌 `delegation`、`recall: Option<RecallDeclaration>` 与 `read_output`。
   - `define_loop_channel`：在复用 `workflow` 阶段执行结构的基础上增加必填的正安全整数 `interval_ms`（通过 `LoopChannel::as_workflow` 投影复用的工作流结构，并透传 `recall`）。
2. **受监督委派声明（`delegation.rs`）**：
   - `define_delegation` 校验非负安全整数 `max_generation`、正安全整数 `max_children` 以及非空的 `targets` 映射（每个目标必须提供根类型为 `object` 的 `end` JSON Schema，并可各自声明延迟展示名单 `deferred_tools`）。
3. **本机工具与可选 MCP 工具源（`tool.rs`、`mcp_tool.rs`）**：
   - `define_tool`：校验工具名（拒绝 `end`、`read_artifact`、`recall`、`search_tools`、`search_skills`、`load_skill` 及四个 `conversation_*` 系统保留名，技能发现关闭或 MCP 经前缀映射命中时同样拒绝）、非空描述、根为 `object` 的参数 Schema、唯一非空 `sources`、`Replay`（`Safe`/`Unsafe`）及 `Parse`/`Execute`/`ToModel` 回调；并提供 `normalize_deferred_tools` 对三位置 `deferred_tools` 做格式、重复项与保留名校验（省略与空表规范为等价）。
   - `define_mcp_tools`：在启用 `mcp` 特性时冻结 stdio 启动声明并提供 `connect` 握手与工具列举转换（特性未启用时返回 `unsupported-capability`）。`define_mcp_tools_with_submitter_attestations` 额外按远端工具原名冻结 `McpSubmitterAttestation`（受众、同步签发、成功文本投影）；未列入的工具保持原调用。签发在 execute 回调内同步完成，返回的 future 被轮询前不会出站。
4. **会话级有限配置选项（`configuration.rs`）**：
   - `freeze_surface` 解析并冻结通道开放给会话动态选择的模型列表、采样温度范围、预设指令标签、本地技能目录（`knowledge`）、按需可发现技能目录（`discoverableSkills`，含 `DiscoverableSkillEntry` 与 `catalogBudgetTokens`，与 `knowledge` 共存时复用同一目录）与输入树共享调用预算，在服务装配解析有效工具交集后重建 `tools` 候选集，并提供 `accept_explicit` / `project_values` 处理会话级配置替换。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../definitions.rs](../definitions.rs) | 父模块声明与公开类型/工厂函数重导出 |
| [channel.rs](channel.rs) | 定义 `Channel` 枚举、`RecallDeclaration`、各通道统一访问器（`kind`、`model`、`flow`、`delegation`、`max_concurrent_tools`、`recall` 等）、`From` 转换与 `define_channel` 分派校验 |
| [configuration.rs](configuration.rs) | 定义 `ConfigurationDeclaration`、`InstructionPresets`、`ToolFace`/`ToolFaces`，实现 `freeze_surface`、`accept_explicit`、`project_values` 与显式配置层日志键 |
| [generation_channel.rs](generation_channel.rs) | 定义 `GenerationChannel`、`ReadOutput` 与 `define_generation_channel` 工厂 |
| [interactive_channel.rs](interactive_channel.rs) | 定义 `InteractiveChannel` 与 `define_interactive_channel` 工厂 |
| [workflow_channel.rs](workflow_channel.rs) | 定义 `WorkflowChannel`、`WorkflowConfiguration`、`Initial`、`Advance`、`Progress`、`ValidateOutput` 与 `define_workflow_channel` 工厂 |
| [loop_channel.rs](loop_channel.rs) | 定义 `LoopChannel`、`LoopChannel::as_workflow` 投影与 `define_loop_channel` 工厂 |
| [delegation.rs](delegation.rs) | 定义 `Delegation` 结构与 `define_delegation` 校验工厂 |
| [provider.rs](provider.rs) | 实现宿主 Provider JSON 的 `validate_provider`，校验 `baseUrl` 与 `endpoint.url` 二选一、`endpoint.query` 与 `endpoint.headers` 的形状，以及 `auth.header` 的适用认证方案和头名冲突。成功时返回声明副本。`split_model` 拆分 `providerId/modelId`。`model_binding_hash` 对完整 key、选中目录项和有效网关配置计算规范化 JSON 的 SHA-256，供冻结与恢复比对。指纹使用凭证引用，凭证值与其他目录项的变化均与该指纹无关。参见 [model-catalog](../../../openspec/specs/model-catalog/spec.md#requirement-chat-completions-网关配置)和[模型绑定设计](../../../openspec/changes/bind-model-execution/design.md)。 |
| [tool.rs](tool.rs) | 定义 `ToolDefinition`、`Parse`、`Execute`、`ToModel`、`Replay`、系统保留名常量与 `define_tool` 工厂 |
| [mcp_tool.rs](mcp_tool.rs) | 定义 `McpToolSource`、`define_mcp_tools` 与 opt-in 的 `define_mcp_tools_with_submitter_attestations` / `McpSubmitterAttestation`，衔接 `core::tool::mcp` 完成远端工具列表拉取、标准定义转换与按原名捕获的提交者断言 |
