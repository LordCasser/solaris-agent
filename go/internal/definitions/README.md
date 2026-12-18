# `internal/definitions` — 声明式契约、校验器与公共常量层（L1）

本包位于 Solaris Go SDK 6 层 DAG 的 **L1**，仅依赖 L0（`internal/errors`、`internal/util`）与纯内存标准库（严禁导入 `os`、`net`、`net/http`、`os/exec`、`syscall` 或 `golang.org/x/sys`），负责 Provider、Profile、Tool、MCP 工具源与 Agent Skills 的声明式契约建模与构造期校验。

## 职责边界

- 定义 Go 1.24 泛型三态 `Override[T]`（零值 `OverrideUnspecified` 配合 `json:",omitzero"`，不导出遗留 `OverrideInherit`）与 `MetadataOverride`。
- 集中维护跨语言一致的推理档位、思考预算、11 项工具输出自适应限幅常量与 `ResolveSingleToolOutputLimit`/`ResolveToolOutputLimit`、模型重试边界、32 项保留工具名及 8 项 Segment 2 协作工具名。
- 实现 `ValidateProvider`（含 13 键模型级覆写、跨层 `auth.header` 冲突复检与纯 RFC 7230 头部校验）、`ResolveEffectiveProvider`、`StripModelTransportOverrides`、`ModelBindingHash` 与 `SplitModel`。
- 实现 `DefineProfile`（仅保留 `MaxOpenChildren`，拒遗留别名）、`DefineTool`、`IntersectGroupPatterns`、纯标准库 `MCPClient`/`MCPConnector`/`DefineMCPTools` 契约以及 `agentskills.io` 标识与纯数据模型。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [override.go](override.go) | 泛型三态 `Override[T]`（`Unspecified`/`Clear`/`Set`、`IsZero`、JSON 编解码）与 `MetadataOverride` |
| [constants.go](constants.go) | `ReasoningEfforts`、`DefaultThinkingBudgets`、工具输出限幅常量与解析函数、5 项召回分页/目录常量（`DefaultRecallMaxPageBytes`/`MinRecallMaxPageBytes`/`MaxRecallMaxPageBytes`/`DefaultRecallSpineMaxBytes`/`MaxRecallSpineMaxBytes`）、重试/任务板/工具默认常量及保留工具名表 |
| [provider.go](provider.go) | `ValidateProvider`、`ResolveEffectiveProvider`、`StripModelTransportOverrides`、`ModelBindingHash`、`SplitModel`、`LookupCatalogModel` 与纯 RFC 7230 校验 |
| [profile.go](profile.go) | `ProfileOptions`、`ProfileDefinition`、全部子配置结构体（含 `ContextOptions.Recall` / `RecallConfig` 及边界校验 `[2_048, 65_536]` / `[0, 8_192]`）、`ConversationConfigurePatch`、`SpawnResolveContext`/`SpawnResolution` 与 `DefineProfile` 校验器 |
| [tool.go](tool.go) | `ToolOptions`、`ToolDefinition`、`ToolContext`、`ApprovalPolicy`/`ApprovalDecision`、`ToolGroupUpdate`、`DefineTool`、指纹计算与组模式代数交集 |
| [mcp_tool.go](mcp_tool.go) | 零外部依赖 MCP 传输契约 `MCPClient`/`MCPConnector`/`MCPConnection`/`MCPToolSource`、`DefineMCPTools` 与 `ConvertMCPConnectionTools` |
| [skill.go](skill.go) | `SkillDefinition`、`SkillSummary`、`DiscoveredSkill.ToDefinition()`、解析/发现选项与 `SKILL_ID`/`SKILL_PATTERN`/资源路径校验器 |
| [definitions_test.go](definitions_test.go) | `Override` `omitzero` 往返、Provider 黄金哈希向量验证、跨层冲突校验与工具/Profile/Skill 单元测试 |
