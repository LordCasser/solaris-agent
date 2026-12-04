# `definitions/` — 纯声明工厂、配置校验与 L1 共享基础类型

`definitions/` 处于 **L1** 最底层声明边界，提供宿主应用装配 SDK 所需的纯数据声明工厂（`defineProfile`、`defineTool`、`Provider` 目录校验）以及供 L1–L5 向下复用的结构化 DTO（内容/用量基础类型 `content.ts`、任务黑板基础类型 `taskBoard.ts`）。持有运行期连接的 stdio `McpToolSource` 位于 L4 [runtime/tools/mcpTool.ts](../runtime/tools/mcpTool.ts)，本目录严格零上行依赖（不引入 L2 `llm/`、`storage/` 或 L4 `runtime/`）。

## 架构位置与职责边界

- **纯声明、零运行时状态**：不持有文件句柄、网络连接或事件循环定时器，仅依赖 L0（[errors/](../errors/README.md)、[util/](../util/README.md)），并在 `defineProfile` / `defineTool` / `validateProvider` 入口同步完成校验与深拷贝冻结。
- **结构化类型根源**：利用 TypeScript 原生结构类型，将 `Usage`、`ContentBlock`、`InputContentPart`、`StoredMessagePart` 与 `TaskBoardRecord` 等纯值类型收敛在本层叶文件，供 [records/](../records/README.md) 与 L2 [llm/types.ts](../llm/types.ts) 向下引用或重导出，彻底避免 `definitions <-> records` 或 `L1 -> L2` 环路。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [configOptions.ts](configOptions.ts) | 定义 `ReasoningEffort`、标识符正则与数值范围校验辅助函数 |
| [content.ts](content.ts) | 零依赖叶类型：定义 `UsageField`、`Usage`、`ImageMediaType`、`InputContentPart`、`StoredMessagePart`、`ModelMessagePart` 与 `ContentBlock`（`reasoning` 块支持 `signature`/`redactedData`/`encryptedContent`/`reasoningId`/`reasoningFormat`/`reasoningSummary`） |
| [taskBoard.ts](taskBoard.ts) | 零依赖叶类型：定义 `TaskBoardStatus`、`TaskBoardItemInput`、`TaskBoardItem`、`TaskBoardSummary`、`TaskBoardRecord` 与 `TaskBoardNoticeProjection` |
| [profile.ts](profile.ts) | 定义 `ProfileDefinition`、`ProfileInput`、`KnowledgeOptions`（纯声明式 `staticText`/`defaultSkills`/`allowedSkills`/`disclosure`/`catalogBudgetTokens`）、`SkillInheritancePolicy`、`ToolPoolOptions`、`ToolPoolMode`、`ToolDiscoveryMode`、`SidebandToolsMode`、`CompletionPolicy`、`SettlePolicyFn`、`TurnSettleContext`、`SettleDecision`、`TaskBoardOptions`、`TaskBoardVisibility`、`RetentionPolicy`、`ProfileLimits`、`ModelRetryOptions`、`NormalizedModelRetryPolicy`（及默认/上限常量、`validateModelRetry` 与 `resolveModelRetryPolicy`）、`ToolSchedulingOptions`、`DelegationOptions`（含 `allowConfigure?: boolean`）、`ContextOptions`（含 `compaction.{maxOutputTokens?, effort?}`、`0 < backgroundTriggerRatio < blockingLimitRatio < 1` 与非空 `prompt` 校验、`toolOutputContextRatio?` 与 `maxToolOutputBytes?`、`validateProfileContext` 双入口校验、10 项输出上限常量以及 IEEE-754 `resolveSingleToolOutputLimit`/`resolveToolOutputLimit`）、`HumanInteractionOptions`、`BackgroundOptions` 与 `defineProfile` 声明工厂 |
| [skill.ts](skill.ts) | 定义 Agent Skills 纯数据 DTO（`SkillDefinition`、`ParsedSkill`、`DiscoveredSkill`、`SkillSummary`、`SkillResourceEntry`、`SkillDiscoveryDiagnostic`、`ListSkillsFilter`、`SkillDisclosurePolicy` 等）、容量常量、统一 ASCII `SKILL_ID`/`SKILL_PATTERN` 校验器与宿主路径剥离规范化函数 `normalizeSkillDefinition` |
| [tool.ts](tool.ts) | 定义 `ToolDefinition`、`ToolInput`、`ToolOwner`、`ToolDelivery`、`ToolContext`、`ApprovalPolicy`、`ApprovalDecision`、`ApprovalEvaluationContext`、`ToolBackground`、`RESERVED_TOOL_NAMES`（含 `conversation_delegate`、`conversation_configure`、12 类规范事件名［`compacted_context_anchor`、`tool_scheduling_results`、`strict_mode_nudge`、`task_board_settle_reminder`、`completion_settle_feedback`、`delegation_assigned`、`delegation_settled`、`route_handoff` 等］与历史保留名）、`isReservedToolName`（同时保留完整 `conversation_*` 命名空间前缀）、`COLLABORATION_TOOL_NAMES`（8 个内置协作工具，固定顺序 `conversation_spawn -> conversation_configure -> conversation_cancel -> conversation_close -> conversation_observe -> conversation_ask -> conversation_delegate -> conversation_send`）、`isValidGroupPattern`、`intersectGroupPatterns` 与 `defineTool` |
| [provider.ts](provider.ts) | 定义 `Provider`、`ProviderModel`（`reasoningEfforts` 缺省等价 `[]`；支持 5 项可选传输覆写键 `type`/`auth`/`baseUrl`/`endpoint`/`outputLimitField`）、`ProviderEndpoint`、`ProviderAuth`，提供 TOCTOU 防护的 `validateProvider`（含显式 `null` 拒绝、跨协议 `outputLimitField` 校验与跨层 `auth.header` 冲突检查）、幂等 `resolveEffectiveProvider`、`stripModelTransportOverrides`、`defaultOutputLimitField`、`splitModel` 与零漂移 `modelBindingHash` |
