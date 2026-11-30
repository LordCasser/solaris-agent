# `definitions/` — 公开装配声明与静态校验

`definitions/` 定义宿主应用向 SDK 声明的业务装配结构：统一对话画像（`Profile`）、模型服务商目录（`Provider`）、本机工具（含 `usagePrompt`、`idempotent`、`approvalPolicy`、`background`）、stdio MCP 工具源以及共享配置选项标量（`ReasoningEffort`、`ProfileLimits` 等）。旧版四通道（`generation`/`workflow`/`interactive`/`loop`）与业务 IAM（`Principal`/`Authorizer`/`Submitter`/`sources`）声明已完全移除。

## 架构位置与职责边界

本模块处于最上层声明边界，不持有运行时状态、文件句柄或网络连接：

- **入口即校验与深拷贝冻结**：`defineProfile`、`defineTool` 与 `defineMcpTools` 在构造时即校验字段格式、数值范围与 JSON Schema，并对嵌套配置与 Schema 执行深拷贝隔离，防止宿主在装配后修改原对象污染运行时。
- **单向被消费**：[server/](../server/README.md) 在 `createAgentServer` 阶段汇总校验并计算每个 Profile 的 `implementationHash`；[session/](../session/README.md) 与 [core/](../core/README.md) 在运行期消费冻结后的声明。

## 核心能力与校验规则

1. **统一声明式画像（`profile.ts`）**：
   - `defineProfile` 声明单一抽象 `Profile`，以正交字段替代历史通道类型：
     - `completion`：`open`（纯文本回复）、`strict`（必须通过内置 `submit_turn_output` 提交并满足 `outputSchema` / 可选宿主 `validate` 回调）、`collaborative`（同时允许文本与 `submit_turn_output`）；三种模式统一支持可选轮次结算门控 `onBeforeSettle`、命名预设表 `settlePresets` 与单轮打回上限 `maxSettleBounces`（默认 `5`）。
     - `taskBoard`：可选三档渐进式任务黑板配置（省略/`false` 零开销，`true` 默认启用 `{ visibility: 'tree', staleStepsReminder: 4, requireCleanOnSettle: true, maxItems: 24 }`，或显式传入 `TaskBoardOptions`）。
     - `retention`：`'persistent'`（完成轮次后回到 `idle` 并清零单轮配额）或 `'ephemeral'`（完成一轮后自动转 `closed` 释放父对话槽位）。
     - `limits`：三维解耦配额（Tier 1 单轮软预算 `maxTurnSteps`/`maxTurnModelCalls`/`maxTurnToolCalls`/`turnDurationMs`、Tier 2 看门狗 `streamIdleTimeoutMs`/`toolExecutionTimeoutMs`、Tier 3 可选会话累计水位 `maxSessionTokens`）。
     - `toolScheduling`：单一自动重叠并发配置（`maxConcurrentTools`、`serialTools`，后者仅允许引用核心工具），无多档位模式枚举。
     - `toolPool`：中性工具池契约（`mode: 'locked' | 'dynamic'`，默认 `'locked'`；动态模式支持 `groups` 通配符、`dynamicDelivery: 'deferred' | 'eager'` 默认 `'deferred'`、`discovery: 'auto' | 'always'` 默认 `'auto'`）。
     - `delegation`：跨对话委派策略（`maxActiveChildren`、`maxDepth`、具名 `targets` 与子对话工具上限）。
     - `context`：上下文窗口余量与选择性压缩配置（`backgroundTriggerRatio` 默认 `0.75`、`blockingLimitRatio` 默认 `0.95`、自定义 `prompt`、可选 `model` 与可选 `compaction.toolsMode: 'inherit' | 'disabled'`）。
     - `humanInteraction`：HITL 能力开关与超时策略（`allowAskUser`、`askTimeoutMs`、`onAskTimeout`、`approvalTimeoutMs`）。
     - `background`、`knowledge`、`recall`、`deferredTools`：后台任务配额、默认/按需/可发现技能目录、召回辅助合成与核心延迟工具发现（`tools` 与 `deferredTools` 均仅引用核心工具）。
2. **本机与 MCP 工具声明（`tool.ts`、`mcpTool.ts`）**：
   - `defineTool` 校验工具名（拦截全部系统保留名，包括 `submit_turn_output`、`ask_user`、`task_board`、`tool_changes_notice`、`read_artifact`、`recall_context`、`search_tools`、`search_skills`、`load_skill`、`background_task` 与 `conversation_spawn`/`observe`/`ask`/`send`/`cancel`，并导出 `LAYER7_NOTICE_NAMES = new Set(['task_board_notice', 'tool_changes_notice'])`）、可选元数据 `kind`（`^[a-z][a-z0-9_.-]{0,63}$`，默认 `'custom'`）、`group`（`^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$`）与 `delivery`（`'eager' | 'deferred'`）、根为 `object` 的参数 Schema、可选 `usagePrompt`（Layer 4b 动态注入）、可选多模态回执投影 `toModelParts`、`idempotent?: boolean`、`approvalPolicy?: 'never' | 'always' | predicate` 与可选 `background`（支持 `kind: 'service'`）；同时提供 `isValidGroupPattern`、`matchGroupPattern`、`canonicalizeGroupPatterns` 与 `intersectGroupPatterns` 组模式匹配/交集纯函数；`ToolContext`、`ApprovalEvaluationContext`、`TurnValidationContext` 与 `TurnSettleContext` 统一只读暴露当前对话绑定的 `conversationMetadata`，且全领域工具提供 `reportProgress`。
   - `defineMcpTools` 声明 stdio `McpToolSource`，连接后转换为自动标记 `kind: 'mcp'` 的标准 `ToolDefinition`（零 IAM 断言包装）。
3. **模型服务商目录（`provider.ts`）**：
   - 支持 `type: 'chat-completions' | 'openai-responses' | 'anthropic-messages'`（缺省 `'chat-completions'`）、`baseUrl` 或精确 `endpoint: { url, query, headers }`、按协议兼容校验的 `outputLimitField`、模型模态声明 `inputModalities?: ('text' | 'image')[]` 与思考预算 `thinkingBudgets`，以及向后保持 `0.4.0` 指纹稳定的 `modelBindingHash`。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [configOptions.ts](configOptions.ts) | 定义 `ReasoningEffort`、基础标量与标识符正则及数值范围校验辅助函数 |
| [profile.ts](profile.ts) | 定义 `ProfileDefinition`、`ProfileInput`、`ToolPoolOptions`、`ToolPoolMode`、`ToolDiscoveryMode`、`SidebandToolsMode`、`CompletionPolicy`、`SettlePolicyFn`、`TurnSettleContext`、`SettleDecision`、`TaskBoardOptions`、`TaskBoardVisibility`、`RetentionPolicy`、`ProfileLimits`、`ToolSchedulingOptions`、`DelegationOptions`、`ContextOptions`、`HumanInteractionOptions`（含 `approvalPolicy`）、`BackgroundOptions` 与 `defineProfile` 声明工厂 |
| [tool.ts](tool.ts) | 定义 `ToolDefinition`、`ToolInput`、`ToolOwner`、`ToolDelivery`、`ToolContext`、`ApprovalPolicy`、`ApprovalDecision`、`ApprovalEvaluationContext`、`ToolBackground`、`RESERVED_TOOL_NAMES`、`LAYER7_NOTICE_NAMES`、`COLLABORATION_TOOL_NAMES`、`isValidGroupPattern`、`intersectGroupPatterns` 与 `defineTool` |
| [mcpTool.ts](mcpTool.ts) | 定义 `McpToolSource` 与 `defineMcpTools`，管理 stdio MCP 连接并将远端工具转换为带 `kind: 'mcp'` 的标准 `ToolDefinition` |
| [provider.ts](provider.ts) | 定义 `Provider`、`ProviderModel`、`ProviderEndpoint`、`ProviderAuth`，提供网关 URL 严格校验、`splitModel` 与 `modelBindingHash` |
