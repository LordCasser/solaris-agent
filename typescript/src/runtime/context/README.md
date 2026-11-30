# `runtime/context/` — 内置工具注册、上下文组装、单元切分与召回发现（L4）

`runtime/context/` 聚合所有围绕模型输入上下文构造与演进的纯投影/装配模块：内置系统工具注册表、历史消息投影与 `toolsMode: 'disabled'` 纯文本折叠、不可分割 `ContextUnit` 切分、Schema 驱动选择性压缩计划校验、冻结请求与 Layer 7 增量通知、四段确定性出站能力装配、延迟工具/技能发现以及 0 模型调用坐标召回。

## 架构位置与职责边界

本模块处于 [runtime/](../README.md) 中层：向下消费 [prompts/](../prompts/README.md)、[surface/](../../surface/README.md)、[tools/](../tools/README.md)、[taskboard.ts](../taskboard.ts)、[interaction.ts](../interaction.ts) 与 [scheduler/](../scheduler/README.md)，**不反向依赖** [sideband.ts](../sideband.ts) 或 [execution/](../execution/README.md)（单飞压缩调度器 `CompactionCoordinator` 位于 [execution/compaction.ts](../execution/compaction.ts)）；为 [sideband.ts](../sideband.ts)、[execution/](../execution/README.md) 与 [observation/](../../observation/README.md) 提供一致的上下文投影。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [registry.ts](registry.ts) | 汇总全部内置系统工具定义（`READ_ARTIFACT_TOOL`、`RECALL_CONTEXT_TOOL`、`SEARCH_TOOLS_TOOL`、`SEARCH_SKILLS_TOOL`、`LOAD_SKILL_TOOL`、`CONVERSATION_*_TOOL`，并重导出 `ASK_USER_TOOL`、`BACKGROUND_TASK_TOOL`、`TASK_BOARD_TOOL`）及 `buildRegistry` / `modelTools` |
| [messages.ts](messages.ts) | 组装静态系统前缀（加载 `prompts/{foundation,runtime,interaction}`）与 `CompactionView + RawTail` 消息序列，并提供面向 `sideband.toolsMode: 'disabled'` 的 `foldToolHistoryToPlainText` 折叠器 |
| [units.ts](units.ts) | 从分支原始消息与当前 `CompactionView` 派生不可分割闭合单元 `ContextUnit`（`u_1..u_N`）并输出有效模型消息投影 |
| [compactionPlan.ts](compactionPlan.ts) | 加载 `prompts/compaction/selective-plan.md`，定义 `COMPACTION_PLAN_SCHEMA`，确定性校验连续完整 `keep`/`compact` 分区计划与净 Token 收益 |
| [request.ts](request.ts) | 定义 `FrozenRequest`、`ContextBudgetSnapshot`、`AnnouncedToolPool`、`Layer7Notice`，实现 `<tool_changes>` 差量渲染/截断、预算计算与出站 `providerRequest` 构造 |
| [selection.ts](selection.ts) | 同源组装单对话能力集（Layer 4a/4b 提示词、系统与领域工具四段出站序、6 态 `listSessionToolsFromCapabilities`） |
| [discovery.ts](discovery.ts) | 实现延迟工具发现（`search_tools` 与评分检索）以及按需技能检索与正文加载（`search_skills`、`load_skill`） |
| [recall.ts](recall.ts) | 实现 0 模型调用的 `[startUnitId, endUnitId]` 闭合单元坐标精读与词法片段召回（`recall_context`） |
| [synthesis.ts](synthesis.ts) | 实现可选的召回辅助结果合成（为大段召回内容构造单次摘要提示与引用校验） |
