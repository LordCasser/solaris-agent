# `runtime/context/` — 内置工具注册、上下文组装、单元切分与召回发现（L4）

`runtime/context/` 聚合所有围绕模型输入上下文构造与演进的纯投影/装配模块：内置系统工具注册表、历史消息投影与 `toolsMode: 'disabled'` 纯文本折叠、不可分割 `ContextUnit` 切分、Schema 驱动选择性压缩计划校验、冻结请求与 Layer 7 增量通知、四段确定性出站能力装配、延迟工具/技能发现以及 0 模型调用坐标召回。

## 架构位置与职责边界

本模块处于 [runtime/](../README.md) 中层：向下消费 [prompts/](../prompts/README.md)、[surface/](../../surface/README.md)、[tools/](../tools/README.md)、[taskboard.ts](../taskboard.ts)、[interaction.ts](../interaction.ts) 与 [scheduler/](../scheduler/README.md)，**不反向依赖** [sideband.ts](../sideband.ts) 或 [execution/](../execution/README.md)（单飞压缩调度器 `CompactionCoordinator` 位于 [execution/compaction.ts](../execution/compaction.ts)）；为 [sideband.ts](../sideband.ts)、[execution/](../execution/README.md) 与 [observation/](../../observation/README.md) 提供一致的上下文投影。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [registry.ts](registry.ts) | 汇总全部内置系统工具定义（统一 `READ_ARTIFACT_TOOL` `{ artifactRef, offset?, limit? }`［描述动态上下文感知输出上限］、`RECALL_CONTEXT_TOOL`、`SEARCH_TOOLS_TOOL`、`SEARCH_SKILLS_TOOL` `{ query, prefix?, limit? }`、`LOAD_SKILL_TOOL` `{ id }`、含 `model`/`effort`/`skills` 的 `CONVERSATION_SPAWN_TOOL`、第 7 协作工具 `CONVERSATION_CONFIGURE_TOOL` `{ targetId, model?, effort? }`、明确非关闭取消语义的 `CONVERSATION_CANCEL_TOOL`、严格 `{ targetId }` 的 `CONVERSATION_CLOSE_TOOL` 及其他 `CONVERSATION_*_TOOL`）及 `buildRegistry` / `modelTools` |
| [messages.ts](messages.ts) | 组装静态系统前缀（加载 `prompts/{foundation,runtime,interaction}`）与 `CompactionView + RawTail` 消息序列（保留 `assistant.modelBindingHash` 与 `role: 'tool'` 可选 `name`），在 `providerToolReceiptMessages(..., targetModelKey, targetModelBindingHash)` 中经 `isSameOriginModel` 剥离跨模型/同键换网关推理来源元数据，并提供面向 `sideband.toolsMode: 'disabled'` 的 `foldToolHistoryToPlainText` 折叠器 |
| [units.ts](units.ts) | 从分支原始消息与当前 `CompactionView` 派生不可分割闭合单元 `ContextUnit`（`u_1..u_N`）并输出有效模型消息投影（保留 `assistant.modelBindingHash` 与 `role: 'tool'` 可选 `name`，`compacted_context_anchor` 显式携带 `scope: "replaced_history_only"`） |
| [compactionPlan.ts](compactionPlan.ts) | 加载 `prompts/compaction/selective-plan.md`，定义 `COMPACTION_PLAN_SCHEMA`，确定性校验连续完整 `keep`/`compact` 分区计划与净 Token 收益（统一封闭 `failed`/`noop` 原因词表，最小门槛 `units.length === 0` 返 `no-units`） |
| [request.ts](request.ts) | 定义 `RequestPurpose`（`'turn' | 'sideband' | 'probe' | 'compaction' | 'recall'`）、`FrozenRequest`（持久顶层可选 `modelBindingHash` 与原始未校准 `estimatedInputTokens`）、`ContextBudgetSnapshot`、`AnnouncedToolPool`、`Layer7Notice`，通过 `BranchMetaView` + 浅 `readRequestAnnouncedToolPool` 零历史 `pread` 解析最近一次已公告工具池（`findLastCommittedTurnAnnouncedPool`），实现 O(1) 同路由向上动态输入校准 `resolveInputTokenCalibrationRatio`（零盘读、暖冷等价、异步压缩与换路由自动重置、分支隔离）、`<tool_changes>` 差量渲染/截断、`computeBudgetWithRaw` / `computeContextBudget` 预算计算与携带 `request.model` / `request.modelBindingHash` 的出站 `providerRequest` 构造 |
| [selection.ts](selection.ts) | 统一出生绑定解析 `resolveInitialBinding` 与 `resolveEffectiveEffort`（缺省 `reasoningEfforts` 视为 `[]`，严禁 `.trim()`，不支持默认 `effort` 显式写 `null`，钳位继承 `maxOutputTokens`）；同源组装单对话能力集（Layer 3 严格按 `pinnedSurface.skills ∩ effectiveAllowedSkillIds` 渲染 `activeBinding.loadedSkills` 与非静默两阶段披露、首轮恒定挂载 `search_skills`+`load_skill`、全谓词同源挂载 `read_artifact`、基于 `hasDelegation`/`canSpawn`/`hasAnyDescendants`/`canConfigure`/`canManageChildren`/`canCommunicate` 的单调粘性七大协作工具挂载［Segment 2 `spawn -> configure -> cancel -> close -> observe -> ask -> send`］与同源 Layer 4a 提示词、暴露 `canSpawn` 与 6 态 `listSessionToolsFromCapabilities`） |
| [discovery.ts](discovery.ts) | 实现延迟工具发现（`search_tools`）、按需技能检索（`search_skills`：`onDemandEntries` 范围、`limit` 限幅 50、`(score DESC, id ASC)`）与保 KV Cache 纯内存技能加载（`buildLoadSkillReceipt`：直读 `HostSurfaceSnapshot.skills` 内存正文，按 `skillInlineLimit = min(max(32_768, effectiveLimit), max(1_024, floor(393_216 / batchSize)))` 与 `serializedInnerJsonBytes` 判定内联或溢出；溢出时将原始 UTF-8 `body` 经 `addressDisplay` 挂接 `p1.` `continuation` 并按 `effectiveLimit`、自适应 `minPreviewBudget` 及 `entry.name`/`description`/`compatibility`/`resources` 收缩生成含 `"limit":<effectiveLimit>` 提示的预览回执） |
| [recall.ts](recall.ts) | 实现 0 模型调用的 `[startUnitId, endUnitId]` 闭合单元坐标精读与词法片段召回（`recall_context`） |
| [synthesis.ts](synthesis.ts) | 实现可选的召回辅助结果合成（为大段召回内容构造单次摘要提示与引用校验） |
