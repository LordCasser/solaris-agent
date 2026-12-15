# `runtime/context/` — 内置工具注册、上下文组装、单元切分与召回发现（L4）

`runtime/context/` 聚合所有围绕模型输入上下文构造与演进的纯投影/装配模块：内置系统工具注册表、历史消息投影与 `toolsMode: 'disabled'` 纯文本折叠、不可分割 `ContextUnit` 切分、Schema 驱动选择性压缩计划校验、冻结请求与 Layer 7 增量通知、四段确定性出站能力装配、延迟工具/技能发现以及 0 模型调用坐标召回。

## 架构位置与职责边界

本模块处于 [runtime/](../README.md) 中层：向下消费 [prompts/](../prompts/README.md)、[surface/](../../surface/README.md)、[tools/](../tools/README.md)、[taskboard.ts](../taskboard.ts)、[interaction.ts](../interaction.ts) 与 [scheduler/](../scheduler/README.md)，**不反向依赖** [sideband.ts](../sideband.ts) 或 [execution/](../execution/README.md)（单飞压缩调度器 `CompactionCoordinator` 位于 [execution/compaction.ts](../execution/compaction.ts)）；为 [sideband.ts](../sideband.ts)、[execution/](../execution/README.md) 与 [observation/](../../observation/README.md) 提供一致的上下文投影。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [registry.ts](registry.ts) | 汇总全部内置系统工具定义（统一 `READ_ARTIFACT_TOOL`、`RECALL_CONTEXT_TOOL`、`SEARCH_TOOLS_TOOL`、`SEARCH_SKILLS_TOOL`、`LOAD_SKILL_TOOL`、`CONVERSATION_SPAWN_TOOL`、`CONVERSATION_CONFIGURE_TOOL`、`CONVERSATION_CANCEL_TOOL`、`CONVERSATION_TERMINATE_TOOL`、`CONVERSATION_OBSERVE_TOOL`、`CONVERSATION_ASK_TOOL`、`CONVERSATION_DELEGATE_TOOL` 及 `CONVERSATION_SEND_TOOL`）及 `buildRegistry` / `modelTools` |
| [messages.ts](messages.ts) | 组装静态系统前缀（加载 `prompts/{foundation,runtime,interaction}`）与 `CompactionView + RawTail` 消息序列（透传原生 `role: 'event'` 与 `assistant.modelBindingHash`/`role: 'tool'` 可选 `name`），在 `providerToolReceiptMessages(..., targetModelKey, targetModelBindingHash)` 中经 `isSameOriginModel` 剥离跨模型/同键换网关推理来源元数据，并提供面向 `sideband.toolsMode: 'disabled'` 的 `foldToolHistoryToPlainText` 折叠器（将原生 `role: 'event'` 按规范包裹或直透展开） |
| [units.ts](units.ts) | 从分支原始消息与当前 `CompactionView` 派生不可分割闭合单元 `ContextUnit`（`u_1..u_N`，每条持久化 `role: 'event'` 构成独立原子 `event` 单元，经 L2 `llm/estimate.ts` 协议感知估算单元 Token）并输出有效模型消息投影（单条瞬态 `role: 'event'` `compacted_context_anchor` 显式携带 `scope: "replaced_history_only"`） |
| [compactionPlan.ts](compactionPlan.ts) | 加载 `prompts/compaction/selective-plan.md`，定义兼容 OpenAI `strict: true` Structured Outputs 的 `COMPACTION_PLAN_SCHEMA`（`additionalProperties: false`、全 5 键入 `required`、`summary: ['string', 'null']` 与 `preservedRefs: anyOf [string[], null]`），确定性校验连续完整 `keep`/`compact` 分区计划（两种动作均兼容 `preservedRefs: null` 与 `[]`）与净 Token 收益（统一封闭 `failed`/`noop` 原因词表，含 `compaction-input-too-large`，最小门槛 `units.length === 0` 返 `no-units`） |
| [request.ts](request.ts) | 定义 `RequestPurpose`、`FrozenRequest`、`ContextBudgetSnapshot`、`AnnouncedToolPool`、`Layer7Notice`，通过 `BranchMetaView` 零历史 `pread` 解析已公告工具池与 O(1) 同路由向上动态输入校准 `resolveInputTokenCalibrationRatio`，在 `computeBudgetWithRaw`/`computeContextBudget` 中按与派发一致的无盘模态规则（`!supportsImage` 降级为占位文本、`supportsImage` 交由 L2 `llm/estimate.ts` 同时计入内联 `data` 与外置 `artifactRef` 视觉瓦片）并透传有效 `protocol` 与可选 `responseFormat` 执行预算计算，并构造出站 `providerRequest`；有界延迟工具目录与出站请求共用系统前缀 |
| [selection.ts](selection.ts) | 统一出生绑定解析 `resolveInitialBinding` 与 `resolveEffectiveEffort`；同源组装单对话能力集（Layer 3 技能渲染与两阶段披露、`read_artifact`、`maxOpenChildren` 委派能力与单调粘性八大协作工具挂载［Segment 2 `spawn -> configure -> cancel -> terminate -> observe -> ask -> delegate -> send`］及同源 Layer 4a 提示词，禁用工具的旁路快照省略延迟工具目录、暴露 `canSpawn` 与 6 态 `listSessionToolsFromCapabilities`） |
| [discovery.ts](discovery.ts) | 校验延迟工具的查询和精确选择（`400 invalid-arguments` 附结构化 `details` 标明互斥键、未知键或非法字段/缺失工具名），在分页前对工具和按需技能统一排名；技能搜索保留 `onDemandEntries` 范围与 50 项上限，`buildLoadSkillReceipt` 负责从内存目录读取技能正文 |
| [recall.ts](recall.ts) | 实现 0 模型调用的 `[startUnitId, endUnitId]` 闭合单元坐标精读与词法片段召回（`recall_context`，支持 `'event'` 角色并透传 `event` 字段） |
| [synthesis.ts](synthesis.ts) | 实现可选的召回辅助结果合成（为大段召回内容构造单次摘要提示、透传有效 `protocol` 经 `llm/estimate.ts` 校验预算与引用校验） |
