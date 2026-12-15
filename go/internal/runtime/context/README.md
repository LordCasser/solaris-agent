# `internal/runtime/context` (`package rtcontext`) — L4.2 上下文管理与请求组装

本目录承载 Solaris Go SDK 的 L4.2 上下文管理、策略校准、闭合单元切分、选择性压缩计划验证、协议感知模型请求/预算组装、异步调度延迟回执投影以及压缩历史召回（包名 `rtcontext`，避免与标准库 `context` 冲突）。

## 架构位置与依赖边界

- **层级**：`L4`（`subRank = 2`，位于 `prompts / scheduler / taskboard / tools` 与 `host` 之后、`sideband / collaboration / execution` 之前）。
- **依赖**：仅依赖 Go 标准库、L0（`internal/errors`、`internal/util`）、L1（`internal/definitions`、`internal/records`）、L2（`internal/storage`、`internal/llm/{projection,wire,estimate}`）、L3（`internal/surface`）与 L4.0 叶包（`internal/runtime/{prompts,taskboard,tools}`）；零导入 `host`、`interaction`、`sideband`、`collaboration`、`execution` 与 L5。
- **职责边界**：将动态输入 Token 校准策略（`4096` 最小原始样本阈值、`2.5` 系数上限与压缩提交屏障）严格收归 L4，使 L2 `internal/storage` 仅维护无策略物理单调样本槽位。

## 文件说明

| 文件 | 职责与核心导出 |
| --- | --- |
| [selection.go](selection.go) | L4 动态输入校准策略（`MinCalibrationRawTokens = 4096`、`MaxCalibrationRatio = 2.5`、`ResolveInputTokenCalibrationRatio`、`ApplyInputCalibration`）；统一出生绑定解析与黄金 G1 守卫（`ResolveInitialBinding`、不裁剪模型/力度空白、单档位无 `defaultEffort` 不自动绑定）；唯一真相 `ResolveEffectiveEffort`、`ValidateModelForProfile` 与自适应工具输出限幅 `ResolveConversationToolOutputLimit`。 |
| [messages.go](messages.go) | 采样和上下文预算共用的 8 层确定性系统提示词组装（`AssembleSystemPrompt`：Layer 1 `Baseline`/`Guard`、Layer 2 `workspaceInstructions`、Layer 3 `loadedSkills` 活目录交集与两阶段 `<available_skills>` 披露、Layer 4a 3 档无泄漏协作指引、6,144 B 延迟工具目录与固定 always 指引、Layer 4b 领域工具 `usagePrompt`、Layer 5 实时 `instructionPreset`/`profile.Instructions`）；消息投影、同源推理元数据门控与延迟图片水合（`ProjectOptions`、`ProjectMessagesForModel`、`ProjectMessagesForModelWithOptions` 与无锁盘读 `HydrateModelMessages`）；`sideband(toolsMode: "disabled")` 工具历史折叠并剥离 `type: "reasoning"`（`FoldToolHistoryToText`）；以及 `<= 2048` 字节 XML 转义 Layer 7 `<tool_changes>` 构造（`FormatToolChangesNotice` / `FormatToolChangesFromPools` / `DiffAnnouncedToolPool`）。 |
| [units.go](units.go) | 5 类封闭 `ContextUnitKind`（`"user"` / `"assistant"` / `"tool_exchange"` / `"compaction"` / `"event"`）；基于 `projection.EstimableImagePart` 的零盘读消息 Token 估算 `EstimateMessagesTokens`（统一计入内联 `data` 与外置 `artifactRef` 视觉分块预算，且绝不剥离任何消息的非图片文本 `parts`）；闭合单元切分 `PartitionContextUnits`（工具调用与配对结果不可拆分、跳过尾部未闭合调用、每条持久化 `role: "event"` 独立成 `"event"` 单元）；多代压缩视图逻辑单元重建 `BuildLogicalUnits`、瞬态 `compacted_context_anchor` 事件构造、有效历史流投影 `ProjectEffectiveMessages` 及物理索引解析 `ResolveUnitPhysicalRange`。 |
| [compaction_plan.go](compaction_plan.go) | 4 态 `CompactionSettledStatus`；严格符合 OpenAI `strict: true` 的 `CompactionPlanSchema`；自适应压缩输出上限 `DefaultCompactionMaxOutputTokens`；`O(log N)` 最长拟合前缀二分搜索 `FindLongestFittingPrefix`（首单元超限时返回 0 以零模型调用失败）；压缩指令格式化 `FormatCompactionDirective` 与前缀计划校验物化 `ValidateAndMaterializeCompactionPlanForPrefix`。 |
| [request.go](request.go) | 窗口余量计算 `ComputeHeadroomTokens`；融合 L4 校准与 0.75/0.95 双水位的预算投影 `ProjectContextBudget`；Layer 7 瞬态通知组装 `BuildLayer7Notices` / `AppendLayer7Notices`；以及端到端冻结模型请求组装与 L2 协议感知估算入口 `AssembleModelRequest`（支持 `SkipImageHydration` 零盘读持锁预算估算，配合锁外 `HydrateModelMessages`）。 |
| [schedule_projection.go](schedule_projection.go) | 延迟调度结果物理行预算选路 `SelectBoundedLateSettled`（`MaxLateSettledRowBytes = 768 KiB`，计入双重转义与 `parts` 拷贝并保证单条前进进展）；原生 `role: "event"` `tool_scheduling_results` 物化（`MaterializeLateSchedulingResults`，保留非错误工具图片附件）；以及未投递采集与预览辅助 `CollectUndeliveredLateSettled` / `BuildSchedulingDeliveryMessage`。 |
| [recall.go](recall.go) | 严格参数解析 `ParseRecallArguments`（仅允许 `{ startUnitId, endUnitId, question? }`，未知/非法字段报 `400 invalid-arguments`）；`RecallResult`（含 `SynthesisStatus` `synthesisStatus,omitempty`）与确定性零采样原文摘录构造 `BuildVerbatimRecallExcerpt`（按物理索引升序支持 `u_*`/`c_*` 区间并拒绝倒序）；已压缩单元词法检索 `SearchCompactedUnits` 与按 ID（含多代嵌套 `UnitRanges`）精读 `ReadCompactedUnitsByID`；合成前窗口预算预检 `ShouldFallbackToVerbatim` / `ShouldUseVerbatimRecall`；以及结合 `tools.StoreEvidence` 与 `tools.AddressDisplay`（`p1.` 预览信封）的有界召回回执格式化 `FormatRecallReceipt` / `FormatRecallReceiptDetailed`。 |
| [context_test.go](context_test.go) | 覆盖黄金 G1 出生绑定、L4 O(1) 校准与压缩屏障免疫、3 档 Layer 4a 无泄漏提示词、`FoldToolHistoryToText` 推理块剥离、`EstimateMessagesTokens` 文本保真与外置图片零盘读估算、`SkipImageHydration` + 无锁 `HydrateModelMessages`、5 类封闭单元切分、`strict: true` 压缩 Schema 与 `O(log N)` 前缀搜索、`<tool_changes>` 2048 B 截断与 XML 转义、768 KiB 延迟调度分页及 `ParseRecallArguments` / `BuildVerbatimRecallExcerpt` / `p1.` 召回回执的全部单元测试。 |
