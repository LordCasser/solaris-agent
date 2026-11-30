# `core/context/` — 闭合单元寻址、选择性压缩计划与消息投影

`core/context/` 负责 Layer 4 的上下文结构与压缩纯函数规则：将分支历史切分为不可分割的闭合单元 `ContextUnit`（`u_1..u_N`）、校验 `CompactionPlan` 连续完整分区与净 Token 缩减收益，并在上下文组装期执行 `CompactionView(<= coveredThroughSeq) + RawTail(> coveredThroughSeq)` 无锁尾拼接。

## 架构位置与职责边界

本模块为纯函数转换与校验层，不直接操作磁盘日志或发起模型网络请求：

- 上层 [core/execution/compaction.ts](../execution/compaction.ts)、[core/execution/turnDriver.ts](../execution/turnDriver.ts) 与 [core/sideband/sideband.ts](../sideband/sideband.ts) 调用本模块派生闭合单元、验证压缩计划并投影模型逻辑消息。
- 严格维护 Prefix KV Cache 稳定性：结构化错误回执原样传递，不篡改 `system[0]` 静态前缀。

## 核心能力

1. **不可分割闭合单元切分与无锁尾拼接（`units.ts`）**：从 `StoredMessage[]` 与当前激活的 `CompactionView` 纯函数派生单调原子单元 `u_1..u_N` 与独立命名空间摘要锚点 `c_1..c_K` 的 `ContextUnit[]`，把外部输入、独立回复、完整 `assistant(toolCalls) + 全部配对 tool 回执` 批次、成对 `synthetic` 协作交换以及已有压缩锚点各自归并为不可拆分单元；自动排除末尾尚未闭合的工具调用批次，并提供 `formatCompactedSummaryMessages`（`synthetic: true` 成对工具锚点，零中段 `role: 'system'`）与 `projectEffectiveMessages`（`CompactionView + RawTail` 无锁尾拼接）。
2. **Schema 驱动选择性跨度压缩校验（`compactionPlan.ts`）**：提供默认提示词加载（[selective-plan.md](../prompts/compaction/selective-plan.md)）、`COMPACTION_PLAN_SCHEMA` 及 `validateAndMaterializePlan`，严格校验 `spans` 连续无空洞无重叠精确覆盖有序单元列表、至少包含一个非空摘要的 `compact` 跨度且净估算 Token 数严格缩减，并为多代压缩维护独立的 `c_<K>` 锚点与精确 `unitRanges`。
3. **护栏加载与消息投影（`messages.ts`）**：实现 `loadFence`、`loadGuard`、`buildConversationMessages`（保留有序 `blocks`、`synthetic` 标记与 `callId` 配对）与 `providerToolReceiptMessages`。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [units.ts](units.ts) | 定义 `ContextUnit`、`ContextUnitKind`、`ContextUnitsSnapshot`，实现 `deriveContextUnits`、`formatCompactedSummaryMessages` 与 `projectEffectiveMessages`（`CompactionView + RawTail` 无锁拼接） |
| [compactionPlan.ts](compactionPlan.ts) | 定义 `CompactionPlan`、`CompactionPlanSpan`、`COMPACTION_PLAN_SCHEMA`，实现默认/自定义压缩提示词组装与 `validateAndMaterializePlan` 完备性及净收益校验 |
| [messages.ts](messages.ts) | 实现 `loadFence`、`loadGuard`、`buildConversationMessages` 与 `providerToolReceiptMessages` |
