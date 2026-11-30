# TypeScript Layer 4 实施设计：闭合单元派生、sideband 压缩配方与单飞拼接

本文件规定 [2026-11-28-layer-4-selective-unit-compaction](../../../../openspec/changes/2026-11-28-layer-4-selective-unit-compaction/design.md) 在 `typescript/src/` 中的模块设计与内存状态协调细节。

## 1. 模块落点与状态协调

- `src/core/context/units.ts`：
  - 提供纯函数 `deriveContextUnits(branchSnapshot, activeCompactionView)`：将 `<= coveredThroughSeq` 的已生效视图跨度与 `> coveredThroughSeq` 的原始闭合步序列统一归并为有序 `ContextUnit[]`（每个单元携带稳定持久标识 `unitId`、物理起止 `commitSeq` 及字节/Token 预估缓存），确保工具批次 `assistant(tool_calls) + role: 'tool'[]` 永远绑定在同一单元对象中。
- `src/core/context/compactionPlan.ts`：
  - 定义 `CompactionPlanSchema` 与纯校验函数 `validateAndMaterializePlan(units, candidatePlan, budget)`：检查 `spans` 严格首尾衔接覆盖 `[units[0]..units[last]]`、所有 `compact` 摘要非空且物化后的总预估 Token 小于压缩前输入；物化出的 `CompactionView` 记录 `{ branchId, coveredThroughSeq, parentViewId, entries }`。
- `src/core/execution/compaction.ts`：
  - 调用 `runConversationSideband`（`purpose: 'compaction'`，`outputSchema: CompactionPlanSchema`），在 `onComplete` 中若校验通过则调用 `commit.commitCompactionView(view)`；
  - 单飞控制：在 `Conversation` 实例字段 `inFlightCompaction` 存放进行中的 Promise（`finally` 中置空）。当 `BoundaryCommit` 跨过 `0.75` 水位且 `inFlightCompaction === null` 时以 `void triggerBackgroundCompaction(conv)` 非阻塞启动（内部捕获全部网络/模型异常，后台失败绝不变成 `unhandledRejection` 也不中断前台）；当 `BlockingCompact` 相位跨过 `0.95` 水位且 `inFlightCompaction !== null` 时直接 `await conv.inFlightCompaction` 复用单飞结果。
- `src/core/prompts/compaction/selective-plan.md`：纳入 `scripts/check-package.mjs` 随包分发断言。
