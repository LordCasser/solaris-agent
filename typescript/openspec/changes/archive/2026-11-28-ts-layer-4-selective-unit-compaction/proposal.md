# TypeScript 实施 Layer 4：ContextManager 闭合单元寻址与 Schema 驱动选择性跨度压缩

## Why

本变更是根共同提案 [2026-11-28-layer-4-selective-unit-compaction](../../../../openspec/changes/2026-11-28-layer-4-selective-unit-compaction/proposal.md) 在 `@solaris/agent`（TypeScript 原生 SDK）上的实施落地提案，直接建立在 [2026-11-28-ts-layer-3-sideband-and-collaboration](../2026-11-28-ts-layer-3-sideband-and-collaboration/proposal.md) 交付的 `src/core/sideband/` 原语之上。

当前 `typescript/src/core/context/compaction.ts` 与 `src/core/execution/compaction.ts` 仅支持阻塞式五段整块前缀替换、硬编码永久保留全部 `role === 'user'` 消息，且使用独立的专用采样执行端口而非统一的 `conversation.sideband`。

## What Changes

- **新增闭合上下文单元切分与选择性跨度校验模块（`src/core/context/`）**：
  - 新增 `src/core/context/units.ts`：从分支已提交消息流与已生效 `CompactionView` 确定性派生不可分割闭合单元数组 `ContextUnit[]`（`u_1..u_N`）；
  - 新增 `src/core/context/compactionPlan.ts` 与内置默认提示词资产 `src/core/prompts/compaction/selective-plan.md`（替代旧 `summary.md`）：定义 `CompactionPlanSchema` JSON Schema、宿主自定义 `Profile.compaction.prompt` 覆写入口、以及连续无遗漏无重叠与净 Token 收益校验器。
- **基于 `src/core/sideband/` 统一异步后台与阻塞兜底单飞压缩（`src/core/execution/compaction.ts`）**：
  - 重构 `src/core/execution/compaction.ts` 为纯 `runConversationSideband` 配方调用，在每个 `Conversation` 运行态上维护唯一的 `inFlightCompaction: Promise<CompactionOutcome> | null` 单飞句柄；
  - 在 `turnDriver.ts` 的 `BoundaryCommit` 相位对接 `backgroundTriggerRatio`（默认 `0.75`）非阻塞触发与 `CompactionView(<= coveredThroughSeq) + RawTail(> coveredThroughSeq)` 无锁拼接，在 `BlockingCompact` 相位对接 `blockingLimitRatio`（默认 `0.95`）单飞等待复用与同步兜底。
- **分支分叉视图继承与单元坐标召回对齐（`src/records/timeline.ts`、`src/core/recall/`）**：
  - 更新 `src/records/timeline.ts` 分叉逻辑按分叉点与 `coveredThroughSeq` 的大小关系继承或回退祖先 `CompactionView`；升级 `src/core/recall/recall.ts` 支持按 `[startUnitId, endUnitId]` 精确读取底层未删单元。

## Impact

- **关联根规范契约**：实现 [context-compaction](../../../../openspec/changes/2026-11-28-layer-4-selective-unit-compaction/specs/context-compaction/spec.md) 及对 `tool-conversations`、`timeline-branches` 的压缩与召回修订。
