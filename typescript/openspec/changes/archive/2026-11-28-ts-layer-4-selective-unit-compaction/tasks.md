# Tasks: TypeScript Layer 4 — ContextManager 闭合单元寻址与 Schema 驱动选择性跨度压缩

## 1. 闭合单元与计划校验纯模块
- [x] 1.1 新增 `src/core/context/units.ts`，实现从分支快照与 `CompactionView` 纯函数派生不可分割闭合单元 `ContextUnit[]`（`u_1..u_N`）。
- [x] 1.2 新增 `src/core/context/compactionPlan.ts` 与默认提示词资产 `src/core/prompts/compaction/selective-plan.md`（更新 `scripts/check-package.mjs`），支持 `Profile.compaction.prompt` 自定义覆写与连续完整分区 + 净收益校验。

## 2. `sideband` 压缩配方、双水位单飞与分支召回接线
- [x] 2.1 重构 `src/core/execution/compaction.ts` 为 `runConversationSideband` 上层配方，通过 `SidebandCommit.commitCompactionView` 执行分支与 `snapshotSeq > coveredThroughSeq` CAS 原子落盘。
- [x] 2.2 在 `src/core/execution/turnDriver.ts` 中接入 `0.75` 异步单飞触发（`inFlightCompaction` 异常隔离无 `unhandledRejection`）、`0.95` `BlockingCompact` 单飞等待复用及 `CompactionView + RawTail` 无锁拼接。
- [x] 2.3 更新 `src/records/timeline.ts` 的 `rewind` 视图继承/回退逻辑，并升级 `src/core/recall/recall.ts` 支持按 `[startUnitId, endUnitId]` 坐标精读与多代递进压缩召回。

## 3. 测试与验收门禁
- [x] 3.1 新增并更新测试套件：`test/context-units-and-plan-validation.test.ts`、`test/async-compaction-tail-splice.test.ts`、`test/compaction-single-flight-upgrade.test.ts`、`test/rewind-compaction-inheritance.test.ts`。
- [x] 3.2 执行后台压缩与主循环并发写入期间的子进程 `SIGKILL` 恢复测试，运行 `npm test` 与 `node scripts/check-package.mjs` 全绿。
