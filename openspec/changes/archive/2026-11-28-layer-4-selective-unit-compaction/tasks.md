# Tasks: Layer 4 — ContextManager 闭合单元寻址与 Schema 驱动选择性跨度压缩

## 1. `ContextUnit` 索引与预算分层重构
- [x] 1.1 实现闭合上下文单元切分器（`ContextUnit`: `u_1..u_N`），确保外部输入、完整工具批次、合成协作对与历史压缩锚点均按不可分割闭合边界归并。
- [x] 1.2 支持宿主在 `Profile.compaction` 中配置 `backgroundTriggerRatio`（默认 `0.75`）、`blockingLimitRatio`（默认 `0.95`）及自定义压缩导向 `prompt`。

## 2. 基于 `sideband` 的选择性跨度压缩与校验器
- [x] 2.1 定义 `CompactionPlanSchema`（有序 `keep` / `compact` 跨度数组）及内置默认压缩提示词资产，通过 `conversation.sideband`（复用 `lockedTools` + `tool_choice: 'none'`）驱动采样。
- [x] 2.2 实现分区完备性校验器（连续覆盖 `[u_1..u_N]`、无空洞、无重叠、净 Token 缩减）与 `SidebandCommit.commitCompactionView` 的分支及 `snapshotSeq > coveredThroughSeq` CAS 原子提交。
- [x] 2.3 实现多代递进压缩支持（已有压缩摘要锚点可作为后续轮次的单个 `ContextUnit` 与新增单元再次统一规划）。

## 3. 双水位单飞调度、尾部拼接与分支召回对齐
- [x] 3.1 在 `BoundaryCommit` 接入异步后台压缩触发器，在 `BlockingCompact` 相位接入单飞复用等待（`inFlightCompaction`）、二次补压与硬上限 `context-overflow` 拒绝保护。
- [x] 3.2 实现上下文组装期的 `CompactionView(<= coveredThroughSeq) + RawTail(> coveredThroughSeq)` 无锁拼接。
- [x] 3.3 对齐 `timeline.rewind` 分支分叉时的 `CompactionView` 范围继承/回退规则，以及内置 `recall_context` 按被折叠 `ContextUnit` ID 范围精读底层原文的能力。

## 4. 验证与归档门禁
- [x] 4.1 TypeScript 原生 SDK 完成 Layer 4 实施、异步追赶拼接零丢失测试、单飞升级为阻塞等待测试、分支回退视图隔离测试、`SIGKILL` 崩溃验证及独立 Carbon 复审 **`PASS / GO`**（详见 `typescript/openspec/changes/2026-11-28-ts-layer-4-selective-unit-compaction/`）。
- [x] 4.2 Python 原生 SDK 完成 Layer 4 全部特性与对抗验证（[test_layer_4_selective_compaction.py](../../../python/tests/test_layer_4_selective_compaction.py)），通过 3 轮独立 Carbon 审查 **`PASS / GO`**。
- [x] 4.3 Rust 原生 SDK 完成 Layer 4 全部特性与单飞/CAS/硬上限回归验证（[layer_4_selective_compaction.rs](../../../rust/tests/layer_4_selective_compaction.rs)、[carbon_r1_regressions.rs](../../../rust/tests/carbon_r1_regressions.rs)、[carbon_r2_regressions.rs](../../../rust/tests/carbon_r2_regressions.rs)），通过 4 轮独立 Carbon 审查 **`PASS / GO`**。
- [x] 4.4 执行本层契约归档（已合并至 `openspec/specs/` 并归档至 `openspec/changes/archive/`）。
