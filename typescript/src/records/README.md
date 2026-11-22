# `records/` — 已提交事实的语义解释层

`records/` 定义会话 JSONL 日志中各类核心持久化记录的结构、构造器、重放完整性校验与纯函数派生索引。

## 架构位置与职责边界

本模块处于物理字节存储（[storage/](../storage/README.md)）与上层执行/视图模块（[session/](../session/README.md)、[core/context/](../core/context/README.md)、[core/surface/](../core/surface/README.md)）之间：

- **纯语义与零 I/O**：本模块只负责解释“已提交记录字典（`ReadonlyMap<string, unknown>`）代表什么业务状态”并在冷重放或提交边界执行严格结构校验（任何字段缺失、类型不符或引用断裂均抛出 `503 corrupt-session`）。
- **无运行时副作用**：不持有文件句柄、定时器、并发锁或内存任务队列。

## 核心能力

1. **实现绑定记录（`binding.ts`）**：维护键 `binding` 的快照 `{boundHash, availableHash, boundAt}`。会话创建时写入初始绑定，每次显式 `rebind` 追加新版本；`checkedBinding` 在重放时校验字段完整性。
2. **工具来源快照与调用来源校验（`readSources.ts`）**：校验会话初始化批次保存的有效工具来源映射 `session.toolSources`（6 个系统保留工具固定为 `[]`），以及单条工具调用记录 `call:<ref>` 上冻结的 `sources` 数组，确保恢复与读取时不依赖当前可变注册表。
3. **Attempt 键身份与混键裁决（`attempt.ts`）**：管理 `attempt:<requestRef>:<number>` 记录键的构造与解析，并提供 `uniqueAttemptForms` 与 `requestAttempts`，对同一请求下的多次重试 `attempt` 按序号定序并检测终态分歧。
4. **闭合步（Closed Step）边界识别（`closure.ts`）**：`closedStepEnds` 在不引入独立持久 Step 记录的前提下，按每个 `Turn` 的 `answer` 请求、`attempt` 状态与 `callRef` 工具回执配对情况，计算出所有已完全闭合、且不跨越任何未完结决策的助手消息物理结束下标，供阻塞上下文压缩安全选取前缀。
5. **Workflow 与 Loop 轮次检查点（`checkpoint.ts`）**：定义 `workflow` 检查点结构 `{state, saved, investigations, requests, revision, inputRef?, scope?, progress?}`（`loop` 轮次额外包含 `round` 与 `schedule`），提供调查记录命名空间隔离（`investigationKey`）、输入归属绑定（`bindInput`）、供宿主回调读取的净视图拷贝（`callbackView`）与重放校验（`checkedRecord`）。
6. **Loop 周期调度记录（`loop.ts`）**：定义 `loop` 调度记录 `{anchorAt, intervalMs, nextAt, active, rounds, first, stoppedAt?, blocked?}`，实现基于锚点的固定节拍算术（`point`、`passedPoint`、`nextAfter`、`later`）与状态转换纯函数。
7. **Timeline 分支记录与可达路径索引（`timeline.ts`）**：定义同文件分支节点（`node:<seq>`）、分支元数据（`branch:<id>`）、安全点（`point:<id>`）与当前分支指针（`current`），提供重放校验（`checkedTimeline`）、沿前驱链回溯的可见提交集合推导（`chain`/`visible`）以及空闲安全点分叉判据（`hasOpenWork`/`safePoint`）。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [binding.ts](binding.ts) | 定义 `BindingRecord` 与 `BINDING_KEY`，提供 `bindingRecord` 构造器与 `checkedBinding` 重放校验 |
| [readSources.ts](readSources.ts) | 提供会话初始化工具来源表校验与读取（`toolSources`）以及单次工具调用冻结来源校验（`callSources`） |
| [attempt.ts](attempt.ts) | 定义 `AttemptKey` 与 `IdentifiedAttempt`，提供 `attemptKey`、`parseAttemptKey`、`uniqueAttemptForms` 与 `requestAttempts` |
| [closure.ts](closure.ts) | 定义 `ClosureMessage`，实现计算已闭合逻辑步物理边界的纯函数 `closedStepEnds` |
| [checkpoint.ts](checkpoint.ts) | 定义 `WorkflowRecord`、`RoundSchedule`、`InvestigationEntry`、`RequestEntry`，实现 `investigationKey`/`scopeOf`、`bindInput`、`callbackView` 与 `checkedRecord` |
| [loop.ts](loop.ts) | 定义 `LoopRecord` 与保留请求前缀 `REQUEST_PREFIX`，实现固定节拍时间点算术与 `firstRecord`/`admitted`/`settled`/`stopped`/`blocked`/`checkedLoop` |
| [timeline.ts](timeline.ts) | 定义 `TimelineNode`、`TimelineBranch`、`TimelinePoint`、`CurrentMarker` 与 `TimelineIndex`，实现 `checkedTimeline`、前驱链推导 `chain`/`visible` 及空闲安全点判据 |
