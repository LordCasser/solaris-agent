# `records/` — 已提交事实的语义解释层

`records/` 定义会话 JSONL 日志中各类核心持久化记录的结构、构造器、重放完整性校验与纯函数派生索引。

## 架构位置与职责边界

本目录的父模块声明位于 [../records.rs](../records.rs)。本模块处于物理字节存储（[storage/](../storage/README.md)）与上层执行/视图模块（[session/](../session/README.md)、[core/context/](../core/context/README.md)、[core/surface/](../core/surface/README.md)）之间：

- **纯语义与零 I/O**：本模块只负责解释“已提交记录快照（`&BTreeMap<String, Value>`）与首插键序（`&[String]`）代表什么业务状态”，并在冷重放或提交边界执行严格结构校验（任何字段缺失、类型不符或引用断裂均返回 `503 corrupt-session`）。
- **无运行时副作用**：不持有文件句柄、定时器、并发锁或内存任务队列。

## 核心能力

1. **实现绑定记录（`binding.rs`）**：维护键 `binding` 的快照 `{boundHash, availableHash, boundAt}`。会话创建时写入初始绑定，每次显式 `rebind_session` 追加新版本；`checked_binding` 在冷重放时校验字段完整性。
2. **工具来源快照与调用来源校验（`read_sources.rs`）**：
   - `tool_sources` 校验并提取会话初始化记录保存的 `session.toolSources` 有效工具来源快照；
   - `call_sources` 校验并提取单条工具调用记录 `call:<ref>` 上冻结的 `sources` 数组；
   - `frozen_sources` 优先读取调用记录冻结的 `sources`，旧记录缺字段时安全回退至 `session.toolSources`，确保恢复与读取时不依赖当前可变工具注册表。
3. **Attempt 权威身份选择（`attempt.rs`）**：`select_attempts(records, order)` 按首插键序从同一快照中选取每个 `(requestRef, number)` 的权威 `Attempt` 记录，供停止收尾、调查模型配额核算与用量统计共用，并检测新旧键混存时的终态分歧。
4. **闭合步（Closed Step）边界识别（`closure.rs`）**：`closed_step_ends` 按每个 `Turn` 的 `answer` 请求、`attempt` 状态与 `callRef` 工具回执配对情况，计算出所有已完全闭合、且不跨越任何未完结决策的助手消息物理结束下标，供阻塞上下文压缩安全选取前缀。
5. **Workflow 与 Loop 轮次检查点（`checkpoint.rs`）**：定义 `workflow` 检查点结构 `{state, saved, investigations, requests, revision, inputRef?, scope?, progress?}`（`loop` 轮次额外包含 `round` 与 `schedule`），提供调查记录命名空间隔离（`investigation_key`/`scope_of`）、输入归属绑定（`bind_input`）、供宿主回调读取的净视图拷贝（`callback_view`）与重放校验（`checked`）。
6. **Loop 周期调度记录（`loop.rs`）**：定义 `loop` 调度记录 `{anchorAt, intervalMs, nextAt, active, rounds, first, stoppedAt?, blocked?}`，实现基于锚点的固定节拍时间点算术与状态转换纯函数。
7. **Timeline 分支记录与可达路径索引（[timeline/](timeline/README.md)）**：定义同文件分支节点、分支元数据、安全点与当前分支指针，提供重放校验、沿前驱链回溯的可见提交集合推导以及空闲安全点分叉判据。

## 文件与子模块说明

| 文件或子目录 | 功能说明 |
|---|---|
| [../records.rs](../records.rs) | 父模块声明与内部模块连接 |
| [binding.rs](binding.rs) | 实现会话实现绑定记录（`binding`）的构造与 `checked_binding` 重放校验 |
| [read_sources.rs](read_sources.rs) | 实现 `tool_sources`、`call_sources` 与 `frozen_sources` 工具材料来源快照校验与读取 |
| [attempt.rs](attempt.rs) | 实现 `select_attempts`：按首插序选择每个 `(requestRef, number)` 的权威 `Attempt` 记录并校验一致性 |
| [closure.rs](closure.rs) | 实现 `closed_step_ends`：计算固定快照上已完全闭合的逻辑步（step）物理消息结束位置 |
| [checkpoint.rs](checkpoint.rs) | 实现 `workflow` 与 `loop` 检查点记录构造、`investigation_key`/`scope_of`、`bind_input`、`callback_view` 与 `checked` 重放校验 |
| [loop.rs](loop.rs) | 实现 `loop` 调度记录構造、保留 `requestId` 前缀、固定节拍算术及重放校验 |
| [timeline.rs](timeline.rs) / [timeline/](timeline/README.md) | 时间线分支模块入口与子模块（`node`、`branch`、`checked`、`index`）声明 |
| [queue.rs](queue.rs)、[schedule.rs](schedule.rs)、[turn.rs](turn.rs) | 结构对齐保留模块（排队、轮次调度与 `Turn` 记录的具体操作分别内聚在 `session/interactive`、`records/loop.rs` 与 `core/conversation` 中） |
