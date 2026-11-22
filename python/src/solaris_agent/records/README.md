# `records/` — 已提交事实的语义解释层

`records/` 定义会话 JSONL 日志中各类核心持久化记录的结构、构造器、重放完整性校验与纯函数派生索引。

## 架构位置与职责边界

本模块处于物理字节存储（[storage/](../storage/README.md)）与上层执行/视图模块（[session/](../session/README.md)、[core/context/](../core/context/README.md)、[core/surface/](../core/surface/README.md)）之间：

- **纯语义与零 I/O**：本模块只负责解释“已提交记录字典代表什么业务状态”并在冷重放或提交边界执行严格结构校验（任何字段缺失、类型不符或引用断裂均抛出 `503 corrupt-session`）。
- **无运行时副作用**：不持有文件句柄、定时器、并发锁或内存任务队列。

## 核心能力

1. **实现绑定记录（`binding.py`）**：维护键 `binding` 的快照 `{boundHash, availableHash, boundAt}`。会话创建时写入初始绑定，每次显式 `rebind_session` 追加新版本；`checked_binding` 在冷重放时校验字段完整性。
2. **工具来源快照与调用来源校验（`read_sources.py`）**：
   - `tool_sources(records, name)` 校验并提取会话初始化记录保存的 `session.toolSources` 有效工具来源快照；
   - `call_sources(call)` 校验并提取单条工具调用记录 `call:<ref>` 上冻结的 `sources` 列表，确保恢复与读取时不依赖当前可变工具注册表。
3. **闭合步（Closed Step）边界识别（`closure.py`）**：`closed_step_ends` 按每个 `Turn` 的 `answer` 请求、`attempt` 状态与 `callRef` 工具回执配对情况，计算出所有已完全闭合、且不跨越任何未完结决策的助手消息物理结束下标，供阻塞上下文压缩安全选取前缀。
4. **Workflow 与 Loop 轮次检查点（`checkpoint.py`）**：定义 `workflow` 检查点结构 `{state, saved, investigations, requests, revision, inputRef?, scope?, progress?}`（`loop` 轮次额外包含 `round` 与 `schedule`），提供调查记录命名空间隔离（`investigation_key`/`scope_of`）、输入归属绑定（`bind_input`）、调查历史轮次追溯（`investigation_turns`）、供宿主回调读取的净视图拷贝（`callback_view`）与重放校验（`checked_workflow`）。
5. **Loop 周期调度记录（`loop.py`）**：定义 `loop` 调度记录 `{anchorAt, intervalMs, nextAt, active, rounds, first, stoppedAt?, blocked?}`，实现基于锚点的固定节拍时间点算术（`point`、`passed_point`、`next_after`、`later`）与状态转换纯函数。
6. **Timeline 分支记录与可达路径索引（`timeline.py`）**：定义同文件分支节点（`node:<id>`）、分支元数据（`branch:<id>`）、安全点（`point:<id>`）与当前分支指针（`current`），提供重放校验（`checked_timeline`）、沿前驱链回溯的可见提交序号集合推导（`chain`/`visible`）以及空闲安全点分叉判据（`safe_point`）。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [`__init__.py`](__init__.py) | 子包入口，重导出 `binding`、`checkpoint`、`loop`、`timeline`、`tool_sources` 与 `call_sources` |
| [binding.py](binding.py) | 实现会话实现绑定记录（`binding`）的构造器与 `checked_binding` 重放校验 |
| [read_sources.py](read_sources.py) | 实现 `tool_sources` 与 `call_sources` 工具材料来源快照校验与读取 |
| [closure.py](closure.py) | 实现 `closed_step_ends`：计算固定快照上已完全闭合的逻辑步（step）物理消息结束位置 |
| [checkpoint.py](checkpoint.py) | 实现 `workflow` 与 `loop` 检查点记录构造、`investigation_key`/`scope_of`、`bind_input`、`callback_view`、`investigation_turns` 与 `checked_workflow` 重放校验 |
| [loop.py](loop.py) | 实现 `loop` 调度记录构造、保留 `requestId` 前缀、固定节拍时间点算术与 `checked_loop` 重放校验 |
| [timeline.py](timeline.py) | 实现时间线节点/分支/安全点/当前指针构造、`checked_timeline` 冷重放校验、祖先链推导 `chain`/`visible` 及空闲安全点判据 `safe_point` |
