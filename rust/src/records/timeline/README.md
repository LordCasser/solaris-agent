# `records/timeline/` — 时间线分支结构、重放校验与可见范围推导

`records/timeline/` 从已提交的 JSONL 记录中解析同文件树状时间线的节点（`node:<seq>`）、分支（`branch:<id>`）、安全点（`point:<id>`）与当前活动指针（`current`），执行跨记录完整性校验，并沿不可变前驱链推导任意分支头部可见的提交序号集合。

## 架构位置与职责边界

本子模块的父模块声明位于 [../timeline.rs](../timeline.rs)。本模块是纯函数层（无 I/O、无锁、无异步调用），被 [session/](../../session/README.md)（分支接纳、`safe_points`、`rewind`）、[core/context/](../../core/context/README.md)（历史组装）与 [core/surface/](../../core/surface/README.md)（按分支隔离的只读视图）调用。

## 核心规则与不变量

1. **基于祖先序号集合（而非连续区间）的可见性判据**：
   - 假设原分支路径为 `A1..A4`（物理序号 `1..4`），随后从 `A3`（序号 `3`）执行 `rewind` 创建分支 `B`（序号 `5`）并在 `B` 上提交 `B4`（序号 `6`）。
   - 分支 `B` 的可见提交集合由沿前驱链回溯得到的序号集合 `{1, 2, 3, 6}` 决定（序号 `4` 的旁支节点 `A4` 不在其中），绝不能简单用连续区间 `[1, 6]` 过滤。
2. **出生深度与跨记录不变量（`checked.rs`）**：
   - 每个 `Node` 的 `parent.seq` 必须严格小于自身 `seq`，深度满足 `depth == parent.depth + 1`（根节点深度为 `1`）。
   - 分支创建提交满足 `base.seq <= createdSeq`；当新分支刚从截点 `A3` 分出且尚无新节点时，其 `head` 继承截点 `A3`，此时 `createdSeq > head.seq` 是合法且必然的状态。
   - `current` 必须指向一条未冻结且 `head` 对齐的已存在分支；任何结构偏差在冷重放时均返回 `503 corrupt-session`。
3. **安全点纯判定（`branch.rs`）**：
   - `safe_point(point_id, node_id, kind, &OpenWork)` 仅当传入的七项未完结工作计数（未配对工具调用、排队输入、未终结输入、未收尾子对话、待消费收件箱、活动 `loop` 调度、正在关闭标志）全部为零时才生成有效安全点记录。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../timeline.rs](../timeline.rs) | 子模块声明与重导出、四个日志键前缀常量（`node:`/`branch:`/`point:`/`current`）及错误/形状辅助函数 |
| [node.rs](node.rs) | 定义 `Node` 结构，实现带前驱序号与深度守卫的 `new_node` 及日志序列化 `node_record` |
| [branch.rs](branch.rs) | 定义分支、安全点与当前指针结构，实现 `new_branch`、`with_head`、`freeze`、`new_point`、`new_current`、`point_kind` 以及 `OpenWork` / `safe_point` 安全点判定 |
| [checked.rs](checked.rs) | 实现 `checked_timeline`：对全表时间线记录执行字段形状与跨记录引用完整性校验，构建 `TimelineIndex` |
| [index.rs](index.rs) | 定义 `TimelineIndex` 与 `VisibleRange`，实现沿前驱链回溯的 `chain` 与计算分支可见提交序号集合的 `visible` |
