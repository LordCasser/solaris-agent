# records/timeline：解释某个 head 能看见哪些提交

- `timeline/` 从已提交记录解释分支、节点、祖先关系与可见历史范围。它不执行 rewind，也不创建 continuation：
  - 原子分叉与新输入接纳归 session 命令（F9-2b 的 [`session/branch.rs`](../../session/branch.rs)）、截点之后的读路径归 F9-3。
  - context 用这里给定的 head 组装历史，session read 用它固定分页与过滤边界。

## 架构位置与职责边界

- 父模块见 [../README.md](../README.md)。本目录是纯函数层：
  - 无 I/O、不持 session 状态、不 async。
  - 依赖方向单向——[session](../../session/README.md)（命令）与 [core/context](../../core/context/README.md)、[core/surface](../../core/surface/README.md)（读）调用它，它只依赖 records 内的形状约定。

**归属判据**：一条记录属于哪个分支，看祖先链上各 node 的 `seq` 集合，不看连续窗口。这是 [根 timeline 合同](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f9-timeline.md) 三之二节的裁决；`index.rs` 的 `visible` 记录同一反例。

## 当前功能

- 四类记录都出生即固定，构造器就是不变量的守卫：
  - node 的 `parent.seq` 必须小于自己的 `seq`、`depth` 等于 `parent.depth + 1`、根为 1；branch 的 `createdSeq` 为正，冻结后 `with_head` 拒绝（旧路径继续可读但不可改写）；point 只接受四类 kind；`current` 是那一次原子切换。
  - 跨记录关系（parent 存在、branch 两端存在、**创建提交不早于基点**且分叉点在自己的路径上、point 点名存在的 node、current 点名一条未冻结且 head 对齐的分支）由 `checked_timeline` 在冷重放时校验，任何偏离都是 `corrupt-session` 503。

- **`head` 与 `createdSeq` 之间没有大小关系**——不要加回"创建提交必须不晚于 head"的夹逼。
- 从截点 A3 分叉的空分支 `head` 继承 A3（seq 3），而创建它的那次提交是 seq 6，`createdSeq > head.seq` 是合法且必然的（根 timeline 合同「B 的 head 仍为 A3」）。
- 该维度真正的不变量是 `base.seq <= createdSeq`：创建提交不早于它所分叉的那个 node，否则按 `untilCommit` 取路径前缀的读取会落在分支起点之前。

没写过时间线记录的 session 索引为没有分支，`visible` 返回线性默认（全部字段缺席，读方取整份日志），不虚构 `main`；写过记录却缺 `current` 是损坏，因为线性默认会把整份日志当成可见、悄悄给调用方看一条没人选过的路径。未知 branch 或不在该分支路径上的 head 返回 `Ok(None)`，由读层报自己的公开错误。

- 可安全分叉点的**判定**在本目录：
  - `branch.rs` 的 `safe_point(point_id, node_id, kind, &OpenWork)` 是纯函数，只在传入的工作事实全部闭合时给出一条 point，否则 `None`；`OpenWork` 的七个字段（未配对调用、排队输入、未终结输入、未收尾 child、待提交的辅助工作、活动 loop 调度、关闭已开始）由读路径按同一份快照取数后传入，本层不读 session、不写日志。
  - turn 状态与委派收尾事实的**取数**归 [session/read.rs](../../session/read.rs) 的 `open_work_of`（F9-2a），rewind 命令复用同一组计数（F9-2b，见 [session/branch.rs](../../session/branch.rs)）。
  - 四类 kind 的词汇仍只有 `point_kind` 一处出处：generation/loop 不在词表内，句柄层据此把"该 kind 不支持分叉"表达成 `unsupported-capability`。

## 与命令层的分工（F9-2b 已接线）

- rewind 用 `new_branch`/`freeze`/`branch_record`/`current_record` 组出那一批，本目录因此有了写入侧调用方；`checked_timeline` 忽略 `rewind:<operationId>` 回执记录（它只认 node/branch/point/current 四种键），所以回执由命令层自己读回做幂等，不需要本层再定义一种记录。
- 仍无读取方的是 `new_node`/`node_record`（rewind 只继承截点 node、不自写 node）、`with_head`（尚无推进分支 head 的入口）与 `point_kind`（点位由提交侧写好后重放），`timeline.rs` 的 `dead_code` 豁免据此继续保留——它不是本层永久属性，随最后一个构造器接线一并删除。

## 文件

文件 | 当前内容

- [`../timeline.rs`](../timeline.rs)
  - 子模块声明与重导出、四个日志键前缀、`corrupt`/`invalid_change` 两个错误构造与 id/计数形状助手。
- [`node.rs`](node.rs)
  - 节点：`Node` 与出生时固定的深度（`new_node`，parent 必须更旧、根在 1）与日志记录形状 `node_record`。
  - 参见 [arch_example node](../../../../arch_example/records/timeline/node.md)。
- [`branch.rs`](branch.rs)
  - 分支、point 与 current：
  - `new_branch`/`with_head`/`freeze`/`new_point`/`new_current`、四类 `POINT_KINDS`、从 channel 与位置派生的 `point_kind`、安全点纯判定（`OpenWork` 七个排除条件与 `safe_point`），以及三者的日志记录形状。
  - 参见 [arch_example branch](../../../../arch_example/records/timeline/branch.md) 与 [safe_point](../../../../arch_example/records/timeline/safe_point.md)。
- [`checked.rs`](checked.rs)
  - 冷重放校验：
  - 逐条形状（必需字段、无未知字段、日志键与 id 一致、正计数、kind 词汇）与四组跨记录关系（含 branch 的 `base.seq <= createdSeq`；**`head` 与 `createdSeq` 无大小关系**，空分支继承截点时必然 `createdSeq > head.seq`），产出 `TimelineIndex`。
  - 参见 [arch_example history_index](../../../../arch_example/records/timeline/history_index.md)。
- [`index.rs`](index.rs)
  - 派生索引：
  - `TimelineIndex`、`VisibleRange`、根在前的 `chain` 与 `visible`（seq 集合归属、线性默认、`Ok(None)` 的两条不解析路径）。
  - 参见 [arch_example history_index](../../../../arch_example/records/timeline/history_index.md)。

## 失败例

- 原路径 A1..A4（seq 1..4），从 A3 分叉建 B（seq 5）再产生 B4（seq 6）。
- B 的连续窗口是 `[1, 6]`，会把 A4（seq 4）包进来；而 spec 要求"A4 不进入 B 的模型上下文或业务进度"。
- 判据必须是 seq 集合 `{1, 2, 3, 6}`——A4 的 4 不在其中。
- 任何只用 `base_seq`/`until_seq` 过滤的读路径都会在这里错含 A4。

[上一级](../README.md)