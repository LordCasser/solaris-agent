# records：已提交事实的解释层

`records/` 是持久记录的语义规则族：归属解析、绑定、校验、timeline 结构，以及各 channel 的记录形状（workflow 检查点与 loop 调度）。这些规则冷重放可重建、不持运行态，被 context（投影）与 surface（用户视图）消费。

## 架构位置与职责边界

职责参照 [arch_example/records](../../../arch_example/records/README.md)。依赖方向固定：从本层流向消费方，不反向。records 不执行 rewind、不接管提交、不做 I/O 或授权裁决——rewind 是 session 命令，物理索引的不可变实现归 storage，本层只定义“这些字节意味着什么”。

本目录的父模块声明在 crate 根相邻的 [../records.rs](../records.rs)，本目录不含 `mod.rs`。每个 `.rs` 在 arch_example 中对应一个同名目录（含更细的拆分），Rust 侧按本语言惯例收敛为单文件。

## 当前功能

F6 起 `checkpoint` 承接 workflow 检查点记录：日志键 `workflow`、调查 conversation 记录 id 前缀 `conversation:investigation:`（可带轮命名空间）、稳定 key 形状、revision helper（`initial_record`/`with_saved`/`with_investigation`/`with_investigations`/`with_request`）与重放校验（`checked`：字段形状、调查状态词汇、完成条目必须带候选、请求缓存必须 completed 且有正文、loop 轮的 `round`/`schedule` 形状）。

F8 起 `loop` 承接 loop 调度记录：日志键 `loop`、服务生成轮次 requestId 的保留前缀 `loop-`、固定时点算术（`point`/`passed_point`/`next_after`/`later`——`next_after` 严格晚于给定时点，`later` 让 `nextAt` 只前进）、轮次登记与收尾（`first_record`/`admitted`/`settled`/`stopped`/`blocked`）、调度状态词汇（`holds_no_wait`/`schedule_status`）与重放校验（`checked`）。调度记录的镜像、提交与定时器派生归 [session/loop.rs](../session/loop.rs)：本层只定义"这些字节意味着什么"，不装定时器、不做授权裁决。

F4 之后 `queue` 与 `turn` 的语义已有归属，但仍保持占位：interactive 的排队输入与 turn 记录形状落地在 [core/conversation](../core/conversation/README.md)（构造与读取规则）与 [session/state.rs](../session/state.rs)（投影与状态词汇），本目录不复制第二份规则。其余 `.rs` 都是叶子文件，只有一行模块 doc 注释，既没有类型/trait/函数，也没有子模块声明；子模块由 [../records.rs](../records.rs) 统一声明。

F9 起 `timeline` 承接分支记录：四类时间线记录的形状与构造器（node 出生即固定 `parent.seq < seq`、`depth = parent.depth + 1`、根 `depth = 1`；branch 带 `head`/`baseHead`/`createdSeq`，冻结后 `with_head` 拒绝；点位的四类 kind 由 channel 与位置派生；`current` 是那一次原子切换）、冷重放校验（`checked_timeline`：逐条形状加四组跨记录关系，任何偏离都是 `corrupt-session` 503）与派生索引（`chain` 根在前的祖先链、`visible` 一次读取能看见的历史）。**分支归属的权威判据是祖先链各 node 的 `seq` 集合，`baseSeq`/`untilSeq` 只是粗界**：从 A3 分叉继续时窗口 `[1, N+2]` 会错含 A4，seq 集合 `{1,2,3,N+1,N+2}` 才能排除它——F9-2/F9-3 的读路径必须判定 `seqs`。没写过时间线记录的 session 索引为没有分支（`current` 保持 `None`），读取是线性默认、不虚构 `main`；写过却缺 `current` 是损坏。安全点判定本身是纯函数 `safe_point(point_id, node_id, kind, &OpenWork)`：`OpenWork` 的七项工作事实（未配对调用/排队输入/未终结输入/未收尾 child/待提交辅助工作/活动 loop 调度/关闭已开始）由 [session/read.rs](../session/read.rs) 在同一份快照上取数后传入，本层不读 session 状态、不做授权裁决；执行 rewind 与 continuation 不在这里（见 F9-2b/F9-3）。F9-2a 已交付查询层 `Session::safe_points`（集成测试见 [tests/timeline_safe_points.rs](../../tests/timeline_safe_points.rs)）。

按 arch_example 的三份文件（`node`/`branch`/`history_index`）拆分时，Rust 侧落在 `records/timeline/` 子目录：`node.rs`（节点与出生深度）、`branch.rs`（分支、point 与 current 形状）、`checked.rs`（冷重放校验）、`index.rs`（祖先链与可见范围）。记录层先于命令层落地：F9-2a 的 safePoints 已在 [session/read.rs](../session/read.rs) 接上 `checked_timeline`/`visible`/`safe_point`/`point_record`，重放校验与派生索引因此有 crate 内读取方；仍无读取方的是 rewind 侧的写入构造器（`new_node`/`new_branch`/`with_head`/`freeze`/`new_current`/`point_kind` 与三份 `*_record`），`timeline.rs` 用模块级 `#![allow(dead_code, unused_imports)]`（带 `reason`）声明这一剩余范围，随 F9-2b 命令层接入后删除。

语言差异（记录层测试位置）：本 crate 的 `records` 是私有模块，crate 根公开面固定为"服务入口、channel/工具工厂、错误"三类，`tests/*.rs` 作为独立 crate 只看得见 `pub` 项，因此 timeline 记录层的测试按本目录既有惯例留在文件内 `#[cfg(test)] mod tests`（与 `checkpoint.rs`、`loop.rs` 一致），不新建 `tests/timeline_records.rs`。F9-2/F9-3 的命令与读路径要走公开入口，其集成测试届时另建。

## 文件

| 文件 | 当前内容 |
|---|---|
| [`binding.rs`](binding.rs) | 空占位；解释已提交记录的身份与绑定，供执行和读取共用。参见 [arch_example/records/binding](../../../arch_example/records/binding/README.md)。 |
| [`checkpoint.rs`](checkpoint.rs) | workflow/loop 检查点记录：日志键、带轮命名空间的调查记录 id、稳定 key 形状、revision helper（保存/调查条目/请求缓存）与重放校验（含自检）。参见 [arch_example/records/checkpoint](../../../arch_example/records/checkpoint/README.md)。 |
| [`queue.rs`](queue.rs) | 空占位；interactive 排队输入的记录规则当前由 [session/interactive.rs](../session/interactive.rs) 与 [session/state.rs](../session/state.rs) 承担。参见 [arch_example/records/queue](../../../arch_example/records/queue/README.md)。 |
| [`loop.rs`](loop.rs) | loop 调度记录：日志键、保留 requestId 前缀、固定时点算术与轮次登记/收尾/受阻 helper、状态词汇与重放校验（含自检，F8）。参见 [arch_example/records/schedule](../../../arch_example/records/schedule/README.md)——arch_example 把这份规则列在 `schedule/`，Rust 侧按本语言惯例落在与 Python 同名的 `records/loop.rs`。 |
| [`schedule.rs`](schedule.rs) | 空占位；loop 轮锚点的记录语义已落在 [`loop.rs`](loop.rs)（F8）。参见 [arch_example/records/schedule](../../../arch_example/records/schedule/README.md)。 |
| [`timeline.rs`](timeline.rs) | 时间线记录（F9）：日志键前缀 `node:`/`branch:`/`point:`/`current`、四类点位词汇、子模块声明与重导出；`node`/`branch`/`checked`/`index` 四部分见 [timeline/](timeline/README.md)。 |
| [`turn.rs`](turn.rs) | 空占位；turn 与 conversation 记录形状已落在 [core/conversation](../core/conversation/README.md)。参见 [arch_example/records/turn](../../../arch_example/records/turn/README.md)。 |

arch_example 中同属 records 但当前 Rust 树未设对应文件的规则（`validation`、`candidate`、`snapshot`、`request_identity`、`tool_pairing`、`branch_integrity`）见 [arch_example/records/README.md](../../../arch_example/records/README.md) 的分工表；此处不预建占位。

[上一级](../README.md)
