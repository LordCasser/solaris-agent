# core/conversation：conversation 事实、turn 记录与同步投递

`conversation/` 保存主 conversation 的持久事实族：conversation 记录、按物理下标排列的对话消息，以及每条输入各自的 turn 记录；同时提供输入与内部材料共用的同步投递 staging/claim。`main.rs` 和 `inbox.rs` 本身不提交日志、不推进执行；委派关系与执行见 delegation 子模块。

## 架构位置与职责边界

职责参照 [arch_example/core/conversation](../../../../arch_example/core/conversation/README.md)。关键边界来自该文档：谁继续推进原 turn 需要同一个 turn 的事实；把它分散到模型协议或每种 channel 里会得到互相冲突的结束条件。

- [main.rs](main.rs) 提供记录形状与读取规则（`RECORD_KEY`、消息变更 id、`init_changes`、turn 的创建/提升/关闭、`read_messages`）。
- [inbox.rs](inbox.rs) 按 [F8.5 投递合同](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f85-delivery.md) 顺序调用定位、既有授权与 staging，返回原批次、接纳记录和 `wakeup`；`next-turn` 请求推进，`next-step` 等待安全边界。
- claim 仅把调用方确定的消费修订与消息拼入原批，消息编号仍使用物理目标 conversation。
- helper 不持锁、不做 I/O、不依赖 session 具体类型，也不接管幂等、容量、分支资格或登记。

- 写入与采用归 [session](../../session/README.md)：
  - [`admission.rs`](../../session/admission.rs) 在原锁内将 interactive `followUp` staging 交给 inbox，最终追加与句柄登记仍在该锁内，成功后才启动；create/execute 授权保留原入口，helper 不新增宿主问询。
  - delegation send 则在锁外沿原材料 read 授权组批，仍与工具 receipt 同批提交。
  - 执行侧的 turn 推进在 [core/execution/interactive.rs](../execution/interactive.rs)。

[delegation.rs](delegation.rs) 管多个 conversation 之间的关系（`arch_example` 中为 `delegation/` 目录），F7 已实现：见 [delegation/README.md](delegation/README.md)。

- 父模块声明在 [../conversation.rs](../conversation.rs)，上层职责见 [core/README.md](../README.md)。
- `arch_example` 的 `react_loop`、inject、sideband 当前 Rust 树未设对应文件。
- 共享 inbox 已接入 `followUp`、send，以及 workflow continuation 的接纳 staging（[`session/continuation.rs`](../../session/continuation.rs) 调用 `inbox::deliver(NextTurn)`）。
- continuation 不 claim 既有 inbox 项。
- 接线背景见 [S3 续行设计](../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-s3-integration.md#续行与控制的后续接线边界)。

## 当前功能

F4 interactive 的持久形状已落地（[main.rs](main.rs)），F5 补充成组消息追加：

- 主 conversation 记录 `conversation:main`（`conversationId` + `messageCount`）与它的物理消息 `message:<conversationId>:<index>`。
- 首建批次同时写入 conversation 记录与 **0 号前缀消息**：围栏加声明指令，与 generation 基线同形。历史因此从第一条起就是完整模型输入，后续 turn 不再重复前置前缀。
- turn 记录由 `new_turn` 在**纳入时**创建（`running` + `startedAt`，词表 `running|completed|failed|cancelled|blocked`）：排队输入是投递事实、没有 turn，它的 turn 与输入绑定、用户消息在同一批创建。
  - `closed_turn` 用终态与结果整体重建关闭记录（`output`/`code` 只进 turn），`endedAt` 一并持久。
  - - `append_messages` 把若干条完整消息值（assistant `toolCalls` 消息、tool 回执）连续追加为一批：每条补上物理下标与 turn，整批只写一次携带终值的 `messageCount` 递增——一个批次里同一变更 id 只能出现一次（F5）。
- `read_messages` 按 0..messageCount 取消息，缺号即 `corrupt-session`：历史不能有洞。

## 文件

文件 | 当前功能

- [`main.rs`](main.rs)
  - 主 conversation 记录与消息变更 id、`init_changes`（记录 + 0 号前缀）、
  - `new_turn`（纳入时的 running turn）、
  - `closed_turn`/`closed_turn_at`（终态 + output/code 的整体重建；后者使用锁外预取时刻）、
  - `message_change`（按 `messageCount` 取下一个物理下标）、
  - `append_messages`（成组追加共享一次计数递增）、`read_messages`（缺号为损坏）；
  - 含针对首建批次、turn 创建与关闭、成组追加与缺号的单元测试。
- [`inbox.rs`](inbox.rs)
  - 同步投递所有者：
  - `TargetKind::{NextTurn, NextStep}`、`Delivery<R>`、泛型 `FnOnce` 的 locate → authorize → stage，以及确定消费修订与消息同批组装的 `claim`；不新增记录、授权问询、锁或提交边界。
- [`delegation.rs`](delegation.rs)
  - 委派目录入口（F7）：
  - 受监督父子 conversation 的创建、观察等待、取消级联与 ask/send 通信，见 [delegation/README.md](delegation/README.md)。

[上一级](../README.md)