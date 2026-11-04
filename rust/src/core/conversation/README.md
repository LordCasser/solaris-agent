# core/conversation：主 conversation 的持久形状与 turn 记录

`conversation/` 保存主 conversation 的持久事实族：conversation 记录、按物理下标排列的对话消息，以及每条输入各自的 turn 记录。它决定"这些已提交记录意味着什么"，不推进执行。

## 架构位置与职责边界

职责参照 [arch_example/core/conversation](../../../../arch_example/core/conversation/README.md)。关键边界来自该文档：谁继续推进原 turn 需要同一个 turn 的事实；把它分散到模型协议或每种 channel 里会得到互相冲突的结束条件。

本目录只提供记录形状与读取规则（`RECORD_KEY`、消息变更 id、`init_changes`、turn 的创建/提升/关闭、`read_messages`）。写入与采用归 [session](../../session/README.md)：那里的 [`state.rs`](../../session/state.rs) 把已提交变更投影成内存事实，[`interactive.rs`](../../session/interactive.rs) 决定何时追加哪条消息。执行侧的 turn 推进在 [core/execution/interactive.rs](../execution/interactive.rs)。

[delegation.rs](delegation.rs) 管多个 conversation 之间的关系（arch_example 中为 `delegation/` 目录），F7 已实现：见 [delegation/README.md](delegation/README.md)。

父模块声明在 [../conversation.rs](../conversation.rs)，上层职责见 [core/README.md](../README.md)。arch_example 在本目录列出的 react_loop、inject、inbox、sideband 当前 Rust 树未设对应文件：F4 的 interactive 是一问一答的直线推进，不需要工具批次位置或收件箱。

## 当前功能

F4 interactive 的持久形状已落地（[main.rs](main.rs)），F5 补充成组消息追加：

- 主 conversation 记录 `conversation:main`（`conversationId` + `messageCount`）与它的物理消息 `message:<conversationId>:<index>`。
- 首建批次同时写入 conversation 记录与 **0 号前缀消息**：围栏加声明指令，与 generation 基线同形。历史因此从第一条起就是完整模型输入，后续 turn 不再重复前置前缀。
- turn 记录由 `new_turn` 在**纳入时**创建（`running` + `startedAt`，词表 `running|completed|failed|cancelled|blocked`）：排队输入是投递事实、没有 turn，它的 turn 与输入绑定、用户消息在同一批创建。`closed_turn` 用终态与结果整体重建关闭记录（`output`/`code` 只进 turn），`endedAt` 一并持久。- `append_messages` 把若干条完整消息值（assistant toolCalls 消息、tool 回执）连续追加为一批：每条补上物理下标与 turn，整批只写一次携带终值的 `messageCount` 递增——一个批次里同一变更 id 只能出现一次（F5）。
- `read_messages` 按 0..messageCount 取消息，缺号即 `corrupt-session`：历史不能有洞。

## 文件

| 文件 | 当前功能 |
|---|---|
| [`main.rs`](main.rs) | 主 conversation 记录与消息变更 id、`init_changes`（记录 + 0 号前缀）、`new_turn`（纳入时的 running turn）、`closed_turn`（终态 + output/code 的整体重建）、`message_change`（按 `messageCount` 取下一个物理下标）、`append_messages`（成组追加共享一次计数递增）、`read_messages`（缺号为损坏）；含针对首建批次、turn 创建与关闭、成组追加与缺号的单元测试。 |
| [`delegation.rs`](delegation.rs) | 委派目录入口（F7）：受监督父子 conversation 的创建、观察等待、取消级联与 ask/send 通信，见 [delegation/README.md](delegation/README.md)。 |

[上一级](../README.md)