# `session/interactive/` — 交互通道的批次组装与队列协调

`session/interactive/` 负责 `interactive` 通道在会话层的状态批次组装与 FIFO 队列推进：将输入接纳、`Turn` 完成或失败收尾、显式取消与打断组装为原子提交批次，并在主对话空闲时自动丢弃过期排队项、晋升队首有效输入启动新 `Turn`。

## 架构位置与职责边界

本子模块的父模块声明位于 [../interactive.rs](../interactive.rs)，上层由 [session/](../README.md) 调用，下层与 [core/execution/interactive.rs](../../core/execution/interactive.rs) 的轮内驱动循环配合：

- **本模块职责**：决定“何时创建新 `Turn`、如何处置 `followUp` 与 `steer` 队列、如何原子提交 `Turn` 终态与级联关闭未完结工具/子对话”。
- **单批原子性**：无论是接纳启动、终态落盘还是取消收尾，输入记录、`Turn` 记录、对话消息与 `messageCount` 递增均合并在同一个 `Journal` 提交批次内（确保每个记录 ID 在单批中最多出现一次）。

## 核心能力

1. **输入接纳与队列容量控制（`batch.rs`）**：
   - `admission_on_branch`：当主对话空闲时，在同一批次中将输入标为 `included`、创建 `running` 状态的 `Turn` 并追加用户消息；当主对话忙碌时，将输入保存为带固定 `branchId`、`acceptedAt` 与 `deadlineAt` 的 `queued` 记录。
   - `require_capacity`：根据已提交排队项与本批待提交修订核算最终 `queued` 数量，超出通道 `max_queued_inputs` 时以 `429 queue-full` 拒绝。
2. **停止批次与队列处置（`batch.rs`）**：
   - `stage_cancel`、`stage_pending_discard` 与 `stage_discards`：在取消或失败收尾时，同批写入 `stop` 记录、`Turn` 终态、未配对工具调用的停止回执以及未完结委派子对话的级联取消；尚未认领的同轮打断 `pending` 输入保留原 `turnId` 同批记为 `discarded`（`QueueChoice::Preserve` 亦不晋升为新轮），已认领的打断输入保持 `included` 与原轮共享终态；排队中的 `followUp` 按 `QueueChoice`（`Discard` 丢弃并记原因码，`Preserve` 保留等待下一轮）处置，尚未认领的 `steer`（`next-step`）则在终态批次中自动退回 `next-turn` 队列。
3. **Turn 收尾与队列自动晋升（`coord.rs`）**：
   - `close_turn` / `complete_turn` / `fail_turn`：在提交最终回答前复核是否有新到达的待认领 `steer` 或内部消息（若有则推迟完成继续本轮）；确认完成后原子写入 `Turn` 终态（仅當模型完成时附带权威 `responseRef` 与有序 `blocks`）。
   - `pump` / `queue_head` / `stage_promotion`：在主对话进入空闲边界时，按接纳顺序扫描队列，将队首之前已过 `deadlineAt` 的排队项同批标为 `discarded / deadline`，并取出第一个未过期的 `next-turn` 输入创建新 `Turn` 启动执行。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../interactive.rs](../interactive.rs) | 父模块声明与内部接口重导出 |
| [batch.rs](batch.rs) | 实现接纳批次构造（`admission`/`admission_on_branch`）、队列容量检查（`require_capacity`）、排队项批量丢弃（`stage_discards`/`publish_discards`）与取消批次组装（`stage_cancel`） |
| [coord.rs](coord.rs) | 实现 `Session` 上的交互轮次协调方法：`close_turn`、`complete_turn`、`fail_turn`、`settle_interrupted_turn`、`reopen_turn`、队列晋升 `pump`/`queue_head`/`stage_promotion` 以及取消目标解析 `cancel_target`/`turn_target` |
