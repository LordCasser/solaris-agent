# `core/conversation/` — 对话历史、Turn 记录与同步收件箱投递

`core/conversation/` 管理主对话与子对话的持久化记录结构（对话元数据、按物理下标连续排列的消息记录、`Turn` 状态记录），并提供供外部输入接纳与内部跨对话 `send` 共用的同步收件箱投递（`inbox`）。受监督的父子对话委派关系由子模块 [delegation/](delegation/README.md) 实现。

## 架构位置与职责边界

本目录的父模块声明位于 [../conversation.rs](../conversation.rs)。本模块维护对话级的数据结构与配对不变量，被 [session/](../../session/README.md) 和 [core/execution/](../execution/README.md) 调用：

- **成组追加与单次计数递增**：`append_messages` 将助手工具调用消息与多条工具回执连续分配物理下标并合并为一个批次，整批仅写入一次携带最终值的 `messageCount` 变更，满足 `Journal` 单批内变更 ID 唯一的约束。
- **连续性校验**：`read_messages` 按 `0..messageCount` 顺序读取并校验消息完整性，任何缺号或结构异常均返回 `503 corrupt-session`。

## 文件与子模块说明

| 文件或子目录 | 功能说明 |
|---|---|
| [../conversation.rs](../conversation.rs) | 父模块声明，连接 `main`、`inbox` 与 `delegation` |
| [main.rs](main.rs) | 实现对话初始化批次构造（`init_changes`：对话记录 + `0` 号系统围栏前缀消息）、固定打断说明常量（`INTERRUPT_NOTE`）、`new_turn`、`closed_turn` / `closed_turn_at`（保留收紧 `deadlineAt` 与 `resumeAfterInterrupt`）、单条与成组消息追加（`message_change` / `append_messages`）及连续性读取校验（`read_messages`） |
| [inbox.rs](inbox.rs) | 定义 `TargetKind::{NextTurn, NextStep}` 与 `Delivery<R>`，实现同步定位与暂存入口 `deliver` 以及安全边界批量认领 `claim` |
| [delegation.rs](delegation.rs) / [delegation/](delegation/README.md) | 受监督的父子对话委派子模块：实现 `conversation_create`、`conversation_observe`（含 `wait=true`、有向等待图防死锁与父轮动态收紧期限传播）、`conversation_cancel` 与 `conversation_message`（`ask`/`send`） |
