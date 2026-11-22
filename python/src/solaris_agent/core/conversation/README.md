# `core/conversation/` — 对话历史、Turn 记录与同步收件箱投递

`core/conversation/` 管理主对话与子对话的持久化记录结构（对话元数据、按物理下标连续排列的消息记录、`Turn` 状态记录），并提供供外部输入接纳与内部跨对话 `send` 共用的同步收件箱投递（`inbox`）。受监督的父子对话委派关系由子包 [delegation/](delegation/README.md) 实现。

## 架构位置与职责边界

本模块维护对话级的数据结构与配对不变量，被 [session/](../../session/README.md) 和 [core/execution/](../execution/README.md) 调用：

- **成组追加与单次计数递增**：`append_messages` 将助手工具调用消息与多条工具回执按 `message:{conversationId}:{index}` 连续分配物理下标并合并为一个批次，整批仅写入一次携带最终值的 `messageCount` 变更，确保同一会话内主对话、阶段调查与委派子对话的消息命名空间互不干扰。
- 主轮打断说明以 `role=system, kind=interrupt` 占用正常物理槽位，保存打断输入与原轮身份。恢复时与接纳批的独立失效决定双向核对。读取原输入所需的材料时，按快照内主 conversation 的 ID 校验说明槽归属。
- **连续性校验**：`read_messages` 按 `0..messageCount` 顺序读取并校验消息完整性，任何缺号或结构异常均抛出 `503 corrupt-session`。

## 文件与子包说明

| 文件或子目录 | 功能说明 |
|---|---|
| [`__init__.py`](__init__.py) | 子包入口，重导出记录构造器与历史读取函数 |
| [main.py](main.py) | 实现对话初始化批次构造（`init_changes`：对话记录 + `0` 号系统围栏前缀消息）、`new_turn`、`closed_turn`、成组消息追加（`append_messages`）及连续性读取校验（`read_messages`） |
| [inbox.py](inbox.py) | 实现统一投递机制：提供 `deliver(target, locate, accept, authorize=...)`、`wakes(target)` 与安全边界批量消费 `claim(batch, conversation, marks, entries)` |
| [delegation/](delegation/README.md) | 受监督的父子对话委派子包：实现 `conversation_create`、`conversation_observe`（含 `wait=true` 与有向等待图防死锁）、`conversation_cancel` 与 `conversation_message`（`ask`/`send`） |
