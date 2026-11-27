# `core/conversation/` — 对话历史、Turn 记录与收件箱投递

`core/conversation/` 定义单个 `Conversation` 的持久消息结构、轮次（`Turn`）状态记录、工具调用与回执配对校验，以及供外部 `submit`/`steer` 与内部跨对话 `send` 共用的同步收件箱投递逻辑。受监督的父子对话委派由子模块 [delegation/](delegation/README.md) 实现。

## 架构位置与职责边界

本模块维护对话级的数据不变量，被 [session/](../../session/README.md) 与 [core/execution/](../execution/README.md) 调用：

- **消息命名空间隔离**：主对话消息使用 `message:<index>` 作为记录键；`workflow` 阶段调查与受监督委派子对话通过传入 `scope` 使用 `message:<conversationId>:<index>` 独立命名空间，确保子对话消息永不混入主对话公开历史。
- **原始工具配对**：`loadMessages` 与 `checkPairing` 核对每个 `callRef` 的唯一原回执。冷重放可接受有持久运行记录的未配对调用，或已有 `schedule.content`、尚未提交 ACK 的真实终态。显式恢复可补齐这两类位置。重复回执或缺少可恢复调用记录会返回 `503 corrupt-session`。

## 核心能力

1. **对话初始化与不可变消息链（`conversation.ts`）**：
   - 打断说明以 `role: 'system', kind: 'interrupt'` 占用一个连续的物理消息位置。公开消息页按该位置读取说明，模型历史跳过它。
   - `conversationInit` 生成对话初始化记录与下标为 `0` 的私有系统前缀消息（拼接 `guard.md` 围栏与角色指令）。
   - `ConversationMessage` 支持保存用户消息、带可选 `blocks`/`responseRef`/`toolCalls` 的助手消息、带 `callRef`/`isError` 的有界工具回执消息，以及带转述来源 `sources` 的内部跨对话消息。
2. **轮次（`Turn`）记录管理（`turn.ts`）**：
   - 每轮处理由出生即固定的 `turn:<turnId>` 标识（一个 `Turn` 可通过 `steer` 纳入多条 `Submission`，因此 `turnId` 独立于起始输入的 `requestId`）。
   - 记录状态涵盖 `running` 及终态 `completed`、`failed`、`cancelled`、`blocked`，并维护认领批记录的最近打断输入、收紧后的有效截止时间 `deadlineAt`、最终 `output`（文本或 `end` 参数对象）与受限错误详情 `details`。
3. **同步收件箱投递与认领（`inbox.ts`）**：
   - `deliver` 提供统一的同步定位与暂存入口，供交互输入（`next-turn`）和跨对话 `send`（`next-step`）生成待提交变更。
   - `claim` 在目标 `Turn` 到达安全主步边界时，将已通过来源权限复核的待消费消息批量标为已消费并转化为对话历史消息。

## 文件与子模块说明

| 文件或子目录 | 功能说明 |
|---|---|
| [conversation.ts](conversation.ts) | 定义 `ConversationMessage`、已消费内部消息的原生产者谱系与附件交接绑定、`ConversationRecord` 与 `ToolCallEntry`，实现 `conversationInit`、`messageChange`、`parseMessage`、`loadMessages` 与 `checkPairing` |
| [turn.ts](turn.ts) | 定义 `TurnRecord`、`TurnStatus`、`TurnOutcome`，实现 `open`、`turnChange`、`terminalTurn`、`parseTurn` 与 `loadTurns` |
| [inbox.ts](inbox.ts) | 定义 `TargetKind` 与 `Delivery`，实现同步投递暂存 `deliver` 与安全边界批量消费 `claim` |
| [delegation/](delegation/README.md) | 受监督的父子对话委派子模块：实现 `conversation_create`、`conversation_observe`（含 `wait=true` 与有向等待图防死锁）、`conversation_cancel` 与 `conversation_message`（`ask`/`send`） |
