## ADDED Requirements

### Requirement: 显式取消活跃流式采样时的受限展示级部分输出落盘（TurnRecord.partialOutput）
当活跃 `Conversation` 的主轮次在 `Sampling` 相位已通过流式 `delta` 产出至少 1 字节非空可见 `text` 或 `reasoning` 内容、随后被宿主显式 `directive("cancel")` / `cancelConversation()` 或 `conversations.terminate()` / `conversation_terminate` 中止并将 `turn:<cid>:<turnId>` 结算为 `status: "cancelled"` 时，四语言运行时 SHALL 在同一取消结算提交中将当前被取消尝试的受限部分输出持久化至 `TurnRecord.partialOutput`（严格仅供轨迹回放与导出，绝不进入模型上下文）：
- **严格隔离模型上下文与压缩视图**：`partialOutput` MUST 仅挂载于 `conv:<cid>:turn:<turnId>`，SHALL NOT 写入 `conv:<cid>:msg:*`，SHALL NOT 投影进任何后续轮次的 `llm/projection`、`estimateInputTokens`、`CompactionView`、`ContextUnit`、`recall_context` 或 `delegation_settled`；
- **精确尝试归属与作废隔离**：每个尝试（`attemptNumber = 1, 2, ...`）使用独立缓冲；当 `attempt:k` 失败并触发 `attempt_retry(hadDelta: true)` 时，旧尝试草稿 MUST 立即丢弃（退避休眠期或 `attempt:(k+1)` 首字到达前取消不得残留 `attempt:k` 草稿）；`interrupt`（含 `interrupt([])` 进入 `Paused`）中止流时 MUST 清除草稿且绝不持久化；纯 `tool_call` 参数流（零 `text`/`reasoning` 增量）、`BlockingCompact` / `sideband` / `probe` / `recall` 旁路流以及进程崩溃后 `recover()` 结算的轮次均 MUST 省略 `partialOutput`；多步工具循环在 Step 1 已落盘工具往返、Step 2 流式总结中途取消时，MUST 完整保留 Step 1 的所有持久化消息与工具事实，且 `partialOutput` 仅承载 Step 2 的取消草稿；
- **规范结构与线层元剥离**：`partialOutput` MUST 采用统一 JSON 结构 `{ text, blocks, requestRef, attempt, afterMessageIndex, truncated }`：
  - `blocks` 为非空有序数组（`1 <= blocks.length <= 64`），每项仅允许 `{ type: "text" | "reasoning", text: string }` 且 `text` 非空，MUST 剥离所有协议私有字段（`signature`、`redactedData`、`encryptedContent`、`reasoningId`、`reasoningFormat`、`reasoningSummary`）与未闭合工具调用片段；
  - `text` 恒等于 `blocks` 中全部 `type === "text"` 项的顺序拼接（纯 `reasoning` 取消时为 `""`）；
  - `requestRef` 与 `attempt` 严格匹配产出该草稿的冻结请求引用与 1-based 尝试序号；
  - `afterMessageIndex` 为该次取消提交落盘完成后该对话末条持久化消息的 0-based 物理 `StoredMessage.index`（若对话消息数为 `0` 则为 `null`）；
- **流式期独立有界截断与防 `413` 保证**：运行时 MUST 在流式接收阶段即完成 UTF-8 / 孤立代理对净化并按 `serializedInnerJsonBytes` 对 `text`（上限 **`65,536` 字节**）与 `reasoning`（上限 **`32,768` 字节**）分别独立限额、且总块数不超过 **`64` 块**；任一类型超限时立即按 UTF-8 码点边界保留合法前缀、置 `truncated: true` 并锁定该类型不再接收后续字符（保证严格前缀单调性），同时不得挤占另一类型的独立配额，确保单次取消提交绝不因流式体积触发 `413 record-too-large`。

#### Scenario: 单步与多步工具循环流式取消持久化 partialOutput 且绝不污染下一轮模型上下文
- **WHEN** 用例 A：单步采样已流式输出 `reasoning` 与多行 `text` 后被 `directive("cancel")` 中止，随后宿主重开会话提交下一轮提问；用例 B：多步工具循环完成 Step 1（`assistant(toolCalls)` + `role: "tool"` 回执）后，在 Step 2 流式总结中途被 `cancel`
- **THEN** 用例 A 中已取消 `TurnRecord` 持久化 `{ text, blocks, requestRef, attempt: 1, afterMessageIndex: 0, truncated: false }`（`blocks` 仅含纯文本 `reasoning`/`text`，零签名字段），重开后 `turns()` 完整还原该 `partialOutput`，且下一轮发往模型的 `messages` 与 `CompactionView` 均不包含该取消草稿；用例 B 中 Step 1 的 `assistant(toolCalls)` 与 `role: "tool"` 完整保留，`partialOutput` 仅含 Step 2 草稿且 `afterMessageIndex` 精确指向 Step 1 末条 `role: "tool"` 下标

#### Scenario: 重试作废草稿、interrupt、纯工具参数流与崩溃恢复不残留 partialOutput，且长思考超限不挤占正文
- **WHEN** 用例 A：`attempt:1` 吐出 `delta` 后遇 `transport` 进入退避（或进入 `attempt:2` 首字前）时被 `cancel`；用例 B：流式采样中途执行 `interrupt([])` 进入 `Paused` 后再 `cancel`；用例 C：流式仅输出 `> 32 KiB` `reasoning` 后再输出 `text` 并被 `cancel`；用例 D：活跃流式子对话被 `conversations.terminate()` 终止
- **THEN** 用例 A 与用例 B 的已取消轮次均省略 `partialOutput`；用例 C 的 `partialOutput.truncated === true`、`reasoning` 截断至 `<= 32,768` 序列化字节且 `text` 完整保留（未被 `reasoning` 挤占），单次取消提交成功无 `413`；用例 D 的已关闭子对话已取消轮次保留该 `partialOutput`
