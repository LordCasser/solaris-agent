## MODIFIED Requirements

### Requirement: 严格保留外部 user 角色与成对合成工具记录模型
所有持久化于 `Conversation` 历史日志与中性 `ModelPayload.messages` 中的 `role: 'user'` 消息 SHALL 严格且唯一表示外部宿主提交的用户输入；SDK 内部产生的跨对话异步通信、旁路留痕、压缩锚点、路由交接、延迟调度回执与 Layer 7 通知（包括 `conversation_consulted`、`conversation_inbox_delivery`、`compacted_context_anchor`、`route_handoff`、`tool_scheduling_results`、`task_board_notice` 与 `tool_changes_notice`）SHALL NOT 持久化为 `role: 'user'` 消息，而 MUST 持久化为携带 `synthetic: true` 元数据标记的成对 `assistant(tool_calls) + role: 'tool'` 消息记录：
- **持久层与线层分离**：出站发送至模型网关时，全部三种内置协议适配器（`chat-completions`、`openai-responses`、`anthropic-messages`）MUST 依据 `model-catalog` 共同投影规则在线层剥离尾部 Layer 7 通知并将 `synthetic: true` 工具对投影为结构化 `user` 上下文块（`compacted_context_anchor` 原文透传，其余含 `route_handoff` 封装为 `<runtime_event name="...">...</runtime_event>` 并保留有效多模态图片），严禁向远端网关发出未声明的合成工具调用或伪造合成 `reasoning_content: ""`，而底层持久化日志与只读历史查询维持成对 `synthetic: true` 结构不变；
- 配额统计层 MUST 识别 `synthetic: true` 标记，不扣减当前对话的单轮 `maxTurnToolCalls` 配额。

#### Scenario: 包含合成跨对话投递记录的历史发往思维链模型零协议报错
- **WHEN** 绑定思维链推理模型的对话在 `BoundaryCommit` 吸收了一条 `conversation_inbox_delivery` 或 `route_handoff` 合成记录并进入下一步采样（覆盖 `chat-completions`、`openai-responses` 与 `anthropic-messages` 三协议）
- **THEN** 持久化历史仍保存带 `synthetic: true` 的成对 `assistant(tool_calls) + role: 'tool'` 记录（外部 `role: 'user'` 历史仅含宿主真实输入），而出站线协议载荷已将该合成交互确定性投影为 `<runtime_event name="...">...</runtime_event>` `user` 上下文块，不发出未声明合成工具调用或伪造推理字段，且零协议报错
