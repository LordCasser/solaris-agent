## ADDED Requirements

### Requirement: 对话级自定义隔离元数据（Conversation Metadata）与工具上下文只读透传
宿主侧编程接口 `CreateSessionOptions`（根对话）与 `CreateConversationOptions`（派生对话）SHALL 支持可选结构化 JSON 对象 `metadata`（上限 `16 KiB`；非对象或超限输入以 `400 invalid-input` 拒绝；该字段严格属宿主权威控制面，严禁向模型工具入参开放写入）：
- 该 `metadata` MUST 原样持久化于对应 `conv:<conversationId>` 记录并在对话视图中可读；模型通过 `conversation_spawn` 派生的子对话默认只读继承父对话绑定的宿主 `metadata`；
- 每次在该对话上调度执行领域工具时，运行时 MUST 在 `ToolContext` 上只读暴露该对话绑定的 `conversationMetadata`，使宿主工具可据此隔离工作目录、沙盒或租户上下文而无需在 SDK 内置领域概念。

#### Scenario: 为子对话绑定工作树隔离元数据并在领域工具上下文读取
- **WHEN** 宿主以 `metadata: { worktree: '/tmp/wt-1', branch: 'feat/x' }` 创建子对话 `C1` 并在 `C1` 内触发领域工具执行
- **THEN** `C1` 的持久化对话记录包含该 `metadata`，且领域工具收到的 `ToolContext.conversationMetadata` 精确等于 `{ worktree: '/tmp/wt-1', branch: 'feat/x' }`
