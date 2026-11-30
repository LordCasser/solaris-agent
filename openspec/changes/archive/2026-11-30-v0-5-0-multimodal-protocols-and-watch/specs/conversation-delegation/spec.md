## ADDED Requirements

### Requirement: 委派派生子对话只读继承父对话宿主隔离元数据并阻断模型伪造
内置跨对话派生工具 `conversation_spawn` 的参数 Schema SHALL NOT 暴露 `metadata` 字段（模型尝试传入 `metadata` 时 MUST 作为非法工具参数拒绝，防范 Confused Deputy 越权伪造沙盒或目录属性）；当父对话调用 `conversation_spawn` 派生子对话时，子对话 SHALL 自动只读继承父对话记录上绑定的宿主 `metadata`（若存在）并在 `ToolContext.conversationMetadata` 中只读透传。

#### Scenario: 父对话调用 conversation_spawn 时子对话继承父宿主元数据且拒绝模型伪造 metadata
- **WHEN** 宿主为父对话绑定 `metadata: { sandboxId: 'sbx-host' }`，模型先尝试调用带 `metadata: { sandboxId: 'root' }` 的 `conversation_spawn`，被拒后按合法参数调用 `conversation_spawn`
- **THEN** 伪造 `metadata` 的调用以参数错误拒绝，合法调用创建的子对话自动继承 `metadata: { sandboxId: 'sbx-host' }` 并在领域工具 `ToolContext` 中可读
