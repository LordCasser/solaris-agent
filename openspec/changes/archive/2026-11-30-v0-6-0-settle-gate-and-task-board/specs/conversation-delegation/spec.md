## MODIFIED Requirements

### Requirement: 委派派生子对话只读继承父对话宿主隔离元数据并阻断模型伪造
内置跨对话派生工具 `conversation_spawn` 的参数 Schema SHALL NOT 暴露 `metadata` 字段（模型尝试传入 `metadata` 时 MUST 作为非法工具参数拒绝，防范 Confused Deputy 越权伪造沙盒或目录属性）；当父对话调用 `conversation_spawn` 派生子对话时，若宿主在 `AgentServerOptions` 配置了可选钩子 `resolveSpawnMetadata`，运行时 SHALL 调用该宿主钩子为新建子对话动态生成专属宿主 `metadata`（返回 `null` 时显式不绑定），未配置该钩子时默认只读继承父对话记录上绑定的宿主 `metadata`（若存在），并在 `ToolContext`、`ApprovalEvaluationContext`、`TurnValidationContext` 与 `TurnSettleContext` 中只读透传。

#### Scenario: 父对话调用 conversation_spawn 时子对话继承父宿主元数据且拒绝模型伪造 metadata
- **WHEN** 宿主为父对话绑定 `metadata: { sandboxId: 'sbx-host' }`（未配置 `resolveSpawnMetadata`），模型先尝试调用带 `metadata: { sandboxId: 'root' }` 的 `conversation_spawn`，被拒后按合法参数调用 `conversation_spawn`
- **THEN** 伪造 `metadata` 的调用以参数错误拒绝，合法调用创建的子对话自动继承 `metadata: { sandboxId: 'sbx-host' }` 并在领域工具 `ToolContext` 中可读

#### Scenario: 父对话并发调用 conversation_spawn 时由宿主钩子分配独立隔离元数据且拒绝模型伪造
- **WHEN** 宿主配置 `resolveSpawnMetadata` 按子对话 ID 分配独立 `{ worktree: '/tmp/wt-' + childId }`，模型先尝试传入伪造 `metadata` 被拒后并发派生 `C1` 与 `C2`
- **THEN** 伪造调用以 `invalid-arguments` 拒绝，`C1` 与 `C2` 各自持久化并透传互不冲突的独立 `worktree` 元数据；未配置钩子时自动继承父对话宿主 `metadata`

## ADDED Requirements

### Requirement: 跨对话任务黑板拓扑可见性与零采样观测摘要
对话级任务黑板（`TaskBoard`）SHALL 按目标对话声明的 `visibility`（`'self' | 'ancestors' | 'tree'`，开启黑板时缺省为 `'tree'`）实施纯拓扑只读隔离，且每个对话仅允许修改自身黑板：
- `'self'` 仅允许目标对话自身读取；`'ancestors'` 仅允许目标对话自身及其严格祖先节点读取；`'tree'` 允许同一 `Session` 对话树内所有未隔离对话读取；跨对话越权调用 `task_board({ action: 'read', conversationId })` 时 MUST 以 `board-access-denied`（403）拒绝；
- 调用 `conversation_observe` 观测目标对话时，对满足上述读权限的目标，返回的 `ObserveItem` SHALL 自动携带 `activeHeadline`（当前正在进行的事务标题）与 `taskBoard` 进度计数摘要，使父对话或协作者无需发起 `conversation_ask` 模型采样即可实时获知下游事务进展。

#### Scenario: 父对话通过 conversation_observe 零采样读取子对话当前正在进行的黑板事务与 visibility 隔离
- **WHEN** 子对话 `C_tree`（`visibility: 'tree'`）与私密子对话 `C_self`（`visibility: 'self'`）各自更新了黑板 `in_progress` 项，父对话调用 `conversation_observe` 另有一兄弟对话尝试 `task_board({ action: 'read', conversationId: 'C_self' })`
- **THEN** 父对话从 `C_tree` 的观测项直接获得 `activeHeadline` 与完成度计数，而对 `C_self` 的跨对话读取返回 `board-access-denied` 且不泄漏私密黑板内容
