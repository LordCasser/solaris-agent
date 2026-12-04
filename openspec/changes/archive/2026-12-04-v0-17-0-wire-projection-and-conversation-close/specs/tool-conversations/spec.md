## MODIFIED Requirements

### Requirement: 全局注册与分层工具选择
SDK SHALL 维护统一的工具模型，区分 SDK 内置系统级工具（`owner: 'system'`）与使用者注册的领域工具（`owner: 'registered'`）。每个使用者注册工具可声明可选 `usagePrompt`、`kind`（默认 `'custom'`，MCP 工具为 `'mcp'`，匹配 `^[a-z][a-z0-9_.-]{0,63}$`）、`group`（核心工具恒为 `'default'`；动态组工具归属其 `groupId`）与 `delivery`（`'eager' | 'deferred'`）。`Profile` 通过 `tools` 与可选 `toolPool`（默认 `mode: 'locked'`）声明工具池边界，子对话通过委派派生单调收敛其 `toolPool`。

SDK SHALL 提供只读枚举查询入口 `server.listTools(filter?)`（仅枚举服务器当前 `HostSurfaceSnapshot` 中的注册工具，传入 `owner: 'system'` 返回空数组 `[]`）与 `session.listTools(conversationId?, filter?)`（缺省 `conversationId` 时取前台对话），支持按 `owner`、`kind`（如 `'mcp'`）与 `group` 过滤，返回每项工具的规范元数据、当前解析状态（`'active' | 'deferred' | 'narrowed_by_binding' | 'disabled_by_session' | 'disabled_by_server' | 'outside_pool'`）、决定层覆盖作用域（`'memory' | 'session' | 'none'`，组键优先于工具键）与延迟准入标志（系统工具仅列出当前已挂载项）。

系统内置工具名（`submit_turn_output`、`read_artifact`、`search_tools`、`search_skills`、`load_skill`、`recall_context`、`conversation_spawn`、`conversation_observe`、`conversation_ask`、`conversation_send`、`conversation_cancel`、`conversation_close` 及 `conversation_*` 命名空间、`background_task`、`ask_user`、`task_board`、`task_board_notice`、`tool_changes_notice`）为保留标识，宿主在装配期或热更新期注册同名工具时 MUST 立即以 `400 reserved-tool-name` 拒绝。

#### Scenario: 注册与内置保留名冲突的业务工具被拒绝
- **WHEN** 宿主尝试在装配期或热更新期注册名为 `submit_turn_output`、`task_board`、`conversation_close` 或 `tool_changes_notice` 的自定义工具
- **THEN** 立即抛出保留名称冲突错误 `400 reserved-tool-name` 且零状态变更

#### Scenario: 按 kind='mcp' 枚举当前会话工具实时反映六态解析结果与决定层
- **WHEN** 宿主通过 `updateSurface` 注入 `kind: 'mcp'` 的 `mcp:github` 工具组并在当前会话以 `scope: 'memory'` 禁用该组，随后调用 `session.listTools(undefined, { kind: 'mcp' })`
- **THEN** 枚举结果精确列出 `mcp:github` 工具且 `owner: 'registered'`、`kind: 'mcp'`、`status: 'disabled_by_session'`、`overrideScope: 'memory'`
