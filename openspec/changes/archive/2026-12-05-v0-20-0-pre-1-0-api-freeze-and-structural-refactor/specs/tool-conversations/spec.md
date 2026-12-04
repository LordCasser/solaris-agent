## MODIFIED Requirements

### Requirement: 外部结果未知时保守恢复

服务 SHALL 区分尚未执行和可能已经执行的工具动作；崩溃中断后执行显式 `recover()` 时，三语言 MUST 严格按以下统一规则收口遗留工作，SHALL NOT 在恢复期自动重新派发外部工具动作（重试由宿主按业务语义显式提交新输入决定）：
- **未跨过派发线性化点的 `call:*`（`!dispatchStarted`）**：收口为 `status: 'not-executed'`、`error: { code: 'not-executed', message }`（不置 `effectUncertain`）；
- **已跨过派发线性化点的幂等 `call:*`（`dispatchStarted === true && replay === 'safe'`）**：收口为 `status: 'failed'`、`error: { code: 'interrupted-by-crash', message }`（不置 `effectUncertain`）；
- **已跨过派发线性化点的非幂等 `call:*`（`dispatchStarted === true && replay === 'unsafe'`，含审批已通过但崩溃未落盘回执）**：三语言统一收口为 `status: 'failed'`、`error: { code: 'interrupted-unknown', message, effectUncertain: true }` 及顶层 **`call.effectUncertain = true`**；
- **活态 `cancel` / `terminate` 在排空后仍未归的已派发非幂等 `call:*`**：三语言统一收口为 `status: 'failed'`、`error: { code: 'result-unknown', message, effectUncertain: true }` 及顶层 **`call.effectUncertain = true`**（未派发排队项记 `status: 'not-executed', error.code: 'cancelled'`，已派发幂等项记 `status: 'failed', error.code: 'cancelled'`）；
- **恢复期遗留 `pending` `attempt:*` 与运行中 `turn:*`**：三语言统一收口为 `status: 'failed'`、`error: { code: 'interrupted-by-crash', message }`（彻底统一 `attempt.status` 为 `'pending' | 'succeeded' | 'failed' | 'cancelled'` 四态，不再写入不兼容的 `'interrupted'` 状态），并同步将受影响的运行中 `delegation:*` 结案为 `'failed'`。

#### Scenario: 非安全动作响应丢失
- **WHEN** 外部非幂等动作已跨过派发线性化点但结果未保存即进程中断，随后执行显式 `recover()`；另测活态 `cancel`/`terminate` 终止未归的已派发非幂等工具
- **THEN** 三语言在崩溃恢复均记录 `status: 'failed'`、`error.code === 'interrupted-unknown'` 与 `effectUncertain: true`（`pending` `attempt` 与 `turn` 统一为 `status: 'failed'` + `interrupted-by-crash`）；活态取消/终结均记录 `status: 'failed'`、`error.code === 'result-unknown'` 与 `effectUncertain: true`，不因恢复再次发起外部动作

#### Scenario: MCP 重连后定义变化
- **WHEN** MCP server 断连后重连且工具 schema 发生变化（新增、修改或移除工具），宿主通过 `updateSurface` 刷新该 MCP 工具组
- **THEN** 注册面跟随刷新后的新 schema：新增工具经 `Profile.toolPool` 边界与会话覆盖栈解析后可用，移除工具不再可派发；刷新前的已冻结请求沿其原冻结 schema 指纹复核，不静默改用新参数；刷新失败（仍断连）时沿用原注册面并返回错误，不产生半更新状态

### Requirement: 全局注册与分层工具选择
SDK SHALL 维护统一的工具模型，区分 SDK 内置系统级工具（`owner: 'system'`）与使用者注册的领域工具（`owner: 'registered'`）。每个使用者注册工具可声明可选 `usagePrompt`、`kind`（默认 `'custom'`，MCP 工具为 `'mcp'`，匹配 `^[a-z][a-z0-9_.-]{0,63}$`）、`group`（核心工具恒为 `'default'`；动态组工具归属其 `groupId`）与 `delivery`（`'eager' | 'deferred'`）。`Profile` 通过 `tools` 与可选 `toolPool`（默认 `mode: 'locked'`）声明工具池边界，子对话通过委派派生单调收敛其 `toolPool`。

SDK SHALL 提供只读枚举查询入口 `server.listTools(filter?)`（仅枚举服务器当前 `HostSurfaceSnapshot` 中的注册工具，传入 `owner: 'system'` 返回空数组 `[]`）与 `session.listTools(conversationId?, filter?)`（缺省 `conversationId` 时取前台对话），支持按 `owner`、`kind`（如 `'mcp'`）与 `group` 过滤，返回每项工具的规范元数据、当前解析状态（`'active' | 'deferred' | 'narrowed_by_binding' | 'disabled_by_session' | 'disabled_by_server' | 'outside_pool'`）、决定层覆盖作用域（`'memory' | 'session' | 'none'`，组键优先于工具键）与延迟准入标志（系统工具仅列出当前已挂载项）。

系统内置工具名与运行事件保留名在三语言 MUST 同步为完全一致的保留集合（覆盖 `submit_turn_output`、`read_artifact`、`search_tools`、`search_skills`、`load_skill`、`recall_context`、`conversation_spawn`、`conversation_configure`、`conversation_observe`、`conversation_ask`、`conversation_delegate`、`conversation_send`、`conversation_cancel`、`conversation_terminate` 及 `conversation_*` 命名空间［自动持续保留历史 `conversation_close`］、`background_task`、`ask_user`、`task_board`、`compacted_context_anchor`、`route_handoff`、`tool_scheduling_results`、`task_board_notice`、`tool_changes_notice`、`strict_mode_nudge`、`task_board_settle_reminder`、`completion_settle_feedback`、`completion_gate_reminder`、`completion_output_required`、`delegation_assigned`、`delegation_settled`），宿主在装配期或热更新期注册同名工具时 MUST 立即以 `400 reserved-tool-name` 拒绝；内置 `background_task` 找不到目标任务时三语言统一返回 **`404 background-task-not-found`**。

#### Scenario: 注册与内置保留名冲突的业务工具被拒绝
- **WHEN** 宿主尝试在装配期或热更新期注册名为 `submit_turn_output`、`task_board`、`conversation_configure`、`conversation_delegate`、`conversation_terminate`、`conversation_close`、`compacted_context_anchor`、`tool_scheduling_results` 或 `tool_changes_notice` 的自定义工具
- **THEN** 三语言均立即抛出保留名称冲突错误 `400 reserved-tool-name` 且零状态变更

#### Scenario: 按 kind='mcp' 枚举当前会话工具实时反映六态解析结果与决定层
- **WHEN** 宿主通过 `updateSurface` 注入 `kind: 'mcp'` 的 `mcp:github` 工具组并在当前会话以 `scope: 'memory'` 禁用该组，随后调用 `session.listTools(undefined, { kind: 'mcp' })`
- **THEN** 枚举结果精确列出 `mcp:github` 工具且 `owner: 'registered'`、`kind: 'mcp'`、`status: 'disabled_by_session'`、`overrideScope: 'memory'`
