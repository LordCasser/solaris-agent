## MODIFIED Requirements

### Requirement: 工具证据与结果配对

服务 SHALL 保存工具证据后再准备模型可见结果；当前工具批次取得全部配对回执后才可继续模型。系统创建工具的回执表示 child 已持久创建，允许父模型在 child 运行时继续协调；父对话终态结算门控仍须按完成门控契约等待当前直接活跃子对话收敛。其他工具仍以实际调用收尾为配对条件。

#### Scenario: 证据已保存后进程重启
- **WHEN** 工具证据已经持久保存，而最终工具消息尚未保存
- **THEN** 服务使用原证据完成剩余处理，不为了格式化再次执行外部动作

### Requirement: 外部结果未知时保守恢复

服务 SHALL 区分尚未执行和可能已经执行的工具动作；崩溃中断后执行显式 `recover()` 时，对跨过派发线性化点而尚未保存结果证据的调用 MUST 按保守未知结果（`effectUncertain: true`）收口配对，对未跨过线性化点的调用按 `not-executed` 收口配对，SHALL NOT 在恢复期自动重新派发外部工具动作；重试由宿主按业务语义显式提交新输入决定。

#### Scenario: 非安全动作响应丢失
- **WHEN** 外部动作可能已执行，结果未保存且进程中断后执行显式恢复
- **THEN** 服务记录结果未知（`effectUncertain: true`）并完成配对收口，不因恢复再次发起外部动作

#### Scenario: MCP 重连后定义变化
- **WHEN** MCP server 断连后重连且工具 schema 发生变化（新增、修改或移除工具），宿主通过 `updateSurface` 刷新该 MCP 工具组
- **THEN** 注册面跟随刷新后的新 schema：新增工具经 `Profile.toolPool` 边界与会话覆盖栈解析后可用，移除工具不再可派发；刷新前的已冻结请求沿其原冻结 schema 指纹复核，不静默改用新参数；刷新失败（仍断连）时沿用原注册面并返回错误，不产生半更新状态

### Requirement: Conversation 主请求按完整预算阻塞压缩
当 `BoundaryCommit` 核算完整上下文预算（纳入同分支、同实际路由、同压缩视图下基于最近已确认 `purpose: "turn"` 尝试的 O(1) 向上动态输入 Token 校准系数）达到或超过 `blockingLimitRatio`（默认 `0.95`）时，主循环 SHALL 在发出普通模型请求前进入 `BlockingCompact` 相位（优先复用在途单飞压缩，必要时同步执行基于 `sideband` 的单元跨度压缩），直至有效上下文回落至模型物理窗口安全上限之内；若压缩后（或未开启压缩时）有效估算输入仍超出可用输入预算，三语言 MUST 统一拒绝盲目发送超限请求并返回结构化 **`400 context-overflow`**（携带 `{ estimatedInputTokens, availableInputTokens }`）。

#### Scenario: 单轮打满窗口上限时先完成阻塞压缩再发起主采样
- **WHEN** 用例 A：对话上下文（经静态或同路由向上校准估算）逼近模型窗口 96% 且无在途压缩；用例 B：单条不可再缩减的超大载荷在 `BlockingCompact` 后仍超出 `availableInputTokens`
- **THEN** 用例 A 运行时先通过 `BlockingCompact` 生成并采纳 `CompactionView` 释放窗口，再发出主推理请求；用例 B 三语言统一在发送前以 `400 context-overflow`（含 `estimatedInputTokens` 与 `availableInputTokens`）明确拒绝而不盲发请求

### Requirement: 全局注册与分层工具选择
SDK SHALL 维护统一的工具模型，区分 SDK 内置系统级工具（`owner: 'system'`）与使用者注册的领域工具（`owner: 'registered'`）。每个使用者注册工具可声明可选 `usagePrompt`、`kind`（默认 `'custom'`，MCP 工具为 `'mcp'`，匹配 `^[a-z][a-z0-9_.-]{0,63}$`）、`group`（核心工具恒为 `'default'`；动态组工具归属其 `groupId`）与 `delivery`（`'eager' | 'deferred'`）。`Profile` 通过 `tools` 与可选 `toolPool`（默认 `mode: 'locked'`）声明工具池边界，子对话通过委派派生单调收敛其 `toolPool`。

SDK SHALL 提供只读枚举查询入口 `server.listTools(filter?)`（仅枚举服务器当前 `HostSurfaceSnapshot` 中的注册工具，传入 `owner: 'system'` 返回空数组 `[]`）与 `session.listTools(conversationId?, filter?)`（缺省 `conversationId` 时取前台对话），支持按 `owner`、`kind`（如 `'mcp'`）与 `group` 过滤，返回每项工具的规范元数据、当前解析状态（`'active' | 'deferred' | 'narrowed_by_binding' | 'disabled_by_session' | 'disabled_by_server' | 'outside_pool'`）、决定层覆盖作用域（`'memory' | 'session' | 'none'`，组键优先于工具键）与延迟准入标志（系统工具仅列出当前已挂载项）。

系统内置工具名（`submit_turn_output`、`read_artifact`、`search_tools`、`search_skills`、`load_skill`、`recall_context`、`conversation_spawn`、`conversation_configure`、`conversation_observe`、`conversation_ask`、`conversation_send`、`conversation_cancel`、`conversation_close` 及 `conversation_*` 命名空间、`route_handoff`、`background_task`、`ask_user`、`task_board`、`task_board_notice`、`tool_changes_notice`）为保留标识，宿主在装配期或热更新期注册同名工具时 MUST 立即以 `400 reserved-tool-name` 拒绝。

#### Scenario: 注册与内置保留名冲突的业务工具被拒绝
- **WHEN** 宿主尝试在装配期或热更新期注册名为 `submit_turn_output`、`task_board`、`conversation_configure`、`conversation_close` 或 `tool_changes_notice` 的自定义工具
- **THEN** 立即抛出保留名称冲突错误 `400 reserved-tool-name` 且零状态变更

#### Scenario: 按 kind='mcp' 枚举当前会话工具实时反映六态解析结果与决定层
- **WHEN** 宿主通过 `updateSurface` 注入 `kind: 'mcp'` 的 `mcp:github` 工具组并在当前会话以 `scope: 'memory'` 禁用该组，随后调用 `session.listTools(undefined, { kind: 'mcp' })`
- **THEN** 枚举结果精确列出 `mcp:github` 工具且 `owner: 'registered'`、`kind: 'mcp'`、`status: 'disabled_by_session'`、`overrideScope: 'memory'`
