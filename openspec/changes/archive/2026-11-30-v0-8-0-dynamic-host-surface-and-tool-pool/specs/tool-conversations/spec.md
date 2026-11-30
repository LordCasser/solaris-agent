## MODIFIED Requirements

### Requirement: 全局注册与分层工具选择
SDK SHALL 维护统一的工具模型，区分 SDK 内置系统级工具（`owner: 'system'`）与使用者注册的领域工具（`owner: 'registered'`）。每个使用者注册工具可声明可选 `usagePrompt`、`kind`（默认 `'custom'`，MCP 工具为 `'mcp'`）、`group`（核心工具恒为 `'default'`，动态组工具归属其 `groupId`）与 `delivery`（`'eager' | 'deferred'`）。`Profile` 通过 `tools` 与可选 `toolPool`（默认 `mode: 'locked'`）声明工具池边界，子对话通过委派派生单调收敛其 `toolPool`。

SDK SHALL 提供只读枚举查询入口 `server.listTools(filter?)`（仅枚举服务器当前 `HostSurfaceSnapshot` 中的注册工具，传入 `owner: 'system'` 返回空数组 `[]`）与 `session.listTools(conversationId?, filter?)`（缺省 `conversationId` 时取前台对话），支持按 `owner`、`kind`（如 `'mcp'`）与 `group` 过滤，返回每项工具的规范元数据、当前解析状态（`'active' | 'deferred' | 'narrowed_by_binding' | 'disabled_by_session' | 'disabled_by_server' | 'outside_pool'`）、决定层覆盖作用域（`'memory' | 'session' | 'none'`，组键优先于工具键）与延迟准入标志（系统工具仅列出当前已挂载项）。

系统内置工具名（`submit_turn_output`、`read_artifact`、`search_tools`、`search_skills`、`load_skill`、`recall_context`、`conversation_*`、`background_task`、`ask_user`、`task_board`、`task_board_notice`、`tool_changes_notice`）为保留标识，宿主在装配期或热更新期注册同名工具时 MUST 立即以 `400 reserved-tool-name` 拒绝。

#### Scenario: 注册与内置保留名冲突的业务工具被拒绝
- **WHEN** 宿主尝试在装配期或热更新期注册名为 `submit_turn_output`、`task_board` 或 `tool_changes_notice` 的自定义工具
- **THEN** 立即抛出保留名称冲突错误 `400 reserved-tool-name` 且零状态变更

#### Scenario: 按 kind='mcp' 枚举当前会话工具实时反映六态解析结果与决定层
- **WHEN** 宿主通过 `updateSurface` 注入 `kind: 'mcp'` 的 `mcp:github` 工具组并在当前会话以 `scope: 'memory'` 禁用该组，随后调用 `session.listTools(undefined, { kind: 'mcp' })`
- **THEN** 枚举结果精确列出 `mcp:github` 工具且 `owner: 'registered'`、`kind: 'mcp'`、`status: 'disabled_by_session'`、`overrideScope: 'memory'`

### Requirement: 延迟发现名单属于宿主的 conversation 声明
工具的最终投递方式 `effectiveDelivery(tool, profile)` MUST 按唯一确定优先级解析：① 若 `Profile.deferredTools` 包含 `tool.name` -> `'deferred'`；② 否则若 `tool.delivery` 已声明 -> `tool.delivery`；③ 否则若所属动态组声明了 `group.delivery` -> `group.delivery`；④ 否则核心工具默认 `'eager'`，动态组工具取 `Profile.toolPool.dynamicDelivery ?? 'deferred'`。当对话配置 `toolPool.discovery: 'always'` 时，即使当前 `deferredPool` 暂时为空（如异步 MCP 仍在后台连接），运行时 SHALL 从首轮起恒定挂载 `search_tools` 及常量 `<deferred_tools>` 指引；当 `discovery` 为默认 `'auto'` 时，仅当有效 `deferredPool` 非空时同源挂载 `search_tools`。此外，只要本对话存在活跃的后台任务，运行时 MUST 保持挂载内置 `background_task` 控制工具，即使原生产该后台任务的工具组此后被禁用或移除。

#### Scenario: Profile 无延迟工具交集时不挂载 search_tools
- **WHEN** `Profile` 使用默认 `discovery: 'auto'` 且未配置 `deferredTools`（或当前对话有效延迟交集为空）
- **THEN** 模型请求中不挂载 `search_tools` 工具及其提示词

#### Scenario: discovery='always' 在异步 deferred MCP 到达前后保持前缀恒定且活跃后台任务保活 background_task
- **WHEN** `Profile` 配置 `toolPool: { mode: 'dynamic', groups: ['mcp:*'], dynamicDelivery: 'deferred', discovery: 'always' }`，第 1 轮时后台 MCP 尚未就绪，第 2 轮前 `mcp:github` 异步注入；另有一后台任务运行期间其所属组被禁用
- **THEN** 第 1 轮与第 2 轮出站请求的 `tools` 数组与顶部 `system[0]` 完全逐字节一致（均含常量 `search_tools`），`mcp:github` 进入 `deferredPool` 可由 `search_tools` 发现；后台任务存活期间 `background_task` 仍保持挂载可观察与取消

### Requirement: 延迟工具的候选替换与请求冻结
在同一 `Conversation` 分支内，已准入延迟工具集合 MUST 纯粹由当前分支上已成功提交的 `search_tools` 调用按 **Journal 物理 `commitSeq`（同批按声明下标）顺序**推导并与当前有效延迟集求交（杜绝重放与跨语言排序漂移）。在下一步 `BoundaryCommit` 冻结普通模型请求时，新准入延迟工具按该物理准入顺序追加至出站 `tools` 数组尾部并按 Layer 4b 同步注入其 `usagePrompt`，且仅作用于该对话后续请求，不影响父对话或兄弟对话的工具快照。

#### Scenario: 搜索准入延迟工具后下一轮采样同步获得完整 Schema 与 usagePrompt
- **WHEN** 模型先后经两次 `search_tools` 准入延迟工具 `zeta_query` 与 `alpha_query`（带 `usagePrompt`），随后关闭服务并冷打开继续下一轮
- **THEN** 两次请求与重启后的请求均按准入顺序 `[..., zeta_query, alpha_query]` 稳定排列于 `tools` 末尾并包含其 Layer 4b `usagePrompt`

## ADDED Requirements

### Requirement: 保护 KV Cache 的 Layer 7 尾部增量工具变动通知与在途竞态收口
当对话的有效可用工具集合（`activeDomainTools ∪ deferredPool`）相比当前分支**最近一个结果已持久提交的 `purpose: 'turn'` 请求所保存的 `announcedToolPool`**发生新增或减少时，运行时 SHALL 在下一次 `purpose: 'turn'` 请求上下文末尾自动附加严格有界（UTF-8 `<= 2048` 字节，仅在条目边界截断并附 `... and N more`）的 `<tool_changes>` 通知标签：
- **仅通知名称或工具组级别的增减**：`announcedToolPool` 持久化 `{ standalone: string[], groups: Record<groupId, { kind: string, tools: string[] }> }`；整组新增或移除/禁用时 `<tool_changes>` MUST 仅按组级输出 `Added groups: <g> [<kind>]` / `Removed groups: <g> [<kind>]`（绝不展开组内工具列表）；存活组内部发生单工具增减（如单工具覆盖禁用、对话级收窄或同组热增删）时将具体增减工具名并入 `Added tools:` / `Removed tools:`；全量按固定行序与 ASCII 码点升序输出且 XML 转义，SHALL NOT 内联工具描述、参数列表或 Schema 细节；**仅当本请求实际挂载 `search_tools` 时**附加按需发现引导句；模型实际需要使用延迟工具时按需调用 `search_tools`；
- **统一 `layer7Notices` 与 KV Cache / Extended Thinking 保护**：`FrozenRequest` 统一承载有序 `layer7Notices`（固定序 `[task_board_notice, tool_changes_notice]`），`computeContextBudget` 与 `providerRequest` 共用单一投影函数；`<tool_changes>` SHALL NOT 写入顶部 `role: 'system'` / `system[0]`，SHALL NOT 污染持久历史 `rawMessages()`，`sideband` 永不携带 `layer7Notices`；三语言 `anthropic-messages` 协议适配层 MUST 通过循环自尾向前剥离全部属于 `LAYER7_NOTICE_NAMES` 的连续合成对，在安放 Breakpoint #3 与评估 Extended Thinking 签名约束之后再按原序折叠至末尾 `user` 文本块；
- **持久观测基准、合并与提交 ACK**：首轮（当前分支尚无已持久提交结果的 `turn` 请求）不发送 `<tool_changes>`；连续多次热更新与覆盖变更基于上次已提交 `turn` 基准合并为单条通知（抵消为空时不发）；基准仅在 `turn` 请求结果持久提交（含 `stop`/`tools`/`length`）时推进，网络失败、提交前取消及非 `turn` 用途（`sideband`/`probe`/`compaction`/`conversation_ask`）均不推进基准，跨越冷开/`rewind`/`fork` 确定性一致；
- **三处派发前原子复核与冻结请求指纹校验**：`FrozenRequest` 在冻结请求时刻持久化 `toolFingerprints`（本请求暴露给模型的各领域工具指纹），`CallRecord.toolFingerprint` MUST 取自发出该调用的 `FrozenRequest.toolFingerprints[call.name]`（封堵流式采样期间 Schema 变更竞态空窗）；单一原子复核函数 MUST 同时把守 ① `evaluateToolApproval` 弹窗前、② 普通/审批后派发写 `dispatchStarted: true` 的 `commitMutex` 事务内、③ 崩溃恢复 `resumeRecoveredPendingInteractions` 批准写 `dispatchStarted: true` 的 `commitMutex` 事务内：若目标工具已不在当前有效池，立即零宿主执行并以 `status: 'not-executed'`、`code: 'tool-disabled'` 闭合配对回执；若工具仍在池内但 `currentFingerprint !== call.toolFingerprint`，立即零宿主执行并以 `status: 'not-executed'`、`code: 'tool-changed'` 闭合配对回执。

#### Scenario: 双 Layer 7 通知同现不破坏 Anthropic 缓存与 Thinking，且重启后仍精确感知停机期 MCP 增减
- **WHEN** 启用 `TaskBoard` 与 `anthropic-messages` Extended Thinking 的对话完成第 1 轮后停机，重启前移除了 `mcp:legacy`、新增含 20 个工具的 `mcp:github` 组，重启冷开后发起第 2 轮（同时触发 `task_board_notice` 与 `tool_changes_notice`，首试模拟 502 失败，重试成功）
- **THEN** 两次尝试均由循环剥离全部两对合成尾部并按序折叠至 Breakpoint #3 之后，Extended Thinking 保持开启且 `system[0]` 未变，`<tool_changes>` 仅含组名增减不含 20 个工具描述；重试持久提交后基准推进，第 3 轮不再重复附加 `<tool_changes>`

#### Scenario: HITL 待审批期间禁用 MCP 或变更工具 Schema，随后批准（含崩溃恢复后批准）均被派发前复核拦截
- **WHEN** 需要人工审批的 `mcp_github_delete_branch` 进入 `pending`，用例 A 在批准前（含一次进程重启 `recover` 后）以 `scope: 'memory'` 禁用 `mcp:github`；用例 B 通过 `updateSurface` 更改了 `mcp_github_delete_branch` 的参数 Schema 导致 `toolFingerprint` 变化，随后批准审批单
- **THEN** 用例 A 零宿主执行并写入 `status: 'not-executed'`、`code: 'tool-disabled'` 回执；用例 B 零宿主执行并写入 `status: 'not-executed'`、`code: 'tool-changed'` 回执
