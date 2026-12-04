## MODIFIED Requirements

### Requirement: 工具证据与结果配对

服务 SHALL 保存工具证据后再准备模型可见结果；当前工具批次取得全部配对回执后才可继续模型。系统委派工具（带 `prompt` 的 `conversation_spawn` 与 `conversation_delegate`）的回执表示子对话或专责委派已持久创建/受理，允许发起方模型在子轮运行时继续协调；发起方轮次的终态结算门控按完成门控契约仅等待本轮发出的未结案正式委派子 Turn 终态收敛（而非对话树下所有直接活跃子对话）。其他工具仍以实际调用收尾为配对条件。

#### Scenario: 证据已保存后进程重启
- **WHEN** 工具证据已经持久保存，而最终工具消息尚未保存
- **THEN** 服务使用原证据完成剩余处理，不为了格式化再次执行外部动作

### Requirement: 外部结果未知时保守恢复

服务 SHALL 区分尚未执行和可能已经执行的工具动作；崩溃中断后执行显式 `recover()` 时，三语言 MUST 严格按以下统一规则收口遗留工作，SHALL NOT 在恢复期自动重新派发外部工具动作（重试由宿主按业务语义显式提交新输入决定）：
- **未跨过派发线性化点的 `call:*`（`!dispatchStarted`）**：收口为 `status: 'not-executed'`、`error: { code: 'not-executed', message }`（不置 `effectUncertain`）；
- **已跨过派发线性化点的幂等 `call:*`（`dispatchStarted === true && replay === 'safe'`）**：收口为 `status: 'failed'`、`error: { code: 'interrupted-by-crash', message }`（不置 `effectUncertain`）；
- **已跨过派发线性化点的非幂等 `call:*`（`dispatchStarted === true && replay === 'unsafe'`，含审批已通过但崩溃未落盘回执）**：三语言统一收口为 `status: 'failed'`、`error: { code: 'interrupted-unknown', message, effectUncertain: true }` 及顶层 **`call.effectUncertain = true`**；
- **活态 `cancel` / `close` 在排空后仍未归的已派发非幂等 `call:*`**：三语言统一收口为 `status: 'failed'`、`error: { code: 'result-unknown', message, effectUncertain: true }` 及顶层 **`call.effectUncertain = true`**（未派发排队项记 `status: 'not-executed', error.code: 'cancelled'`，已派发幂等项记 `status: 'failed', error.code: 'cancelled'`）；
- **恢复期遗留 `pending` `attempt:*` 与运行中 `turn:*`**：三语言统一收口为 `status: 'failed'`、`error: { code: 'interrupted-by-crash', message }`（彻底统一 `attempt.status` 为 `'pending' | 'succeeded' | 'failed' | 'cancelled'` 四态，不再写入不兼容的 `'interrupted'` 状态），并同步将受影响的运行中 `delegation:*` 结案为 `'failed'`。

#### Scenario: 非安全动作响应丢失
- **WHEN** 外部非幂等动作已跨过派发线性化点但结果未保存即进程中断，随后执行显式 `recover()`；另测活态 `cancel`/`close` 终止未归的已派发非幂等工具
- **THEN** 三语言在崩溃恢复均记录 `status: 'failed'`、`error.code === 'interrupted-unknown'` 与 `effectUncertain: true`（`pending` `attempt` 与 `turn` 统一为 `status: 'failed'` + `interrupted-by-crash`）；活态取消/关闭均记录 `status: 'failed'`、`error.code === 'result-unknown'` 与 `effectUncertain: true`，不因恢复再次发起外部动作

#### Scenario: MCP 重连后定义变化
- **WHEN** MCP server 断连后重连且工具 schema 发生变化（新增、修改或移除工具），宿主通过 `updateSurface` 刷新该 MCP 工具组
- **THEN** 注册面跟随刷新后的新 schema：新增工具经 `Profile.toolPool` 边界与会话覆盖栈解析后可用，移除工具不再可派发；刷新前的已冻结请求沿其原冻结 schema 指纹复核，不静默改用新参数；刷新失败（仍断连）时沿用原注册面并返回错误，不产生半更新状态

### Requirement: 有界正文与来源读取

`artifactRef` 截断机制 SHALL 作为防止单个或单批超大工具输出吞噬模型整个上下文窗口的**安全兜底**，其单次工具回执内联上限 `effectiveLimit` MUST 按当前对话生效模型 `contextTokens` 的百分比经 IEEE-754 `f64` 确定性动态计算（单调用上限、并行批次防爆窗分配、JSON 内部序列化字节边界、`p1.` 续读预览与 `1 MiB` 日志单行保护均维持既有契约不变），且内置 `read_artifact` 同源挂载于满足 `hasActiveDomainTools || hasDeferredPool || hasSearchTools || canComm || hasLoadSkill || hasCompactedHistory || hasTransferredArtifacts || hasOwnPersistedArtifacts` 的全部对话（其中 `hasTransferredArtifacts` 扫描目标对话可见的 `inbox:* ∪ delegation:*` 交接附件引用）。

#### Scenario: 超大工具输出自动转存产物并通过 read_artifact 分页读取
- **WHEN** 对话绑定 `contextTokens = 200_000` 的模型（默认 `10%` 占比即 `effectiveLimit = 80,000` B），业务工具（含自定义 `toModel` 与 `toModelParts`）先后返回 `20 KiB` 源码与 `200 KiB` 日志
- **THEN** `20 KiB` 源码在 `role: 'tool'` 中一次完整内联返回、零 `p1.` 截断；`200 KiB` 日志自动落盘 `p1.<sha256>` 并返回 `serializedInnerJsonBytes <= 80,000` B 的预览、精确 `offset = previewUtf8Bytes` 与 `"limit": 80000` 续读提示，模型调用 `read_artifact({ artifactRef, offset, limit })` 可按 UTF-8 码点边界无缝续读剩余全部字节且与原渲染文本逐字节一致

#### Scenario: 并行多路大输出、延迟调度与重转义载荷均严守 1 MiB 日志安全边界
- **WHEN** 模型在 200K–1M 上下文下同轮并行发起 8 次均返回 `100 KiB`（含大量 `\u0000` 与引号）的工具调用，并在开启 `toolScheduling` 下多轮累积大工具回执与延迟完成结果
- **THEN** 单批 `PairReceipts`、单条 `call:<ref>`、延迟调度回执、`recall_context` 与冻结 `request:<ref>` 全部成功落盘零 `413 record-too-large`、零 `503 corrupt-session`

### Requirement: 召回合成显式开启并限制为一次辅助采样
`Profile` SHALL 支持可选配置 `recall: { synthesis: boolean }`（缺省为纯证据检索）。开启后，仅当 `recall_context` 执行问题检索命中有效折叠材料、且**三语言均在发起 `purpose: 'recall'` 旁路模型请求前按目标模型 `availableInputBudget` 估算召回合成载荷并确认单轮与窗口预算均充足**时，运行时才发起最多一次绑定原对话等效模型身份的无工具辅助合成采样，并在回执中同时附带可核对原文摘录；若估算载荷超出目标模型 `availableInputBudget`（或合成阶段因预算不足被拒），三语言 MUST 统一零额外盲发地平滑回退至纯证据原文 / `p1.` 续读结果返回；精读坐标查询与零命中查询 MUST 保持零模型采样。

#### Scenario: 坐标精读模式即使开启 synthesis 仍保持零辅助采样
- **WHEN** `Profile` 开启 `recall.synthesis = true`，模型按精确单元区间调用 `recall_context`；另测问题检索命中大批材料超出目标模型 `availableInputBudget`
- **THEN** 坐标精读与预算不足时的问题检索均直接返回原单元证据（超长时走 `p1.` 续读），新增 `purpose: 'recall'` 辅助模型请求数均为 `0`

### Requirement: 全局注册与分层工具选择
SDK SHALL 维护统一的工具模型，区分 SDK 内置系统级工具（`owner: 'system'`）与使用者注册的领域工具（`owner: 'registered'`）。每个使用者注册工具可声明可选 `usagePrompt`、`kind`（默认 `'custom'`，MCP 工具为 `'mcp'`，匹配 `^[a-z][a-z0-9_.-]{0,63}$`）、`group`（核心工具恒为 `'default'`；动态组工具归属其 `groupId`）与 `delivery`（`'eager' | 'deferred'`）。`Profile` 通过 `tools` 与可选 `toolPool`（默认 `mode: 'locked'`）声明工具池边界，子对话通过委派派生单调收敛其 `toolPool`。

SDK SHALL 提供只读枚举查询入口 `server.listTools(filter?)`（仅枚举服务器当前 `HostSurfaceSnapshot` 中的注册工具，传入 `owner: 'system'` 返回空数组 `[]`）与 `session.listTools(conversationId?, filter?)`（缺省 `conversationId` 时取前台对话），支持按 `owner`、`kind`（如 `'mcp'`）与 `group` 过滤，返回每项工具的规范元数据、当前解析状态（`'active' | 'deferred' | 'narrowed_by_binding' | 'disabled_by_session' | 'disabled_by_server' | 'outside_pool'`）、决定层覆盖作用域（`'memory' | 'session' | 'none'`，组键优先于工具键）与延迟准入标志（系统工具仅列出当前已挂载项）。

系统内置工具名与运行事件保留名在三语言 MUST 同步为完全一致的保留集合（覆盖 `submit_turn_output`、`read_artifact`、`search_tools`、`search_skills`、`load_skill`、`recall_context`、`conversation_spawn`、`conversation_configure`、`conversation_observe`、`conversation_ask`、`conversation_delegate`、`conversation_send`、`conversation_cancel`、`conversation_close` 及 `conversation_*` 命名空间、`background_task`、`ask_user`、`task_board`、`compacted_context_anchor`、`route_handoff`、`tool_scheduling_results`、`task_board_notice`、`tool_changes_notice`、`strict_mode_nudge`、`task_board_settle_reminder`、`completion_settle_feedback`、`completion_gate_reminder`、`completion_output_required`、`delegation_assigned`、`delegation_settled`），宿主在装配期或热更新期注册同名工具时 MUST 立即以 `400 reserved-tool-name` 拒绝；内置 `background_task` 找不到目标任务时三语言统一返回 **`404 background-task-not-found`**。

#### Scenario: 注册与内置保留名冲突的业务工具被拒绝
- **WHEN** 宿主尝试在装配期或热更新期注册名为 `submit_turn_output`、`task_board`、`conversation_configure`、`conversation_delegate`、`conversation_close`、`compacted_context_anchor`、`tool_scheduling_results` 或 `tool_changes_notice` 的自定义工具
- **THEN** 三语言均立即抛出保留名称冲突错误 `400 reserved-tool-name` 且零状态变更

#### Scenario: 按 kind='mcp' 枚举当前会话工具实时反映六态解析结果与决定层
- **WHEN** 宿主通过 `updateSurface` 注入 `kind: 'mcp'` 的 `mcp:github` 工具组并在当前会话以 `scope: 'memory'` 禁用该组，随后调用 `session.listTools(undefined, { kind: 'mcp' })`
- **THEN** 枚举结果精确列出 `mcp:github` 工具且 `owner: 'registered'`、`kind: 'mcp'`、`status: 'disabled_by_session'`、`overrideScope: 'memory'`

### Requirement: 活动中的工具调用摘要
活动视图（`activity`）与默认推送流中的工具摘要 SHALL 保持轻量有界，**SHALL NOT 内联工具执行大结果证据或无界原始参数**；其中 `WatchStream` 的 `tool` 事件仅在原始参数内联、非内部外置/超限标记且 UTF-8 `<= 4,096` 字节时附带完整 `rawArguments`（超过 `4,096` 字节、外置或超限时省略并保留 `argumentsBytes` 与 `argumentsOversized`），完整大参数与结果证据通过按需只读接口（`toolFactsByRefs` / `toolFacts` / `toolValue` / `readArtifact`）拉取。

Schema v7 中持久化的 `call:<callRef>` 记录在三语言均 SHALL 记录顶层 `callId`，其持久化 `status` 权威取值集严格为以下 5 态：`'running' | 'succeeded' | 'failed' | 'not-executed' | 'backgrounded'`（等待审批或等待人类输入时 `status` 维持 `'running'` 并以 `interactionId` 标识；崩溃后或活态取消/关闭未归非幂等调用以 `status: 'failed'` 配合 `effectUncertain: true` 表达；已交接至后台运行的工具维持 `status: 'backgrounded'`，不回改原 `call:` 记录，运行期间通过 `report_progress` 沿原 `callRef` 推送瞬态 `tool_progress`）。

当对话启用异步重叠调度（`toolScheduling`）时，迟到工具在超出合并窗口获得 ACK 时持久写入 `schedule.ack`（`'running' | 'queued'`），并在其终态结果正式经后续步边界采纳交付给模型时（含 `stop` 为 `'stop'`/`'tools'` 时的迟到结果与 `background_task` `deliveredRef`，不含截断丢弃的 `'length'`）在三语言统一持久写入 `schedule.delivered: true` 于原 `call:<callRef>` 记录。

#### Scenario: 工具未实际派发
- **WHEN** 调用已被拒绝或配对为未执行，且没有外部执行证据
- **THEN** 活动显示 `not-executed`，不能误报 running、completed 或 unknown

#### Scenario: 外部执行结果不确定
- **WHEN** 工具可能已执行，但中断前没有保存结果证据
- **THEN** 活动显示 `unknown`（或持久 `status: 'failed'` 配合 `effectUncertain: true`），不得猜测为确定成功或确定未执行

#### Scenario: 工具执行中及完成
- **WHEN** 派发已持久记录，随后工具结果与配对回执已提交
- **THEN** 活动按已提交事实依次呈现 running 和 completed，摘要不包含大参数/结果值

#### Scenario: 调用方读取完整工具值
- **WHEN** 宿主通过 `toolFactsByRefs` / `toolValue` / `readArtifact` 请求当前会话内相应大参数或结果
- **THEN** 服务按 `callRef` 或分支归属返回完整分片/水合值，不把大载荷内嵌在活动摘要或观察事件中

#### Scenario: 排队中与内置工具可观测 callId、轻量参数与异步调度状态，超大参数不污染 Watch 缓冲
- **WHEN** 开启 `toolScheduling` 的对话同批发出在 Serial 泳道排队的 `bash`（小参数）、大参数 `write_file`（`> 4 KiB`）与内置 `search_skills`（小参数），随后 `bash` 超出合并窗被 ACK 并在下一步完成交付
- **THEN** 即使 `bash` 尚未进入宿主 `execute()` 且 `search_skills` 为内置工具，观察流与 `toolFactsByRefs` 均即时暴露其 `callId` 与状态；小参数可直接在 `Watch` `tool` 事件读取，`write_file` 在 `Watch` 中仅带 `argumentsBytes` 不内联大载荷，且 `bash` 的 `schedule.ack` 与 `schedule.delivered: true` 跃迁在 `Watch` 与 `toolFacts` 中均清晰可见

### Requirement: 保护 KV Cache 的 Layer 7 尾部增量工具变动通知与在途竞态收口
当对话的有效可用工具集合（`activeDomainTools ∪ deferredPool`）相比当前分支**最近一个结果已持久提交的 `purpose: 'turn'` 请求所保存的 `announcedToolPool`**发生新增或减少时，运行时 SHALL 在下一次 `purpose: 'turn'` 请求上下文末尾自动附加严格有界（UTF-8 `<= 2048` 字节，仅在条目边界截断并附 `... and N more`）的 `<tool_changes>` 通知标签：
- **仅通知名称或工具组级别的增减**：`announcedToolPool` 与组级/单工具级输出、ASCII 码点升序、XML 转义及 `search_tools` 同源引导句维持既有契约不变；
- **统一 `layer7Notices` 与 KV Cache / Extended Thinking 保护**：`FrozenRequest` 统一承载有序 `layer7Notices`（固定序 `[task_board_notice, tool_changes_notice]`，以单条瞬态 `role: 'event'` 表达），`computeContextBudget` 与 `providerRequest` 共用单一投影函数；`<tool_changes>` SHALL NOT 写入顶部 `role: 'system'` / `system[0]`，SHALL NOT 污染持久历史 `rawMessages()`，`sideband` 永不携带 `layer7Notices`；三语言协议适配层 MUST 通过循环自尾向前剥离全部属于 `LAYER7_NOTICE_NAMES` 的连续瞬态 `role: 'event'` 消息，在安放 Breakpoint #3 与评估 Extended Thinking 签名约束之后再按原序折叠至末尾 `user` 文本块；
- **持久观测基准、合并与提交 ACK**及**三处派发前原子复核与冻结请求指纹校验**维持既有契约不变。

#### Scenario: 双 Layer 7 通知同现不破坏 Anthropic 缓存与 Thinking，且重启后仍精确感知停机期 MCP 增减
- **WHEN** 启用 `TaskBoard` 与 `anthropic-messages` Extended Thinking 的对话完成第 1 轮后停机，重启前移除了 `mcp:legacy`、新增含 20 个工具的 `mcp:github` 组，重启冷开后发起第 2 轮（同时触发 `task_board_notice` 与 `tool_changes_notice`，首试模拟 502 失败，重试成功）
- **THEN** 两次尝试均由循环剥离全部两条尾部瞬态 `role: 'event'` 通知并按序折叠至 Breakpoint #3 之后，Extended Thinking 保持开启且 `system[0]` 未变，`<tool_changes>` 仅含组名增减不含 20 个工具描述；重试持久提交后基准推进，第 3 轮不再重复附加 `<tool_changes>`

#### Scenario: HITL 待审批期间禁用 MCP 或变更工具 Schema，随后批准（含崩溃恢复后批准）均被派发前复核拦截
- **WHEN** 需要人工审批的 `mcp_github_delete_branch` 进入 `pending`，用例 A 在批准前（含一次进程重启 `recover` 后）以 `scope: 'memory'` 禁用 `mcp:github`；用例 B 通过 `updateSurface` 更改了 `mcp_github_delete_branch` 的参数 Schema 导致 `toolFingerprint` 变化，随后批准审批单
- **THEN** 用例 A 零宿主执行并写入 `status: 'not-executed'`、`code: 'tool-disabled'` 回执；用例 B 零宿主执行并写入 `status: 'not-executed'`、`code: 'tool-changed'` 回执
