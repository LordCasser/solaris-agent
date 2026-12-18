# tool-conversations Specification

共同 Schema：`tool-conversations@2.0.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.zh-CN.md#版本与兼容性)。

设计依据：[对话执行与委派](../../../docs/design/runtime/05-conversations.md)、[服务接口](../../../docs/design/service/02-api.md)。

## Purpose
使调查对话能够在固定配置与工具池边界内进行有限的模型与工具交互，保存工具证据与产物引用，并在工具错误、预算耗尽、取消或进程重启时保持可解释的结果与恢复行为。

## Requirements

### Requirement: 有界调查与工具权限
任意启用工具的 `Conversation` SHALL 在其 `Profile` 声明的单轮软预算（`maxTurnSteps`、`maxTurnModelCalls`、`maxTurnToolCalls`、`turnDurationMs`）与激活工具集合（`activeBinding.tools` 加上按能力同源挂载的内置工具）内推进推理。模型伪造未在当前冻结请求中暴露的工具名时，运行时 SHALL 直接生成结构化错误回执，SHALL NOT 调用宿主执行体；业务级用户权限校验由宿主在业务工具执行体内自行完成，SDK 不注入三态 `authorize` 拦截。

#### Scenario: 模型伪造未授权激活的工具名被运行时直接拦截
- **WHEN** 当前 `Conversation` 仅激活业务工具 `search_docs`，模型尝试调用已全局注册但未授权给该对话的 `drop_table`
- **THEN** 运行时零宿主调用并直接写入未授权工具的 `isError: true` 回执

### Requirement: 显式有界普通工具批并行
任意 `Conversation` 的普通业务工具并发度 SHALL 严格受其声明的 `maxConcurrentTools`（缺省为 `1`）与 `serialTools` 约束，并由统一的单一自动重叠五车道 `ToolScheduler` 调度执行：
- 空出的并发槽位可在同批排队项及跨步新批项之间无缝自动补位执行，任何时刻同一 `Conversation` 处于宿主执行中的 `ConcurrentPool` 普通业务工具数 SHALL NOT 超过 `maxConcurrentTools`；
- 当 `maxConcurrentTools = 1` 时，普通业务工具严格按单槽位依次执行，单调用批次在完成后 `0ms` 立即闭合回执且零动态状态通知。

#### Scenario: 跨步重叠补位严格遵守 maxConcurrentTools 上限
- **WHEN** 对话启用 `toolScheduling` 且 `maxConcurrentTools = 3`，第 1 步留下 1 个慢工具在后台运行，第 2 步模型又发出 4 个独立工具调用
- **THEN** 调度器立即利用剩余 2 个空闲槽位启动前 2 个新工具，其余 2 个进入排队，宿主侧同时运行数始终不超过 `3`

### Requirement: 工具证据与结果配对

服务 SHALL 保存工具证据后再准备模型可见结果；当前工具批次取得全部配对回执后才可继续模型。系统委派工具（带 `prompt` 的 `conversation_spawn` 与 `conversation_delegate`）的回执表示子对话或专责委派已持久创建/受理，允许发起方模型在子轮运行时继续协调；发起方轮次的终态结算门控按完成门控契约仅等待本轮发出的未结案正式委派子 Turn 终态收敛（而非对话树下所有直接活跃子对话）。其他工具仍以实际调用收尾为配对条件。

#### Scenario: 证据已保存后进程重启
- **WHEN** 工具证据已经持久保存，而最终工具消息尚未保存
- **THEN** 服务使用原证据完成剩余处理，不为了格式化再次执行外部动作

### Requirement: 外部结果未知时保守恢复

服务 SHALL 区分尚未执行和可能已经执行的工具动作，且 MUST 在创建/派发 `call:<callRef>` 记录时持久化当次调用的重放安全属性 **`replay: 'safe' | 'unsafe'`**（派发时工具声明 `idempotent === true` 或为内置系统工具记 `'safe'`，其余一律记 `'unsafe'`）。崩溃中断后执行显式 `recover()`（以及活态 `cancel` / `terminate`）时，四语言 MUST 严格以持久化的 `call.replay` 判定重放安全性，**SHALL NOT 依据重启后或热更新后的最新工具定义重新放宽旧调用的副作用判定**（兼容读取不含 `replay` 字段的遗留日志时，除内置只读/系统工具外一律保守按 `'unsafe'` 归类）；SHALL NOT 在恢复期自动重新派发外部工具动作（重试由宿主按业务语义显式提交新输入决定）：
- **已确认但未提交工具回执的 `resolved` 人工交互（含 `active` 对话崩溃场景）**：若运行中 `call:*` 关联的 `interaction:<iid>` 在日志中已落盘 `status: 'resolved'`，`ask_user` MUST 结算为 `status: 'succeeded'` 并向模型交付已确认的人工回答回执；被拒绝的 `tool_approval`（`approved === false`）MUST 结算为 `status: 'failed'`（`approval-denied`）；已批准的 `tool_approval` 按下述 `dispatchStarted` 与 `call.replay` 分类，绝不丢失已确认的人工回答；
- **未跨过派发线性化点的 `call:*`（`!dispatchStarted`）**：收口为 `status: 'not-executed'`、`error: { code: 'not-executed', message }`（不置 `effectUncertain`）；
- **已跨过派发线性化点的幂等 `call:*`（`dispatchStarted === true && call.replay === 'safe'`）**：收口为 `status: 'failed'`、`error: { code: 'interrupted-by-crash', message }`（不置 `effectUncertain`）；
- **已跨过派发线性化点的非幂等 `call:*`（`dispatchStarted === true && call.replay !== 'safe'`，含审批已通过且已派发但崩溃未落盘回执）**：四语言统一收口为 `status: 'failed'`、`error: { code: 'interrupted-unknown', message, effectUncertain: true }` 及顶层 **`call.effectUncertain = true`**；
- **活态 `cancel` / `terminate` 在排空后仍未归的已派发非幂等 `call:*`**：四语言统一收口为 `status: 'failed'`、`error: { code: 'result-unknown', message, effectUncertain: true }` 及顶层 **`call.effectUncertain = true`**（未派发排队项记 `status: 'not-executed', error.code: 'cancelled'`，已派发幂等项记 `status: 'failed', error.code: 'cancelled'`）；
- **恢复期遗留 `pending` `attempt:*` 与运行中 `turn:*`**：四语言统一收口为 `status: 'failed'`、`error: { code: 'interrupted-by-crash', message }`（彻底统一 `attempt.status` 为 `'pending' | 'succeeded' | 'failed' | 'cancelled'` 四态，不再写入不兼容的 `'interrupted'` 状态），并同步将受影响的运行中 `delegation:*` 结案为 `'failed'`。

#### Scenario: 非安全动作响应丢失
- **WHEN** 外部非幂等动作已跨过派发线性化点但结果未保存即进程中断，随后执行显式 `recover()`；另测活态 `cancel`/`terminate` 终止未归的已派发非幂等工具
- **THEN** 三语言在崩溃恢复均记录 `status: 'failed'`、`error.code === 'interrupted-unknown'` 与 `effectUncertain: true`（`pending` `attempt` 与 `turn` 统一为 `status: 'failed'` + `interrupted-by-crash`）；活态取消/终结均记录 `status: 'failed'`、`error.code === 'result-unknown'` 与 `effectUncertain: true`，不因恢复再次发起外部动作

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

### Requirement: 工具事实读取的归属范围
宿主通过 `Session` 查询已提交工具调用事实（参数、结果摘要、耗时与错误状态）时，SDK SHALL 仅校验目标 `callRef` 属于当前 `Session`（以及可选过滤的 `conversationId` 或分支路径），直接返回确定性持久记录，无需业务主体二次授权。

#### Scenario: 按 conversationId 精确列出所属工具调用事实
- **WHEN** 会话内根对话与子对话各自执行了多次工具调用，宿主按子对话 `conversationId` 查询工具事实列表
- **THEN** 返回结果仅包含该子对话名下已提交的工具调用记录且顺序稳定

### Requirement: 完整上下文预算
每次组装 `Conversation` 模型请求及计算双水位压缩阈值时，预算核算器 SHALL 完整计入静态系统指令、同源挂载的 Layer 4a/4b 工具提示词、激活工具与输出 JSON Schema、当前分支有效历史投影（`CompactionView + RawTail`）、待注入动态状态增量及预留输出空间，确保预估窗口与实际出站载荷一致。

#### Scenario: 工具准入新增大 Schema 与 usagePrompt 后立即反映于预算水位计算
- **WHEN** 延迟工具准入使系统提示词与工具 Schema 显著增大并跨过 `backgroundTriggerRatio`
- **THEN** 下一次 `BoundaryCommit` 预算快照准确反映新增开销并按水位触发后台压缩

### Requirement: 停止传播与收尾
当 `Conversation` 因取消指令、单轮配额到期或会话关闭触发停止时，`ToolScheduler` SHALL 立即清空未派发队列、唤醒所有 `SuspendedWait` 挂起项、向需要中止的在途工具广播 `AbortSignal`，并在单一 `SessionJournal` 收口批次内为所有尚未配对的 `tool_call_id` 补齐合法终态回执，确保对话历史在任何停止路径下均满足 `assistant(tool_calls)` 与 `role: 'tool'` 的 100% 配对完整性。

#### Scenario: 混合包含在途池任务与挂起等待任务时收到取消指令一次性干净收口
- **WHEN** 对话同时拥有 1 个运行中的 `ConcurrentPool` 工具、1 个排队的池工具与 1 个挂起的 `SuspendWait` 等待调用，此时收到级联 `cancel`
- **THEN** 排队项标记未执行取消、挂起等待立即唤醒返回取消、运行项中止收口，三者均获得各自唯一的配对 `role: 'tool'` 回执后对话安全停稳

### Requirement: Conversation 主请求按完整预算阻塞压缩
当 `BoundaryCommit` 核算完整上下文预算（纳入同分支、同实际路由、同压缩视图下基于最近已确认 `purpose: "turn"` 尝试的 O(1) 向上动态输入 Token 校准系数）达到或超过 `blockingLimitRatio`（默认 `0.95`）时，主循环 SHALL 在发出普通模型请求前进入 `BlockingCompact` 相位（优先复用在途单飞压缩，必要时同步执行基于 `sideband` 的单元跨度压缩），直至有效上下文回落至模型物理窗口安全上限之内；若压缩后（或未开启压缩时）有效估算输入仍超出可用输入预算，三语言 MUST 统一拒绝盲目发送超限请求并返回结构化 **`400 context-overflow`**（携带 `{ estimatedInputTokens, availableInputTokens }`）。

#### Scenario: 单轮打满窗口上限时先完成阻塞压缩再发起主采样
- **WHEN** 用例 A：对话上下文（经静态或同路由向上校准估算）逼近模型窗口 96% 且无在途压缩；用例 B：单条不可再缩减的超大载荷在 `BlockingCompact` 后仍超出 `availableInputTokens`
- **THEN** 用例 A 运行时先通过 `BlockingCompact` 生成并采纳 `CompactionView` 释放窗口，再发出主推理请求；用例 B 三语言统一在发送前以 `400 context-overflow`（含 `estimatedInputTokens` 与 `availableInputTokens`）明确拒绝而不盲发请求

### Requirement: 摘要只处理闭合的历史前缀
无论是异步压缩、阻塞压缩还是显式手动 `compact()`，`captureSnapshot` SHALL 仅截取截至最近一个完整闭合 `ContextUnit` 边界 `snapshotSeq` 的历史单元序列 `[u_1..u_N]`，绝不纳入尚未完成 `role: 'tool'` 配对的半截工具批次或未提交流式分片。

#### Scenario: 工具批次仍在执行中触发后台压缩仅截取上一闭合单元边界
- **WHEN** 单元 `u_1..u_8` 已闭合，第 9 步工具仍在运行未完成配对时触发压缩
- **THEN** 压缩快照严格截止于 `u_8`，第 9 步在配对闭合后作为 `RawTail` 自然保留在尾部

### Requirement: 摘要候选通过验证后才可替换上下文
压缩 `sideband` 返回的候选结果 MUST 同时通过 `CompactionPlanSchema` 结构校验、`[u_1..u_N]` 连续无遗漏无重叠分区校验、非空摘要文本校验以及净 Token 缩减收益校验后，方可通过 `commitCompactionView` 替换模型上下文投影；任一校验失败时 SHALL 丢弃该候选并维持既有上下文视图不变。

#### Scenario: 模型返回存在单元空洞的非法跨度计划被拒绝采纳
- **WHEN** 快照包含 `u_1..u_10`，而压缩返回的 `spans` 遗漏了 `u_5`
- **THEN** 分区校验器拒绝该候选，原有上下文投影保持完好不发生损坏

### Requirement: 压缩保留原始输入并隔离冻结请求
采纳 `CompactionView` SHALL 仅更新该分支后续新请求的模型上下文投影，底层 `SessionJournal` 中的全部原始外部输入、助手推理与工具记录保持不可变可查；在 `CompactionView` 提交前已经冻结在途的采样重试请求继续按其出生时的上下文载荷发送，不受事后提交的压缩视图干扰。

#### Scenario: 压缩生效后宿主分页查询历史仍获得完整未折叠原始消息
- **WHEN** `u_1..u_6` 被折叠进 `CompactionView` 后宿主调用对话历史读取接口
- **THEN** 宿主历史接口仍完整返回 `u_1..u_6` 的原始逐条消息，仅发往大模型的上下文窗口使用折叠后的紧凑视图

### Requirement: 取消和恢复不得采用失效候选
当对话发生分支回退、会话关闭或在途压缩被取消，抑或落后快照（`snapshotSeq <= coveredThroughSeq`）的旧异步压缩迟到返回时，`commitCompactionView` 的分支匹配与单调序号 CAS 守卫 SHALL 拒绝写入失效候选；崩溃重启后的 `recover()` 仅认可已原子落盘的 `CompactionView`。

#### Scenario: 旧水位异步压缩晚于新阻塞压缩返回时被 CAS 自动丢弃
- **WHEN** 覆盖至 `u_8` 的慢速异步压缩尚未返回期间，对话已完成覆盖至 `u_12` 的新压缩并落盘，随后 `u_8` 候选返回
- **THEN** `commitCompactionView` 因 `8 <= 12` 原子忽略旧候选，不会导致上下文视图倒退

### Requirement: 本机与 MCP 工具使用统一执行事实

服务 SHALL 支持宿主在本机定义的工具处理器及可选 MCP 工具，将模型 ToolCall 通过同一语义的参数验证、预算、执行登记、证据持久化、配对和恢复边界处理。本机工具 SHALL 不依赖 MCP 服务或 MCP 可选依赖。

#### Scenario: 未安装 MCP 时调用本机工具
- **WHEN** 宿主只安装核心包并登记本机工具，模型提出获准调用
- **THEN** 服务验证参数并执行该处理器，保存证据及配对回执，父流程能读取其已提交事实

#### Scenario: 本机与 MCP 工具发生等价失败
- **WHEN** 两种工具分别发生参数错误、明确失败或可能已执行但结果未保存
- **THEN** 服务按同一语义区分未执行、失败及结果未知，不因工具位于本机而假定可以安全再次执行

### Requirement: 工具事实保留结构化结果状态

服务 SHALL 为公开事实保留足以区分成功、明确失败、未执行、取消和外部结果未知的结构化状态及原因。成功事实 SHALL 以已保存证据、成功配对回执和调用收尾为依据，不根据模型自述、executor 临时返回值或格式化错误文本推断。

#### Scenario: 外部动作结果未知
- **WHEN** 调用可能已经执行，进程中断或连接丢失且没有保存结果证据
- **THEN** 公开事实不能将其表示为成功或确定未执行，恢复仍受原安全再次执行合同约束

#### Scenario: 证据已保存但调用尚未成功收尾
- **WHEN** 结果证据已经提交，而配对回执未提交或最终按取消收尾
- **THEN** 读取能够区分已有证据与调用成功，不能将该记录计作成功配对的工具事实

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

### Requirement: 配置选择与工具执行上下文
业务工具执行体接收的只读执行上下文 SHALL 包含 `sessionId`、`conversationId`、`parentConversationId`（根对话为 `null`）、`depth`、`profileKey`、`turnId`、`callId` 与取消信号 `AbortSignal`，使宿主无需依赖通道专属包装即可准确识别当前调用所处的对话拓扑位置。

#### Scenario: 根对话与子对话调用同一业务工具获得准确拓扑元数据
- **WHEN** 同一注册工具先后在根对话（`depth = 0`）与子对话（`depth = 1`）中被调用
- **THEN** 两次调用分别收到 `parentConversationId: null` 与父对话 ID，以及各自的 `profileKey` 与 `conversationId`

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

### Requirement: 对话工具事实按真实会话分支读取
统一收敛至 `ConversationRegistry` 后，任意 `persistent` 或 `ephemeral` 对话的工具事实读取 SHALL 直接对齐该 `Conversation` 当前选定分支（或显式指定分支点）上的真实已提交记录，SHALL NOT 区分通道类型或执行额外主体重授权。

#### Scenario: 跨多轮长驻对话按当前分支读取工具事实
- **WHEN** 长驻对话跨越 3 轮执行工具并在第 2 轮安全点执行分支回退后继续运行
- **THEN** 默认读取精确反映当前活跃分支路径上的工具事实，不包含已被回退旁路分支上的调用

### Requirement: 单次请求预算快照

服务 SHALL 允许按 requestRef 只读获得该冻结请求所用模型的 `contextTokens`（窗口）、`estimatedInputTokens`、`reservedOutputTokens`、`headroomTokens` 及 `remainingInputTokens`。输入值 SHALL 从该 request 的实际模型身份、序列化 payload、工具定义及既有预算估算规则派生，而非 session 累计 usage。响应 SHALL 为 `{sessionId,requestRef,commitSeq,model,contextTokens,estimatedInputTokens,reservedOutputTokens,headroomTokens,remainingInputTokens}`，未知数值为 null。`remainingInputTokens` SHALL 为已知预算差额与零的较大值；无冻结请求时不得借用其他请求的数值。`estimatedInputTokens` SHALL 明确为估值。窗口未知时 SHALL 返回未知，不得猜测默认值。该读取 SHALL 不采样模型、不压缩、不写账本且不改变工作状态。

#### Scenario: 冻结请求具有已知预算
- **WHEN** 调用方查询一个已冻结且 model 窗口已配置的 request
- **THEN** 服务按该 request 的具体模型和 payload 返回窗口、估值、输出预留、headroom 和剩余输入预算

#### Scenario: 实际 usage 与估值不同
- **WHEN** provider 最终报告的 prompt usage 与预算估值不相等
- **THEN** context budget 仍表示冻结 request 的估算值，provider usage 仍由原用量合同表达，两者不互相覆盖

#### Scenario: 模型窗口未知
- **WHEN** request 使用的模型没有已配置的 context window
- **THEN** 服务将窗口及依赖它的余量表达为未知，不借用其他 model 或硬编码默认值

#### Scenario: 同 session 存在不同冻结请求
- **WHEN** session 有历史 request、retry 或摘要后新 request
- **THEN** 每个 requestRef 查询仅返回该 request 自己的模型与 payload 预算，不使用后续输入或替代请求覆盖旧视图

#### Scenario: 只读查询
- **WHEN** 调用方查询预算视图
- **THEN** 服务不发送模型请求、不触发压缩、不追加 Journal 记录，也不修改 frozen payload 或 usage

### Requirement: 工具事实范围和真实身份
查询工具事实时，每条返回项 SHALL 携带真实归属的 `conversationId`、`turnId` 与 `callRef`（不再区分主对话与专属 `investigationRef` 互斥查询域）；支持按单个 `conversationId`、分支路径或整会话范围检索，拒绝跨会话或伪造游标的越界查询。

#### Scenario: 统一查询根对话与后代子对话的工具事实真实身份
- **WHEN** 宿主查询会话内子对话 `C1` 的工具事实
- **THEN** 返回记录均携带真实的 `conversationId: 'C1'` 与其自身 `turnId`，无需传入旧版调查引用标识

### Requirement: 事实句柄永久失效
当 `Session` 被关闭或物理删除后，此前持有的会话读取句柄 SHALL 立即失效并拒绝继续交付工具事实、内联结果或产物分页；即使后续以相同 `sessionId` 新建了全新会话，旧句柄也 SHALL NOT 串读新会话的数据。

#### Scenario: 删除并重建同名 Session 后旧句柄无法读取新会话产物
- **WHEN** 宿主删除静止会话 `S1` 并新建同名 `S1`，尝试通过删除前保存的旧句柄读取工具产物
- **THEN** 旧句柄立即拒绝访问，零数据串读

### Requirement: 工具参数唯一持久事实

模型 `toolCalls` 及其原始 `arguments` SHALL 作为原请求的一份不可变事实保存；消息、执行调用、计数和终态更新 SHALL 引用原事实，不因参数重复造成合法响应的 `record-too-large`。恢复 SHALL 保留原 provider 调用身份、原 `callRef` 及工具配对。解析后的执行参数 SHALL 固定为独立快照，不因重启、实现变化或参数同值而重新 parse 或换来源。

持久化至 `conv:<cid>:msg:<idx>.toolCalls[].arguments` 且参与后续模型历史回放的参数字符串 MUST 严格遵守以下完整性规则：
- **严禁按字符或字节硬切破坏 JSON 结构**：三语言 MUST NOT 对有效 JSON 参数执行原始前缀切片（彻底消除 4,096 字符硬切）；
- **保持 `call:<ref>.rawArguments` 既定 64 KiB 外置与 1 MiB 超限边界并统一按序列化字节判定**：三语言统一按外置载荷的 JSON 序列化 UTF-8 字节数判定 `> 65,536` B 外置至 `artifacts/<sha256>.json`（杜绝控制字符转义膨胀导致单批超限），`> 1 MiB` 标记 `argumentsOversized: true`；
- **模型自生成大参数（如 `edit`/`write`/`apply_patch`）完整保真**：在 `conv:<cid>:msg:<idx>.toolCalls[].arguments` 上，单调用经 JSON 内部序列化字节（`serializedInnerJsonBytes(s) = utf8Bytes(jsonStringifyUtf8(s)) - 2`）不超过 **`256 KiB`（`262,144` B）**且不超出单批次 `BatchAdmit` 消息参数预算（`min(384 KiB, max(0, 896 KiB - fixedCommitOverhead))`）时，MUST **100% 原样保留完整 `rawArguments`**（避免模型刚使用 `edit`/`write` 生成内容即在历史中被截断）；
- **超限或超批次预算时输出确定性合法 JSON 摘要对象**：仅当单调用超过 `256 KiB` 序列化字节、超过 `1 MiB`（`isOversized`）或极端并行批次超出 `BatchAdmit` 剩余行预算时（按 `(serializedInnerJsonBytes ASC, originalIndex ASC)` 优先保真较小调用），三语言 MUST 将溢出条目编码为确定性合法 JSON 对象（Tier-1 严格 `serializedInnerJsonBytes <= 8,192` B；当多调用 Tier-1 合计仍超剩余预算时自动降级为 Tier-2 极简合法 JSON 摘要 `{ (_argumentsTruncated | _argumentsOversized): true, _totalBytes, _artifactRef? }`）：
  1. 若原参数（`<= 2 MiB`）按严格有限 RFC 8259 JSON（拒绝 `NaN`/`Infinity`/`1e999`）可解析为 JSON 对象，按 Unicode 码点（UTF-8 字节）升序保留短顶层标量字段（`null`、`boolean`、有限数值或 `serializedInnerJsonBytes <= 512` 的字符串，排除保留摘要键，累计 `<= 4,096` B）以保留 `file_path`/`command`/`path` 等关键上下文，并附带 `_argumentsTruncated: true`（或超限时 `_argumentsOversized: true`）、`_totalBytes`、被省略字段名 `_omittedFields`（单键 `<= 128` 序列化字节、最多 64 项且总序列化字节 `<= 2,048` B，未列全时补 `_omittedFieldCount`）及外置时的 `_artifactRef`；
  2. 若解析为合法非对象 JSON，输出 `{ (_argumentsTruncated | _argumentsOversized): true, _totalBytes, _nonObject: true, _artifactRef? }`；
  3. 若原参数超过 `2 MiB` 解析保护上限，直接输出极简合法摘要 `{ (_argumentsTruncated | _argumentsOversized): true, _totalBytes, _artifactRef? }`；
  4. 若原参数（`<= 2 MiB`）本身为超限非法 JSON 或含非有限数值，输出 `{ _invalidJsonArguments: true, (_argumentsOversized: true)?, _totalBytes, _preview: serializedPrefix(<= 1024 B), _artifactRef? }`（清理孤立 UTF-16 代理对）。

#### Scenario: 模型调用 16 KiB 至 200 KiB 的 write/edit 工具在历史与重放中 100% 完整保真
- **WHEN** 模型依次发出 `16 KiB` 与 `200 KiB` 有效 JSON 参数的 `write`/`edit` 工具调用（后者的 `call:<ref>.rawArguments` 自动外置至 `artifacts/<sha256>.json`）
- **THEN** 两次调用的 `conv:<cid>:msg:<idx>.toolCalls[0].arguments` 均原样保留完整合法 JSON（零字符截断），下一轮经 `anthropic-messages`/`openai-responses`/`chat-completions` 回放均完整还原原始 `file_path` 与 `content`，且 `BatchAdmit` 远低于 `1 MiB`

#### Scenario: 超过 256 KiB 或极端并行大批次与超限参数生成合法自描述 JSON 摘要且零 record-too-large
- **WHEN** 模型发出单次 `350 KiB`（`<= 1 MiB`）带 `file_path` 与超大 `content` 的 `write` 调用、超过 `1 MiB` 的超大调用，或同轮并发 10 个各 `55 KiB` 的大参数工具调用
- **THEN** 全部批次顺利落盘且单行 `Journal` 严格低于 `1 MiB`；超大或被挤出的 `msg.toolCalls[].arguments` 均为严格 `<= 8 KiB` 的合法 JSON 摘要对象（保留 `file_path`、`_totalBytes`、`_omittedFields` 与 `_argumentsTruncated`/`_argumentsOversized`/`_artifactRef`），绝不产生非法半截 JSON 或误导性 `{}`

#### Scenario: 大参数与最大范围内的输入合批
- **WHEN** 48,000字节输入收到合法单工具响应，参数blob分别为200,000、490,000和520,000字节，完整默认观察流低于512KiB且无更早停止
- **THEN** 三语言均完成，原工具只执行一次、模型共两次，原事实及值分片正确，所有Journal批次仍不超过1MiB

#### Scenario: 转义和多工具调用
- **WHEN** 原协议限制内的响应包含需要JSON转义的参数或多个provider调用
- **THEN** 历史、工具执行、事实读取与冷恢复保留每个原调用及参数，不交叉配对或因重复编码超限

#### Scenario: 原结果已提交但工具批次未提交
- **WHEN** 模型工具结果已持久保存，后续工具批次部分写入便中断
- **THEN** 冷恢复采用原模型结果建立原工具批次，不重采样，不从孤立文件补成成功，不重复外部工具

#### Scenario: 已解析参数后关闭并恢复
- **WHEN** 执行参数快照已保存，派发前关闭，随后显式恢复
- **THEN** 使用原参数和原callRef，不重跑parseArguments，原工具池边界和原安全重放规则仍适用

#### Scenario: 参数文件写入失败
- **WHEN** 参数内容文件写入失败且Journal仍可用、没有更早停止
- **THEN** 记录真实storage-failed和未执行事实，不伪装参数校验错误、模型网络重试或工具已执行；Journal自身追加不明仍停止派发并等待明确恢复

#### Scenario: parse扩展后的参数超过存储上限
- **WHEN** 合法原始参数经parseArguments转换后，序列化执行参数超过既有maxArtifactBytes
- **THEN** 三语言均记录tool-arguments-too-large和未执行事实，不写入超限参数文件，也不派发工具

### Requirement: 工具派发以协议适配层接纳并归一化的轮次为依据

工具派发 SHALL 以协议适配层接纳并归一化后的**工具轮次**为依据。满足既有完整流结束条件、且累积调用通过与 `tool_calls` 轮次相同的协议结构校验 `stop` 响应，若携带非空工具调用列表，SHALL 归一化为 `tools`，与 `tool_calls` 响应使用相同的工具处理规则（保留原调用身份、顺序与参数，并照常经过参数校验、停止、期限与持久派发）。

普通文本中的工具描述不构成工具调用。`length`、不完整流与错误响应 SHALL NOT 因含有调用片段而升级为可派发工具轮次。

该归一化 SHALL 在协议适配层完成，使结果对象从不携带"普通停止 + 工具调用"这一自相矛盾的形状；下游不得再为其补判据。

#### Scenario: 普通停止标记伴随结构化工具调用
- **WHEN** 响应以 `finish_reason: stop` 结束，且累积调用通过既有工具调用协议结构校验、形成非空列表
- **THEN** 该结果被归一化为工具轮次，工具照常派发；不得把它当作普通文本停止，也不得当作遗漏 end 的纠正输入
- **AND** 三种语言产生相同的归一化结果与相同的派发观察

#### Scenario: 普通停止标记伴随结构不完整的调用
- **WHEN** 响应以 `finish_reason: stop` 结束，但累积调用未通过既有工具调用协议结构校验
- **THEN** 按 `invalid-stream` 拒绝，不派发工具，不将其解释为遗漏 end

### Requirement: 宿主拒绝的参数不改成 SDK 的判定

工具参数准备分两步：SDK 自己解析 JSON 并按声明 schema 校验；通过后交给可选的宿主 `parse` 回调转换，再校验一次。

**SDK 自己判定失败**时 SHALL 用 `invalid-arguments`（附 `$` 起点的字段路径与 `expected`）。**宿主 `parse` 回调自己拒绝**时 SHALL 原样透传它给出的 code 与诊断，SHALL NOT 改写成 `invalid-arguments`——宿主比 SDK 更清楚它为什么拒绝，改写会丢掉宿主报告的真实原因。

`schema` 类失败与宿主 `parse` 失败在判决上同属「已受理但失败」（见上一条），区别只在 code 归属。

#### Scenario: 宿主 parse 抛出自己的拒绝码
- **WHEN** 参数通过 JSON 解析与 schema 校验，但宿主 `parse` 回调以 `forbidden` 拒绝
- **THEN** 该调用记为 `failed`/`forbidden`，工具 `execute` 次数为 0
- **AND** 三种语言产生相同的 code；不得把它改写成 `invalid-arguments`

### Requirement: 参数解析失败是失败，不是未执行

一个已被受理的调用若在派发前因参数无法解析或校验失败而终止，SHALL 记为 `failed`（code 为 `invalid-arguments`），SHALL NOT 记为 `not-executed`。判据是该调用是否已被受理并尝试解释：`not-executed` 只属于「从未被尝试执行」的调用（被批次拒绝、未轮到、被停止抢先闭合），而参数已被模型提交、SDK 已尝试解析并失败的调用是一次**已发生的失败**。

该判据与 `replay` 档位、与协议适配层的归一化无关：无论调用来自 `tool_calls` 轮次还是由 `stop` 归一化而来的轮次，都按同一形状收尾。

#### Scenario: 结构完整但参数不是合法 JSON
- **WHEN** 一个工具轮次里的调用结构完整（id、name 非空且唯一），但参数文本不是合法 JSON
- **THEN** 该调用记为 `failed`/`invalid-arguments`，工具 `execute` 次数为 0
- **AND** 三种语言产生相同的状态与相同的 `code`；不得记为 `not-executed`

### Requirement: 派发前登记时机由 replay 声明决定

工具声明 SHALL 通过 `replay`（`safe` / `unsafe`）声明"重复派发同一调用在外部是否安全"。该声明决定**何时**登记派发事实（`unsafe` 更早，`safe` 紧贴 `execute`），但 SHALL NOT 决定一个尚未派发的调用被读作"已派发"还是"未执行"——后者只取决于该调用是否跨过自己的派发线性化点：

- `unsafe`：在 `execute` 之前先提交该调用为 `running`（连同其声明与批次草稿）。崩溃留下的形状是"结果未知的已发出调用"，绝不是一个没有记录声明的调用。
- `safe`：**不**提前于执行派发边界登记。它的派发事实在**进入 `execute` 前的那一刻**提交（与 `unsafe` 同一线性化点，见下）。若进程在该事实提交**之前**终止，该调用保持 `not-executed`，宿主据此可知它确定没有发生。
- 一旦派发事实已经提交，两档在任何终止原因下（崩溃、取消、停止、期限）SHALL 留下相同的形状：调用为已派发、结果未知，并保留其材料归属；`not-executed` SHALL NOT 用于派发事实已提交的调用，否则等于伪造"没有发生"。
- 同一模型声明批中的每个调用 SHALL 独立区分**声明事实**与**派发事实**，且该区分 SHALL NOT 由 `replay` 档位决定。声明、配对占位或额度预留本身 SHALL NOT 构成派发。尚未跨过自身持久派发线性化点的调用——包括串行批里未轮到的兄弟（无论其 `replay` 档位）与尚未开始的后续组——冷开读取与显式恢复收尾均 SHALL 为 `not-executed`。
- 并行组的一次派发提交 SHALL 同时构成其覆盖的每个准派发成员的线性化点（不覆盖被拒绝的成员与后续组）。该提交之后仍无已提交结果的成员为结果未知。

**派发的线性化点** SHALL 是那条持久化的派发事实本身：先提交事实，再调用宿主处理器。因此「事实已提交、宿主尚未执行」这个窗口（崩溃、被杀）SHALL 按已派发、结果未知记录。这是刻意的保守方向——一个可能未发生的外部动作被记为未确认，代价是宿主可能放弃一次可重试；反过来把已发出的动作记为未发生，代价是不可恢复的重复副作用。该选择在三种语言实现上 SHALL 一致，且 SHALL NOT 依赖"宿主函数是否真的跑起来"来事后修正。

两档的区别 SHALL 只体现在**崩溃后留下的公开事实**，两者都不 SHALL 触发恢复时的自动重新派发：恢复按既有边界收尾，重试由宿主显式提交新输入。`replay` SHALL NOT 被用于推断并行资格或放宽额度。

#### Scenario: 崩溃窗口下的两档形状不同
- **WHEN** 一批工具在进入 `execute` 之后、回执提交之前进程终止
- **THEN** 已提交派发事实的调用在公开工具事实中为 `running`/结果未知；尚未跨过自身线性化点的调用（无论 `replay` 档位）为 `not-executed`；两者都不被恢复逻辑自动重做
- **AND** 同一声明在三种语言实现上产生相同的公开状态、相同的输入终态与相同的模型调用次数；内部日志编码可以不同

### Requirement: 附件成功页完整编码并按字节推进
三语言内置系统 `read_artifact` SHALL 统一接收 `{ artifactRef, offset?, limit? }`（`artifactRef` 为必填 `p1.<sha256>` 或 `<sha256>`，`offset` 缺省 `0` 且须为 `>= 0` 安全整数［`offset > totalBytes` 报 `400 invalid-arguments`］，`limit` 缺省为当前对话的动态 `effectiveLimit`［独立/无模型上下文回退 `65,536` B］且须为 `>= 1` 安全整数，传入 `limit > effectiveLimit` 时**安全限幅至 `effectiveLimit`** 而非报错打回）。成功工具消息的 `content` SHALL 是完整可解析 JSON 对象 `{ artifactRef, text, nextOffset, totalBytes, done }`。选片由三语言一致的二分编码器 `encodeArtifactPage` 计算，同时满足 `effectiveLimit` 与**完整序列化 JSON 工具回执的 `serializedInnerJsonBytes(encoded) <= effectiveLimit` 硬上限**（精确计入 `artifactRef`、字段名、坐标数字宽度、定界符与全部 `"`/`\`/`\n`/`\u00xx` 转义膨胀）。该系统页属于**终态分页原语**，MUST 严格绕过通用回执截断管线，**绝不二次截断、绝不生成新二次产物文件、绝不挂接 `continuation` 或发布嵌套续读提示**，其证据以 `{ value: page }` 直接内联保存。

起点落于多字节 UTF-8 字符内部时向前对齐到下一完整码点起点；当起点未到末尾（`start < totalBytes`）且 `limit`（如 `1..3`）小于起点单个多字节字符字节宽度时，自动将本次切片上限推进至该完整单字符末尾（仍受 `effectiveLimit` JSON 上限约束），保证任意合法非 EOF 请求均严格推进至少 1 个完整 UTF-8 码点；`start === totalBytes` 时返回 `text: ""`、`nextOffset: totalBytes`、`done: true`。`p1.` 查找 MUST 按 `call.continuation.p1` 持久字面值匹配，严禁按当前 `sessionId` 重算（保障 `forkSession` 换新 `sessionId` 后无缝续读）。

#### Scenario: 满页含需要转义的文本
- **WHEN** 模型在绑定 `contextTokens = 200_000`（`effectiveLimit = 80,000` B）的会话中省略 `limit` 或请求超额 `limit = 500_000` 读取含连续引号、反斜线、换行、控制字符（`\u0000`）及跨页中文的 `200 KiB` 产物
- **THEN** 超额 `limit` 自动限幅至 `80,000` B，每次返回的完整 JSON 回执严格满足 `serializedInnerJsonBytes <= 80,000` 字节且绝不被二次截断或生成新产物；逐页沿 `nextOffset` 可读至 `done=true`，各页 `text` 拼接后与原字节逐字节一致，原业务工具只执行一次

#### Scenario: 最后一页及恰在末尾
- **WHEN** 剩余字节均可放入本页，或请求从 `offset === totalBytes` 开始
- **THEN** 返回 `done=true`、`nextOffset === totalBytes`、`totalBytes` 准确；从末尾开始时 `text` 为空

#### Scenario: 请求范围非法或不可能前进
- **WHEN** `offset > totalBytes`、`offset < 0` 或 `limit < 1`；另在 3 字节中文字符起点处传入 `limit = 1`
- **THEN** 前者返回有界 `400 invalid-arguments`；后者安全推进该单个完整中文字符（3 字节）且 `nextOffset === start + 3`，永不零推进死循环

### Requirement: 续读材料绑定原生产者并保留来源
`read_artifact` 与跨对话交接的产物引用 SHALL 持久绑定原生产工具调用的 `callRef` 与归属对话树范围；只要调用方与原生产者处于同一 `Session` 对话树（或经显式交接句柄授权），即可确定性续读原字节内容，不再因外部 `sources` 撤权回调将产物句柄置为永久失效。

#### Scenario: 同会话子对话按交接引用稳定续读父对话产物
- **WHEN** 父对话将大文件解析产物句柄交接给子对话，子对话调用 `read_artifact`
- **THEN** 运行时校验二者同属当前会话对话树并按原 `artifact:<sha256>` 返回精确分页内容

### Requirement: 在已采用压缩的冻结回答中提供召回
一旦当前分支的模型上下文投影中包含至少一个已生效的 `compact` 折叠摘要跨度，运行时 SHALL 自动同源挂载内置工具 `recall_context` 及其常量 Layer 4a `<recall_context>` 使用指引（当分支尚未发生任何折叠压缩或 `toolsMode === 'disabled'` 时两者均保持物理缺席），使模型可在需要核对精确细节时按需以零模型调用回查底层原始单元与消息。

#### Scenario: 首次压缩生效前后同步控制 recall_context 工具与 Layer 4a 指引挂载
- **WHEN** 对话前 5 轮未触发压缩，第 6 轮采纳首个包含 `compact` 跨度的 `CompactionView`，随后第 7 轮继续推进
- **THEN** 前 5 轮请求既不含 `recall_context` 工具也不含 Layer 4a `<recall_context>` 指引；自第 6 轮起同步挂载 `recall_context` 与常量 `<recall_context>` 指引，且第 6 轮与第 7 轮的 System Prefix 保持逐字节恒定

### Requirement: 以确定坐标精读或按问题查找原文
内置 `recall_context` 工具 SHALL 为 **100% 纯本地、确定性、零 LLM 调用的终态有界分页原语**（彻底移除 `question` 内部辅助合成与旧 `ref`/`unitIds`），四语言统一采用平铺 LLM Provider 兼容 `object` 参数 Schema（`additionalProperties: false`，零顶层 `oneOf`/`anyOf`），运行时严格校验并互斥分派三种正交模式（未知键、缺主模式键、跨模式混用或非法字段组合 MUST 返回结构化 `400 invalid-arguments`，携带 `reason`、`conflictingFields`/`unexpectedKeys` 与 `allowedModes` 以便模型单步自纠）：
1. **批次感知终态页预算**：每次执行 `recall_context` 时按当前工具批内 `recall_context` 调用数 `recallBatchCount (>= 1)`、单工具上限 `effectiveToolLimit`、批次均分上限 `batchCapPerCall = max(1_024, floor(393_216 / max(1, batchSize)))`、`configuredMax = profile.context?.recall?.maxPageBytes ?? 16_384` 与当前对话实时 `remainingInputTokens` 计算：
   `hardCeiling = min(configuredMax, effectiveToolLimit, batchCapPerCall)`，
   `floorBytes = min(2_048, hardCeiling)`，
   `windowShare = floor(max(0, remainingInputTokens) * 3 / (4 * recallBatchCount))`，
   `effectiveRecallBudget = clamp(windowShare, floorBytes, hardCeiling)`。
   三种模式的完整序列化 JSON 回执均 MUST 在编码期硬满足 `serializedInnerJsonBytes(content) <= effectiveRecallBudget`，严禁再走二次截断或将整块 JSON 外置为 `p1.` 续读信封（`call.continuation` 恒为 `null`）；若在极紧预算下连空包、单条最小命中、Rung 4 最小骨架或单个完整 UTF-8 码点亦无法装入 `effectiveRecallBudget`，MUST 返回 `400 invalid-arguments { reason: "budget-too-small" }`（严禁超预算返回、进程 panic 或发出零推进游标/偏移）；
2. **单一未转义原始 UTF-8 字节坐标系**：对携带 `call.continuation` 的 `role: 'tool'` 消息，Search 与 Range 在零磁盘产物读的前提下从截断信封中解出未转义 `preview`（与底层产物共享精确 0-based UTF-8 偏移空间，Range 折叠截断 `p1.` 预览时仅做头折叠绝不伪造文件尾部）并报告真实 `totalBytes = continuation.bytes` 与 `artifactRef = continuation.p1`；MessageSlice 直接校验非符号链接与 SHA-256 后切片底层完整产物；对 `assistant.toolCalls` 参数，Range 读取内存 `CallMeta` 真实字节数（统一输出 `argumentsBytes`），MessageSlice(`callId`) 从 `call:<callRef>` 权威 `rawArguments`（内联或外置 `<sha256>.json` 验签）切片；
3. **Search 模式（`{ query, cursor?, limit? }`）**：`query` 须去空白非空且 `serializedInnerJsonBytes(query) <= 512`（越界报 `400 invalid-arguments { field: "query", reason: "invalid-query" }`），`limit` 缺省 `8` 上限 `20`；限定当前分支 `activeCompactionView` 中所有 `compact` 跨度的叶级 `u_<N>` 单元（不含未折叠的 `keep`/`RawTail`），执行消息/调用级反回声剥离（保留 `assistant` 非空正文，仅剔除 `name ∈ {'recall_context', 'read_artifact'}` 的调用与配对回执，四域全空才跳过整单元），采用四语言逐位等价的零正则、零标准库 Unicode 依赖纯码点表分词（ASCII 小写 + 显式脚本区间 + `_`/camelCase/数字拆词 + CJK `2-gram(1000) + unigram(350)`）与 64 位纯整数定点 4 域 BM25F（`user(30) > sig(22)［含字面 ID unitId/callId/callRef 与分词名 event/toolName］ > assistant(18)［含 event 正文］ > tool(10)［含 toolCalls[].arguments 与工具输出］`，先截断 `tfSat` 再 `max(1, (idf * tfSat * qWeight) // 1_000_000)` 并乘时效因子 `1000..1150`，排序键 `(score DESC, endMsgIndex DESC, unitId ASC)`，`"*"` 以 `score: 0` 按最新物理序全列）；返回 `{ mode: "search", status: "ok" | "no_matches" | "no_compacted_history", query, totalMatched, hits, hasMore, nextCursor? }`，每条命中携带 `unitId`、`summaryId`、`kind`（规范 4 值 `"user" | "tool_step" | "assistant" | "event"`）、`score`、`startMsgIndex`、`endMsgIndex`、`matchedFields`、`snippet`、`matchedMessages[{ messageIndex, role, name?, callId?, hitOffset }]` 与 `neighbors: { prev?, next? }`；`nextCursor` 采用 5 段格式 `rc1.<mac22>.<wmTag11>.<watermark_b36>.<rank_b36>`（128 位 SHA-256 前 16 字节 `mac22` + 64 位水位消息指纹 `wmTag11` + 规范无前导零小写 base36），翻页时将语料冻结于 `endMsgIndex <= watermarkMsgIndex` 以免疫并发后台压缩（格式/签名错报 `invalid-cursor`；水位不在当前分支 `compact` 跨度或 `wmTag11` 与当前分支水位消息不符［含 `rewind` 回退到水位前或新分支覆写重新压缩］统一报 `400 invalid-arguments { field: "cursor", reason: "stale-cursor" }`）；
4. **Range 模式（`{ startUnitId, endUnitId?, detail?, limit? }`）**：同时解析 `u_<N>`、`c_<N>` 与多代 `summaryRanges`（省略 `endUnitId` 等同 `startUnitId`；空/非字符串报 `400 invalid-arguments`，非空未知 ID 统一报 `404 recall-not-found`，物理倒序报 `400 invalid-arguments { reason: "inverted-unit-range" }`；尚未压缩时的合法活跃分支 `u_<N>` 亦返回 `in_active_context` 占位）；按升序打包至多 `min(limit ?? 8, 20)` 个叶单元，顶层统一返回 `{ mode: "range", detail: "compact" | "full", units, hasMore, nextStartUnitId?, remainingUnits }`（`remainingUnits` 恒存在含 `0`），交错的 `keep`/`RawTail` 活单元仅输出轻量 `{ unitId, kind, status: "in_active_context", startMsgIndex, endMsgIndex }`；已折叠单元全保真保留 `callId`/`callRef`/`isError`/`event`/`artifactRef`/`toolCalls[]`（`toolCalls[]` 统一含 `argumentsBytes`），默认 `detail: "compact"` 对 `> 1152 B` 工具输出/参数（`896/256`）与 `> 4224 B` 对话正文（`3072/1152`）按 UTF-8 码点边界做折叠并附精确 `resumeOffset`；首个单元超页预算时按 4 级阶梯（Rung 1 `512 B`［`384/128`］→ Rung 2 `128 B`［`96/32`］→ Rung 3 `0 B` 骨架 → Rung 4 单元内消息窗口 `unitPartial: true, omittedMessageRange: { startMsgIndex, endMsgIndex }` 及消息级 `omittedToolCallsCount`）收敛，保证每次调用严格前进 `>= 1` 单元；
5. **MessageSlice 模式（`{ messageIndex, callId?, offset?, limit? }`）**：校验目标非 `system` 消息位于当前分支（不存在报 `404 recall-not-found`），顶层统一返回 `{ mode: "message_slice", messageIndex, role, event?, name?, callId?, callRef?, isError?, artifactRef?, oversized?, offset, nextOffset, totalBytes, done, text }`；未传 `callId` 时切片消息正文（遇 `call.continuation` 透明验签读完整底层产物并附 `artifactRef`，`role: "event"` 附 `event`，`role: "tool"` 附 `name`/`callId`/`callRef` 与错误时 `isError: true`），传入 `callId` 时切片 `assistant` 消息匹配工具调用的权威 `rawArguments`（外置时附 `artifactRef`；对 `argumentsOversized: true` 仍校验 `offset <= totalBytes` 并返回 `oversized: true, offset, nextOffset: offset, totalBytes, text: "", done: true`；外置产物缺失或篡改统一报 `503 artifact-unavailable`），`offset > totalBytes` 报 `400 invalid-arguments`，共用二分 UTF-8 安全页编码器保证非 EOF `limit = 1..3` 至少推进 1 个完整 UTF-8 码点且整页 JSON `<= effectiveRecallBudget`（连 1 码点亦放不下时报 `400 invalid-arguments { reason: "budget-too-small" }`）。

#### Scenario: 三模态渐进定位、跨后台压缩翻页、无损切片与四级防爆窗阶梯全链路成立
- **WHEN** 已发生多轮选择性压缩（含交错 `keep` 单元、带 `isError: true` 并行工具步、`p1.` 外置大工具输出、外置 `> 64 KiB` 工具参数与中英文标识符）的对话中，模型依次执行：① `recall_context({ query: "死锁" })` 与单字 `"锁"` 搜索，并在后台提交新 `c_2` 后沿 `nextCursor` 翻第 2 页；② `recall_context({ startUnitId: "c_1" })` 跨越 `keep` 单元并翻页；③ 用 Search 返回的 `hitOffset` 与 Range 返回的 `resumeOffset` 调用 `recall_context({ messageIndex, offset })` 及 `recall_context({ messageIndex, callId, offset })`；④ 对含 60 并行工具调用的超宽单单元在紧预算下执行 Range 读取
- **THEN** 全程新增辅助 LLM 请求数严格为 `0`；① 四语言排序与得分逐位一致，并发后台压缩提交后 `nextCursor` 零 `404`、零重项零漏项；② Range 完整保留 `callId`/`callRef`/`isError`，`keep` 单元仅占轻量 `in_active_context` 占位，且回执严格 `<= effectiveRecallBudget`；③ MessageSlice 与 Search/Range 字节偏移逐字节对齐，透明无损还原 `p1.` 底层全文与外置参数且零派生临时文件；④ 超宽单单元经 Rung 4 优雅返回合法有界 JSON 并标明 `omittedMessageRange` 绝不卡死

### Requirement: 延迟发现名单属于宿主的 conversation 声明
工具的最终投递方式 `effectiveDelivery(tool, profile)` MUST 按唯一确定优先级解析：① 若 `Profile.deferredTools` 包含 `tool.name` -> `'deferred'`；② 否则若 `tool.delivery` 已声明 -> `tool.delivery`；③ 否则若所属动态组声明了 `group.delivery` -> `group.delivery`；④ 否则核心工具默认 `'eager'`，动态组工具取 `Profile.toolPool.dynamicDelivery ?? 'deferred'`。在 `tool-conversations@1.3.0` 中：
- 当对话配置 `toolPool.discovery: 'always'` 时，即使当前有效延迟池暂时为空（如异步 MCP 仍在后台连接），运行时 SHALL 从首轮起恒定挂载 `search_tools` 及常量 `<deferred_tools>` 指引（保持跨轮前缀字节恒定）；
- 当 `discovery` 为默认 `'auto'` 且当前有效延迟池（含本分支已准入的延迟工具，避免准入本身改写前缀）非空时，运行时 SHALL 同源挂载 `search_tools` 并在 Layer 4a 注入严格有界（总计 `<= 6144` UTF-8 字节）的 `<deferred_tools>` 目录：单条描述先折叠换行并截断至 `<= 256` UTF-8 字节再做 XML 转义；全量条目加尾部统一指引不超过 `6144` 字节时输出 `<deferred_tools mode="inline" total="N">` 清单（不含参数 Schema 与 `usagePrompt`），否则输出 `<deferred_tools mode="search" total="N">` 与按 ASCII 升序排列的 `Groups: ...` 计数行（分组行本身超限时按条目边界贪心截断并附 `... and M more`）；
- `sideband` / `probe` / `compaction` 等在 `toolsMode: 'disabled'` 时 SHALL 省略 `<deferred_tools>` 目录与指引（采样载荷与预算估算保持同源一致）；
- 此外，只要本对话存在活跃的后台任务，运行时 MUST 保持挂载内置 `background_task` 控制工具，即使原生产该后台任务的工具组此后被禁用或移除。

#### Scenario: Profile 无延迟工具交集时不挂载 search_tools
- **WHEN** `Profile` 使用默认 `discovery: 'auto'` 且未配置 `deferredTools`（或当前对话有效延迟交集为空）
- **THEN** 模型请求中不挂载 `search_tools` 工具及其提示词

#### Scenario: discovery='always' 在异步 deferred MCP 到达前后保持前缀恒定且活跃后台任务保活 background_task
- **WHEN** `Profile` 配置 `toolPool: { mode: 'dynamic', groups: ['mcp:*'], dynamicDelivery: 'deferred', discovery: 'always' }`，第 1 轮时后台 MCP 尚未就绪，第 2 轮前 `mcp:github` 异步注入；另有一后台任务运行期间其所属组被禁用
- **THEN** 第 1 轮与第 2 轮出站请求的 `tools` 数组与顶部 `system[0]` 完全逐字节一致（均含常量 `search_tools` 与常量 `<deferred_tools>`），`mcp:github` 进入有效延迟池可由 `search_tools` 发现；后台任务存活期间 `background_task` 仍保持挂载可观察与取消

#### Scenario: auto 目录过滤禁用组、截断超长单条描述并在超预算时退化为有界分组摘要
- **WHEN** 某延迟工具带 `8 KiB` 长描述或有效延迟池增长超过 `6144` UTF-8 字节，或某工具组随后被禁用，或发起 `toolsMode: 'disabled'` 旁路请求
- **THEN** 小目录中单条长描述被安全截断至 `<= 256` UTF-8 字节且仍保持 `mode="inline"`（不含 Schema 与 `usagePrompt`）；全量目录超过 `6144` 字节时退化为有界 `mode="search"` 分组计数且总字节 `<= 6144`（多组超限时附 `... and M more`）；禁用组立即从下一投影移除；`toolsMode: 'disabled'` 旁路省略 `<deferred_tools>`

### Requirement: 延迟工具搜索、确定性排序与显式准入分离
在 `tool-conversations@1.3.0` 中，内置 `search_tools` SHALL 严格限定在当前对话允许的有效延迟池（受对话 `toolPool` 与三层覆盖栈约束）之内，使用对主流 LLM Provider 兼容的平铺 `object` 参数 Schema（`additionalProperties: false`，不使用顶层 `oneOf`/`not`/布尔子 Schema），并在运行时原子校验两种互斥调用形态，无需触发宿主业务读授权回调：
- **发现形态 `search_tools({ query, group?, limit? })`**：`query` 必填非空去空白（支持 `"*"` 列出过滤后的有效延迟池），`group` 可选按精确组 ID 过滤，`limit` 为 `1..20` 整数（默认 `10`）。运行时 MUST 先以与 `search_skills` 共享的确定性纯排序函数（ASCII 大小写不敏感、按空白去重拆词；优先级：完整 ID 精确 > 短名精确 > 前缀 > 名称词命中数 > 元数据词命中数 > 规范 ID ASCII 升序；`"*"` 直接按规范 ID 升序）完成全量排序后再分页；回执统一为 `{ tools: [{ name, group, kind, description }], admitted: string[], totalMatched: number }`，其中 `description` 截断至 `<= 256` UTF-8 安全字节前缀（检索仍针对完整原始描述），`totalMatched` 为分页前总命中数。仅当 `query` **区分大小写精确命中完整规范名**，或（在无完整名命中时）**唯一区分大小写精确命中 MCP 短名**，才自动准入该唯一工具并将其置于返回页首位（即使存在大小写折叠平局且 `limit = 1`）；模糊/描述命中或跨组短名歧义 MUST 返回 `admitted: []` 且不挂载新 Schema；
- **显式批量准入形态 `search_tools({ names })`**：接受 `1..20` 个非空字符串精确规范名，按调用顺序去重保留首次出现并原子校验全部名称均位于当前有效延迟池内；任一名称不可用、存在未知字段或与 `query`/`group`/`limit` 混用均 MUST 整批失败报 `400 invalid-arguments` 且零部分准入；
- **Journal 准入推导与既有 1.x 卷兼容**：同一 `Conversation` 分支内的已准入延迟工具集合 MUST 纯粹由当前分支上已成功提交的 `search_tools` 调用按 **Journal 物理 `commitSeq`（同批按声明下标）顺序**从回执显式 `admitted` 列表推导（`admitted: []` 零准入；仅在兼容重放无 `admitted` 字段的历史 `v1.0.0`–`v1.2.0` TypeScript Journal 记录时回退读取既有 `discovery.candidates`）并与当前有效延迟集求交，杜绝重放与跨语言排序漂移；重复选择已准入工具在回执中再次报告 `admitted` 但不改变原首次准入顺序。在下一步 `BoundaryCommit` 冻结普通模型请求时，新准入延迟工具按该物理准入顺序追加至出站 `tools` 数组尾部并按 Layer 4b 同步注入其 `usagePrompt`，且仅作用于该对话后续请求，不影响父对话或兄弟对话的工具快照。

#### Scenario: 子对话调用 search_tools 不会发现父对话未授予的延迟工具
- **WHEN** 全局存在延迟工具 `D1`、`D2`，父对话锁止 `toolPool` 仅含 `D1`，子对话调用 `search_tools`
- **THEN** 搜索结果最多包含 `D1`，绝不暴露 `D2`

#### Scenario: 模糊搜索与跨组短名歧义仅发现不准入，精确名排序先于分页
- **WHEN** 延迟池中多个工具描述含关键词或两个组存在同名 MCP 短名，调用方执行描述词查询或 `limit = 1` 歧义短名查询；另在超出页长的匹配中查询按字母序排在末尾的精确 ID
- **THEN** 模糊与歧义查询返回排序后的 `tools`、`totalMatched` 与 `admitted: []` 且下一轮不挂载新 Schema；精确 ID 查询在分页前排在首位，返回完整 `totalMatched` 与请求页长

#### Scenario: 显式批量选择、单组限定精确搜索与冷重启均保首次准入序且非法批次原子失败
- **WHEN** 模型依次执行单组限定精确搜索、含重复项的有序 `search_tools({ names: [B, A, B] })`、含未知名的混合/非法批次，随后关闭服务并冷打开继续下一轮
- **THEN** 非法或含不可用名的批次报 `400 invalid-arguments` 且零部分准入；合法选择去重保序且冷重启后仍按首次物理准入顺序稳定排列于出站 `tools` 末尾并同步注入其 Layer 4b `usagePrompt`

### Requirement: 延迟工具原名派发与冻结身份恢复
延迟工具准入后，模型 MUST 以该业务工具的原始注册名直接发起调用（系统不提供通用代理转发工具），运行时校验该工具确实位于当前冻结请求的已准入集合内，按原定义执行参数校验、宿主调用、产物落盘与崩溃重放判定，且不携带 SDK 侧 `submitter` 身份断言字段。

#### Scenario: 未经搜索准入直接猜测调用延迟工具名被拦截
- **WHEN** 延迟工具 `hidden_audit` 尚未经 `search_tools` 准入，模型直接输出对 `hidden_audit` 的调用
- **THEN** 运行时判定其不在当前冻结准入集合中，零宿主执行并返回未授权工具错误回执

### Requirement: 按冻结请求预算披露技能目录并精确加载
对配置了允许技能集的 `Conversation` 主推理请求，SDK SHALL 基于当前轮次锁定的不可变内存 `HostSurfaceSnapshot.skills`、当前 `Profile.knowledge` 权限选择器（`effectiveAllowedSkillIds = liveCatalog ∩ profileAllowed`）与 `activeBinding.loadedSkills`（排除已固定在 Layer 3 的有效技能后形成 `onDemandEntries`，按 `id` 码点序排列）执行确定性非静默两阶段渐进披露（默认 `catalogBudgetTokens = 2048`，支持 `null` 不限）：
- 当 `onDemandEntries` 为空时，不注入 `<available_skills>` 且不挂载 `load_skill` 与 `search_skills`；
- 当 `disclosure === 'inline'`，或 `disclosure === 'auto'` 且内联目录估算 Token 未超过 `catalogBudgetTokens`（或为 `null`）时，在 Layer 3 注入完整 `<available_skills>` 目录并挂载 `load_skill({ id })`（不挂载 `search_skills`）；
- 当 `disclosure === 'search_only'`，或 `disclosure === 'auto'` 且超出 `catalogBudgetTokens` 时，SHALL NOT 静默截断条目，MUST 在 Layer 3 注入含 `total="N"` 与顶层 `/` 命名空间分组计数的明确 `<available_skills mode="search" total="N">` 摘要，并从首轮起同时恒定挂载 `search_skills({ query, prefix?, limit? })`（搜索范围为 `onDemandEntries`，`query` 必填非空去空白［允许 `"*"`］、`prefix` 禁非法路径、`limit` 默认 `16` 超 `50` 限幅至 `50`，与 `search_tools` 共享同一确定性全量排序规则后再分页并返回 `totalMatched` 与 `matches`）与 `load_skill({ id })`（出站 `tools` 前缀跨轮恒定、跨重启无状态）；
- 三语言统一 `load_skill` 参数为 `{ id: string }`，严格仅允许加载 **`id ∈ pinnedSurface.skills ∩ effectiveAllowedSkillIds(profile, pinnedSurface)`** 的技能（含幂等读取仍在允许集内的已固定技能；非法路径或非法 `SKILL_ID` 返回 `400 invalid-arguments`，不在允许集或已从内存目录移除返回 `404 skill-not-found` 且不泄漏其他技能存在性）；`sideband` 旁路无工具请求不额外注入技能搜索要求。

#### Scenario: 模型调用 load_skill 精确加载目录内技能并拒绝未授权路径猜测
- **WHEN** 内存目录含 `git-workflow` 与 `secret/ops`，当前对话允许 `['git-workflow']`，模型分别调用 `load_skill({ id: 'git-workflow' })`、`load_skill({ id: 'secret/ops' })` 与 `load_skill({ id: '../secret' })`；随后热更新撤回 `git-workflow` 权限并开启下一轮再次尝试加载
- **THEN** 首次调用 `git-workflow` 成功返回规范 JSON 技能正文，`secret/ops` 返回 `skill-not-found`，`../secret` 返回 `invalid-arguments`；撤权后下一轮即使 `git-workflow` 仍在内存目录中亦严格返回 `skill-not-found`

#### Scenario: 超预算大目录不静默截断，输出命名空间摘要并支持 prefix 搜索与精确加载
- **WHEN** Profile 通过 `allowedSkills: ['domain/*', 'component/*']` 从内存目录匹配 35 张技能卡且 `catalogBudgetTokens = 256`，模型先调用 `search_skills({ query: '*', prefix: 'domain/' })`，再调用 `load_skill({ id: 'domain/jvm' })` 与未授权 `load_skill({ id: 'other/hidden' })`
- **THEN** 首轮 Layer 3 输出含 `total="35"` 与 `domain/*`/`component/*` 计数的摘要且首轮已同时挂载 `search_skills` 与 `load_skill`；按前缀搜索仅返回 `domain/` 下未固定技能；加载 `domain/jvm` 成功，加载 `other/hidden` 返回 `skill-not-found`

### Requirement: 技能披露来源随实际消费传播
运行时 SHALL 严格区分 **Prefix 固定技能**（`activeBinding.loadedSkills` → Layer 3 系统提示词）与**运行中按需 `load_skill({ id })`**，确保动态加载技能 **0% 破坏既有历史 Prefix KV Cache**：
- 调用 `load_skill({ id })` SHALL NOT 修改 `activeBinding.loadedSkills`，SHALL NOT 变更 Layer 3 系统提示词，MUST 将技能正文（规范 JSON：`{ id, name, description, content, compatibility?, resources? }`，严禁包含宿主磁盘路径）直接作为当前工具调用的 `role: 'tool'` 尾部回执写入对话历史；
- `load_skill` 内联阈值 SHALL 取 **`skillInlineLimit = min(max(32_768, effectiveLimit), max(1_024, floor(393_216 / batchSize)))`**（单调用不低于 `SKILL_INLINE_RECEIPT_BYTES = 32 KiB`，并在大上下文模型上随 `effectiveLimit` 自动放宽）：序列化 JSON 回执的 `serializedInnerJsonBytes <= skillInlineLimit` 时一次完整内联返回（其 `call.evidence` 经 `storeEvidence` 持久化为合法 JSON 且不写入调度器 `schedule.content`）；超过 `skillInlineLimit` 时将**原始未二次 JSON 编码的技能 `body` UTF-8 字节**经 `addressDisplay` 持久化并挂接标准 `call.continuation`（`p1.<sha256>`），在严格满足 `serializedInnerJsonBytes <= effectiveLimit` 的预览 JSON 回执（最小预览预算 `min(512, floor(effectiveLimit / 4))`，三语言均支持按需收缩 `resources`/`description`/`name`）中返回 `{ id, name, description, compatibility?, resources?, truncated: true, artifactRef: p1, totalBytes, nextOffset: previewUtf8Bytes, preview, hint }`（`call.evidence` 仅存该合法 JSON 预览对象），模型按 `offset: nextOffset` 调用 `read_artifact` 即可逐字节无缝拼接出完整技能正文，不再硬报错 `skill-too-large`；
- 技能加载回执不向对话消息传染业务 `sources` 撤权标签，且可跨冷重启与历史查询确定性读取。

#### Scenario: 加载技能后正常参与后续采样与历史读取
- **WHEN** 模型调用 `load_skill({ id })` 加载允许范围内的技能说明
- **THEN** 技能正文持久记录在对应 `role: 'tool'` 回执中且 `activeBinding.loadedSkills` 不变，后续历史查询与上下文组装均可确定性读取

#### Scenario: 深度对话中途调用 load_skill 保持 System Prompt 逐字节恒定并支持 20 KiB 一次内联与 48 KiB 产物分页
- **WHEN** 已进行多轮推理且开启 `toolScheduling` 的对话分别在 32K 模型（`effectiveLimit = 13,107` B、`skillInlineLimit = 32 KiB`）调用 20 KiB 与 48 KiB 技能，并在 200K 模型（`effectiveLimit = 80,000` B、`skillInlineLimit = 80,000` B）调用 48 KiB 与 120 KiB 技能
- **THEN** 每次调用后下一次出站请求的 `system[0]` 与 `activeBinding.loadedSkills` 与调用前逐字节完全一致（Prefix KV Cache 0% 失效）；32K 模型下 20 KiB 完整内联、48 KiB 自动落盘 `p1.<sha256>` 返回 `<= 13,107` B 预览；200K 模型下 48 KiB 完整内联、120 KiB 自动落盘 `p1.<sha256>` 返回 `<= 80,000` B 预览，通过 `read_artifact` 从 `nextOffset` 续读拼接后均与原技能正文逐字节一致且零 `corrupt-session`

### Requirement: 技能系统调用归属、停止恢复及保留工具名

技能系统调用 SHALL 通过冻结请求明确标为 SDK 提供的操作，并绑定原 session、分支路径及 head、conversation、turn、requestRef 和稳定调用身份。按已接纳的 ToolCall 计数，包括失败和未执行项。在原工具批内依原序保存配对、收齐后才可继续。兄弟 conversation 的命中、分叉之后的事实、其他会话的标识不可寻址；关停前已提交证据可在显式恢复时完成同一调用的剩余配对。停止/到期优先，关闭只留检查点，迟到结果不能提交成功；冷开、重绑、轮询、只读查询不得触发执行或重扫外部目录。

`search_skills`、`load_skill` SHALL 全局保留给 SDK。新登记、装配或热更新须拒绝普通本机工具或带来源前缀后使用任何一个保留名的 MCP 工具，即使目标 `Profile` 未配置任何技能。失败热更新或重绑不发布部分新注册面。新系统身份必须来自受信冻结事实，不能从 tool name、schema 相似性或模型参数猜测。系统调用的派发事实已登记但结果未提交时，恢复按原身份收束中断/结果未知，不自动重做搜索或加载；已提交证据可补尚缺的配对。

#### Scenario: 已提交命中后外部目录变更或进程关闭

- **WHEN** 技能证据已落盘，配对前进程关闭，原外部目录被删除，另一分支或 child 已成功加载同名 ID
- **THEN** 冷开零采样零工具，显式恢复只按原身份和本会话已落盘的不可变证据/产物记录续配对，不借用其他命中、不访问外部目录。若取消决定已提交或期限已到则先收尾，迟到元数据或正文不能成为成功

#### Scenario: 宿主尝试注册与技能系统工具同名的业务工具

- **WHEN** 宿主在装配期或热更新期尝试注册名为 `search_skills` 或 `load_skill` 的业务工具或 MCP 工具
- **THEN** 无论部署是否启用技能发现都在任何新请求之前以 `400 reserved-tool-name` 拒绝冲突，且既有注册面完好无损

### Requirement: 跨对话交接附件沿原生产者续读
当接收方 `Conversation` 消费了同会话对话树交接过来的 `p1.` `artifactRef` 并调用 `read_artifact({ artifactRef, offset, limit })` 时，运行时 SHALL 通过交接记录定位最初真实原生产者 `callRef`，直接按接收方当前模型的动态 `effectiveLimit` 安全 JSON 页与 UTF-8 码点边界读取不可变产物字节（原业务工具绝不重复执行），不再附加宿主业务 `sources` 读门复核；若持久交接记录与底层原产物校验不一致则按 `corrupt-session` 拒绝。

#### Scenario: 原生产子对话已关闭后父对话仍能按交接引用完整分页读完产物
- **WHEN** `ephemeral` 子对话产出超过其动态输出上限的 `p1.<sha256>` 产物引用交接给父对话后进入 `'closed'`，父对话调用 `read_artifact`
- **THEN** 父对话按原不可变产物字节稳定读完全部内容且子对话原工具零重跑

### Requirement: 多模态图片输入与工具回执的内容寻址落盘
SDK SHALL 在用户消息输入与领域工具模型投影（`toModelParts` / `to_model_parts`）中支持受检多模态 `image` 内容块：
- 输入图片块 MUST 严格采用唯一规范形态 `{ type: "image", mediaType, data }`（仅允许 `type`、`mediaType`、`data` 三个键，仅允许 `image/png`、`image/jpeg`、`image/webp`、`image/gif` 四种 MIME 类型；显式拒绝 `data:` URI 前缀、`http(s)://` 外链、`media_type` 别名或 `source`/`url` 嵌套字段），在接纳或落盘前严格校验 RFC 4648 标准 Base64、文件头魔数、像素尺寸（涵盖 PNG `IHDR`、GIF、JPEG `SOF` 及 WebP `VP8X`/`VP8L`/`VP8 `，宽或高为 `0` 的非法尺寸一律拒绝）与非空字节数上限（单张 `1 B ..= 20 MiB`），任何不合规载荷均以 `invalid-image`（400）拒绝；
- `toModelParts` / `to_model_parts` 返回的 `text` 文本块 MUST 与普通 `toModel` 投影一样受单次回执字符上限有界截断约束，严禁绕过有界模型投影直接向模型上下文注入无界长文本；
- 原始二进制字节超过 `8192`（8 KiB）的图片 MUST 先通过临时文件写入、`fsync` 与原子重命名持久化至 `<session>.artifacts/<sha256>.bin`，随后才在 `SessionJournal` 消息记录中保存 `{ type: "image", mediaType, bytes, artifactRef }`（及解析出的 `width`/`height`）内容寻址引用；`<= 8192` 字节的图片可内联保存规范化 Base64 与 `sha256`；
- 上下文窗口预算核算器（`estimateInputTokens`）MUST 按 `512x512` 图像瓦片规则（未知尺寸采用保守固定上界）估算视觉输入 Token，严禁将 Base64 编码字节长度直接折算为百万级文本 Token。

#### Scenario: 超过 8 KiB 的工具截图自动落盘内容寻址产物并保持日志紧凑
- **WHEN** 声明了多模态投影的截图工具返回一张 `32 KiB` 的合法 PNG 图片
- **THEN** 原始 PNG 二进制被原子保存至 `<session>.artifacts/<sha256>.bin`，持久消息记录仅携带 `artifactRef` 引用而非内联 Base64，且后续发往视觉模型的请求完整还原该图片

### Requirement: 实时对话上下文窗口预算快照读取
SDK SHALL 在三语言 `Session` 与 `ConversationHandle` 的只读 `context` / `contextBudget` 接口上统一暴露当前对话基于生效绑定（`activeBinding`）、八层系统前缀、激活工具 Schema 与有效历史投影（`CompactionView + RawTail`）计算的实时窗口预算快照（至少包含 `contextTokens`、`headroomTokens`、`reservedOutputTokens`、`availableInputBudget`、`estimatedInputTokens`、`remainingInputTokens` 与占用比例 `ratio`），且读取保持零副作用。

#### Scenario: 切换模型或追加消息后实时查询对话剩余窗口预算
- **WHEN** 对话完成一轮交互后宿主调用 `conversation.context()` 读取预算视图
- **THEN** 返回结构准确给出当前模型的总窗口、预留输出、估算已用输入 Token 与剩余可用预算，且不追加任何日志记录

### Requirement: 全领域工具实时有界进度上报
SDK SHALL 向所有领域工具（无论是否配置 `background`）的执行上下文注入 `reportProgress` 回调，将每次上报的有界摘要（截断至 512 字符）实时扇出至 `watch` 流的 `tool_progress` 事件而不写入持久日志。

#### Scenario: 普通非后台领域工具实时推送多阶段执行进度
- **WHEN** 一个未声明 `background` 的标准领域工具在执行期间连续调用 `ctx.reportProgress('阶段 1/2')` 与 `ctx.reportProgress('阶段 2/2')`
- **THEN** 订阅该对话的 `watch` 流按序实时收到两条 `tool_progress` 事件，且 `SessionJournal` 不因进度通知产生额外落盘记录

### Requirement: 可选对话级任务黑板（TaskBoard）与第 7 层增量投影及即时更新守卫
SDK SHALL 在 `Profile` 上支持三档渐进式的可选任务黑板配置 `taskBoard?: boolean | TaskBoardOptions`（省略或 `false` 时零工具 Schema、零提示词注入、零持久开销；`taskBoard: true` 默认启用 `{ visibility: 'tree', staleStepsReminder: 4, requireCleanOnSettle: true, maxItems: 24 }`），并在 `CreateSessionOptions` 与 `CreateConversationOptions` 支持可选初始任务列表 `initialTasks`：
- 开启后，运行时 SHALL 同源挂载运行于第 1 车道 `ImmediateControl`（零 `ConcurrentPool` 槽位占用、允许与普通业务工具同批并行调用）的内置工具 `task_board`（支持 `action: 'update'` 单写原子更新本对话 `conv:<conversationId>:board` 记录并递增 `rev`、计算 `activeHeadline`，以及 `action: 'read'` 读取自身或经拓扑可见性授权的其他对话黑板）及第 4a 层指引；
- `conv:<conversationId>:board` MUST 通过 `SessionJournal` 单写持久化（每项状态属于 `pending | in_progress | done | blocked | skipped`），使 `timeline.rewind` 分支回滚与 `recover` 崩溃恢复自动还原对应历史节点的精确黑板状态；
- 为严格保护远端 Prefix KV Cache，黑板动态内容 SHALL NOT 写入第 1–5 层 `system` 提示词前缀，而 MUST 仅在 `BoundaryCommit` 第 7 层尾部增量区按需注入：① 当存在 `in_progress` 项且连续执行 `>= staleStepsReminder` 步工具未更新黑板时附带极短 `<task_board_notice reason="stale"/>` 提醒（已更新则零字节注入）；② 当 `CompactionView` 覆盖折叠了最后一次 `task_board` 调用所在单元后自动补投一次当前权威黑板快照；
- `Session` 与 `ConversationHandle` SHALL 提供零副作用同步只读方法 `taskBoard()` 返回当前对话黑板快照。

#### Scenario: 开启任务黑板后保持前缀缓存恒定并在跨压缩与过期步数时自动轻推恢复
- **WHEN** 对话配置 `taskBoard: true`，模型在工具批次中伴随调用 `task_board` 登记 3 项任务并将第 1 项标为 `in_progress`，随后执行区间压缩折叠了该步并连续调用 4 步业务工具未更新黑板
- **THEN** 全程 `system` 与 `tools` 前缀逐字节不变，压缩后的下一步第 7 层自动还原完整黑板状态，第 4 步后第 7 层附带 `stale` 轻推提醒，且 `timeline.rewind` 可将黑板精确回滚至早期修订版

### Requirement: 保护 KV Cache 的 Layer 7 尾部增量工具变动通知与在途竞态收口
当对话的有效可用工具集合（`activeDomainTools ∪ deferredPool`）相比当前分支**最近一个结果已持久提交的 `purpose: 'turn'` 请求所保存的 `announcedToolPool`**发生新增或减少时，运行时 SHALL 在下一次 `purpose: 'turn'` 请求上下文末尾自动附加严格有界（UTF-8 `<= 2048` 字节，仅在条目边界截断并附 `... and N more`）的 `<tool_changes>` 通知标签：
- **仅通知名称或工具组级别的增减**：`announcedToolPool` 与组级/单工具级输出、ASCII 码点升序、XML 转义维持既有契约不变；当挂载 `search_tools` 时四语言统一附加分离发现与选择的新同源引导句；
- **统一 `layer7Notices` 与 KV Cache / Extended Thinking 保护**：`FrozenRequest` 统一承载有序 `layer7Notices`（固定序 `[task_board_notice, tool_changes_notice]`，以单条瞬态 `role: 'event'` 表达），`computeContextBudget` 与 `providerRequest` 共用单一投影函数；`<tool_changes>` SHALL NOT 写入顶部 `role: 'system'` / `system[0]`，SHALL NOT 污染持久历史 `rawMessages()`，`sideband` 永不携带 `layer7Notices`；三语言协议适配层 MUST 通过循环自尾向前剥离全部属于 `LAYER7_NOTICE_NAMES` 的连续瞬态 `role: 'event'` 消息，在安放 Breakpoint #3 与评估 Extended Thinking 签名约束之后再按原序折叠至末尾 `user` 文本块；
- **持久观测基准、合并与提交 ACK**及**三处派发前原子复核与冻结请求指纹校验**维持既有契约不变。

#### Scenario: 双 Layer 7 通知同现不破坏 Anthropic 缓存与 Thinking，且重启后仍精确感知停机期 MCP 增减
- **WHEN** 启用 `TaskBoard` 与 `anthropic-messages` Extended Thinking 的对话完成第 1 轮后停机，重启前移除了 `mcp:legacy`、新增含 20 个工具的 `mcp:github` 组，重启冷开后发起第 2 轮（同时触发 `task_board_notice` 与 `tool_changes_notice`，首试模拟 502 失败，重试成功）
- **THEN** 两次尝试均由循环剥离全部两条尾部瞬态 `role: 'event'` 通知并按序折叠至 Breakpoint #3 之后，Extended Thinking 保持开启且 `system[0]` 未变，`<tool_changes>` 仅含组名增减不含 20 个工具描述；重试持久提交后基准推进，第 3 轮不再重复附加 `<tool_changes>`

#### Scenario: HITL 待审批期间禁用 MCP 或变更工具 Schema，随后批准（含崩溃恢复后批准）均被派发前复核拦截
- **WHEN** 需要人工审批的 `mcp_github_delete_branch` 进入 `pending`，用例 A 在批准前（含一次进程重启 `recover` 后）以 `scope: 'memory'` 禁用 `mcp:github`；用例 B 通过 `updateSurface` 更改了 `mcp_github_delete_branch` 的参数 Schema 导致 `toolFingerprint` 变化，随后批准审批单
- **THEN** 用例 A 零宿主执行并写入 `status: 'not-executed'`、`code: 'tool-disabled'` 回执；用例 B 零宿主执行并写入 `status: 'not-executed'`、`code: 'tool-changed'` 回执

### Requirement: 按引用批量读取工具事实（toolFactsByRefs）

`Session`、`ConversationHandle` 与只读 `SessionInspector` SHALL 提供正交的批量工具事实查询入口 `toolFactsByRefs(callRefs, options?)`（Python/Rust 为 `tool_facts_by_refs`），并与 `toolFacts` 共享同一 `ToolFact` 结构，用于与 `messagesPage` 及 `WatchStream` 解耦配合按需获取关联的工具调用事实：
- **输入与上限**：`callRefs` 接受最多 **`256`** 个非空字符串 `callRef`（空数组返回 `{ items: [], missing: [], commitSeq }`；超过 `256` 项或含非法元素报 `400 invalid-arguments`）；支持可选 `branchId`（缺省当前活动分支，不存在报 `404 branch-not-found`）、可选 `includeValues`（默认 `false`）与可选 **`includeArguments`**（默认 `false`；`Session` 与 `SessionInspector` 的 `toolFacts` 同样支持该可选开关且默认 `false`，Rust 通过非破坏性 `tool_facts_with_options` 提供）；
- **确定性去重、分支隔离与作用域边界**：按调用方传入顺序稳定去重；仅对目标 `call:<callRef>` 执行 O(k) 分支感知按需查找（冻结分支按 `visible(timeline, branchId).seqs` 在历史版本与二级索引中解析），SHALL NOT 扫描全表 `call:*`；在 `ConversationHandle` 上调用时额外限定 `call.conversationId === this.conversationId`；在目标分支存在且位于作用域内的调用按顺序返回于 `items`，不存在、已在目标分支被 `rewind` 回退或越出对话作用域的引用按顺序归入 `missing`，返回 `{ items, missing, commitSeq }`；
- **默认元数据轻量返回（零 `artifacts/` 磁盘读取）**：`includeValues` 与 `includeArguments` 均为默认 `false` 时，每条 `items` 仅返回三语言统一的工具调用结构化元数据（`callRef`、`callId?`、`conversationId`、`turnId`、`requestId`、`name`、`status`、`dispatchStarted` 及可选 `interactionId`/`error`/`effectUncertain`/`evidenceBytes`/`artifactRef`/`continuation`/`argumentsBytes`/`argumentsArtifactRef`/`argumentsOversized`/`preparedArtifactRef`/`schedule`），**零 `artifacts/` 磁盘读取**；
- **按需水合参数与产物错误统一**：
  - 仅当显式传入 `includeValues: true` 时按需加载 `value`，若外部证据产物文件缺失、为符号链接、SHA-256 失配或 JSON 损坏，三语言统一返回 **`503 artifact-unavailable`**；
  - 仅当显式传入 **`includeArguments: true`** 时按需填充 `rawArguments`（原始参数字符串：内联直接返回，外置 `> 64 KiB` 则经非符号链接校验 + 整文件 SHA-256 验签后还原；若 `argumentsOversized === true` 则省略 `rawArguments`）与 `prepared`（非 `null` 时返回，外置同样执行非符号链接 + SHA-256 验签还原）；若外置参数或 `prepared` 产物文件缺失、为符号链接、SHA-256 失配或 JSON 损坏，三语言统一返回 **`503 artifact-unavailable`**。

#### Scenario: 批量按引用查询跳过大产物读取并精确区分可见项与回退缺失项
- **WHEN** 会话主分支有已提交调用 `c1`（带 64 KiB 磁盘证据）与 `c2`，子对话有调用 `c3`，历史回退分支曾有已回退调用 `c_rewound`；宿主在主对话 `ConversationHandle` 调用 `toolFactsByRefs(['c2', 'c1', 'c2', 'c3', 'c_rewound', 'c_unknown'])`
- **THEN** 返回 `items` 按顺序包含 `['c2', 'c1']`（默认不含大体积 `value`/`rawArguments` 且零 `artifacts/` 读取），`missing` 按顺序包含 `['c3', 'c_rewound', 'c_unknown']`；若在 `Session` 上显式指定旧冻结 `branchId` 查询 `['c_rewound']` 则在 `items` 中返回 `c_rewound`（无论有无 `index/` 均一致）；若篡改 `c1` 外部产物文件后调用 `includeValues: true` 则明确报 `503 artifact-unavailable`

#### Scenario: 批量按引用查询默认零磁盘产物读取，开启 includeArguments 安全还原内联与外置参数并校验篡改
- **WHEN** 会话主分支有调用 `c_small`（内联 `rawArguments` 与 `prepared`）、`c_big_args`（`> 64 KiB` 外置参数产物 `argsRef`）与 `c_oversized`（`> 1 MiB` `argumentsOversized: true`）；宿主分别以默认选项和 `includeArguments: true` 调用 `toolFactsByRefs(['c_small', 'c_big_args', 'c_oversized'])`
- **THEN** 默认调用零 `artifacts/` 磁盘读即返回 `callId`、`argumentsBytes`、`argumentsArtifactRef`、`argumentsOversized` 与 `schedule` 元数据（不含 `rawArguments`/`prepared`）；`includeArguments: true` 返回 `c_small` 与 `c_big_args` 的完整 `rawArguments`（及非空 `prepared`）并省略 `c_oversized.rawArguments`；若篡改 `argsRef` 磁盘文件后再调用 `includeArguments: true`，三语言统一报 `503 artifact-unavailable`
