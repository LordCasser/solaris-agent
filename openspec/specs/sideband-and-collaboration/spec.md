# sideband-and-collaboration Specification

共同 Schema：`sideband-and-collaboration@1.0.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.zh-CN.md#版本与兼容性)。

## Purpose

定义 `Conversation` 级非侵入旁路采样原语 `sideband`（含 KV Prefix 缓存一致保证）、受控写回端口 `SidebandCommit`（`recordEvent` 与 `stagedEvents` 原生 `role: "event"` 系统事件模型）以及只读探针 `probe`。

## Requirements

### Requirement: Conversation 级非侵入 sideband 旁路采样原语与缓存命中保证
SDK SHALL 在 `Conversation` 实体上提供 `sideband(spec)` 底层非侵入旁路采样原语（SHALL NOT 定义为脱离具体对话上下文的 `Session` 级全局操作）。每次 `conversation.sideband` 调用 MUST 严格按以下三阶段执行、保持严格单次模型采样（零工具执行循环，永不携带 Layer 7 尾部通知）且不阻塞目标 `Conversation` 正在推进的主推理流或工具执行：
1. **无锁闭合边界快照（`captureSnapshot`）**：在目标对话当前活跃分支最近一个完整闭合边界 `snapshotSeq` 处截取只读上下文快照（绝不包含半截未配对的 `tool_calls`），按序叠加该对话尚未刷入主历史的 `stagedEvents` 原生运行事件记录，并依据当前 `HostSurfaceSnapshot` 与三层会话覆盖栈解析目标对话此刻的有效激活工具列表；
2. **可配置双模式的隔离采样（`isolatedSample`）**：在独立请求通道尾部追加本次 `directivePrompt` 发起单次模型请求，支持通过可选字段 `toolsMode: 'inherit' | 'disabled'`（默认 `'inherit'`，同步开放至 `probe`、`SettleProbeOptions` 与压缩配置；`conversation_ask` 默认 `'inherit'`）选择工具透传形态；当调用未显式覆写 `model` 或 `effort` 而继承目标对话的持久化 `activeBinding` 时，三语言 MUST 统一经 `bindingFallback` 策略（`'fallback'` / `'strict'` / 自定义回调，与写边界完全一致）在内存中解析等效 `(model, effort, maxOutputTokens)`，并对继承的 `maxOutputTokens` 统一钳位至生效模型上限（`min(inherited, effectiveEntry.maxOutputTokens)`），严禁将因配置收窄而失效的 `effort` 透传至线协议网关（而当次调用显式传入非法 `model`/`effort`/`maxOutputTokens` 时仍严格报 `400`）：
   - **`toolsMode: 'inherit'`（默认，完全继承主会话前缀以复用 KV Cache）**：MUST 原样携带目标对话经三层覆盖栈解析后的系统提示词前缀与完整有效 `tools` 定义数组并显式声明 `tool_choice: 'none'`，在 Surface 未变更期间保障远端 Prefix KV Cache（Breakpoint #1/#2/#3）完整命中且零工具执行；
   - **`toolsMode: 'disabled'`（禁用工具透传，省 Token / 跨模型与网关兼容）**：MUST 彻底省略出站请求中的 `tools` 与 `tool_choice` 字段（预算核算亦不计入工具 Schema 开销）；当闭合历史中包含工具调用（`tool_calls` / `tool_use`）或工具回执（`role: 'tool'` / `tool_result`）消息时，MUST 在出站投影阶段将其确定性折叠为带标记的纯文本块，避免因省略 `tools` 而触发 Anthropic 或 OpenAI 网关返回 HTTP 400；
   - 若声明 `outputSchema`，运行时 MUST 对返回内容执行结构化 Schema 校验（JSON 解析或 Schema 校验失败在三语言统一报 **`400 invalid-output`**）；该次采样计入会话累计 Token 统计，但豁免扣减目标对话的前台单轮软步数配额（`maxTurnSteps` / `maxTurnModelCalls`），且绝不推进主对话 `<tool_changes>` 观测基准；
3. **先持久落盘采样结果、再调用受控提交（`onComplete`），且严防 `sideband:*` 永久滞留 `'running'`**：采样与 `outputSchema` 校验成功后，三语言运行时 MUST **先**在串行提交边界原子落盘 `request.result` 与 `attempt(status: 'succeeded')`（并推送 `usage` 观察事件），随后在会话 `commitMutex` **之外**调用单次封存的 `onComplete(output, commit: SidebandCommit)`（防止宿主在回调内调用 `updateSurface`/`setOverrides` 触发重入死锁）；若回调正常返回，于独立的会话单写串行边界原子持久化 `commit` 所收集的受控变更并将持久化 `sideband:<runId>`（如实现存在该记录）结算为终态 `'completed'`；若 `onComplete` 抛出异常，运行时 MUST 在 `catch` 中原子将 `sideband:<runId>` 结算为终态 `'failed'`（同时保持已落盘的 `request.result` 与 `attempt(status: 'succeeded')` 不变），确保零 `'running'` 残留、绝不永久毒化 `pointReady()` / `rewind` / `rebind`；回调返回或抛错后若代码持有逃逸的 `commit` 句柄继续调用任何写方法，三语言统一报 **`409 sideband-sealed`**。

#### Scenario: 目标对话正在执行慢工具时并发发起 sideband 保持前缀字节一致且不打断主流程
- **WHEN** 对话 `C` 正在执行耗时业务工具且已拥有多轮闭合历史（含可能经会话覆盖层禁用的工具组），此时以默认 `toolsMode: 'inherit'` 调用 `C.sideband({ directivePrompt, outputSchema })`
- **THEN** `sideband` 截取最近闭合边界前缀、原样携带与 `C` 当前三层覆盖一致的 `tools` 列表与 `tool_choice: 'none'` 完成独立结构化采样，期间 `C` 的在途工具与主轮计数器零受扰

#### Scenario: 配置 toolsMode='disabled' 且历史含工具调用时省略 tools 并安全折叠工具历史为纯文本
- **WHEN** 拥有多轮工具调用与回执历史的对话调用 `C.sideband({ directivePrompt, model: 'prov/small', toolsMode: 'disabled' })`
- **THEN** 出站模型请求不包含 `tools`、`tool_choice` 或裸 `tool_use`/`tool_result` 块（历史工具交互已确定性投影为纯文本摘要），预算估值不计入工具 Schema 开销，三协议均合法完成单次采样且不修改主对话历史

### Requirement: 可配置的 SidebandCommit 受控写回端口与暂存覆盖层
`conversation.sideband` 的 `onComplete(output, commit)` 回调 SHALL 接收受控事务接口 `SidebandCommit`，仅开放经过结构不变量校验的原子写回原语，禁止任意篡改已有历史节点（回调结束后句柄立即密封，后续调用报 `409 sideband-sealed`）：
1. `commit.recordEvent(spec)`（Python/Rust `commit.record_event(spec)`，彻底取代 `recordSyntheticExchange`）：接受原生事件描述符 `{ event, content, meta?, parts? }`，MUST 严格校验 `spec.event` 属于 9 类持久化规范事件白名单（拒绝未知名称、伪造 `createdAt`/未知键以及 3 类瞬态专属名 `compacted_context_anchor` / `task_board_notice` / `tool_changes_notice`，报 `400 invalid-input`）；三语言统一维护全局不变量 **`lifecycle === 'idle' => stagedEvents.length === 0`**：
   - 若目标对话已 `'closed'` 或正处于关闭屏障中，静默跳过（零孤儿写入）；
   - 若目标对话当前处于 `'idle'`，直接原子物化为一条持久化 `role: "event"` 消息追加至主历史（保持 `stagedEvents` 为空与 `pointReady` 完整）；
   - 若目标对话当前处于 `'active'` 或 `'paused'`，原子追加至该对话的持久 `stagedEvents` 队列，对后续 `sideband` 快照立即可见，并在目标下次 `BoundaryCommit` 或任何迁回 `'idle'` 的原子提交（`completeTurn`、`failTurn`、`cancel`、`recover`）中按序物化为主历史 `role: "event"` 消息并清空 `stagedEvents = []`（`ephemeral` 自动关闭与 `conversations.terminate()` 清空 `stagedEvents = []`；三语言 `pointReady()` 均核验 `stagedEvents.length === 0`）；
2. `commit.commitCompactionView(view)`：通过比较并交换（CAS）校验目标分支未改变且 `view.snapshotSeq` 严格大于当前已生效压缩视图的 `coveredThroughSeq` 时，原子持久化最新压缩视图，过期候选静默丢弃；
3. `commit.setConversationMeta(patch)`：原子更新对话级非历史元数据；
4. 不调用任何 `commit` 方法的纯只读透传返回。

#### Scenario: 同一活跃工具窗口内连续两次旁路留痕立即可见
- **WHEN** 目标对话在单步慢工具运行期间先后处理两次通过 `commit.recordEvent` 留痕的旁路咨询（另测在 `'active'`/`'paused'` 收到 `stagedEvents` 后回归 `'idle'`、对 `'idle'` 对话直接留痕、向 `recordEvent` 传入瞬态名 `task_board_notice` 或伪造 `createdAt`，以及在 `onComplete` 返回后继续调用逃逸 `commit` 句柄）
- **THEN** 活跃对话第二次 `sideband` 的 `captureSnapshot` 通过 `stagedEvents` 立即读取到第一次咨询的完整问答记录，到达下一步 `BoundaryCommit` 或回归 `'idle'` 时按序物化为独立 `role: "event"` 主历史消息且 `stagedEvents` 归空（不毒化 `pointReady`/`rewind`）；`'idle'` 对话直接物化入主历史；传入非法/瞬态事件名或伪造 `createdAt` 报 `400 invalid-input`；逃逸句柄三语言统一报 `409 sideband-sealed`

### Requirement: 严格保留外部 user 角色与成对合成工具记录模型
所有持久化于 `Conversation` 历史日志与中性 `ModelPayload.messages` 中的 `role: 'user'` 消息 SHALL 严格且唯一表示外部宿主提交的用户输入（含 `conversation_spawn(prompt)` 为新子对话开启首轮的任务入口）；SDK 内部产生的全部运行时事件 SHALL NOT 持久化为 `role: 'user'`，亦 SHALL NOT 再伪装为 `synthetic: true` 的成对 `assistant(tool_calls) + role: 'tool'` 消息，而 MUST 在 `SESSION_SCHEMA_VERSION = 7` 中统一采用一等公民消息角色 **`role: 'event'`**（字段 `{ index, role: 'event', event, content, meta?, parts?, turnId?, requestId?, createdAt }`，严禁携带 `synthetic`、`toolCalls`、`callId`、`callRef`、`name` 或 `isError`），并收口至封闭 12 类规范事件名（`RUNTIME_EVENT_KINDS`）：
- **9 类持久化运行事件**：`conversation_consulted`、`conversation_inbox_delivery`、`delegation_assigned`（`content` 为含 `{ delegationRef, fromConversationId, prompt, artifactRefs? }` 的确定性 JSON）、`delegation_settled`、`route_handoff`、`tool_scheduling_results`（三语言同步收口，彻底消除动态 `role: 'system'` + `role: 'user'` 注入）、`strict_mode_nudge`、`task_board_settle_reminder`、`completion_settle_feedback`；
- **3 类瞬态专属投影事件（仅存于中性 `ModelPayload.messages`，严禁落盘为 `msg:*`）**：`compacted_context_anchor`、`task_board_notice`（三语言统一 `<task_board_notice reason="stale" ...>`）与 `tool_changes_notice`（另 `tool_scheduling_results` 同时支持在途瞬态与迟到持久双形态）；
- **模型可见正文唯一性与线层解耦**：全部 12 类事件中模型推理所需的全部字段均 MUST 完整编码于 `content`（及 `parts`），`meta` 仅用于索引与审计；出站发送至模型网关时，全部三种内置协议适配器（`chat-completions`、`openai-responses`、`anthropic-messages`）MUST 依据 `model-catalog` 共同投影规则在线层先从尾部剥离 Layer 7 `role: 'event'`（`task_board_notice` / `tool_changes_notice`），再仅基于 `content` + 有效多模态 `parts` 将全部 `role: 'event'` 直接投影为结构化 `user` 上下文块（`compacted_context_anchor` 原文透传，其余封装为 `<runtime_event name="...">...</runtime_event>` 并保留有效多模态图片），零假工具调用、零合成调用 ID 配对状态机、零伪造 `reasoning_content: ""`；
- 配额统计层（`maxTurnToolCalls`）、闭合边界切分（`closedStepEnds`）与黑板步计数层天然处理 `role: 'event'`，无需任何 `synthetic` 特判。

#### Scenario: 包含合成跨对话投递记录的历史发往思维链模型零协议报错
- **WHEN** 绑定思维链推理模型的对话在 `BoundaryCommit` 吸收了 `conversation_inbox_delivery`、`delegation_assigned`、`delegation_settled`、`tool_scheduling_results` 或 `route_handoff` 原生事件并进入下一步采样（覆盖 `chat-completions`、`openai-responses` 与 `anthropic-messages` 三协议）
- **THEN** 持久化历史仅保存单条原生 `role: 'event'` 记录（无 `synthetic`、无假 `toolCalls`/`callId`，外部 `role: 'user'` 历史严格仅含宿主真实输入），而出站线协议载荷已将该事件 `content` 确定性投影为 `<runtime_event name="...">...</runtime_event>` `user` 上下文块，零未声明工具调用、零伪造推理字段、零协议报错

### Requirement: 只读上下文探针 probe 便捷原语
SDK SHALL 基于 `conversation.sideband` 内置提供零副作用便捷方法 `conversation.probe({ prompt, outputSchema?, model?, effort?, maxOutputTokens?, toolsMode? })`：其内部固定采用不调用任何 `SidebandCommit` 写方法的只读 `onComplete` 策略，并原样透传可选 `toolsMode`（默认 `'inherit'`，可配置 `'disabled'`），允许宿主在不污染目标 `Conversation` 历史、不唤醒空闲对话、不打断活跃推理的前提下提取结构化状态评估或摘要。

#### Scenario: 对空闲对话执行 probe 后历史消息数与生命周期状态保持不变
- **WHEN** 宿主对处于 `'idle'` 且拥有 10 条历史消息的对话分别以默认 `toolsMode: 'inherit'` 与显式 `toolsMode: 'disabled'` 调用 `probe` 提取 JSON 进度快照
- **THEN** 两次调用均返回符合 `outputSchema` 的结构化对象，前者携带主对话有效 `tools + tool_choice: 'none'`、后者省略 `tools`，且该对话生命周期仍为 `'idle'`、持久历史消息数仍精确为 10 条
