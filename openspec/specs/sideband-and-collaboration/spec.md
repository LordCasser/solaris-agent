# sideband-and-collaboration Specification

共同 Schema：`sideband-and-collaboration@0.4.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.md#版本与兼容性)。

## Purpose

定义 `Conversation` 级非侵入旁路采样原语 `sideband`（含 KV Prefix 缓存一致保证）、受控写回端口 `SidebandCommit` 与 `stagedBackfills`、成对合成工具记录模型以及只读探针 `probe`。

## Requirements

### Requirement: Conversation 级非侵入 sideband 旁路采样原语与缓存命中保证
SDK SHALL 在 `Conversation` 实体上提供 `sideband(spec)` 底层非侵入旁路采样原语（SHALL NOT 定义为脱离具体对话上下文的 `Session` 级全局操作）。每次 `conversation.sideband` 调用 MUST 严格按以下三阶段执行、保持严格单次模型采样（零工具执行循环，永不携带 Layer 7 尾部通知）且不阻塞目标 `Conversation` 正在推进的主推理流或工具执行：
1. **无锁闭合边界快照（`captureSnapshot`）**：在目标对话当前活跃分支最近一个完整闭合边界 `snapshotSeq` 处截取只读上下文快照（绝不包含半截未配对的 `tool_calls`），按序叠加该对话尚未刷入主历史的 `stagedBackfills` 记录，并依据当前 `HostSurfaceSnapshot` 与三层会话覆盖栈解析目标对话此刻的有效激活工具列表；
2. **可配置双模式的隔离采样（`isolatedSample`）**：在独立请求通道尾部追加本次 `directivePrompt` 发起单次模型请求，支持通过可选字段 `toolsMode: 'inherit' | 'disabled'`（默认 `'inherit'`，同步开放至 `probe`、`SettleProbeOptions` 与压缩配置；`conversation_ask` 默认 `'inherit'`）选择工具透传形态：
   - **`toolsMode: 'inherit'`（默认，完全继承主会话前缀以复用 KV Cache）**：MUST 原样携带目标对话经三层覆盖栈解析后的系统提示词前缀与完整有效 `tools` 定义数组并显式声明 `tool_choice: 'none'`，在 Surface 未变更期间保障远端 Prefix KV Cache（Breakpoint #1/#2/#3）完整命中且零工具执行；
   - **`toolsMode: 'disabled'`（禁用工具透传，省 Token / 跨模型与网关兼容）**：MUST 彻底省略出站请求中的 `tools` 与 `tool_choice` 字段（预算核算亦不计入工具 Schema 开销）；当闭合历史中包含工具调用（`tool_calls` / `tool_use`）或工具回执（`role: 'tool'` / `tool_result`）消息时，MUST 在出站投影阶段将其确定性折叠为带标记的纯文本块，避免因省略 `tools` 而触发 Anthropic 或 OpenAI 网关返回 HTTP 400；
   - 若声明 `outputSchema`，运行时 MUST 对返回内容执行结构化 Schema 校验；该次采样计入会话累计 Token 统计，但豁免扣减目标对话的前台单轮软步数配额（`maxTurnSteps` / `maxTurnModelCalls`），且绝不推进主对话 `<tool_changes>` 观测基准；
3. **可配置受控提交（`onComplete`）**：采样校验成功后在会话 `commitMutex` **之外**调用单次封存的 `onComplete(output, commit: SidebandCommit)`（防止宿主在回调内调用 `updateSurface` 或 `setOverrides` 触发重入死锁），回调返回后在会话单写串行边界原子持久化所收集的受控变更。

#### Scenario: 目标对话正在执行慢工具时并发发起 sideband 保持前缀字节一致且不打断主流程
- **WHEN** 对话 `C` 正在执行耗时业务工具且已拥有多轮闭合历史（含可能经会话覆盖层禁用的工具组），此时以默认 `toolsMode: 'inherit'` 调用 `C.sideband({ directivePrompt, outputSchema })`
- **THEN** `sideband` 截取最近闭合边界前缀、原样携带与 `C` 当前三层覆盖一致的 `tools` 列表与 `tool_choice: 'none'` 完成独立结构化采样，期间 `C` 的在途工具与主轮计数器零受扰

#### Scenario: 配置 toolsMode='disabled' 且历史含工具调用时省略 tools 并安全折叠工具历史为纯文本
- **WHEN** 拥有多轮工具调用与回执历史的对话调用 `C.sideband({ directivePrompt, model: 'prov/small', toolsMode: 'disabled' })`
- **THEN** 出站模型请求不包含 `tools`、`tool_choice` 或裸 `tool_use`/`tool_result` 块（历史工具交互已确定性投影为纯文本摘要），预算估值不计入工具 Schema 开销，三协议均合法完成单次采样且不修改主对话历史

### Requirement: 可配置的 SidebandCommit 受控写回端口与暂存覆盖层
`conversation.sideband` 的 `onComplete(output, commit)` 回调 SHALL 接收受控事务接口 `SidebandCommit`，仅开放经过结构不变量校验的原子写回原语，禁止任意篡改已有历史节点：
1. `commit.recordSyntheticExchange(exchange)`：将成对合成交互先原子追加至目标对话的持久 `stagedBackfills` 队列（若目标对话当前处于 `'idle'` 则可直接刷入主历史；若处于活跃执行中则对后续 `sideband` 快照立即可见，并在目标下次 `BoundaryCommit` 原子合入主分支）；
2. `commit.commitCompactionView(view)`：通过比较并交换（CAS）校验目标分支未改变且 `view.snapshotSeq` 严格大于当前已生效压缩视图的 `coveredThroughSeq` 时，原子持久化最新压缩视图，过期候选静默丢弃；
3. `commit.setConversationMeta(patch)`：原子更新对话级非历史元数据；
4. 不调用任何 `commit` 方法的纯只读透传返回。

#### Scenario: 同一活跃工具窗口内连续两次旁路留痕立即可见
- **WHEN** 目标对话在单步慢工具运行期间先后处理两次通过 `commit.recordSyntheticExchange` 留痕的旁路咨询
- **THEN** 第二次 `sideband` 的 `captureSnapshot` 通过 `stagedBackfills` 立即读取到第一次咨询的完整问答记录，且目标对话到达下一步 `BoundaryCommit` 时两条记录按序合入主历史

### Requirement: 严格保留外部 user 角色与成对合成工具记录模型
所有持久化于 `Conversation` 历史日志与中性 `ModelPayload.messages` 中的 `role: 'user'` 消息 SHALL 严格且唯一表示外部宿主提交的用户输入；SDK 内部产生的跨对话异步通信、旁路留痕、压缩锚点、路由交接、延迟调度回执与 Layer 7 通知（包括 `conversation_consulted`、`conversation_inbox_delivery`、`compacted_context_anchor`、`route_handoff`、`tool_scheduling_results`、`task_board_notice` 与 `tool_changes_notice`）SHALL NOT 持久化为 `role: 'user'` 消息，而 MUST 持久化为携带 `synthetic: true` 元数据标记的成对 `assistant(tool_calls) + role: 'tool'` 消息记录：
- **持久层与线层分离**：出站发送至模型网关时，全部三种内置协议适配器（`chat-completions`、`openai-responses`、`anthropic-messages`）MUST 依据 `model-catalog` 共同投影规则在线层剥离尾部 Layer 7 通知并将 `synthetic: true` 工具对投影为结构化 `user` 上下文块（`compacted_context_anchor` 原文透传，其余含 `route_handoff` 封装为 `<runtime_event name="...">...</runtime_event>` 并保留有效多模态图片），严禁向远端网关发出未声明的合成工具调用或伪造合成 `reasoning_content: ""`，而底层持久化日志与只读历史查询维持成对 `synthetic: true` 结构不变；
- 配额统计层 MUST 识别 `synthetic: true` 标记，不扣减当前对话的单轮 `maxTurnToolCalls` 配额。

#### Scenario: 包含合成跨对话投递记录的历史发往思维链模型零协议报错
- **WHEN** 绑定思维链推理模型的对话在 `BoundaryCommit` 吸收了一条 `conversation_inbox_delivery` 或 `route_handoff` 合成记录并进入下一步采样（覆盖 `chat-completions`、`openai-responses` 与 `anthropic-messages` 三协议）
- **THEN** 持久化历史仍保存带 `synthetic: true` 的成对 `assistant(tool_calls) + role: 'tool'` 记录（外部 `role: 'user'` 历史仅含宿主真实输入），而出站线协议载荷已将该合成交互确定性投影为 `<runtime_event name="...">...</runtime_event>` `user` 上下文块，不发出未声明合成工具调用或伪造推理字段，且零协议报错

### Requirement: 只读上下文探针 probe 便捷原语
SDK SHALL 基于 `conversation.sideband` 内置提供零副作用便捷方法 `conversation.probe({ prompt, outputSchema?, model?, effort?, maxOutputTokens?, toolsMode? })`：其内部固定采用不调用任何 `SidebandCommit` 写方法的只读 `onComplete` 策略，并原样透传可选 `toolsMode`（默认 `'inherit'`，可配置 `'disabled'`），允许宿主在不污染目标 `Conversation` 历史、不唤醒空闲对话、不打断活跃推理的前提下提取结构化状态评估或摘要。

#### Scenario: 对空闲对话执行 probe 后历史消息数与生命周期状态保持不变
- **WHEN** 宿主对处于 `'idle'` 且拥有 10 条历史消息的对话分别以默认 `toolsMode: 'inherit'` 与显式 `toolsMode: 'disabled'` 调用 `probe` 提取 JSON 进度快照
- **THEN** 两次调用均返回符合 `outputSchema` 的结构化对象，前者携带主对话有效 `tools + tool_choice: 'none'`、后者省略 `tools`，且该对话生命周期仍为 `'idle'`、持久历史消息数仍精确为 10 条
