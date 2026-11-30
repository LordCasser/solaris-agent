# sideband-and-collaboration Specification

共同 Schema：`sideband-and-collaboration@0.1.0`。整体版本对应关系与兼容性规则见[根 README](../../../README.md#版本与兼容性)。

## Purpose

定义 `Conversation` 级非侵入旁路采样原语 `sideband`（含 KV Prefix 缓存一致保证）、受控写回端口 `SidebandCommit` 与 `stagedBackfills`、成对合成工具记录模型以及只读探针 `probe`。

## Requirements

### Requirement: Conversation 级非侵入 sideband 旁路采样原语与缓存命中保证
SDK SHALL 在 `Conversation` 实体上提供 `sideband(spec)` 底层非侵入旁路采样原语（SHALL NOT 定义为脱离具体对话上下文的 `Session` 级全局操作）。每次 `conversation.sideband` 调用 MUST 严格按以下三阶段执行且不阻塞目标 `Conversation` 正在推进的主推理流或工具执行：
1. **无锁闭合边界快照（`captureSnapshot`）**：在目标对话当前活跃分支最近一个完整闭合边界 `snapshotSeq` 处截取只读上下文快照（绝不包含半截未配对的 `tool_calls`），并按序叠加该对话尚未刷入主历史的 `stagedBackfills` 记录；
2. **保持前缀缓存一致的隔离采样（`isolatedSample`）**：在独立请求通道尾部追加本次 `directivePrompt` 发起单次模型请求，MUST 原样携带目标对话当前冻结的系统提示词前缀与完整 `lockedTools` 工具定义列表并显式声明 `tool_choice: 'none'`（禁止通过清空 `tools` 数组来禁用工具，以保障远端 Prefix KV Cache 100% 命中）；若声明 `outputSchema`，运行时 MUST 对返回内容执行结构化 Schema 校验；该次采样计入会话累计 Token 统计，但豁免扣减目标对话的前台单轮软步数配额（`maxTurnSteps` / `maxTurnModelCalls`）；
3. **可配置串行受控提交（`onComplete`）**：采样校验成功后在会话单写串行边界调用 `onComplete(output, commit: SidebandCommit)`。

#### Scenario: 目标对话正在执行慢工具时并发发起 sideband 保持前缀字节一致且不打断主流程
- **WHEN** 对话 `C` 正在执行耗时业务工具且已拥有多轮闭合历史，此时调用 `C.sideband({ directivePrompt, outputSchema })`
- **THEN** `sideband` 截取最近闭合边界前缀、原样携带 `C` 的 `lockedTools` 与 `tool_choice: 'none'` 完成独立结构化采样，期间 `C` 的在途工具与主轮计数器零受扰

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
所有 `Conversation` 历史中的 `role: 'user'` 消息 SHALL 严格且唯一表示外部宿主提交的用户输入；SDK 内部产生的跨对话异步通信与旁路留痕（包括 `conversation_consulted` 与 `conversation_inbox_delivery`）SHALL NOT 伪装为 `role: 'user'` 消息，而 MUST 持久化为携带 `synthetic: true` 元数据标记的成对 `assistant(tool_calls) + role: 'tool'` 消息记录：
- 在向强制要求带 `tool_calls` 的历史 `assistant` 消息具备推理字段的模型发送线协议载荷时，协议适配层 MUST 为所有 `synthetic: true` 的 `assistant` 消息自动序列化空字符串 `reasoning_content: ""`；
- 配额统计层 MUST 识别 `synthetic: true` 标记，不扣减当前对话的单轮 `maxTurnToolCalls` 配额。

#### Scenario: 包含合成跨对话投递记录的历史发往思维链模型零协议报错
- **WHEN** 绑定思维链推理模型的对话在 `BoundaryCommit` 吸收了一条 `conversation_inbox_delivery` 合成记录并进入下一步采样
- **THEN** 出站线协议载荷中该合成 `assistant` 消息合法携带 `tool_calls`、`reasoning_content: ""` 及紧随其后的配对 `role: 'tool'` 消息，且 `role: 'user'` 仅包含宿主真实输入

### Requirement: 只读上下文探针 probe 便捷原语
SDK SHALL 基于 `conversation.sideband` 内置提供零副作用便捷方法 `conversation.probe({ prompt, outputSchema? })`：其内部固定采用不调用任何 `SidebandCommit` 写方法的只读 `onComplete` 策略，允许宿主在不污染目标 `Conversation` 历史、不唤醒空闲对话、不打断活跃推理的前提下提取结构化状态评估或摘要。

#### Scenario: 对空闲对话执行 probe 后历史消息数与生命周期状态保持不变
- **WHEN** 宿主对处于 `'idle'` 且拥有 10 条历史消息的对话调用 `probe` 提取 JSON 进度快照
- **THEN** 调用返回符合 `outputSchema` 的结构化对象，而该对话生命周期仍为 `'idle'` 且持久历史消息数仍精确为 10 条
