## MODIFIED Requirements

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

### Requirement: 只读上下文探针 probe 便捷原语
SDK SHALL 基于 `conversation.sideband` 内置提供零副作用便捷方法 `conversation.probe({ prompt, outputSchema?, model?, effort?, maxOutputTokens?, toolsMode? })`：其内部固定采用不调用任何 `SidebandCommit` 写方法的只读 `onComplete` 策略，并原样透传可选 `toolsMode`（默认 `'inherit'`，可配置 `'disabled'`），允许宿主在不污染目标 `Conversation` 历史、不唤醒空闲对话、不打断活跃推理的前提下提取结构化状态评估或摘要。

#### Scenario: 对空闲对话执行 probe 后历史消息数与生命周期状态保持不变
- **WHEN** 宿主对处于 `'idle'` 且拥有 10 条历史消息的对话分别以默认 `toolsMode: 'inherit'` 与显式 `toolsMode: 'disabled'` 调用 `probe` 提取 JSON 进度快照
- **THEN** 两次调用均返回符合 `outputSchema` 的结构化对象，前者携带主对话有效 `tools + tool_choice: 'none'`、后者省略 `tools`，且该对话生命周期仍为 `'idle'`、持久历史消息数仍精确为 10 条
