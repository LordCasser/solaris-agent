## MODIFIED Requirements

### Requirement: 双层工具注册、激活快照与提示词同源装配
SDK SHALL 将全部工具统一归属单一工具抽象，明确划分为 SDK 内置系统级工具（`owner: 'system'`）与使用者注册的领域工具（`owner: 'registered'`），并在使用者注册工具上支持可选中性元数据 `kind`（默认 `'custom'`，MCP 工具为 `'mcp'`，匹配 `^[a-z][a-z0-9_.-]{0,63}$`）、`group`（核心工具恒为 `'default'`；动态组键匹配 `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$` 且禁止为 `'default'`）与 `delivery`（`'eager' | 'deferred'`），使 MCP 工具与其他宿主工具走同一执行与治理管线且便于按类型与分组枚举。

在上下文组装阶段，SDK SHALL 执行分层同源注入并维持确定性出站前缀序：
1. **Layer 4a（系统内置工具指引同源装配）**：每个内置工具（如 `submit_turn_output`、`read_artifact`、`search_tools`、`conversation_*` 等）的系统提示词片段 MUST 与该工具的能力挂载开关同源判定；当某项内置能力未启用时，其工具 Schema 与对应系统提示词片段 SHALL 同时缺席。
2. **Layer 4b（领域工具 `usagePrompt` 同源装配）**：宿主在注册 `ToolDefinition` 时可提供可选字符串 `usagePrompt`。运行时 MUST 仅对当前 `Conversation` 实际激活与已准入的领域工具按确定性顺序注入非空 `usagePrompt` 至 `system[0]`（Layer 4b）；未选中或尚未经 `search_tools` 准入的延迟工具，其 `usagePrompt` SHALL NOT 进入系统提示词。
3. **四段确定性出站 `tools` 排序**：出站请求 `tools` 数组 MUST 严格按 `[非延迟静态核心工具 (Profile.tools 声明序)] -> [内置系统工具 (固定常量序)] -> [eager 动态组工具 (按 (group, name) ASCII 码点序)] -> [已准入延迟工具 (严格按当前分支成功 search_tools 的 Journal 物理 commitSeq 顺序纯推导)]` 排列，保证跨重启与跨语言逐项一致。

#### Scenario: 禁用能力时零内置提示词泄漏且延迟工具准入后才注入 usagePrompt
- **WHEN** 对话配置 `completionPolicy.mode = 'open'`、禁用子对话派生，且 `kind: 'mcp'` 的延迟工具 B 附带 `usagePrompt`
- **THEN** 初始模型请求中既不包含 `submit_turn_output` 与 `conversation_spawn` 的 Schema/提示词，也不包含工具 B 的 `usagePrompt`；仅当工具 B 经 `search_tools` 准入后，后续请求按物理准入序将工具 B 追加至 `tools` 末尾并按 Layer 4b 稳定包含工具 B 的 `usagePrompt`

### Requirement: 纯粹的跨 Conversation 结构与协作合法性守卫
SDK SHALL NOT 执行宿主业务主体身份鉴权（`Principal`）、三态授权回调（`authorize`）或数据血缘撤权过滤（`sources`）；宿主业务权限由宿主应用在调用 SDK 前或业务工具执行体内自行裁决。SDK MUST 强制维护以下跨 `Conversation` 结构与协作合法性不变量：
1. **中性工具池边界（`toolPool`）**：每个 `Conversation` 在 `SESSION_SCHEMA_VERSION = 5` 下持久化其工具池配置 `toolPool`（判别联合：`{ mode: 'locked', tools }` 或 `{ mode: 'dynamic', allowedTools?, allowedGroups? }`，默认 `'locked'`）。是否锁止或允许随 `HostSurface` 动态刷新由业务按 `Profile` 或宿主创建接口决定；当模型经 `conversation_spawn` 委派派生子对话时，子对话的工具池边界 MUST 基于父对话池边界（不含内存覆盖与临时收窄）严格单调不扩张（`locked` 父不可派生 `dynamic` 子；`dynamic` 子对话必须物化 `allowedTools` 与规范前缀交集 `allowedGroups`）；任何 `reparent` 操作均 SHALL NOT 将 `'locked'` 转为 `'dynamic'` 或扩张工具池。
2. **代数深度双重边界**：每个 `Conversation` 同时受全局 `maxDepth` 与自父节点单调递减的 `remainingDepth` 约束；任一余量为 `0` 时禁止继续派生子对话。
3. **瞬时活跃子对话上限（`maxActiveChildren`）**：父对话直接派生的未 `'closed'` 子对话数量 SHALL NOT 超过 `maxActiveChildren`；子对话一旦进入 `'closed'` SHALL 立即释放该槽位，允许父对话在后续波次继续派生新子对话。
4. **严格后代取消边界**：`conversation_cancel` 仅允许祖先对话取消其严格后代节点；尝试取消自身、祖先、兄弟或无关分支对话时 SHALL 拒绝并返回结构化错误 `not-descendant`。
5. **动态重挂载四项原子预检（`reparent`）**：调用 `reparent(conversationId, newParentId)` 时，运行时 MUST 在同一原子事务内验证：① 目标非根且目标与 `newParentId` 均未 `'closed'`；② `newParentId` 不等于目标自身且不是目标的后代（保持有根树无环）；③ 目标子树最大相对高度叠加到 `newParentId` 后不越过 `maxDepth` 且不突破原出生 `remainingDepth`；④ 若目标未 `'closed'`，`newParentId` 当前活跃子对话数未满 `maxActiveChildren`。任一条件不满足时 SHALL 整体拒绝且零状态变更。

#### Scenario: 子对话关闭后立即释放活跃并发配额
- **WHEN** 父对话配置 `maxActiveChildren = 2`，先后派生子对话 C1、C2 且 C1 完成任务转入 `'closed'`
- **THEN** 父对话随即调用 `conversation_spawn` 派生 C3 成功获准，不被已关闭的 C1 阻塞

#### Scenario: 动态重挂载阻断环路与越权取消
- **WHEN** 树结构为 `Root -> A -> B`，尝试执行 `reparent('A', 'B')` 或由 `B` 对 `A` 调用 `conversation_cancel`
- **THEN** `reparent` 因环路预检失败被原子拒绝，`conversation_cancel` 返回 `not-descendant` 错误，树拓扑、各对话 `toolPool` 与 `A` 的运行状态保持不变
