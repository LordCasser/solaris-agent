## MODIFIED Requirements

### Requirement: 纯粹的跨 Conversation 结构与协作合法性守卫
SDK SHALL NOT 执行宿主业务主体身份鉴权（`Principal`）、三态授权回调（`authorize`）或数据血缘撤权过滤（`sources`）；宿主业务权限由宿主应用在调用 SDK 前或业务工具执行体内自行裁决。SDK MUST 强制维护以下跨 `Conversation` 结构与协作合法性不变量：
1. **中性工具池边界（`toolPool`）**：每个 `Conversation` 在 `SESSION_SCHEMA_VERSION = 6` 下持久化其工具池配置 `toolPool`（判别联合：`{ mode: 'locked', tools }` 或 `{ mode: 'dynamic', allowedTools?, allowedGroups? }`，默认 `'locked'`）。是否锁止或允许随 `HostSurface` 动态刷新由业务按 `Profile` 或宿主创建接口决定；当模型经 `conversation_spawn` 委派派生子对话时，子对话的工具池边界 MUST 基于父对话池边界（不含内存覆盖与临时收窄）严格单调不扩张（`locked` 父不可派生 `dynamic` 子；`dynamic` 子对话必须物化 `allowedTools` 与规范前缀交集 `allowedGroups`）；任何 `reparent` 操作均 SHALL NOT 将 `'locked'` 转为 `'dynamic'` 或扩张工具池。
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

### Requirement: 对话级自定义隔离元数据（Conversation Metadata）与工具上下文只读透传
宿主侧编程接口 `CreateSessionOptions`（根对话）与 `CreateConversationOptions`（派生对话）SHALL 支持可选结构化 JSON 对象 `metadata`（上限 `16 KiB`；非对象或超限输入以 `400 invalid-input` 拒绝；该字段严格属宿主权威控制面，严禁向模型工具入参开放写入）：
- 该 `metadata` MUST 原样持久化于对应 `conv:<conversationId>` 记录并在对话视图中可读；当模型通过 `conversation_spawn` 派生子对话时，若宿主在 `AgentServerOptions` 配置了统一派生解析钩子 `resolveSpawn`（`v0.9.0` 已彻底移除 `resolveSpawnMetadata`，不保留兼容别名），运行时 SHALL 依据其返回的 `SpawnResolution.metadata` 绑定子对话元数据（省略时默认只读继承父对话绑定的宿主 `metadata`，返回 `null` 时显式清空）；
- 每次在该对话上调度执行领域工具、评估动态工具审批策略（`ApprovalEvaluationContext`）、执行结构化交付校验（`TurnValidationContext`）或执行轮次结算门控（`TurnSettleContext`）时，运行时 MUST 在对应上下文对象上只读暴露该对话绑定的 `conversationMetadata`，使宿主回调可据此隔离工作目录、沙盒或租户上下文而无需在 SDK 内置领域概念。

#### Scenario: 为子对话绑定工作树隔离元数据并在领域工具上下文读取
- **WHEN** 宿主以 `metadata: { worktree: '/tmp/wt-1', branch: 'feat/x' }` 创建子对话 `C1` 并在 `C1` 内触发领域工具执行
- **THEN** `C1` 的持久化对话记录包含该 `metadata`，且领域工具收到的 `ToolContext.conversationMetadata` 精确等于 `{ worktree: '/tmp/wt-1', branch: 'feat/x' }`

#### Scenario: 为子对话绑定工作树隔离元数据并在工具及审批与完成门控上下文一致读取
- **WHEN** 宿主配置 `resolveSpawn` 为每个派生子对话返回 `{ metadata: { worktree: '/tmp/wt-child-1' } }`，子对话触发动态 `approvalPolicy`、领域工具执行、`CompletionPolicy.validate` 及 `onBeforeSettle`
- **THEN** 子对话持久化记录保存 `{ worktree: '/tmp/wt-child-1' }`，且 `ApprovalEvaluationContext`、`ToolContext`、`TurnValidationContext` 与 `TurnSettleContext` 中读取到的 `conversationMetadata` 均精确等于该对象

## ADDED Requirements

### Requirement: 对话出生固定技能与指令预设的对称入口、单一事实源与轮次技能快照锁定
SDK SHALL 在根对话创建（`createSession`）、宿主创建子对话（`conversations.create`）与模型委派派生（`conversation_spawn` + `resolveSpawn`）三个对话出生入口对称支持初始化规范化 `ActiveBinding` 字段 `loadedSkills` 与 `instructionPreset`：
- `activeBinding.loadedSkills` SHALL 为当前对话 Layer 3 系统提示词固定技能的**唯一事实源**（出生时按入口规则完成初始化，不再在渲染期隐式强行拼接 `profile.knowledge.defaultSkills`），通过 `Directive({ type: 'skills', skills })` 可精确替换该列表（传入 `[]` 显式清空全部固定技能）；
- `activeBinding.instructionPreset` SHALL 持久化指令预设键名，且三语言 MUST 停止在对话出生时将 `profile.instructions` 拷贝固化进 `activeBinding.instructions`；轮次装配时实时从 `profile.instructionPresets[instructionPreset]` 或 `profile.instructions` 解析 Layer 2 指令（`Directive({ type: 'instructions', preset: null })` 统一清空预设回归 `profile.instructions`）；
- 三语言 `TurnDriver` MUST 在轮次接纳（Turn Start）与恢复待决交互时同步捕获并锁定会话级 `pinnedSkillSnapshot` 贯穿整轮，防止轮内 `updateSurface({ refreshOpenSessionSkills: true })` 改变本轮 Layer 3 破坏 Prefix KV Cache；同时 `load_skill` 等控制车道内置工具 SHALL NOT 写入 `call.schedule.content` 8 KiB 调度缓存，确保开启 `toolScheduling` 时 `<= 32 KiB` 内联技能回执绝不触发 `503 corrupt-session`。

#### Scenario: 出生显式传空 skills 清空默认技能、热更预设文案立即生效且轮内刷新技能不破坏在途轮次 KV Cache
- **WHEN** `Profile` 声明 `defaultSkills: ['core/base']`、`allowedSkills: ['core/*', 'domain/*']` 与 `instructionPresets: { strict: 'v1 strict' }`，并启用 `toolScheduling`；宿主以 `skills: []`、`instructionPreset: 'strict'` 创建会话 S1，在 S1 第 1 轮工具执行中途调用 `updateSurface({ profiles: [strict='v2 strict'], skills: updatedSkills, refreshOpenSessionSkills: true })`，并让模型加载 20 KiB 技能
- **THEN** S1 第 1 轮全程保持 `v1 strict` 与原 `pinnedSkillSnapshot`（Layer 3 逐字节不变）且 20 KiB `load_skill` 回执在开启 `toolScheduling` 下完整落盘零损坏；第 2 轮自动采用 `'v2 strict'` 与刷新后的技能快照且零实现漂移
