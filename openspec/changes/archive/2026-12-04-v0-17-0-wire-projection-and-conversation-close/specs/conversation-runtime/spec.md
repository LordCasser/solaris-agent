## MODIFIED Requirements

### Requirement: 统一的 Session 与 ConversationRegistry 核心实体
SDK SHALL 以 `Session` 作为单数据卷持久事务与共享资源边界，并通过会话内的 `ConversationRegistry` 统一管理根对话及全量动态派生的 `Conversation` 实例，SHALL NOT 将会话能力拆分为互斥的 `generation`、`workflow`、`interactive` 或 `loop` 固定通道类型。

每个 `Conversation` SHALL 拥有稳定唯一的 `conversationId`、正交持久记录 `conversation:<conversationId>`、生命周期状态 `'idle' | 'active' | 'paused' | 'closed'` 以及显式驻留策略 `retention: 'persistent' | 'ephemeral'`：
- `retention: 'persistent'` 的对话在单轮推理完成后 SHALL 转入 `'idle'` 并完整保留上下文，支持后续宿主输入或跨对话消息再次激活；
- `retention: 'ephemeral'` 的对话在交付最终轮次输出、失败或被取消后 SHALL 自动推进至终态 `'closed'`、在同一原子提交中取消该对话全部 `status === 'queued'` 的 `pending-directive` 与 `conv:<cid>:inbox:*` 并清空 `stagedBackfills`（同步清空内存指令队列，避免永久毒化 `isPointReady()` / `rewind`）、立即释放父级活跃子对话并发槽位、同步清理该对话名下全部后台任务（含 `detached`），且若其当时为 `foregroundConversationId` MUST 在同一原子提交中将 `foregroundConversationId` 重置为 `session:meta.rootConversationId`，其已提交历史与产物仍可供只读观测。

`Session` SHALL 维护 **根对话存活不变量** 与前台焦点契约：
- 三语言 `createSession` MUST 在 `session:meta` 持久化 `rootConversationId`（缺省为 `'main'`；读取预 `0.17.0` 既有 v6 会话卷时按 `meta.rootConversationId ?? 'main'` 兼容，三语言严禁硬编码字面量 `'main'` 作为业务比较目标，以保留未来切换根对话的演进边界）；只要 `Session` 存在，当前 `rootConversationId` MUST 指向一个存活（非 `'closed'`）对话——`createSession` MUST 拒绝使用 `retention: 'ephemeral'` 的 Profile 创建根对话（返回 `400 invalid-input`、`details: { field: 'profile', reason: 'root-must-be-persistent' }`）；
- `Session` 在三语言统一通过 `conversations.close(conversationId)` 与 `ConversationHandle.close()` 提供**幂等收敛式子树关闭**能力（统一返回关闭后的根目标 `ConversationRecord`）：调用前校验会话已打开且 `ensureCompatible()` 通过；若目标为当前 `session:meta.rootConversationId`（含 TS `cancel({ closeConversation: true })`）MUST 以 `409 cannot-close-root`（`details: { conversationId }`）拒绝（结束会话实例请调用 `session.close()`）；对任意非根目标，在登记引用计数内存关闭屏障（`closingConversations`；阻止并发 `submit`/`directive`/`resume`/`spawn`/`create`/`drain`/`compact`/`setForeground`/`reparent`［含源与新父］/`send`［`409 target-closed`］/`postEvent`［`409 target-closed`］/`rewind`［`409 rewind-busy`］/`rebind`［`409 session-busy`］、令 `whenIdle` 等待屏障清零且使 `SidebandCommit.recordSyntheticExchange` 跳过处于屏障或已关闭的目标，支持重叠并发 `close()` 互不提前撤防）后，先对整棵子树（`allSubtreeIds`，含已关闭中间节点，早于已关闭快路径返回）收敛中止并静默全部活跃 driver 与 compaction，再单次原子提交结算全部未决 HITL、排队指令、排队信箱、运行中 turn/call、未配对 `assistant(toolCalls)` 与 `purpose ∈ {'turn', 'compaction', 'recall'}` 的孤儿 `pending` `attempt:*`（三语言按各自记录或伴生 `request:<ref>` 定位，TS 同步结清 `compaction`/`recall` `sideband:*`，不触碰合法并发只读 `sideband`/`probe` 尝试），清空 `stagedBackfills`、将所有非关闭子树节点永久置为 `'closed'` 并在前台受影响时重置 `foregroundConversationId` 为 `session:meta.rootConversationId`（有业务结算时记录时间线安全点；纯空闲关闭不新建冗余时间线截点，宿主仍可在既有安全点回退），随后同步触发已结 HITL 清理与状态变更通知并取消安全地停止全子树所有后台任务（含 `detached`）；全路径在途/游离写回（`completeTurn`/`failTurn`［同时核验 `turn.status === 'running'`］/`commitCallTerminal`/approval monitor/`commitBatchReceipts` 等）均 MUST 守卫不得复活或覆写已 `'closed'` 对话；
- 常规 `conversation_cancel` 与默认级联 `cancel()` 在三语言统一保持不关闭 `persistent` 目标与后代（仅 `ephemeral` 按其保留策略自动关闭）；
- `Session` 维护指向当前默认交互焦点的持久字段 `foregroundConversationId`（初始指向 `rootConversationId`），并提供 `setForeground(conversationId)` 原语；当目标不存在、正处于关闭屏障中或已处于 `'closed'` 状态时，`setForeground` SHALL 拒绝切换并返回结构化错误且不产生持久写入。

#### Scenario: 同一 Session 内组合长驻前台对话与一次性子对话
- **WHEN** 宿主创建根 `Conversation`（`retention: 'persistent'`），并在运行中派生 `retention: 'ephemeral'` 的结构化分析子对话
- **THEN** 子对话完成交付后自动进入 `'closed'`、清理其 detached 后台任务且历史可读，根对话完成本轮回复后回到 `'idle'` 并继续接受下一轮输入

#### Scenario: 动态切换前台焦点拒绝已关闭对话
- **WHEN** 宿主对处于 `'idle'` 或 `'active'` 的子对话调用 `setForeground` 后再对已 `'closed'` 的对话调用 `setForeground`
- **THEN** 第一次切换原子落盘并更新 `foregroundConversationId`，第二次调用返回结构化状态错误且 `foregroundConversationId` 保持第一次切换后的值

#### Scenario: 收敛式子树关闭原子收口全子树并拒绝关闭根对话
- **WHEN** 宿主尝试调用 `session.conversations.close(rootId)`；另在根对话下存在设为前台的 `persistent` 子对话 `P`（含运行中轮次、挂起 HITL、未配对工具调用、`detached` 后台任务以及经已关闭 `ephemeral` 中间节点挂接的活跃 `persistent` 孙对话 `G`），随后调用 `session.conversations.close('P')`
- **THEN** 关闭根对话被 `409 cannot-close-root` 拒绝且零副作用；关闭 `P` 原子收敛关闭 `P` 与 `G`、结清全部 HITL/turn/call/`pending` attempt/未配对工具、停止全部含 `detached` 后台任务、将 `foregroundConversationId` 回退至 `rootConversationId`、立即释放 `maxActiveChildren` 槽位，且关闭后对 `P`/`G` 的并发 `submit`/`send` 均被拒绝且只读 `conversation_ask` 仍可用

### Requirement: 纯粹的跨 Conversation 结构与协作合法性守卫
SDK SHALL NOT 执行宿主业务主体身份鉴权（`Principal`）、三态授权回调（`authorize`）或数据血缘撤权过滤（`sources`）；宿主业务权限由宿主应用在调用 SDK 前或业务工具执行体内自行裁决。SDK MUST 强制维护以下跨 `Conversation` 结构与协作合法性不变量：
1. **中性工具池边界（`toolPool`）**：每个 `Conversation` 在 `SESSION_SCHEMA_VERSION = 6` 下持久化其工具池配置 `toolPool`（判别联合：`{ mode: 'locked', tools }` 或 `{ mode: 'dynamic', allowedTools?, allowedGroups? }`，默认 `'locked'`）。是否锁止或允许随 `HostSurface` 动态刷新由业务按 `Profile` 或宿主创建接口决定；当模型经 `conversation_spawn` 委派派生子对话时，子对话的工具池边界 MUST 基于父对话池边界（不含内存覆盖与临时收窄）严格单调不扩张（`locked` 父不可派生 `dynamic` 子；`dynamic` 子对话必须物化 `allowedTools` 与规范前缀交集 `allowedGroups`）；任何 `reparent` 操作均 SHALL NOT 将 `'locked'` 转为 `'dynamic'` 或扩张工具池。
2. **代数深度双重边界**：每个 `Conversation` 同时受全局 `maxDepth` 与自父节点单调递减的 `remainingDepth` 约束；任一余量为 `0` 时禁止继续派生子对话。
3. **瞬时活跃子对话上限（`maxActiveChildren`）**：父对话直接派生的未 `'closed'` 子对话数量 SHALL NOT 超过 `maxActiveChildren`；子对话一旦进入 `'closed'` SHALL 立即释放该槽位，允许父对话在后续波次继续派生新子对话；宿主 API 报 `409 max-active-children` 时仅返回纯结构化配额详情，不泄露模型内置工具名。
4. **严格后代取消与关闭边界**：`conversation_cancel` 与 `conversation_close` 仅允许严格祖先对话对后代节点发起，并在单写锁内原子校验严格后代关系；尝试操作自身、祖先、兄弟或无关分支对话时 SHALL 拒绝并返回结构化错误 `not-descendant`。
5. **动态重挂载四项原子预检（`reparent`）**：调用 `reparent(conversationId, newParentId)` 时，运行时 MUST 在同一原子事务内验证：① 目标非根且目标与 `newParentId` 均未 `'closed'`；② `newParentId` 不等于目标自身且不是目标的后代（保持有根树无环）；③ 目标子树最大相对高度叠加到 `newParentId` 后不越过 `maxDepth` 且不突破原出生 `remainingDepth`；④ 若目标未 `'closed'`，`newParentId` 当前活跃子对话数未满 `maxActiveChildren`。任一条件不满足时 SHALL 整体拒绝且零状态变更。

#### Scenario: 子对话关闭后立即释放活跃并发配额
- **WHEN** 父对话配置 `maxActiveChildren = 2`，先后派生子对话 C1、C2 且 C1 完成任务转入 `'closed'`
- **THEN** 父对话随即调用 `conversation_spawn` 派生 C3 成功获准，不被已关闭的 C1 阻塞

#### Scenario: 动态重挂载阻断环路与越权取消
- **WHEN** 树结构为 `Root -> A -> B`，尝试执行 `reparent('A', 'B')` 或由 `B` 对 `A` 调用 `conversation_cancel` 或 `conversation_close`
- **THEN** `reparent` 因环路预检失败被原子拒绝，`conversation_cancel` 与 `conversation_close` 均返回 `not-descendant` 错误，树拓扑、各对话 `toolPool` 与 `A` 的运行状态保持不变
