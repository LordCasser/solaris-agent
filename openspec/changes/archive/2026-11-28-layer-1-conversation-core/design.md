# Layer 1 架构设计：Gall 定律演进总纲与 Conversation 核心底座

## 1. Gall 定律五层增量演进总蓝图

为确保复杂运行时架构绝不陷入“大爆炸重写导致全盘不可测”的工程陷阱，整套目标架构严格按 **Gall 定律** 拆分为五层单向无环、每层均可独立编译、测试与端到端运行的闭环切片：

1. **Layer 1（本变更：`conversation-core`）**：剥离业务 IAM/`sources` 与四类硬编码通道，建立 `Session` + `ConversationRegistry` + 声明式 `Profile`（`open | strict | collaborative` + `submit_turn_output`）+ 双层工具提示词同源装配 + 跨 `Conversation` 结构守卫 + 三维解耦配额。此时以确定性同步批次即可跑通单次结构化推理、多轮对话与多层级子对话编排。
2. **Layer 2（[scheduler-and-directives](../2026-11-28-layer-2-scheduler-and-directives/proposal.md)）**：在 Layer 1 干净的 `Conversation` 实体之上，将工具批次执行器原地升级为单一自动重叠五车道 `ToolScheduler`（业务工具零 Schema 污染 + 按需挂载后台控制）与 11 相位 `ReActLoop`（`BoundaryCommit` 唯一状态收敛漏斗），并将宿主控制面统一为 `Directive = Control × BehaviorSet` 三阶段幂等事务。
3. **Layer 3（[sideband-and-collaboration](../2026-11-28-layer-3-sideband-and-collaboration/proposal.md)）**：在 Layer 1–2 的对话边界与 `SuspendWait` 车道之上，引入 `Conversation` 级非侵入旁路采样原语 `conversation.sideband`，并升级 `conversation_ask`（双端留痕）、`conversation_send`（零丢弃唤醒 + 成对合成工具记录）与四源唤醒的 `conversation_observe(wait=true)`。
4. **Layer 4（[selective-unit-compaction](../2026-11-28-layer-4-selective-unit-compaction/proposal.md)）**：复用 Layer 3 的 `conversation.sideband`（`outputSchema` + `commitCompactionView`），将整段前缀压缩替换为基于闭合上下文单元 `ContextUnit`（`u_1..u_N`）与 `CompactionPlanSchema`（`keep / compact`）的选择性跨度压缩，实现异步与阻塞压缩的同构单飞协同。
5. **Layer 5（[hitl-interaction-channel](../2026-11-28-layer-5-hitl-interaction-channel/proposal.md)）**：复用 Layer 1 的同源提示词装配与 Layer 2 的 `SuspendWait` / `ConcurrentPool` 槽位释放机制，挂载传输无关的持久化待回复 HITL 队列 `session.interactions`，内置 `ask_user` 与 `tool_approval` 及有界超时默认降级策略。

## 2. Layer 1 关键跨语言设计决策

### 2.1 纯自洽 Agent 概念命名与正交键空间
- 运行时全部模块与公开类型严格使用自洽的 Agent 领域概念（`Session`、`ConversationRegistry`、`Conversation`、`Profile`、`CompletionPolicy`、`SessionJournal`），不引入任何操作系统底层术语作为组件名或状态名。
- 存储层废除根对话与子对话割裂的历史键名，统一采用正交命名空间：
  - `session:meta`：会话元数据、目录校验指纹与当前 `foregroundConversationId`；
  - `conversation:<cid>`：对话拓扑字段（`parentId`、`depth`、`remainingDepth`、`retention`、`lifecycle`、`activeBranchId`、`birthTools`、`profileKey`）；
  - `conv:<cid>:msg:<seq>`：不可变历史消息节点；
  - `conv:<cid>:branch:<branchId>`：分支头指针与安全点元数据；
  - `call:<callRef>` 与 `artifact:<sha256>`：工具执行事实与大载荷内容寻址存储。

### 2.2 `Profile` 三模式完成门控与 KV Cache 零破坏纠偏
- 原 `generation`（无工具单轮或 JSON 抽取）自然表达为 `tools: []` 搭配 `completionPolicy.mode: 'open'` 或 `'strict'`；
- 原 `workflow` 调查子任务自然表达为 `retention: 'ephemeral'` 子对话搭配 `completionPolicy.mode: 'strict'`；
- 原 `interactive` 主对话自然表达为 `retention: 'persistent'` 对话搭配 `completionPolicy.mode: 'open'` 或 `'collaborative'`；
- 当 `mode: 'strict'` 时，SDK 自动挂载内置工具 `submit_turn_output`（参数 Schema 由 `outputSchema` 驱动）：
  1. 若模型未调用 `submit_turn_output` 便停止输出工具调用，运行时向历史追加引导回执并在剩余单轮预算内继续采样；
  2. 若模型调用 `submit_turn_output` 但未通过 Schema 校验或宿主 `validate(candidate, ctx)` 返回 `{ accepted: false, feedback }`，运行时直接将该次工具调用记录为 `isError: true` 的标准 `role: 'tool'` 错误回执（内含 `feedback`），绝不擦除已生成的 `assistant` 消息，从而在后续重采中 100% 命中前序 Prefix KV Cache。

### 2.3 权责清晰的安全边界：剥离业务 IAM，严守 `Conversation` 结构合法性
- SDK 完全移除 `Principal`、`submitter`、`authorize` 回调与 `sources` 血缘数组；任何已打开 `Session` 的宿主调用直接读取确定的已提交快照，无需传入鉴权主体。
- SDK 接管全部多 `Conversation` 结构与协作守卫：
  1. **拓扑与重挂载四不变量**：`reparent(conversationId, newParentId)` 原子校验目标与新父均非 `closed`、新父不等于自身且非自身的后代（防环）、子树最大深度叠加后不越过 `maxDepth` 且不突破单调 `remainingDepth`、以及若目标当前处于 `'active'` 则新父活跃子对话数未满 `maxActiveChildren`。
  2. **瞬时活跃并发配额**：`maxActiveChildren` 仅统计当前处于非 `'closed'` 活跃/挂起生命周期的直接子对话；`ephemeral` 子对话收敛关闭后立即释放槽位，支持长程编排对话分波次派生任意数量的子任务而绝不误触历史累计死锁。
  3. **后代取消隔离与出生工具集冻结**：任意 `Conversation` 仅允许取消其严格后代节点（越权返回结构化错误 `not-descendant`）；子对话创建时按 `parent.birthTools ∩ childProfile.tools` 计算并持久冻结 `birthTools`，后续任何父级配置重绑或动态重挂载均不可突破该出生工具集上限。

### 2.4 双层工具提示词同源装配（Layer 4a / Layer 4b）
- 上下文请求组装在系统提示词层严格分离：
  - **Layer 4a（内置运行时工具能力指引）**：每个内置工具的说明片段与其能力启用条件绑定在同一装配判定点（如 `completionPolicy.mode !== 'open'` 才挂载 `submit_turn_output` 及其提示词；`delegation` 允许派生或通信时才挂载对应 `conversation_*` 提示词）。能力关闭时零残留提示词噪音。
  - **Layer 4b（业务领域工具 `usagePrompt`）**：允许宿主在 `ToolDefinition` 上声明可选 `usagePrompt`；仅当工具实际处于当前对话激活的 `activeBinding.tools` 集合（已通过延迟发现准入）时，才按确定性注册顺序注入其 `usagePrompt`。

### 2.5 三维配额正交解耦
- **单轮软预算（按轮自动归零）**：`maxTurnSteps`、`maxTurnModelCalls`、`maxTurnToolCalls`、`turnDurationMs` 仅约束单次从 `Idle` 进入 `Active` 直至本轮收敛的自主推理跨度；每次回到 `Idle` 后计数器清零，彻底消除长驻对话因多轮累积耗尽配额的问题。
- **单步看门狗**：`streamIdleTimeoutMs`（流式分片静默超时）与 `toolExecutionTimeoutMs`（单个工具调用超时）独立看护底层 I/O 活性。
- **会话累计水位**：可选 `maxSessionTokens` 达到阈值时使受影响对话转入可恢复的 `Paused(quota_paused)` 状态，宿主调用 `updateLimits` 上调额度并 `resume` 即可无损续跑。
