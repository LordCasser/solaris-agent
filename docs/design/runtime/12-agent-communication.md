# 12. 跨对话协同、合成工具回插与依赖等待图

> **架构状态说明**：本章定义同一 `Session` 工作区内各 `Conversation` 之间的受控协同机制——包括跨对话快照咨询（`conversation_ask`）、四态可靠消息投递（`conversation_send`）、**成对合成工具记录回插规范（Paired Synthetic Tool Exchanges）**，以及零采样等待（`conversation_observe(wait=true)`）的全源唤醒与动态依赖等待图（`DependencyWaitGraph`）防死锁机制。

## 12.1 为什么跨对话交互必须回插为“成对合成工具记录”

在早期设计中，跨对话通信在上下文表示上存在两项根本性缺陷：

1. **`ask` 被问端无留痕导致“上下文失忆”**：对话 `A` 向对话 `B` 发起旁路咨询后，答案仅返回给 `A`，`B` 自身的上下文中没有任何记录。后续当 `A` 或用户依据 `B` 刚才给出的结论继续向 `B` 下达指令时，`B` 完全不知道自己曾给出过该答复，导致多对话推理前后割裂。
2. **`send` 伪装为 `role: 'user'` 导致“指令角色混淆”与“压缩堆积膨胀”**：早期实现将内部 `send` 来信拼装为 `role: 'user'` 消息注入目标对话。一方面，模型会将 `role: 'user'` 识别为最高优先级的外部人类指令，容易被平级或子对话发来的线索覆盖原有职责目标；另一方面，传统压缩逻辑为防止丢失用户诉求而永久保留所有 `role: 'user'` 原文，高频跨对话通信会导致上下文窗口被陈旧内部来信塞满而无法压缩。

### 统一建模：成对合成工具记录（`synthetic: true`）

为此，架构确立严格的消息角色边界：**`role: 'user'` 仅用于承载经宿主接口提交的真实外部业务输入**；一切跨对话协同事件（本对话回答了外部 `ask` 咨询，或本对话从收件箱接收了其他对话发来的 `send` 消息）在目标对话历史中统一表示为带 `synthetic: true` 标记的**合成助手工具调用 + 配对工具回执**：

```json
[
  {
    "role": "assistant",
    "content": "",
    "reasoning_content": "",
    "synthetic": true,
    "tool_calls": [
      {
        "id": "syn_call_01",
        "type": "function",
        "function": {
          "name": "conversation_consulted",
          "arguments": "{\"fromConversationId\":\"c_main\",\"question\":\"慢查询集中在哪些分片？\"}"
        }
      }
    ]
  },
  {
    "role": "tool",
    "tool_call_id": "syn_call_01",
    "synthetic": true,
    "content": "{\"answer\":\"集中在 shard_03 与 shard_07，平均锁等待超过 12 秒。\"}"
  }
]
```

这一统一表示同时满足四项核心架构要求：

- **严格满足工具配对不变量**：每条 `tool_call_id` 均紧跟唯一配对的 `role: 'tool'` 回执，不引入任何协议特例；
- **天然融入选择性区间压缩与召回**：在 `ContextManager` 中构成标准闭合单元 `ToolStepUnit`，后续历史增长时可被平滑归纳进 `compact` 摘要段，并支持通过引用标识按需 `recall_context` 精读；
- **豁免扣减单轮配额**：带有 `synthetic: true` 标记的历史回插记录完全豁免扣减当前 `Turn` 的单轮步数与采样配额；
- **推理模型协议无损兼容**：当同一步前边界存在 $k$ 条待汇合记录（如多次 `ask` 问答与多条收件箱 `send` 来信）时，运行时将其**合并为单条 `synthetic: true` 的 `assistant` 消息（携带 $k$ 个 `tool_calls`）与紧随其后的 $k$ 条 `role: 'tool'` 消息**，并在活跃轮出站序列化时自动填入 `reasoning_content: ""`（详见 [第 7.3 节](07-models.md#73-推理块回传与合成工具记录协议编码)），彻底避免要求活跃轮助手消息必含推理字段的模型服务返回 `400` 协议错误。

## 12.2 正交拆分的协同工具集与对话间合理性校验

为使工具语义清晰自解释且与 `ToolScheduler` 调度轨道一一对应，跨对话咨询与消息投递拆分为两个独立的内置运行时工具（均禁止领域工具同名覆盖，且不注入业务队列修饰符）：

- **`conversation_ask({ targetId, question })`**：只读旁路咨询，因涉及模型采样归入 `ConcurrentPool`（并发执行轨），支持同时并行咨询多个专项对话；
- **`conversation_send({ targetId, content, autoWake? })`**：异步收件箱消息投递，纯日志级快速操作，归入 `ImmediateControl`（即时控制轨，0 业务槽位占用、微任务级返回）。

两项工具执行前统一执行**对话间协作合理性校验**：
1. 发送方身份（`senderConversationId`、`senderCallRef`）由运行时从执行上下文直接绑定，不可伪造；
2. 目标 `targetId` 存在于当前 `Session` 的 `ConversationRegistry` 中、不等于发送方自身（严禁自问自发），且满足同连通树拓扑可见性规则（或宿主可选的 `topologyPolicy` 规则）。

## 12.3 `conversation_ask`：基于 `sideband` 的双端留痕咨询

`conversation_ask` 直接构建在目标对话的 `target.sideband(...)` 原语之上（见 [第 10.3 节](10-convenience.md#103-基于-conversationsideband-构建的内置与扩展机制)）：

1. **全阶段可咨询**：只要目标对话 `B` 未归档关闭（处于 `Idle`、`Active` 任意子阶段或 `Paused`）且存在已闭合上下文，即可立即响应咨询，无需等待 `B` 当前慢速工具结束，也不触发 `B` 开启多余的新 `Turn`。
2. **`onComplete` 双端留痕与按状态分流汇合**：
   采样完成后，`onComplete` 调用 `commit.recordSyntheticExchange` 生成 `conversation_consulted` 配对记录，运行时按 `B` 此刻所处阶段自动分流：
   - **目标 `B` 处于闭合静止边界（`Idle`，或无未封口批次的 `Paused`）**：直接在同一次日志提交中将合成 `assistant + tool` 消息对追加至 `message:<B>:<seq>`，**保持 `B` 继续留在 `Idle` 待命态**。后续对 `B` 的任何新咨询或新轮次唤醒均立即在主历史中看到该次问答。
   - **目标 `B` 处于活跃步中途（`Sampling` / `Coalescing` / `SuspendedWait`）**：为不破坏 `B` 正在进行的模型响应或工具配对，记录先持久写入 `staged-backfill:<B>:<id>`。期间若有其他并发 `sideband` 快照捕获 `B` 的上下文，会自动叠加读取全部 `stagedBackfills`；待 `B` 完成当前步工具回执封口、进入下一次 **`BoundaryCommit`** 时，全部 `stagedBackfills` 原子汇入 `B` 的主消息序列。
3. **咨询端返回**：提问方 `A` 的 `conversation_ask` 工具收到 `{ answer, snapshotSeq }` 回执。

## 12.4 `conversation_send`：无静默丢弃的四态消息投递与按需唤醒

早期架构要求 `send` 的目标必须恰好处于活动 `Turn` 中；若目标子对话刚完成上一轮闭合，发往它的消息要么以 `target-finished` 报错失败，要么在竞态边界触发静默丢弃，模型侧既丢失信息又难以排查。

在支持跨轮 `Idle` 待命的新架构下，`conversation_send` 升级为覆盖目标对话完整生命周期的**四态可靠投递机制**，**彻底消除闭合轮次静默丢信**：

| 目标对话 `B` 当前状态 | 运行时对收件箱 `inbox:<B>` 与调度的原子动作 | 返回给发送方 `A` 的明确投递回执 |
|---|---|---|
| **1. 活跃运行态（`Active`）** | 消息持久写入 `inbox:<B>`（状态 `queued`）；若 `B` 正驻留在 `Coalescing`、`SuspendedWait` 或 `CompletionGate`，**`0ms` 立即触发唤醒**转入步前汇合（若 `B` 正在 `Sampling` 流式生成则保全当前流，流结束后在 `BoundaryCommit` 汇合） | `{ messageId, status: 'accepted', delivery: 'queued_active_turn' }` |
| **2. 空闲待命态（`Idle`）** | 消息持久写入 `inbox:<B>`；当 `autoWake !== false`（默认开启，且父级并发活跃子槽位允许；若槽位暂满则标记待唤醒并在槽位释放时自动拉起）时，**运行时自动唤醒 `B` 进入 `BoundaryCommit` 开启新一轮 `Turn` 消费并响应来信**；若显式设 `autoWake: false`，消息安全留存信箱待下次唤醒一并读取 | `{ messageId, status: 'accepted', delivery: 'woke_idle_turn' \| 'queued_idle' }` |
| **3. 受控暂停态（`Paused`）** | 消息持久写入 `inbox:<B>` 安全保存（绝不丢弃），待人工审批或暂停状态解除进入 `BoundaryCommit` 时一并投递 | `{ messageId, status: 'accepted', delivery: 'queued_paused' }` |
| **4. 已归档终态（`Closed`）** | 拒绝写入收件箱，零状态变更 | 同步返回明确工具错误 `{ code: 'target-closed' }` |

每当目标对话 `B` 进入 `BoundaryCommit` 时，运行时按接纳顺序排空 `inbox:<B>` 中的待处理来信，生成 `conversation_inbox_delivery` 成对合成工具记录写入 `B` 的历史（标明各消息的 `fromConversationId` 与正文），同批将信箱项更新为 `delivered`。

## 12.5 `conversation_observe(wait=true)`：四源统一唤醒与动态依赖等待图

当协调对话（如主对话 `'main'`）派生多个子对话后调用 `conversation_observe({ conversationIds, wait: true, timeoutMs? })` 等待下游结果时，新架构建立严格的 **挂起等待轨直通 + 四源统一唤醒 + 动态依赖等待图（`DependencyWaitGraph`）防环机制**：

### 1. 入队即锁采样权的零槽位挂起（`SuspendWait` 轨）

`conversation_observe(wait=true)` 固定走 `SuspendWait` 旁路轨：不占用 `1..N` 并发业务槽，不受在途慢工具阻塞，在 `BatchAdmit` 准入同一同步块内立即递增 `activeWaits` 进入 `SuspendedWait` 阶段并释放模型采样信号量，**严禁产出 `queued` 或 `running` 占位回执**。

### 2. 四源统一即时唤醒协议

处于 `SuspendedWait` 的对话同时监听以下四类事件源，**任一触发即刻结项唤醒**，经 `PairReceipts` 进入 `BoundaryCommit`：

| 唤醒事件源 | 触发条件 | 写入 `conversation_observe` 回执的 `wakeReason` 与状态 |
|---|---|---|
| **① 被观察目标状态收敛或挂起** | `conversationIds` 中任一目标从 `active` 转为 `idle`（本轮完成，附最新 `turnOutput`）、转为 `paused`（含 `approval_pending` 或 `host_pause` 通知）、转为 `closed`，或被 `reparent` 移出当前监督子树 | `reason: 'target_settled' \| 'target_paused' \| 'target_reparented'` + 各目标最新快照（对满足目标 `TaskBoard` 拓扑可见性 `'tree' \| 'ancestors' \| 'self'` 的对话，零采样自动附带 `activeHeadline` 与 `taskBoard` 进度计数摘要） |
| **② 收到跨对话 `conversation_send` 来信** | 本对话收件箱 `inbox:<self>` 收到其他对话发来的新消息 | `reason: 'inbound_message'` + 各目标当前状态（紧接着在 `BoundaryCommit` 自动将新来信回插进上下文） |
| **③ 收到宿主外部控制指令（消除主对话挂起盲区）** | 宿主向本对话提交了**含 `message` 或 `approval` 的 `steer`**、任意 **`interrupt`** 或 **`cancel`** 指令 | `steer` 以 `reason: 'external_steer'` 正常结项进入 `BoundaryCommit` 立即响应外部新指令；`interrupt` 以 `reason: 'interrupted'` 抢占结项；`cancel` 直接进入取消清场 |
| **④ 显式超时到期** | 到达调用参数设定的 `timeoutMs`（被观察的目标对话继续正常运行） | `reason: 'timeout'` + 各目标当前进展摘要 |

> 注：仅含纯配置修改（如调整下一步 `model` 或 `effort`，不含 `message`）的 `steer` 不提前打断正在进行的 `observe(wait=true)`，待上述任一事件自然唤醒经过 `BoundaryCommit` 时一并原子生效。

### 3. 动态依赖等待图（`DependencyWaitGraph`）防死锁保证

运行时在内存中基于持久状态维护实时有向依赖图 $G = (V, E)$，包含两类有向等待边：

- **隐式父子活跃收敛边**：对每个当前处于 `active` 态且 `parentId = P` 的子对话 $C$，存在有向边 $P \to C$（反映父对话在 `CompletionGate` 完结本轮前需等待活跃子对话收敛；**已退回 `idle` 待命态的子对话不产生此边**）；
- **显式观察等待边**：对每个正处于 `SuspendedWait` 执行 `observe(wait=true, targets)` 的对话 $W$，向每个仍处于 `active` 或 `paused` 的目标 $T \in \text{targets}$ 建立有向边 $W \to T$。

每次准入 `conversation_observe(wait=true)` 或执行 `session.reparent(C, P_new)` 前，运行时在单写串行队列中预演边集变更并执行有向环检测（`wouldCycle()`）：若产生环路（如子对话等待祖先、自等待、多个兄弟对话循环互等，或将等待方重挂载为被等待方的父节点），立即同步拒绝并返回 `wait-deadlock` 错误，确保多对话协同拓扑永远无死锁。

## 12.6 宿主异步外部事件入口：`conversation.postEvent`

除对话间的 `conversation_send` 外，宿主层常需向目标对话注入**非人类用户的异步外部事件**（如后台日志/CI 监听器命中告警、常驻开发服务意外退出、`/loop` 定时触发器或空闲自治续跑信号）。若将这些信号伪装为 `Directive(message)` 的 `role: 'user'` 输入，会触发第 12.1 节所述的角色优先级混淆与压缩膨胀缺陷。

为此，运行时在 `Session` 与 `Conversation` 上提供正交的 **`postEvent(options)`** 原语，直接复用第 12.4 节的持久化 `inbox:<cid>:<msgId>` 与 `BoundaryCommit` 第 ① 步汇合管线：

- **结构化成对合成落盘与同会话产物校验（绝不伪造 `role: 'user'`）**：接收 `{ source, content, data?, artifactRefs?, coalesceKey?, requestId?, wake?: 'always' | 'if_active' | 'never' }`（`artifactRefs` 校验合法引用格式及在当前会话活动分支上的可达性，违者分别返 `400 invalid-input` / `404 artifact-not-found`），在 `BoundaryCommit` 排空时统一物化为 `synthetic: true` 的 `conversation_inbox_delivery` 合成工具对。
- **高频事件原地去重与单调唤醒合并（`coalesceKey`）**：若收件箱中已存在相同 `coalesceKey` 且仍处于 `queued` 未投递状态的事件，运行时原地更新其 `content`、`data`、`artifactRefs` 与时间戳、递增 `coalesceCount`，并按 `'always' > 'if_active' > 'never'` 单调保留最高唤醒级别。
- **尊重人工暂停、待决提问与静默观察边界（`wake` 策略）**：
  - `wake: 'always'`（缺省）：目标处于 `Idle` 时自动唤醒开启新轮次；处于活跃 `Coalescing`、`observe(wait=true)` 或 `CompletionGate` 时 `0ms` 唤醒进入 `BoundaryCommit`；处于 `Sampling` 时静默入箱待流结束后汇入；**若目标正处于 `Paused` 人工暂停态，或正在 `SuspendedWait` 等待人类回复 `ask_user`，事件仅持久入箱（`woke: false`），绝不强行解冻 `Paused`，也绝不取消未决的 `ask_user` 交互单**。
  - `wake: 'if_active'`：从不自动唤醒 `Idle` 对话，但在活跃步边界或 `observe(wait=true)` 期间即时唤醒汇入。
  - `wake: 'never'`：纯静默入箱（`woke: false`），既不唤醒 `Idle`，**也不提前唤醒正在进行的 `Coalescing`、`CompletionGate` 或 `conversation_observe(wait=true)`**，仅在后续自然步边界顺带折入上下文。
  - 目标已处于 `Closed` 归档终态时，同步返回 `409 target-closed` 拒绝写入。
