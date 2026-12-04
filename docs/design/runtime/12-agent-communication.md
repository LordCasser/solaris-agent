# 12. 跨对话协同、原生运行事件、委派专属轮与等待图

> **架构状态说明**：本章定义 `v0.20.0`（Schema v7，`conversation-delegation@0.12.0`）同一 `Session` 内多对话协作的完整契约——涵盖 **Schema v7 原生一等公民 `role: "event"` 12 类运行事件体系**、**8 个正交内置协作工具**、基于 `sideband` 的双端留痕咨询（`conversation_ask`）、**与监督树解耦的正式结果型委派（`conversation_delegate` + `delegation:<callRef>` + `1 delegation = 1 dedicated Turn` + POSIX `WUNTRACED`/`SIGTTIN`/QNX/OTP `DOWN`）**、四态异步信箱（`conversation_send`）、宿主异步收件箱入口（**`postToInbox()`**），以及固定锁序 `commitMutex -> waitGraph` 的动态依赖等待图（`DependencyWaitGraph`）。

## 12.1 为什么跨对话与运行时事件采用原生 `role: "event"`

早期设计存在两类根本演进问题：一方面，将跨对话来信伪装为 `role: 'user'` 会导致指令角色混淆与压缩堆积；另一方面，旧版以合成 `assistant(toolCalls) + role: 'tool'` 配对来绕开 `role: 'user'` 限制，使持久层、上下文单元切分与 L2 三协议适配器背负了沉重的 ID 防劫持状态机与命名分裂。

Schema v7 彻底取消合成工具对，确立一等公民消息角色 **`role: "event"`**，保持外部 **`role: "user"` 100% 纯净承载宿主真实输入**（及 `conversation_spawn(prompt)` 子对话首轮任务入口）：

```json
{
  "index": 12,
  "role": "event",
  "event": "delegation_settled",
  "content": "{\"delegationRef\":\"call_1\",\"targetConversationId\":\"c_db\",\"targetTurnId\":\"turn_1\",\"status\":\"completed\",\"summary\":\"慢查询集中在 shard_03 与 shard_07\"}",
  "meta": {
    "delegationRef": "call_1",
    "targetConversationId": "c_db",
    "targetTurnId": "turn_1",
    "status": "completed"
  },
  "turnId": "turn_p1",
  "requestId": "req_p1",
  "createdAt": "2026-12-05T00:00:00.000Z"
}
```

- **严格字段卫生与模型可见唯一性不变量**：`role: "event"` 严禁携带 `synthetic`、`toolCalls`、`callId`、`callRef`、`name`、`isError`；所有模型推理所需字段（含 `delegationRef`、`fromConversationId`、`artifactRefs` 等）必须完整编码在 `content`（及可选多模态 `parts`）中，`meta` 仅用于索引、观测与审计，L2 线层永不上送 `meta`。
- **封闭 12 类规范事件表（`RUNTIME_EVENT_KINDS`）**：
  - **9 类持久化白名单（`PERSISTENT_RUNTIME_EVENT_KINDS`，合法落盘 `conv:<cid>:msg:*` 且为 `SidebandCommit.recordEvent` 允许集）**：
    1. `conversation_consulted`（`conversation_ask` 被问端留痕）
    2. `conversation_inbox_delivery`（`conversation_send` 与宿主 `postToInbox` 收件箱批量交付）
    3. `delegation_assigned`（`conversation_delegate` 开启目标专责 Turn 的首步任务注入）
    4. `delegation_settled`（`BoundaryCommit` / `CompletionGate` 交付未观测的已结案正式委派结局）
    5. `route_handoff`（同轮真实工具回执后实际切换 `(model, modelBindingHash)` 时的单次路由交接提示）
    6. `tool_scheduling_results`（跨步后台工具迟到终态与在途状态差量通知）
    7. `strict_mode_nudge`（`CompletionGate` Step ③a `strict` 模式纯文本拒收提醒）
    8. `task_board_settle_reminder`（`CompletionGate` Step ③b 黑板存在未清 `in_progress` 提醒）
    9. `completion_settle_feedback`（`CompletionGate` Step ③c `onBeforeSettle` 返回 `continue` 的轮内反馈）
  - **3 类瞬态专属事件（`TRANSIENT_RUNTIME_EVENT_KINDS`，仅出站投影、严禁持久化或传入 `recordEvent`）**：
    10. `compacted_context_anchor`（`CompactionView` 压缩摘要锚点，声明 `scope: "replaced_history_only"`，线层原文透传）
    11. `task_board_notice`（Layer 7 尾部黑板陈旧提醒 `<task_board_notice reason="stale" ...>`）
    12. `tool_changes_notice`（Layer 7 尾部动态工具池变更通知 `<tool_changes>`）
- **原子单元与配额豁免**：每条持久化 `role: "event"` 在 `ContextManager` 中构成独立原子 `EventUnit`（不拼入工具对），豁免扣减单轮软配额；L2 `llm/projection` 统一按 `<runtime_event name="${event}">${content}</runtime_event>`（`compacted_context_anchor` 原文透传）投影为线层 `user` 内容（详见 [第 7.3 节](07-models.md#3-原生-role-event-四步共享线层投影)）。

## 12.2 八个正交内置协作工具与三档单调粘性挂载

跨对话编排拆分为 **8 个职责正交的内置系统工具**，按 Segment 2 固定常量序排列并按严格同源规则挂载 Schema 与 Layer 4a 提示词：

| Segment 2 序 | 内置工具名 | 所属调度轨 | 同源挂载条件 | 核心职责 |
|---|---|---|---|---|
| 1 | `conversation_spawn` | `ImmediateControl` | `canSpawn`（`delegation != None && remainingDepth > 0 && maxOpenChildren > 0 && allowedProfiles` 非空） | 派生新子对话（可选非空白 `prompt`、`model?`、`effort?`、`skills?`、`retention?`、`remainingDepth?`）；带 `prompt` 单批原子开首轮并创建 `delegation:<callRef>` |
| 2 | `conversation_configure` | `ImmediateControl` | `canConfigure`（单调粘性：`delegation != None && allowConfigure === true && (canSpawn || hasAnyDescendants)`） | 严格祖先对后代静默调整 `model?`/`effort?`（复用 `conversations.configure()` 语义，不开放 `maxOutputTokens`） |
| 3 | `conversation_cancel` | `ImmediateControl` | `canManageChildren`（单调粘性：`delegation != None && (canSpawn || hasAnyDescendants)`） | 严格祖先停止后代子树在途工作（不终结 `persistent` 对话） |
| 4 | `conversation_terminate` | `ImmediateControl` | `canManageChildren`（单调粘性，紧跟 `conversation_cancel`） | 严格祖先幂等收敛不可逆终结当前分支后代子树进入 `'closed'`，立即释放 `maxOpenChildren` 槽位 |
| 5 | `conversation_observe` | `ImmediateControl` / `SuspendWait` | `canComm`（`delegation != None && (allowCommunication || canManageChildren)`） | 非阻塞快照查询（含 `model`、`effort?`、`lastTurnId?`、`acceptsSend`、`closedAt?`）或 `wait=true` 挂起等待 |
| 6 | `conversation_ask` | `ConcurrentPool` | `canComm` | 基于目标 `sideband` 发起只读快照问答（支持已 `'closed'` 目标只读咨询），双端留痕 `conversation_consulted` |
| 7 | `conversation_delegate` | `ImmediateControl` | `canComm`（紧邻 `conversation_send` 前） | 向既有非关闭/非暂停对话派发正式结果型委派（`1 delegation = 1 dedicated Turn` + `artifactRefs` 交接 + `CompletionGate` 等待） |
| 8 | `conversation_send` | `ImmediateControl` | `canComm` | 纯 fire-and-forget OTP `cast` 异步信箱投递（`{ targetId, content, autoWake?, artifactRefs? }`），不创建委派等待边 |

- **单调粘性保护 KV Cache**：`hasAnyDescendants` 以 O(N_convs) 零盘读判定活跃分支是否存在任意子对话（含已关闭）；终结子对话时不缩减 `tools[]`，且 `reparent` 降深度后仍保留管理既有后代的能力；从未派生子对话的纯叶节点零泄露管理工具与提示词。
- **统一输入与自指校验**：`conversation_ask` / `conversation_delegate` / `conversation_send` 禁止自指（三语言统一报 **`400 self-target-forbidden { conversationId }`**），不做静默 `.trim()`，非空非空白正文违者报 `400 invalid-arguments`。

## 12.3 `conversation_ask`：基于 `sideband` 的双端留痕咨询

1. **全生命周期只读可咨询（含已 `'closed'` 目标）**：只要目标对话存在已闭合上下文即可发起 `target.sideband(...)`，无需等待目标当前慢工具完成，也不唤醒新轮次；对已 `'closed'` 对话仍可只读咨询（`target-closed` 错误回执携带 `{ conversationId, retention, canAsk: true, closedAt? }`）。
2. **`onComplete` 经 `SidebandCommit.recordEvent` 分流留痕**：
   - 目标处于 `'closed'` 或 `closingConversations` 关闭屏障中：静默跳过写回；
   - 目标处于 `'idle'`：直接原子物化为一条持久化 `role: "event"`（`event: "conversation_consulted"`）主历史消息，保持 `stagedEvents = []` 与 `lifecycle: 'idle'`；
   - 目标处于 `'active'` 或 `'paused'`：原子追加至 `ConversationRecord.stagedEvents`（后续并发 `sideband` 立即可见），于下次 `BoundaryCommit` 或任何迁回 `'idle'` 的提交中同批物化为主历史消息并清空 `stagedEvents = []`。

## 12.4 正式结果型委派（`1 delegation = 1 dedicated Turn`）与解耦 `CompletionGate`

`v0.19.0`–`v0.20.0` 将**父子监督树（`parentId`）**与**轮次级委派等待（`delegation:<callRef>`）**彻底解耦：

1. **两类正式委派入口与专属 Turn 轨道**：
   - **带非空白 `prompt` 的 `conversation_spawn`**：Phase 2 在单次原子提交批次内落盘 `conversation:<childId>`（`lifecycle: 'active'`）、首轮 `msg:0`（`role: 'user'`）、`turn:<childTurnId>`（`status: 'running'`）与 `delegation:<callRef>`（`kind: 'spawn'`, `status: 'running'`, `targetTurnId: childTurnId`），同步在 `commitMutex -> waitGraph` 锁序下登记镜像边；省略 `prompt` 时创建 `'idle'` 子对话且**不创建** `delegation:*` 或等待边。
   - **第 8 内置工具 `conversation_delegate({ targetId, prompt, artifactRefs? })`**：在单写串行锁按序校验自指（`400 self-target-forbidden`）→ 存在性（`404`）→ 未关闭/非关闭屏障（`409 target-closed`）→ 非暂停（`409 target-paused { conversationId, pauseReason }`）→ `artifactRefs` 合法性与原生产者解析（`400 invalid-input` / `404 artifact-not-found`）→ `DependencyWaitGraph` 原子无环检并预插镜像边（`409 deadlock-detected`）。
     - 若目标 `'idle'` 且无更早排队 `pending-directive` 且无挂起 `ask_user`：单批原子开启独立承办 Turn、写入原生 `role: "event"`（`event: "delegation_assigned"`，`content` 为含 `{ delegationRef, fromConversationId, prompt, artifactRefs? }` 的确定性 JSON）与 `delegation:<callRef>`（`status: 'running', targetTurnId`），返回 `{ delegationRef, targetConversationId, status: 'running', turnId }`；
     - 否则（目标 `'active'` / 有排队项 / 有挂起 `ask_user`）：原子落盘 `delegation:<callRef>`（`status: 'queued', targetTurnId: null`）并挂入目标 FIFO `pending-directive` 队列（**绝不混入 `inbox` 批量吸收**），返回 `status: 'queued'`；目标排空时按严格 FIFO 每次仅开启 1 个专属 Turn。
   - **同树多跳附件交接**：`delegation:<callRef>` 持久化 `artifactRefs` 与最初原生产者映射 `producerCallRefs`（与 `inbox:*` 一致），接收方（含无领域工具的受委派对话）自动挂载 `read_artifact` 读取完整产物。
2. **按子 Turn 持久化终态结案、去重与四项分布式运行不变量**：
   - **按子 Turn 结案抗竞态**：目标 `targetTurnId` 到达终态（`completed`/`failed`/`cancelled`）、目标被终结（OTP `DOWN` 结算 `'closed'`，其中 `ephemeral` 当轮真实终态优先保留）、队列被回收（结算 `'cancelled'`）或崩溃 `recover()` 收口时，同批原子更新 `delegation:<callRef>` 结局并移除 `waitGraph` 镜像边。即使宿主在目标完成 `T_c` 后瞬间启动下一轮 `T_{c+1}`，委派方仍凭 `T_c` 持久化结局立即结案，绝不被 `T_{c+1}` 阻塞；宿主独立唤醒长驻子对话对父对话其他轮次零阻塞。
   - **`delegation_settled` 交付与 `observedByDelegator` 去重**：未见已结案委派在委派方 `BoundaryCommit` 原子写入原生 `role: "event"`（`event: "delegation_settled"`，`summary <= 4096 B` / `output <= 8192 B`）并置 `deliveredToDelegator = true`；若委派方已通过 `conversation_observe` 读到 `item.lastTurnId === delegation.targetTurnId && (item.lastTurnStatus !== 'running' || item.lifecycle === 'paused')`，同批标记 `observedByDelegator = true`，后续 `CompletionGate` 直接放行零额外采样。
   - **QNX 迟到回复隔离**：若发起轮 `delegatorTurnId` 已先结束（408 / 取消 / 终结 / 崩溃），子轮迟到结案仅写持久化结局用于审计，**严禁唤醒 `'idle'` 的委派方或串入其后续新轮**。
   - **POSIX `WUNTRACED` 与 `SIGTTIN`**：
     - `WUNTRACED`：目标进入 `'paused'`（`quota_paused` / `host_pause` / `user_interrupt` / `implementation-drift`）时，同批将其 `running` 委派与队列中携带 `delegationRef` 的 `queued` 委派项选择性结案为 `status: 'paused'`（保留普通宿主 `followUp` 不受影响）并立即唤醒发起方交付 `delegation_settled(status: 'paused', pauseReason)`，后续 `resume(target)` 不二次唤醒发起方；
     - `SIGTTIN`：当本轮全部未结案委派均满足严格非空传递 HITL 阻塞谓词 `isDelegationHitlBlocked`（目标存在 `pending` `interaction:*`，或其处于 `CompletionGate` Step ② 且其非空未结案子委派全部递归满足该谓词）时，自动冻结发起方 `turnDurationMs` 活跃计时时钟（双向 `stateChange` 通知保障即时冻结/解冻）。
3. **O(本轮委派数) 索引化 `CompletionGate` Step ②（4 级唯一优先级）**：
   三语言经由 L2 `SecondaryMetaIndex` 的 `(delegatorCid, delegatorTurnId)` 索引定向读取本轮委派（零全历史扫描）：① 存在未见**异常/暂停**已结案委派 → 立即抢占重入 `BoundaryCommit`；② 存在未结案委派（`queued`/`running`）→ 保持 `SuspendedWait`（含 `SIGTTIN` 冻表与 `turnDurationMs` 竞态，正常完成的兄弟不抢占）；③ 全部结案且存在未见正常完成委派 → 重入 `BoundaryCommit` 单批整合交付；④ 全部已见 → 直通 Step ③。

## 12.5 `conversation_send`：纯异步 OTP `cast` 四态信箱投递

`conversation_send({ targetId, content, autoWake?, artifactRefs? })` 保持纯 fire-and-forget 异步信箱语义（**永不创建 `delegation:*` 或 `CompletionGate` 等待边**），持久化 `wake = autoWake === false ? "if_active" : "always"` 与 `producerCallRefs`：

| 目标对话 `B` 当前状态 | 运行时原子动作 | 明确投递回执 |
|---|---|---|
| **1. 活跃运行态（`active`）** | 持久写入 `conv:<B>:inbox:*`；若 `B` 正驻留于 `Coalescing` / `SuspendedWait` / `CompletionGate` 且非等待人类，通知步边界汇入（`Sampling` 期间保全当前流） | `delivery: 'queued_active_turn'` |
| **2. 空闲待命态（`idle`）** | 写入收件箱；`autoWake !== false`（`wake: 'always'`）且无挂起 `ask_user` 时自动唤醒 `B` 开启新 `Turn`；`autoWake === false` 静默留箱 | `delivery: 'woke_idle_turn' \| 'queued_idle'` |
| **3. 受控暂停态（`paused`）** | 持久写入收件箱安全保存（绝不强行解冻暂停态） | `delivery: 'queued_paused'` |
| **4. 已终结/关闭屏障中（`closed`）** | 拒绝写入，零副作用 | `409 target-closed { conversationId, retention, canAsk: true, closedAt? }` |

排空 `conv:<B>:inbox:*` 时在 `BoundaryCommit` 物化为单条原生 `role: "event"`（`event: "conversation_inbox_delivery"`）主历史消息，并标记信箱项为 `'delivered'`。

## 12.6 `conversation_observe(wait=true)` 与统一 `DependencyWaitGraph`

- **快照与四源即时唤醒**：`ObserveItem` 包含 `model`、`effort?`、`lastTurnId?`、`lastTurnStatus`、`lastTurnOutput`、`lastTurnError`、`acceptsSend`（对齐关闭屏障）、`closedAt?` 及受可见性控制的 `activeHeadline`/`taskBoard` 摘要。`observe(wait=true)` 走 `SuspendWait` 0 槽位旁路，同时监听：① 目标状态变化或存在归属 `(callerId, callerTurnId)` 的**已结案未见委派**（防 `C` 瞬间启 `T_{c+1}` 导致误沉睡）；② `wake !== 'never'` 收件箱来信；③ 中断性外部指令（含消息 `steer` / `interrupt` / `cancel`，纯配置 `steer` 不提前打断）；④ 显式 `timeoutMs`。
- **统一 `DependencyWaitGraph`（固定锁序 `commitMutex -> waitGraph`）**：
  - 互斥锁内统一维护 **`explicit`** 边（活跃 `observe(wait=true)` / `conversation_ask`）与 **`activeDelegation`** 镜像边（`(delegatorId -> targetId, callRef)`，随委派创建/结案/发起轮终止/`rewind`/`recover`/`terminate` 同步维护），**严禁把对话树 `parentId -> activeChild` 当作隐式等待边**；
  - `observe(wait=true)` 与 `conversation_delegate` 在 `explicit ∪ activeDelegation` 上原子检环并插边；`conversation_ask` 仅在 `explicit` 上检环（允许受委派子对话无阻塞只读咨询委派方）；成环在三语言统一返回 **`409 deadlock-detected`**。

## 12.7 宿主非人类异步收件箱入口：`postToInbox()` / `post_to_inbox()`

`v0.20.0` 将宿主异步收件箱投递入口冻结为 **`session.postToInbox(options)`** / **`conv.postToInbox(options)`**（Python/Rust `post_to_inbox`，TS 公开类型 `PostToInboxOptions` / `SessionPostToInboxOptions` / `PostToInboxResult` / `PostToInboxDelivery` / `PostToInboxWakeMode`，Rust `PostToInboxOptions`），使三大概念边界彻底清晰：`postToInbox()` 投递外部收件箱、`WatchEvent` 表示宿主实时观察流、`role: "event"` 表示历史持久化运行事件。

- **原生事件物化与产物校验**：接收 `{ source, content, data?, artifactRefs?, coalesceKey?, requestId?, wake?: 'always' | 'if_active' | 'never' }`（`artifactRefs` 格式非法报 `400 invalid-input`、不可达报 `404 artifact-not-found`；目标已终结或关闭屏障中报 `409 target-closed`；支持 `requestId` 幂等与异载荷 `409 request-id-conflict`），在 `BoundaryCommit` 物化为原生 `role: "event"`（`event: "conversation_inbox_delivery"`），绝不伪造 `role: "user"`。
- **`coalesceKey` 原地合并与单调 `wake`**：同 `coalesceKey` 且仍 `'queued'` 时原地更新并递增 `coalesceCount`、`artifactRefs` 保序去重并集、`wake` 按 `'always' > 'if_active' > 'never'` 单调升级。
- **结构化回执与人工边界保护**：统一返回 `{ conversationId, messageId, status: "woken" | "queued", delivery: "woke_idle_turn" | "queued_active_turn" | "queued_idle" | "queued_paused", woke, coalesced, coalesceCount, commitSeq, replayed, requestId?, turnId? }`；目标处于 `'paused'` 或挂起等待人类 `ask_user` 时任何 `wake` 均仅安全入箱（`woke: false`），绝不强行解冻或取消 `ask_user`；`wake: 'never'` 绝不提前唤醒 `Coalescing` / `CompletionGate` / `observe(wait=true)`。
