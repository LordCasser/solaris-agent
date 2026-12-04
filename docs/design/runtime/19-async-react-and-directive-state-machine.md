# 19. 异步 ReAct 状态机与正交指令事务规范

> **架构状态说明**：本章作为对话执行层（[第 5 章](05-conversations.md)、[第 12 章](12-agent-communication.md)、[第 18 章](18-async-tool-scheduling.md)、[第 20 章](20-human-interaction-channel.md)）的总汇合规范，定义 `v0.20.0`（Schema v7，`async-execution-engine@0.8.0`）的**前后台双平面并发自动机**、**五轨工具调度契约**、**`ConversationHandle` 统一 5 动词与 `Control × BehaviorSet` 三段式事务引擎（含 `idle` 严格持久化 FIFO vs `active` 抢占序）**、**O(本轮委派数) 索引化 `CompletionGate` Step ②**、11 阶段推理状态机以及 **18 事件族有界 `WatchStream`**。

## 19.1 四条核心执行公理

1. **公理一（全量工具统一经五轨调度器分流）**：对话内 100% 的工具调用（领域业务工具、8 个内置跨对话协作工具、`ask_user`、`submit_turn_output`、`task_board`、`background_task`、`search_tools`、`search_skills`/`load_skill`、`read_artifact`、`recall_context`）统一进入 `ToolScheduler` 五轨分流；`SuspendWait` 工具准入同步块内即锁定等待租约，绝不产生 `queued/running` 占位回执。
2. **公理二（正交事务 + 清晰四动词边界）**：外部对话控制统一表达为 $\text{Directive} = \text{Control}(\text{followUp} \mid \text{steer} \mid \text{interrupt} \mid \text{cancel}) \times \text{BehaviorSet}$，对话句柄 `ConversationHandle` 在三语言统一暴露 5 个动词（**`submit` / `steer` / `interrupt` / `directive` / `cancel`**，Rust 同步补齐 `steer`/`steer_message`/`interrupt` 及编译期 `Send` 守卫并将 `EffortOverride`/`MaxOutputTokensOverride` 默认变体冻结为 `Unspecified`）。不可逆子树终结统一归口 **`terminate()`**，静默调参归口 **`configure()`**，异步外部投递归口 **`postToInbox()`**，恢复归口 **`resume(id?)` / `resumeAll()`**。
3. **公理三（`BoundaryCommit` 唯一状态变更漏斗）**：一切 `activeBinding` 更新、收件箱消费（`conversation_inbox_delivery`）、`stagedEvents` 物化、未见已结案委派交付（`delegation_settled`）、同轮换路由交接（`route_handoff`）与延迟工具终态（`tool_scheduling_results`），均且仅在发起下一次采样前的 `BoundaryCommit` 单批原子落盘（全部采用 Schema v7 原生 `role: "event"`）。
4. **公理四（双平面解耦与 6 条跨平面信号）**：前台 `ReActLoop` 与后台 `ToolScheduler` 通过私有 `SessionJournal` 与 6 条显式信号协调。

## 19.2 双平面并发架构与 6 条跨平面协调信号

```mermaid
flowchart TB
    subgraph CtrlPlane["外部控制、配置与 HITL 交互入口"]
      DIn["Directive = Control(followUp | steer | interrupt | cancel) × BehaviorSet\n+ configure() 结构化回执 + postToInbox() + resume(id?)/resumeAll() + terminate()"]
      DCheck["无序正交槽归约 → Joint Preflight (idle 严格持久化 FIFO / active 抢占序 + bindingFallback)"]
      HitlIn["InteractionChannel (session.interactions)\n非破坏性待回复队列 + 幂等 resolve + expiresAt 超时回退 + SIGTTIN 唤醒"]
      DIn --> DCheck
    end

    subgraph ForePlane["前台平面：ReActLoop 11 阶段推理状态机（独占本对话采样权）"]
      P_Idle["Idle 空闲待命 (stagedEvents = [])"]
      P_Commit["BoundaryCommit 步前唯一事务汇合漏斗"]
      P_Compact["BlockingCompact 窗口溢出阻塞压缩"]
      P_Sample["Sampling 模型流式采样 (含 modelRetry)"]
      P_Admit["BatchAdmit 批次准入与分轨"]
      P_Wait["Coalescing 微批聚拢 / SuspendedWait 显式零采样挂起"]
      P_Pair["PairReceipts 原序唯一 role:tool 封口"]
      P_Gate["CompletionGate Step①工具 → Step②O(turn)委派 → Step③契约与结算策略"]
      P_Paused["Paused 受控驻留 (user_interrupt / quota_paused / host_pause / implementation-drift)"]
      P_Closed["Closed 不可逆终态 (当前分支)"]

      P_Idle --> P_Commit --> P_Sample --> P_Admit --> P_Wait --> P_Pair --> P_Commit
      P_Commit --> P_Compact --> P_Sample
      P_Sample --> P_Gate --> P_Idle
      P_Gate --> P_Commit
      P_Commit --> P_Paused --> P_Commit
      P_Gate --> P_Closed
    end

    subgraph BackPlane["后台平面：五轨 ToolScheduler（跨步持续并发）"]
      Lanes12["ImmediateControl / SuspendWait (含 ask_user / observe(wait=true))\n0 业务槽位旁路直通"]
      Lanes345["ConcurrentPool (1..N 滚动补位，含 tool_approval 释放槽位)\nExclusiveSerial / ExclusiveTerminal"]
      DefBuf["deferredResults 待投递延迟结果集"]
      Lanes345 --> DefBuf
    end

    DCheck -- "即时抢占或边界排队" --> ForePlane
    DCheck -- "cancel / terminate 子树清场" --> BackPlane
    HitlIn <-- "ask_user / tool_approval 挂起与超时兜底结算" --> BackPlane
    P_Admit -- "1. ADMIT_BATCH" --> BackPlane
    DefBuf -- "2. CAPTURE_SCHEDULER_DELTA" --> P_Commit
    P_Sample -- "3. RECORD_MODEL_LATENCY" --> BackPlane
    P_Sample -- "4. RESPONSE_ADOPTED" --> DefBuf
    BackPlane -- "5. SCHEDULER_EVENT (完成/报错/排空)" --> P_Wait & P_Gate
    ForePlane -- "6. ABORT_SCHEDULER" --> BackPlane
```

前后台 6 条信号契约：`ADMIT_BATCH(calls)`、`CAPTURE_SCHEDULER_DELTA()`、`RECORD_MODEL_LATENCY(ms)`、`RESPONSE_ADOPTED(reqRef)`、`SCHEDULER_EVENT(evt)`、`ABORT_SCHEDULER(reason)`。

## 19.3 后台平面：五轨异步工具调度器（`ToolScheduler`）

| 调度轨道名称 | 覆盖的工具集合 | 槽位占用与并发规则 | 允许占位回执？ | 核心执行不变量 |
|---|---|---|---|---|
| **`ImmediateControl`** | `task_board`、`conversation_spawn`、`conversation_configure`、`conversation_cancel`、`conversation_terminate`、`conversation_observe(wait=false)`、`conversation_delegate`、`conversation_send`、`background_task(status/list/cancel/detach)`、`search_tools`、`search_skills`、`load_skill` | **0 业务槽位旁路** | **严禁** | 同事件循环周期内优先执行并落盘真实终态 |
| **`SuspendWait`** | `ask_user`、`conversation_observe(wait=true)`、`background_task(wait)` | **0 业务槽位旁路** | **严禁** | 准入同步块即锁定 `activeWaits += 1`，等待完成或超时降级后释放 |
| **`ConcurrentPool`** | 普通领域业务工具、`conversation_ask` | 共享 `1..N` 并发槽，微任务级自动滚动补位 | **允许** | 命中 `tool_approval` 释放槽位；获批后经 3 点复检派发，驳回/超时直接失败 |
| **`ExclusiveSerial`** | `Profile.toolScheduling.serialTools`、`read_artifact`、`recall_context` | 待前置池任务排空后独占执行 | **允许** | 不阻塞 `ImmediateControl` 与 `SuspendWait` |
| **`ExclusiveTerminal`** | `submit_turn_output`（单调用独占批次） | 进入 `CompletionGate` 校验 `outputSchema` 与 `validate` | **严禁** | 与其他工具同批混排整批报 `invalid-batch` 拒绝 |

## 19.4 控制与事务平面：`Control × BehaviorSet`、`idle` 严格 FIFO 与恢复原语

### 19.4.1 四个控制项的切入边界与作用范围

| 控制项 `Control` | 允许目标状态 | 切入边界与队列顺序 | 波及范围 | 空 `BehaviorSet` 与纯绑定语义 |
|---|---|---|---|---|
| **`followUp`** | 任意未 `closed` 对话 | `idle` 无队立即生效；活跃或已有队列按持久化 FIFO 入队。**`idle` 态排空与预检严格遵守持久化 FIFO 顺序**（连续吸收队首纯绑定指令零幽灵轮，随后单次弹出唯一含消息 `followUp` 或排队 `delegation` 开独立 Turn） | 零波及 | 空集非法；**不含 `message` 的纯绑定 `followUp`** 在 `idle` 原位更新 `activeBinding` 并对账 `BINDING_KEY`，**绝不启幽灵轮** |
| **`steer`** | 任意未 `closed` 对话 | `active` 态保全当前 `Sampling` 流，于下一 `BoundaryCommit` 生效（仅含消息 `steer` 唤醒 `Coalescing`/`observe`/`CompletionGate`，纯配置 `steer` 不打断在途工具）；`paused` 态唤醒续行（`quota_paused` 未提额报 `429`）；`idle` 无消息纯绑定原地更新零幽灵轮 | 零波及（不中断本对话工具与兄弟对话） | 空集非法 |
| **`interrupt`** | `active` / `paused` / `idle`（纯绑定） | `active` 态立即掐断在途 `Sampling`/`BlockingCompact` 或抢占 `SuspendedWait`（可选 `reclaimQueuedInputs` / `cancelRunningTools`） | 默认单对话流级隔离（保留已派发后台工具与兄弟对话） | **`interrupt([])` 合法**：`active` 进入 `Paused(user_interrupt)` 并按 `WUNTRACED` 结案所承接委派；`paused` 保持驻留不建虚假 `turnId` |
| **`cancel`** | 任意未 `closed` 对话 | 立即中止在途流与工具，独立控制 `cascadeChildren` / `reclaimQueuedInputs` / `cancelRunningTools`（不负责终结对话，非法选项报 `400 invalid-input`） | 仅停工不终结 `persistent` 对话（`ephemeral` 按策略进入 `'closed'`），全部取消错误统一 `499 cancelled` | 合法；如需不可逆终结当前分支非根子树，请显式调用 `terminate()` / `conversation_terminate` |

### 19.4.2 无序正交行为集（`BehaviorSet`）与三段式原子事务引擎

```ts
export type BehaviorItem =
  | { readonly type: 'message'; readonly content: string | readonly InputContentPart[] }
  | { readonly type: 'model'; readonly model: string }
  | { readonly type: 'effort'; readonly effort: ReasoningEffort | null }
  | { readonly type: 'maxOutputTokens'; readonly maxOutputTokens: number | null }
  | { readonly type: 'instructions'; readonly preset: string | null }
  | { readonly type: 'settlePolicy'; readonly preset: string | null }
  | { readonly type: 'tools'; readonly tools: readonly string[] | null }
  | { readonly type: 'allowAskUser'; readonly allowAskUser: boolean }
  | { readonly type: 'skills'; readonly skills: readonly string[] }
  | { readonly type: 'timeout'; readonly turnDurationMs: number | null }
  | { readonly type: 'sessionQuota'; readonly maxSessionTokens: number | null };
```

1. **无序属性槽归约**：任意顺序产出一致变更集；同槽冲突三语言统一报 **`400 conflicting-behaviors`**。
2. **中断前联合预检（Joint Preflight）**：
   - 活跃态（`active`）按抢占序（`activeBinding → queued interrupt → queued steer [→ queued followUp]`）投影基线，同时校验 `pinnedCoreSurface` 与 `liveSurface`；
   - **空闲态（`idle`）严格按持久化 FIFO 顺序**重放全部未消费 `pending-directive`（绝不二次按 `control` 重排），与 `configure()` 折叠及 `drain` 排空完全一致；
   - 重放既有持久化绑定遇配置失效先经 `bindingFallback` 解析有效基线，当次新提交的显式非法 `model`/`effort`/`maxOutputTokens` 绝不回落直接报 `400`；切换模型未显式指定 `effort`/`maxOutputTokens` 时自动清零不兼容 `effort` 为 `null` 并钳位输出上限；
   - 联合校验 `paused(quota_paused)` 唤醒性指令 `429 session-token-quota-reached { limit, actual }`、多模态 `inputModalities`、工具池边界、`allowAskUser` 单调性（Profile 未开报 `400 invalid-directive`）与 `settlePolicy` 预设（未注册报 **`400 invalid-settle-preset`**），预检失败零副作用。
3. **切入边界原子提交**：到达切入边界时单批落盘；`model`/`effort`/`maxOutputTokens` 实际变更时同步发射第 18 类 `WatchEvent` `conversation_binding`。

## 19.5 前台平面：`ReActLoop` 11 阶段状态机详解

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> BoundaryCommit: submit / 含消息 followUp / conversation_delegate / wake='always' 收件箱
    BoundaryCommit --> Paused: 空 interrupt([]) / quota_paused / implementation-drift
    BoundaryCommit --> BlockingCompact: 启用 compaction 且 E_eff >= blockingLimitRatio * B
    BoundaryCommit --> Sampling: 事务落盘 + 预算通过（达软水位时后台触发单飞异步压缩）
    BlockingCompact --> Sampling: 前缀拟合压缩完成且 E_eff' <= B
    BlockingCompact --> BoundaryCommit: 被 interrupt 抢占
    Sampling --> BlockingCompact: 遇上游 context-overflow 且启用 compaction (单次重发)
    Sampling --> BoundaryCommit: 被 interrupt 掐流抢占
    Sampling --> BatchAdmit: 模型返回 tool_calls
    Sampling --> CompletionGate: 模型返回无工具纯文本候选
    BatchAdmit --> SuspendedWait: 含 SuspendWait 挂起工具 (ask_user / observe(wait=true) / background_task(wait))
    BatchAdmit --> CompletionGate: 单独调用 submit_turn_output
    BatchAdmit --> Coalescing: 普通并发 / 串行 / 即时控制批次
    Coalescing --> PairReceipts: 整批完 / 聚拢窗到期 / 中断性指令或可唤醒来信
    SuspendedWait --> PairReceipts: HITL 回复或超时回执 / 四源观察唤醒 / 打断抢占
    PairReceipts --> BoundaryCommit: 按声明原序写唯一 role:tool 回执封口
    CompletionGate --> BoundaryCommit: 后台失败或异常委派抢占 / 未读延迟结果或 delegation_settled / 契约或结算策略 continue
    CompletionGate --> Paused: onBeforeSettle 返回 pause (host_pause)
    CompletionGate --> Idle: 全排空且通过校验 (retention == 'persistent') + 物化 stagedEvents
    CompletionGate --> Closed: 全排空且通过校验 (retention == 'ephemeral' 非根)
    Paused --> BoundaryCommit: resume(id?) / resumeAll() / steer / 带行为 interrupt
```

### 三个核心汇合与门控阶段的精确执行序

1. **`BoundaryCommit`（步前唯一汇合漏斗）的六步固定顺序**：
   - ① **原生运行事件物化**：排空 `conv:<cid>:inbox:*` 写原生 `role: "event"` `conversation_inbox_delivery`；物化 `ConversationRecord.stagedEvents` 为独立原生 `role: "event"` 主历史并置 `stagedEvents = []`；注入尚未交付/未观测的已结案委派原生 `role: "event"` `delegation_settled`（严守 QNX 隔离仅投递给匹配的 `delegatorTurnId`）；若存在后台迟到工具终态写入原生 `role: "event"` `tool_scheduling_results`；
   - ② **应用待决 `Directive` 与 `bindingFallback` 对账**：增量合并 `activeBinding`、对账 `BINDING_KEY`、按需发射 `conversation_binding`（含 `fallbackReason?`）并追加真实外部 `role: "user"` 消息；若本轮刚结束真实 `role: "tool"` 回执且实际切换了 `(model, modelBindingHash)`（纯 `effort`/`maxOutputTokens` 不触发），原子追加恰好一条原生 `role: "event"` **`route_handoff`**；
   - ③ **暂停与确认下界水位判定**：空 `interrupt([])` 转 `Paused(user_interrupt)`；`confirmedSessionTokensLowerBound >= effectiveMaxSessionTokens` 转 `Paused(quota_paused)`（同步按 `WUNTRACED` 结案承接委派）；
   - ④ **八层组装与协议感知/校准预算核算**：调用 `ContextManager.assemble()`（拼接 `CompactionView` + 并发尾部 + 瞬态 Layer 7 `task_board_notice`/`tool_changes_notice`），经 L2 `llm/estimate` × L4 O(1) 确认校准系数计算 $E_{\text{eff}}$；
   - ⑤ **水位与发前超窗门卫**：仅在 `Profile.context.compaction` 已配置时检查硬/软水位（硬水位进 `BlockingCompact`，软水位后台启动单飞异步压缩）；最终组装仍超窗统一报 `400 context-overflow`；
   - ⑥ **进入 `Sampling`**（按 `Profile.limits.modelRetry` 执行步内退避重试）。
2. **`CompletionGate`（三步顺序门控）**：
   - **Step ① — 本对话后台工具排空与失败抢占**：有在途业务工具/审批时零采样等待；任意后台报错或审批驳回/超时失败立即作废候选回 `BoundaryCommit`；全排空后存在未读 `deferredResults` 则回 `BoundaryCommit` 整合；
   - **Step ② — O(本轮委派数) 索引化正式委派门控（与父子监督树解耦）**：经 L2 `(delegatorCid, delegatorTurnId)` 索引定向查询本轮 `delegation:*`，执行唯一 4 级判定序：① 存在未见**异常/暂停**已结案委派（`failed`/`cancelled`/`closed`/`paused`）→ 立即抢占回 `BoundaryCommit`；② 存在未结案委派（`queued`/`running`）→ 进入 `SuspendedWait`（若全部未结案委派满足非空传递 HITL 谓词则按 POSIX `SIGTTIN` 冻结 `turnDurationMs` 时钟；竞态 `cancel > hasInterruptiveBoundary > stateChange > turnDurationMs`［超期报 `408 turn-duration-exceeded`］）；③ 全部结案且存在未见正常 `completed` 委派 → 回 `BoundaryCommit` 单批整合交付 `delegation_settled`；④ 全部已通过 `delegation_settled` 或 `conversation_observe(lastTurnId)` 观测 → 零额外采样直通 Step ③；
   - **Step ③ — `CompletionPolicy`、`TaskBoard` 与全模式 `onBeforeSettle`**：
     - Step ③a：`strict` 纯文本拒收写入原生 `role: "event"` **`strict_mode_nudge`**；`submit_turn_output` 依次校验 `outputSchema` 与宿主 `validate`；
     - Step ③b：`TaskBoard` 开启且 `requireCleanOnSettle !== false` 且存在未清 `in_progress` 时，至多注入一次原生 `role: "event"` **`task_board_settle_reminder`**；
     - Step ③c：在 `'open' | 'collaborative' | 'strict'` 全模式下评估可选宿主结算策略（`activeBinding.settlePreset` 选中的 `settlePresets` 或默认 `onBeforeSettle`，提供 `ctx.probe()`）——返回 `continue` 时在 `maxSettleBounces` 上限内写入原生 `role: "event"` **`completion_settle_feedback`** 留在本轮续跑；返回 `pause` 时置 `Paused(host_pause)`；返回 `settle` 时归零单轮软配额、同批物化 `stagedEvents` 并结案自身作为目标承接的 `delegation:*`，回归 `Idle`（或 `ephemeral` 非根自动进入 `Closed`）。
3. **`Paused`（四类受控驻留与统一恢复原语）**：承载 `user_interrupt`、`quota_paused`、`host_pause` 与 `implementation-drift`；驻留期间 `conversations.configure()` 原位静默更新不唤醒；`session.resume(id?)`（省略 `id` 严格作用于前台）与单锁整批原子预检 `session.resumeAll()` 统一返回 `ResumeResult`（`{ conversationId, turnId, status: "resumed" }` 或 `{ conversationId, status: "draining" }`）。

## 19.6 关键阶段 × 事件完备转移表

| 当前阶段 | 后台工具 / 委派正常结案 / HITL 结算 | 后台报错 / 审批失败 / 异常委派结案 | `followUp(B)` | `steer(B)`（含消息 vs 纯配置） | `interrupt(B?)` | `cancel` | `terminate()` |
|---|---|---|---|---|---|---|---|
| **`Idle`** | — | — | 含消息开新 Turn；纯绑定原地更新零幽灵轮 | 纯绑定原地更新零幽灵轮；含消息按入口规则处理 | 纯绑定原地更新；空集幂等无操作 | 幂等回 `Idle` | 非根不可逆终结子树至 **`Closed`**（根报 `409 cannot-close-root`） |
| **`BlockingCompact`** | 后台入 `deferredResults` + 补位 | 记录，待压缩后处理 | FIFO 入队 | 挂入待决队列，不打断压缩流 | **中断压缩流**回 `BoundaryCommit`（空集进 `Paused`） | 停流清场回 `Idle` / `ephemeral→Closed` | 收敛终结子树至 **`Closed`** |
| **`Sampling`** | 后台入 `deferredResults` + 补位 | 记录，**不掐断当前流** | FIFO 入队 | 挂入待决队列，**保全当前流** | **立即掐流**回 `BoundaryCommit`（空集进 `Paused`） | 停流子树清场（不终结 `persistent`） | 收敛终结子树至 **`Closed`** |
| **`Coalescing`** | 全完 `0ms` 转 `PairReceipts`；局部完按聚拢窗封口 | 局部报错走宽限窗；整批结项 `0ms` 封口 | FIFO 入队 | 含消息 **`0ms` 封口转 `BoundaryCommit`**；纯配置静默挂起不打断 | **`0ms` 抢占封口**转 `BoundaryCommit`（空集进 `Paused`） | 停调度、取消 HITL、清场 | 收敛终结子树至 **`Closed`** |
| **`SuspendedWait`** | `ask_user` / `observe` 唤醒转 `PairReceipts` | 目标失败结项转 `PairReceipts` | FIFO 入队 | 含消息唤醒 `observe`（纯配置静默挂起） | **抢占结项**（取消待决 `ask_user`）转 `PairReceipts → BoundaryCommit` | 取消挂起工具、HITL 与清场 | 收敛终结子树至 **`Closed`** |
| **`CompletionGate`** | 排空工具与本轮委派；有未读/未见回 `BoundaryCommit`，否则进 Step ③ | **即时抢占**：作废候选回 `BoundaryCommit` | FIFO 入队 | 含消息立即作废候选回 `BoundaryCommit`；纯配置静默挂起 | **作废候选**回 `BoundaryCommit`（空集进 `Paused`） | 作废候选、清场 | 收敛终结子树至 **`Closed`** |
| **`Paused`** | 后台已派发工具继续跑完入 `deferredResults` | 记录终态，保持暂停 | FIFO 入队（`quota_paused` 未提额报 `429`） | 解冻进 `BoundaryCommit`（`quota_paused` 未提额报 `429`；静默改参请用 `configure()`） | 非空解冻（受 `quota_paused` `429` 门控）；空集幂等留 `Paused` | 清场回 `Idle` / `ephemeral→Closed` | 收敛终结子树至 **`Closed`** |

## 19.7 有界实时观察流（`WatchStream` 18 事件族）与慢消费者自愈

宿主通过 `session.watch(scope?)` 订阅实时状态流，运行时为每个订阅者独立维护有界内存队列（上限 **`128` 条事件或 `1 MiB` 序列化字节**，已提交事件与瞬态预览共享同一预算，精确追踪 `lastDeliveredSeq`）：

1. **18 类统一事件族**：首帧 `snapshot`（含各对话 `model` / `effort?` / `activeHeadline` / `taskBoard` 摘要）、流式 `delta`（带 `blockIndex` 与 `sequence`）、轮次生命周期（`turn_started` / `turn_completed` / `turn_failed`［顶层透出净化 `details`］ / `turn_cancelled`）、对话状态 `conversation_state`（含 `pauseReason`/`pauseNote`）、**第 18 类 `conversation_binding`**（有效绑定变更，`changedFields` 升序 + 可选 `fallbackReason`）、工具 5 态 `tool`（含 `callId`、`<= 4096 B` `rawArguments` 与 `schedule`）、瞬态 `tool_progress`、**第 16 类步级 `usage`**（`attempt` 首次到达终态时零重读派生）、**第 17 类 `attempt_retry`**、HITL `interaction`、任务黑板 `task_board`、压缩成对事件（`compaction_started` / `compaction_settled`）以及动态表面变更（`tools_changed` / `skills_changed`）。
2. **非阻塞慢消费者隔离（`503 slow-observer`）**：积压超出 `128` 条或 `1 MiB` 时立即清空该订阅者未读缓冲并以 `503 slow-observer`（`details: { constraint: 'observation', lastCommitSeq }`）结流，不反压核心写入；调用方重连 `session.watch()` 即可从最新 `snapshot` 无缝恢复同步。
