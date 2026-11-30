# 19. 异步 ReAct 状态机与正交指令事务规范

> **架构状态说明**：本章作为对话执行层（[第 5 章](05-conversations.md)、[第 12 章](12-agent-communication.md)、[第 18 章](18-async-tool-scheduling.md)、[第 20 章](20-human-interaction-channel.md)）的总汇合规范，定义主对话与所有子对话 100% 同构的**前后台双平面并发自动机**、**五轨工具调度契约**、**四边界控制项 × 无序正交行为集（`Control × BehaviorSet`）三段式原子事务引擎**，以及集成 `CompletionPolicy` 原位校验门、旁路回执汇合与统一 `InteractionChannel` 等待的 **11 阶段推理状态机**。

## 19.1 四条核心执行公理

1. **公理一（全量工具调用统一经五轨调度器分流）**：对话内 100% 的工具调用（包括领域业务工具、跨对话协同工具、人机询问工具 `ask_user`、轮次契约交付工具 `submit_turn_output`、附件续读、历史召回与技能加载）统一进入 `ToolScheduler` 按五条具名轨道分流；挂起等待类内置工具在准入同一同步块内立即锁定采样等待租约，严禁产生 `queued/running` 占位回执。
2. **公理二（控制项定义切入时机，行为集定义无序正交事务）**：外部对话控制统一表达为 $\text{Directive} = \text{Control} \times \text{BehaviorSet}$，而外部对人询问与工具审批回执统一通过传输无关的 `session.interactions.resolve` 回填（并具备强制有限超时默认回退）。`followUp`、`steer`、`interrupt`、`cancel` 精确定义切入边界，跟随其后的 `BehaviorSet` 与数组排列顺序无关，经中断前联合预检后全有或全无地原子生效。
3. **公理三（`BoundaryCommit` 唯一状态变更漏斗）**：无论外部指令、收件箱跨对话来信、旁路延迟回执还是后台异步压缩视图在何时到达，所有对当前生效绑定（`activeBinding`）和对话消息历史的实质修改，均且仅在发起下一次模型采样前的唯一同步边界 `BoundaryCommit` 单行落盘生效，运行中途绝不发生上下文或配置撕裂。
4. **公理四（双平面解耦与单写日志协调）**：前台推理循环（`ReActLoop`，独占该对话采样权）与后台多轨工具调度器（`ToolScheduler`，跨步持续并发与自动补位）通过 `SessionJournal` 与 6 条显式跨平面信号协同。

## 19.2 双平面并发架构与 6 条跨平面协调信号

`ConversationRegistry` 中的每一个对话实例（无论是默认 `'main'` 还是任意层级的子对话）内部均由**指令事务预检层**、**前台 `ReActLoop` 状态机**与**后台 `ToolScheduler`** 三部分同构组成：

```mermaid
flowchart TB
    subgraph CtrlPlane["外部控制与 HITL 交互入口"]
      DIn["Directive = Control(followUp | steer | interrupt | cancel)\n× BehaviorSet(message | model | effort | tools | allowAskUser | ...)"]
      DCheck["无序正交槽归约 → 目标态兼容性与对话边界合理性联合预检"]
      HitlIn["InteractionChannel (session.interactions)\nPush/Pull 消费 + resolve(id, payload) + expiresAt 默认超时回退"]
      DIn --> DCheck
    end

    subgraph ForePlane["前台平面：ReActLoop 11 阶段推理状态机（独占本对话采样权）"]
      P_Idle["Idle 空闲待命"]
      P_Commit["BoundaryCommit 步前唯一事务汇合漏斗"]
      P_Compact["BlockingCompact 窗口溢出阻塞压缩"]
      P_Sample["Sampling 模型流式采样"]
      P_Admit["BatchAdmit 批次准入与分轨"]
      P_Wait["Coalescing 微批聚拢 / SuspendedWait 显式零采样挂起"]
      P_Pair["PairReceipts 原序唯一 role:tool 封口"]
      P_Gate["CompletionGate 在途排空与 CompletionPolicy.validate 门控"]
      P_Paused["Paused 受控驻留（空打断 / 成本水位挂起）"]
      P_Closed["Closed 归档终态"]

      P_Idle --> P_Commit --> P_Sample --> P_Admit --> P_Wait --> P_Pair --> P_Commit
      P_Commit --> P_Compact --> P_Sample
      P_Sample --> P_Gate --> P_Idle
      P_Gate --> P_Commit
      P_Commit --> P_Paused --> P_Commit
      P_Gate --> P_Closed
    end

    subgraph BackPlane["后台平面：五轨 ToolScheduler（跨步持续并发）"]
      Lanes12["ImmediateControl / SuspendWait (含 ask_user)\n0 业务槽位旁路直通"]
      Lanes345["ConcurrentPool (1..N 滚动补位，含 tool_approval 挂起)\nExclusiveSerial / ExclusiveTerminal"]
      DefBuf["deferredResults 待投递延迟结果集"]
      Lanes345 --> DefBuf
    end

    DCheck -- "即时抢占或边界排队" --> ForePlane
    DCheck -- "cancel 子树清场" --> BackPlane
    HitlIn <-- "ask_user / tool_approval 挂起与超时兜底结算" --> BackPlane
    P_Admit -- "1. ADMIT_BATCH" --> BackPlane
    DefBuf -- "2. CAPTURE_SCHEDULER_DELTA" --> P_Commit
    P_Sample -- "3. RECORD_MODEL_LATENCY" --> BackPlane
    P_Sample -- "4. RESPONSE_ADOPTED" --> DefBuf
    BackPlane -- "5. SCHEDULER_EVENT (完成/报错/排空)" --> P_Wait & P_Gate
    ForePlane -- "6. ABORT_SCHEDULER" --> BackPlane
```

前后台平面之间仅通过以下 **6 条精确定义的信号**耦合：

| 信号名称 | 传递方向 | 触发时机与精确状态效应 |
|---|---|---|
| **`ADMIT_BATCH(calls)`** | `BatchAdmit` → `ToolScheduler` | 将本步声明的工具调用送入五轨分流（可与前序步仍在运行的慢工具并存）；若包含 `SuspendWait` 调用（如 `ask_user`、`observe(wait=true)` 或按需挂载的 `background_task(wait)`），在入队同一同步块内递增 `activeWaits` 锁定挂起租约 |
| **`CAPTURE_SCHEDULER_DELTA()`** | `ToolScheduler` → `BoundaryCommit` | 读取当前在途状态差量通知（`<tasks view="active"|"settled"/>`）及 `deferredResults` 中尚未交付的后台终态结果 |
| **`RECORD_MODEL_LATENCY(ms)`** | `Sampling` → `ToolScheduler` | 工具规划轮（`stop === 'tools'`）完成采样时更新模型往返时延 EMA，驱动下一轮 `Coalescing` 自适应夹取聚拢窗口 |
| **`RESPONSE_ADOPTED(reqRef)`** | `Sampling` → `ToolScheduler` | 完整模型响应校验合法并落盘采纳，将该请求实际携带的延迟结果 `callRef` 标记为已交付并移出 `deferredResults` |
| **`SCHEDULER_EVENT(evt)`** | `ToolScheduler` → `Coalescing / SuspendedWait / CompletionGate` | 工具完成、报错、HITL 交互结算/超时回退或在途排空时通知前台重算聚拢窗、解除显式等待或触发 `CompletionGate` 失败抢占 |
| **`ABORT_SCHEDULER(reason)`** | 取消切面 → `ToolScheduler` | 当前轮或对话被 `cancel` 时停止新派发、将关联 `pending` HITL 交互单标为 `cancelled`、向运行中任务发取消信号并执行有界本地收尾 |

## 19.3 后台平面：五轨异步工具调度器（`ToolScheduler`）

### 19.3.1 内置工具优先识别与五条具名轨道

`ToolScheduler` 保持领域业务工具 Schema 100% 原样透传（不注入任何额外队列或屏障参数），在准入解析时按内置运行时工具身份与 `serialTools` 声明将每个调用唯一归入五条静态轨道之一：

| 调度轨道名称 | 覆盖的工具集合 | 槽位占用与并发规则 | 允许写占位回执转后台？ | 核心执行不变量 |
|---|---|---|---|---|
| **`ImmediateControl`**（即时控制轨） | `task_board`、`conversation_spawn`、`conversation_send`、`conversation_cancel`、`conversation_observe(wait=false)`、`background_task(status/list/cancel/detach)`、`search_skills`、`load_skill` | **0 业务槽位旁路**：不被任何在途慢工具阻塞 | **严禁**（纯内存/日志级快速操作，当步必产出真实终态回执） | 准入后在同一事件循环周期内优先执行并落盘终态 |
| **`SuspendWait`**（挂起等待轨） | **`ask_user`**、`conversation_observe(wait=true)`、`background_task(wait)` | **0 业务槽位旁路**：永不因 `1..N` 业务槽满而排队，同批其他慢工具照常后台并行 | **严禁**（等待工具自身绝不可返回 `queued/running` 占位回执） | **准入同步块内即锁定 `activeWaits += 1`**；`ask_user` 直至宿主 `interactions.resolve` 或 `askTimeoutMs` 到期产出“用户超时未回复”回执后释放锁 |
| **`ConcurrentPool`**（并发执行轨） | 普通领域业务工具、`conversation_ask` | 共享 `1..N`（`maxConcurrentTools`）并发槽位；自动迟绑定空闲槽并执行微任务级滚动补位 | **允许**（聚拢窗到期未结项则原位写极简 `running/queued` 占位回执转后台继续运行） | 命中 `tool_approval` 时释放 `1..N` 槽位在 `InteractionChannel` 等待；获批则派发执行，驳回或 `approvalTimeoutMs` 超时默认直接以错误回执失败结项 |
| **`ExclusiveSerial`**（排他串行轨） | `Profile.toolScheduling.serialTools` 指定工具、`read_artifact`、`recall_context` | 等待前置已入队的 `ConcurrentPool / ExclusiveSerial` 任务排空后独占运行 | **允许**（有前轮遗留慢工具未完时可先回 `queued` 占位；无前置在途任务时 `0ms` 直通） | 不阻塞同批或后续步的 `ImmediateControl` 与 `SuspendWait` 操作 |
| **`ExclusiveTerminal`**（独占终结轨） | 轮次契约交付工具 `submit_turn_output`（必须单调用独占批次） | 独占批次准入，进入 `CompletionGate` 待前置在途业务任务排空后执行 `outputSchema` 与宿主 `validate` | **严禁**（终结工具当步直接给出结项或校验反馈回执） | `submit_turn_output` 与其他工具同批混排时整批以 `invalid-batch` 同步拒绝 |

### 19.3.2 单个工具调用的“物理执行轴 × 上下文交付轴”双轴模型

每个 `call:<callRef>` 同时维护物理执行进度与上下文交付状态：
- 若在 `PairReceipts` 封口时刻物理执行已达终态（含 `ask_user` 已获回复/超时返回提示，或 `tool_approval` 被驳回/超时失败），直接原位写入真实有界回执并标为已交付；
- 若在 `PairReceipts` 时刻仍在后台运行、排队或等待工具审批（仅限后三轨且当前未锁定 `SuspendWait`），原位写入唯一定长占位回执（`{"status":"running"}` / `{"status":"queued"}`），待其后台真正完成（或审批超时失败）时转入 `deferredResults`，在后续 `BoundaryCommit` 经第 7 层一次性投递并由 `RESPONSE_ADOPTED` 确认核销。

## 19.4 控制与事务平面：四边界 `Control` × 无序正交 `BehaviorSet`

### 19.4.1 四个控制项的切入边界与作用范围

`session.directive` 支持寻址注册表内的**任意 `conversationId`**（省略时路由至当前 `foregroundConversationId`）：

| 控制项 `Control` | 允许的目标对话状态 | 切入执行边界 | 对当前生成流与等待窗的动作 | 对在途工具、HITL 交互单与后代子对话的波及范围 | 空 `BehaviorSet` 语义 |
|---|---|---|---|---|---|
| **`followUp`** | 任意未 `Closed` 的对话（含 `'main'` 与 `persistent` 子对话） | **下一 `Turn` 边界**（目标处于 `Idle` 时立即进入 `BoundaryCommit` 开启新 `Turn`；活跃时排入该对话的 `nextTurn` 队列） | 零打断，等待当前 `Turn` 自然完结 | 零波及 | **非法**（须含开启新轮次的 `message`） |
| **`steer`** | 处于 `Active` 或 `Paused` 的任意对话 | **当前 `Turn` 下一步安全边界**（保全正在吐字的 `Sampling` 流；携带 `message` 时 `0ms` 唤醒 `Coalescing` / `observe` 挂起 / `CompletionGate` / `Paused`） | **不中断**正在生成的模型流；流结束后在 `BoundaryCommit` 切入 | 零波及：本对话在途工具、待审 `tool_approval` 与父子兄弟对话照常运行 | **非法**（须至少包含一项变更行为） |
| **`interrupt`** | 处于 `Active` 或 `Paused` 的任意对话 | **即时流抢占边界（此刻立即切入）** | **立即中断**目标对话正在进行的 `Sampling` 回答流或 `BlockingCompact` 摘要流，或 `0ms` 抢占结项 `SuspendedWait`（含取消未决 `ask_user` 单） | **单对话流级隔离**：本对话已派发的后台在途工具照常继续跑；父、子、兄弟对话零波及 | **合法**：中断后不重发旧请求，直接驻留于 **`Paused(user_interrupt)`** |
| **`cancel`** | 任意未 `Closed` 的对话 | **子树终止清场边界（此刻立即清场）** | **立即中断**目标对话及其所有后代子对话的采样流与等待门 | **后代子树级联清场**：向目标发 `ABORT_SCHEDULER`（同批将未决 HITL 单标为 `cancelled`）、递归取消全部后代子对话 | **合法**：取消活跃工作退回 `Idle`（若设 `closeConversation: true` 则归档为 `Closed`） |

### 19.4.2 正交行为集（`BehaviorSet`）与三段式原子事务引擎

`BehaviorSet` 支持在同一次指令中无序组合以下正交变更项：

```ts
export type BehaviorItem =
  | { readonly type: 'message'; readonly content: string | readonly ContentPart[] }
  | { readonly type: 'model'; readonly model: string }
  | { readonly type: 'effort'; readonly effort: 'low' | 'medium' | 'high' | 'max' }
  | { readonly type: 'maxOutputTokens'; readonly maxOutputTokens: number }
  | { readonly type: 'instructions'; readonly preset: string }
  | { readonly type: 'tools'; readonly tools: readonly string[] }
  | { readonly type: 'allowAskUser'; readonly allowAskUser: boolean }
  | { readonly type: 'skills'; readonly skills: readonly string[] }
  | { readonly type: 'timeout'; readonly turnDurationMs: number }
  | { readonly type: 'sessionQuota'; readonly maxSessionTokens: number | null };
```

运行时强制执行**三段式正交事务处理**：
1. **无序属性槽归约（Commutative Reduction）**：将 `BehaviorItem[]` 映射至互不相交的属性槽，任意排列顺序生成逐字节一致的目标变更集；同一标量槽若传入两个冲突值，立即以 `400 conflicting-behaviors` 拒绝。
2. **中断前联合合理性预检（Joint Preflight）**：在真正中断在途流或写入队列**之前**，合成目标绑定 `B_next = merge(activeBinding, delta)`，联合核验目标对话存在且状态匹配控制项、`B_next.model` 在该对话 `Profile.models` 允许范围内且兼容 `B_next.effort`、`B_next.tools` 不超出该对话 `birthTools` 上限、以及窗口输出限额合法；任一失败立即抛错返回，在途生成流与日志保持零副作用。
3. **`BoundaryCommit` 单行原子应用**：到达切入边界时，将指令状态更新、`activeBinding` 变更（含按 `allowAskUser` 同源更新 `ask_user` 工具与第 4a 层提示词）与新增 `user` 消息打包进单行 JSONL 原子提交。

## 19.5 前台平面：`ReActLoop` 11 阶段同构状态机详解

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> BoundaryCommit: 认领 followUp 指令 / 收件箱来信自动唤醒
    BoundaryCommit --> Paused: 空 interrupt([]) / 成本水位挂起
    BoundaryCommit --> BlockingCompact: 新 activeBinding 下估算输入 E > B
    BoundaryCommit --> Sampling: 事务落盘 + 预算通过（达软水位时后台触发异步压缩 sideband）
    BlockingCompact --> Sampling: sideband 区间压缩完成且 E' <= B
    BlockingCompact --> BoundaryCommit: 被 interrupt 抢占
    Sampling --> BoundaryCommit: 被 interrupt 掐流抢占
    Sampling --> BatchAdmit: 模型返回 tool_calls
    Sampling --> CompletionGate: 模型返回无工具纯文本候选
    BatchAdmit --> SuspendedWait: 含 SuspendWait 挂起工具 (ask_user / observe(wait=true))
    BatchAdmit --> CompletionGate: 单独调用 submit_turn_output
    BatchAdmit --> Coalescing: 普通并发 / 串行 / 即时控制批次
    Coalescing --> PairReceipts: 整批完 / 聚拢窗到期 / 来信或打断抢占
    SuspendedWait --> PairReceipts: HITL 回复或默认超时回执 / 四源观察唤醒 / 打断抢占
    PairReceipts --> BoundaryCommit: 按声明原序写唯一 role:tool 回执封口
    CompletionGate --> BoundaryCommit: 有延迟结果需整合 / 后台工具或审批超时 FAILED 抢占 / CompletionPolicy 校验不通过 / 收到新消息
    CompletionGate --> Idle: 在途全排空且校验通过 (retention == 'persistent')
    CompletionGate --> Closed: 在途全排空且校验通过 (retention == 'ephemeral')
    Paused --> BoundaryCommit: 收到 steer 或带行为 interrupt
    BoundaryCommit --> Closed: cancel(closeConversation=true)
```

### 三个核心汇合与门控阶段的精确执行序

1. **`BoundaryCommit`（步前唯一汇合漏斗）的六步固定顺序**：
   - ① **排空收件箱（`inbox`）**：取出全部待投递的跨对话 `conversation_send` 来信；
   - ② **汇入待决旁路记录（`stagedBackfills`）**：取出运行中途完成的 `conversation_ask` 被问留痕，与第 ① 步合并生成单条合成 `assistant(tool_calls)` + 配对 `role: 'tool'` 消息（带 `synthetic: true` 与推理模型 `reasoning_content: ""`）；
   - ③ **应用待决 `Directive`**：合并更新 `activeBinding`，并追加真实外部 `role: 'user'` 消息；
   - ④ **暂停驻留判定**：若当前由空行为集 `interrupt([])` 切入或触及可选成本上限 `quota_paused`，立即驻留于 `Paused`（并通知父级 `DependencyWaitGraph`）；
   - ⑤ **上下文八层组装与动态预算核算**：调用 `ContextManager.assemble()`（拼接最新 `CompactionView` 与并发尾部消息，附带 `CAPTURE_SCHEDULER_DELTA()` 的即时通知与 `deferredResults`），按最新 `activeBinding.model` 核算输入 Token $E$；
   - ⑥ **水位分流**：若 $E > B$，转入 `BlockingCompact` 等待 `conversation.sideband` 压缩完成；若 $\text{ratio} \times B \le E \le B$，在后台非阻塞启动单飞压缩 `sideband`，前台立即进入 `Sampling` 发出请求。
2. **`CompletionGate`（排空、失败即时抢占与 `CompletionPolicy` 自愈门控）**：
   - **静默排空与后台失败/审批拒绝即时抢占**：当模型进入 `CompletionGate` 时，若本对话仍有后台工具（含正在 `InteractionChannel` 等待审批的 `tool_approval`）在途或仍有处于 `active` 态的直接子对话，保持零采样静默等待；等待期间一旦任意后台工具执行报错、审批被用户驳回或**因 `approvalTimeoutMs` 超时未批而自动判定失败**，**不再干等其余慢工具结束**，立即作废当前候选退回 `BoundaryCommit -> Sampling` 让模型及时知晓失败并调整方案。
   - **未读延迟结果整合**：全部在途任务排空后，若 `deferredResults` 中仍有模型尚未见过的终态结果，自动退回 `BoundaryCommit`（附带唯一一次 `allSettled: true` 标记）由模型整合最终答复。
   - **`CompletionPolicy` 全模式门控与 `TaskBoard` 防悬空守卫**：`strict` 纯文本自动触发纠正提示；`submit_turn_output` 依次执行 `outputSchema` 与宿主 `validate(candidate, ctx)`；若开启了 `TaskBoard` 且 `requireCleanOnSettle !== false`，对仍存 `in_progress` 悬空事务的修订版至多注入一次 `synthetic: true` 收口提醒；随后在 `'open' | 'collaborative' | 'strict'` 全模式下评估可选宿主结算策略（`activeBinding.settlePreset` 选中的 `settlePresets` 或默认 `onBeforeSettle`，提供含候选回复且保 Prefix KV Cache 的 `ctx.probe()`）——返回 `continue` 时在 `maxSettleBounces` 上限内以成对 `synthetic: true` `completion_settle_feedback` 留在本轮续跑（绝不假进 `Idle` 或提前唤醒父对话 `observe(wait=true)`），返回 `pause` 时置入 `Paused(host_pause)`，返回 `settle` 时清零单轮软配额退回 `Idle`（或 `Closed`）。
3. **`Paused`（受控驻留与上级协同联动）**：
   - 承载空行为集人工暂停（`user_interrupt`）、可选会话成本水位挂起（`quota_paused`）以及结算门控宿主挂起（`host_pause`，附可选 `pauseNote`）；驻留期间后台已派发工具照常运行完结，子对话进入 `Paused` 时立即唤醒父对话的 `conversation_observe(wait=true)`。

## 19.6 关键阶段 × 外部与内部事件完备转移表

| 当前阶段 | 后台工具完成 / HITL 结算或默认超时 | 后台工具报错 / 审批驳回或超时失败 | `followUp(B)` | `steer(B)`（含消息 vs 纯调参） | `interrupt(B?)` | `cancel(B?)` |
|---|---|---|---|---|---|---|
| **`Idle`** | — | — | 进 **`BoundaryCommit`** 开启新 Turn | 拒绝 `409 no-active-turn` | 幂等无操作 | `closeConversation` 为真则归档 **`Closed`** |
| **`BlockingCompact`** | 后台入 `deferredResults` + 补位 | 后台记录，待压缩后处理 | 入 `nextTurn` 队列 | 挂入待决队列，不打断压缩流 | **中断压缩流**回 **`BoundaryCommit`**（`B` 空进 **`Paused`**） | **中断压缩流**，清场回 **`Idle`/`Closed`** |
| **`Sampling`** | 后台入 `deferredResults` + 补位 | 后台记录，**不掐断当前回答流** | 入 `nextTurn` 队列 | 挂入待决队列，**保全当前流**，流完进 **`BoundaryCommit`** | **立即掐断回答流**进 **`BoundaryCommit`**（`B` 非空进 **`Sampling`**；`B` 空进 **`Paused`**） | **立即掐断流**，子树清场回 **`Idle`/`Closed`** |
| **`Coalescing`** | 全完 `0ms` 转 **`PairReceipts`**；局部完按聚拢窗封口 | 局部报错走宽限窗封口；整批结项 `0ms` 封口 | 入 `nextTurn` 队列 | 含消息 **`0ms` 转 `PairReceipts → BoundaryCommit`**；纯调参静默挂起 | **`0ms` 抢占转 `PairReceipts → BoundaryCommit`**（在途写占位回执；`B` 空进 **`Paused`**） | 停调度器、取消待决 HITL 单、子树清场 |
| **`SuspendedWait`** | `ask_user` 回复/超时回执或观察目标收敛转 **`PairReceipts`** | 观察目标失败结项转 **`PairReceipts`** | 入 `nextTurn` 队列 | 含消息唤醒 `observe`（对等待中的 `ask_user` 则挂入待决或由通道回填） | **抢占结项**（取消待决 `ask_user` 单）转 **`PairReceipts → BoundaryCommit`** | 取消挂起工具、HITL 单与子树清场 |
| **`CompletionGate`** | 静默等排空；全排空后有未读回 **`BoundaryCommit`**，否则过 `validate` 回 **`Idle`** | **异常/审批超时失败即时抢占**：立即作废候选回 **`BoundaryCommit`** | 入 `nextTurn` 队列 | 含消息立即作废候选回 **`BoundaryCommit`** | **立即作废候选**回 **`BoundaryCommit`**（`B` 空进 **`Paused`**） | 作废候选，子树清场回 **`Idle`/`Closed`** |
| **`Paused`** | 后台已派发工具继续跑完入 `deferredResults` | 后台记录终态，保持暂停 | 入 `nextTurn` 队列 | **立即解冻**进 **`BoundaryCommit`** 原子应用 `B` | `B` 非空解冻进 **`BoundaryCommit`**；`B` 空幂等留 **`Paused`** | 子树清场回 **`Idle`/`Closed`** |

## 19.7 端到端全机制协同推演验证表

以下时间线串联验证**快慢工具重叠补位、无消息热切模型、统一 `InteractionChannel` 下 `ask_user` 与 `tool_approval` 超时防阻塞回退、旁路异步压缩、挂起期间响应外部 `steer` 及 `strict` 契约原位自愈**：

| 时刻 | 事件或外部交互 | 前台阶段跃迁 | 后台调度与 HITL 通道状态（并发槽 $N=2$） | 架构不变量验证 |
|---|---|---|---|---|
| `0.0s` | 向 `'main'`（`allowAskUser: true`）提交 `followUp([message('排查并处置异常账单')])` | `Idle → BoundaryCommit → Sampling` | 空 | 同源挂载 `ask_user` Schema 与第 4a 层提示词 |
| `1.2s` | 模型同时声明 `[fetch_bills(15s), ask_user('是否包含跨境结算单？', timeout=10s)]` | `Sampling → BatchAdmit → SuspendedWait` | 槽1: `fetch_bills` 并发运行；`ask_user` 走 `SuspendWait`（0 槽位）写入 `InteractionChannel` | 等待用户回复期间不阻塞后台慢查询执行 |
| `11.2s` | 外部用户未在 10s 内回复 `ask_user` | `SuspendedWait → PairReceipts → BoundaryCommit → Sampling` | `InteractionChannel` 自动将该单标为 `timed_out`；`fetch_bills` 仍在槽 1 运行 | **零永久阻塞**：`ask_user` 自动返回用户超时未回复提示给 LLM，模型决定默认拉取全量继续推进 |
| `13.0s` | 模型调用带审批策略的领域工具 `freeze_account`（`approvalTimeout=10s`） | `Sampling → BatchAdmit → Coalescing` | `freeze_account` 向 `InteractionChannel` 投递 `tool_approval` 单并释放槽 2 | 审批挂起不占并发槽；宿主可通过 MQ/HTTP 拉取 `listPending()` |
| `23.0s` | 审批单超时未获确认（且 `fetch_bills` 已在 16.2s 完成入 `deferredResults`） | `Coalescing → PairReceipts → BoundaryCommit → Sampling` | `freeze_account` 跳过 `execute()` 收敛为 `approval_timed_out` 错误回执 | **安全默认拒绝**：未审批工具绝不盲目执行，自动以失败回执唤醒模型改出只读告警报告 |
| `25.0s` | 模型整合 `fetch_bills` 数据与未获批说明，完结本轮回到 `Idle` | `Sampling → CompletionGate → Idle` | 队列与通道全部排空，生成全会话静止 `SafePoint` | 全链路无僵尸挂起单，对话保持 `Idle` 可跨轮继续交互 |

## 19.8 有界实时观察流（`WatchStream`）与慢消费者自愈

宿主通过 `session.watch()` 订阅实时状态流，运行时为每个订阅者独立维护有界内存队列（上限 `128` 条事件或 `1 MiB` 序列化字节，并精确追踪已向该订阅者成功投递的 `lastDeliveredSeq`）：

1. **13 类统一事件契约**：连接建立首帧立即投递全量静止/运行快照 `snapshot`（含各对话 `activeHeadline` 与可选 `taskBoard` 计数摘要），随后按序推送活动摘要 `activity`、流式 `delta`、轮次生命周期（`turn_started` / `turn_completed` / `turn_failed` / `turn_cancelled`）、对话阶段跃迁 `conversation_state`（含可选 `pauseReason`/`pauseNote`）、工具状态 `tool`、全领域工具开放的瞬态进度 `tool_progress`（`ToolContext.reportProgress` 截断至 `512` 字符，零日志落盘）、HITL 交互状态 `interaction`、任务黑板变更 `task_board` 以及上下文压缩事件（`compaction_started` / `compaction_settled`）。
2. **非阻塞慢消费者隔离（`503 slow-observer`）**：慢速 UI 或网络阻塞消费者绝不反压 `SessionJournal` 提交或模型采样；一旦单订阅者积压超出 `128` 条或 `1 MiB` 预算，运行时立即清空该订阅者未读缓冲并以 `503 slow-observer`（`details: { constraint: 'observation', lastCommitSeq }`）闭合当前流，调用方只需重新调用 `session.watch()` 即可从首帧最新 `snapshot` 无缝恢复同步。
