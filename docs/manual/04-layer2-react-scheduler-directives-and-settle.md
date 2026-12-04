# 04 · Layer 2：ReAct 循环、五车道调度、正交指令与结算裁决

> 对应共同合同：[async-execution-engine@0.8.0](../../openspec/specs/async-execution-engine/spec.md) · [tool-conversations@0.16.0](../../openspec/specs/tool-conversations/spec.md)

Layer 2 是单对话的执行内核：将模型推理循环、异步多工具并行重叠、外部干预控制、单/整会话恢复与委派感知结算门控统一收敛在单一确定性状态机中。

---

## 1. 11 相位 `ReActLoop` 与 `BoundaryCommit` 单一漏斗

每个 `Conversation` 的运行状态由精确的 11 相位枚举（`ReActPhase`）刻画，所有持久状态变更仅在唯一汇合漏斗 **`BoundaryCommit`** 单批原子落盘：

```text
Idle ──(submit/followUp/inbox/delegate)──► BoundaryCommit ──(超0.95硬水位或上游溢出)──► BlockingCompact
  ▲                                            │   ▲                                        │
  │                                            │   └────────────────────────────────────────┘
  │                                            ▼
  │                                         Sampling ──(无工具调用)──► CompletionGate ──(settle)──► Idle / Closed
  │                                            │                         │   │   │
  │                                       (含toolCalls)      (委派未结)  │   │   └──(pause)──► Paused(host_pause)
  │                                            ▼                ▼        │
  │                                       BatchAdmit      SuspendedWait  │ (delegation_settled / continue)
  │                                            │           (Step ② 委派)  ▼
  │                       ┌────────────────────┼──────────────────► BoundaryCommit (原生 role:event 续跑)
  │                       ▼                    ▼
  │                 SuspendedWait         Coalescing        (全部立即终态)
  │               (ask_user / wait)    (并行重叠与合并窗)          │
  │                       │                    │                   │
  │                       └────────────────────┴───────────────────▼
  │                                                          PairReceipts ──► BoundaryCommit (下一步采样)
  │
  └──(cancel / interrupt([]))──► Paused(user_interrupt) / Idle / Closed
```

### `BoundaryCommit` 单一漏斗铁律
每次进入下一次 `Sampling` 前，`BoundaryCommit` 在单次 `Journal.append` 批次内按确定顺序原子完成：
1. **两档面解析与绑定回落物化**：轮次启动（Turn Start）时锁定本轮不可变核心面 `pinnedCore`（`providers`、`profiles`、`registeredTools`、`skills`、`workspaceInstructions`）；实时结合 `HostSurfaceSnapshot.toolGroups` 与三层覆盖栈解析有效工具集，按差量在 Layer 7 附带 `<tool_changes>` 通知；若持久化 `activeBinding` 或已消费排队增量中的 `(model, effort)` 因配置变更失效，经 `bindingFallback`（`phase: 'execution'`）原子物化回落绑定并对账 `BINDING_KEY`（发射带 `fallbackReason` 的 `conversation_binding` 事件）；
2. **认领待决 `steer` 与同轮 `route_handoff`**：按序合并待决 `steer` 变更（纯配置不打断在途工具等待）；在暂停/配额检查之后，若历史尾部为真实 `role: 'tool'` 回执且其所属助手步发生实际路由变更（`(model, modelBindingHash)` 变化，纯 `effort`/`maxOutputTokens` 不触发），原子追加单条原生 `role: 'event'`（`event: 'route_handoff'`）防跨模型重复执行工具；
3. **物化原生 `role: 'event'` 队列**：按序物化 `stagedEvents`（如 `conversation_consulted`）、排空待交付 `Inbox` 来信（`conversation_inbox_delivery`）、交付未见已结案委派（`delegation_settled`）与迟到工具调度结果（`tool_scheduling_results`），严格维护全局不变量 **`lifecycle === 'idle' => stagedEvents.length === 0`**；
4. **合并 `CompletionGate` 原生事件反馈**：注入 `strict_mode_nudge`、`task_board_settle_reminder` 或 `completion_settle_feedback`；
5. **后台压缩无锁尾拼接**：若后台压缩已提交更新的 `CompactionView`，按 `CompactionView + RawTail` 拼接；
6. **配额与硬水位检查**：核验 Tier 3 `maxSessionTokens` 确认下界（超限停入 `Paused(quota_paused)`）与 Tier 1 单轮配额；若启用了 `Profile.context.compaction` 且估算上下文超出 `blockingLimitRatio`（默认 `0.95`），转入 `BlockingCompact`（先单飞汇合在途后台压缩）；
7. **主采样上游 `context-overflow` 单次阻塞压缩重发**：若主采样步骤遇上游真实 `context-overflow`，在校验 `compaction` 已启用、`maxTurnModelCalls` 与 `turnDurationMs` 有余量后执行单次 `BlockingCompact`（汇合在途后台压缩并支持 0ms 取消/打断抢占），压缩成功后新建全新冻结 `request:<newRef>` 重发且**不重复扣减 `maxTurnSteps`**（捕获压缩错误不掩盖原溢出错）。

---

## 2. 唯一五车道自动重叠 `ToolScheduler`

当模型单步发出多个 `tool_calls` 时，内核在 `BatchAdmit` 阶段按工具性质自动分流至五条正交车道，**对业务工具零 Schema 污染**：

| 车道 | 典型工具 | 并发槽位与调度语义 |
|---|---|---|
| **1. `ImmediateControl`** | `task_board`、`search_tools`、`search_skills`、`load_skill`、`background_task(status/cancel/list/detach)`、`conversation_spawn`、`conversation_configure`、`conversation_cancel`、`conversation_terminate`、`conversation_observe(wait=false)`、`conversation_delegate`、`conversation_send` | **零槽位占用**，控制与编排原语瞬时/短锁收敛，不阻塞也不消耗 `maxConcurrentTools` |
| **2. `SuspendWait`** | `ask_user`、`conversation_observe(wait=true)`、`background_task(wait)` | **零槽位挂起**，事件驱动等待，绝不阻塞同批兄弟工具，也不占用 `ConcurrentPool` 槽位 |
| **3. `ConcurrentPool`** | 普通本机与 MCP 领域工具、`conversation_ask` | 受 `Profile.toolScheduling.maxConcurrentTools` 有界并发池控制；等待 `tool_approval` 期间**立即释放并发槽位**供其他已就绪工具先行 |
| **4. `ExclusiveSerial`** | 列入 `Profile.toolScheduling.serialTools` 的工具、`read_artifact`、`recall_context` | 排空前序后严格串行独占执行，与同批及后续调用不重叠 |
| **5. `ExclusiveTerminal`** | `submit_turn_output` | 轮次终结门控工具，等待同批证据工具完成并触发 `validate` 与 `CompletionGate` |

### 自适应合并窗、纯配置零打断、3 点复检与后台长任务
- **原序配对（`PairReceipts`）**：无论并行工具实际完成顺序如何，写入历史的 `role: 'tool'` 回执严格按模型声明顺序一一配对。
- **安全边界纯配置不打断在途工具**：三语言 `wait_for_round` 统一以 `hasInterruptiveBoundary() || wakeableInbox` 判定提早唤醒，因此纯配置 `steer` 或 `conversations.configure()` **绝不提前打断在途工具批合并等待或吐出伪 `"running"` ACK**。
- **3 点原子执行前复检（防热禁用/Schema 漂移误执行）**：每个冻结请求记录 `FrozenRequest.toolFingerprints` 并绑定至 `CallRecord.toolFingerprint`；调度器在 ① **`BatchAdmit` 准入点**、② **审批恢复点**、③ **宿主 `execute` 派发前瞬间**（持短锁递增 `inFlight` 保障 `updateSurface().retired` 零漏算）原子复检：
  - 目标工具已被禁用或热删 → 零宿主调用，返回结构化 `isError: true` 回执 **`tool-disabled`**；
  - `fingerprint` 与冻结指纹不一致 → 零宿主调用，返回 **`tool-changed`**；
  - 仅执行闭包同 Schema 刷新 → 无缝调用新闭包。
- **按需后台化与活跃保持**：只要当前对话仍有未结束后台任务，即使来源动态工具组被禁用或移除，内置 `background_task` 仍保持挂载直至排空（找不到目标任务三语言统一报 **`404 background-task-not-found`**）。

---

## 3. 正交指令事务、统一 5 动词句柄、`configure()` 与 `resume`/`resumeAll`

### 3.1 `ConversationHandle` 统一 5 动词（Pre-1.0 冻结）

三语言 `ConversationHandle` 统一暴露五个正交提交/控制动词（TypeScript 已移除旧版多态追尾快捷方法；任意 `DirectiveBehavior[]` 追尾统一使用 `conv.directive('followUp', behaviors, options)`；Rust 同步补齐 `steer`/`steer_message`/`interrupt` 及全部编译期 `Send` 保证）：

| 动词 | TypeScript | Python | Rust | 语义 |
|---|---|---|---|---|
| **`submit`** | `conv.submit(content, opts?)` | `conv.submit(content, request_id=...)` | `conv.submit(&str, req_id?)` / `submit_parts(Vec<ContentPart>, req_id?)` | 提交用户消息（纯文本或图文块数组），按 FIFO 追尾或立即启轮 |
| **`steer`** | `conv.steer(msgOrBehaviors, opts?)` | `conv.steer(behaviors_or_content, request_id=...)` | `conv.steer(behaviors, req_id?)` / `steer_message(&str, req_id?)` | 安全边界增量切入；`idle` 纯绑定原位更新；`paused` 唤醒续跑（`quota_paused` 超额报 `429`） |
| **`interrupt`** | `conv.interrupt(behaviors?, opts?)` | `conv.interrupt(behaviors?, ...)` | `conv.interrupt(behaviors, opts)` | 掐断在途流；空数组 `interrupt([])` 驻留 `Paused(user_interrupt)` 并按 `WUNTRACED` 结案承接委派 |
| **`directive`** | `conv.directive(control, behaviors?, opts?)` | `conv.directive(control, behaviors, ...)` | `conv.directive(control, behaviors, opts)` | 通用正交控制入口（含 `followUp` 多行为组合） |
| **`cancel`** | `conv.cancel(opts?)` | `conv.cancel(cascade_children=..., request_id=...)` | `conv.cancel(cascade_children, req_id?)` | 仅停止在途工作与回收排队项（**不终结 `persistent` 对话**；全部取消错误统一 HTTP `499 cancelled`） |

### 3.2 `idle` 态严格持久化 FIFO 与 `1 delegation = 1 dedicated Turn`

每条 `Directive` 严格经过 **① 交换归约**（同槽冲突统一报 **`400 conflicting-behaviors`**）→ **② 中断前联合预检（Joint Preflight）** → **③ 切入边界原子提交**：
- **活跃态（`active`）**：`steer`/`interrupt` 在 `activeBinding → queued interrupt → queued steer` 基线上投影，`followUp` 继续按 FIFO 叠加待消费 `followUp`；活跃态切模型须同时通过 `pinnedCoreSurface` 与 `liveSurface` 双重校验。
- **空闲态（`idle`）严格持久化 FIFO（`v0.20.0` 三语言统一）**：`Joint Preflight`、`configure()` 排队折叠与 `drain` 排空均**严格按持久化 FIFO 顺序（`(sequence/order, createdAt, requestId)`）重放未消费排队 `pending-directive`，不再按 `interrupt > steer > followUp` 二次重排**。
- **轮后排空与专责委派轮**：
  1. 连续吸收队首全部纯绑定（无 `message` 且非委派）排队指令，逐条经 `bindingFallback` 校验合并至 `activeBinding` 并对账 `BINDING_KEY`；
  2. 若下一项为含 `message` 的 `followUp` 或一条排队正式委派 `delegation`，弹出该**唯一**项开启单个独立 `Turn`（若为委派项，原子写入 `role: 'event'` `delegation_assigned` 并将 `delegation:<callRef>` 推进为 `status: 'running', targetTurnId`；其余排队项留待本轮结束后继续 FIFO 排空，绝不混批吸收）；
  3. 若队列仅含纯绑定项：存在无挂起 `ask_user` 的 `wake: 'always'` 收件箱时开启单次唤醒轮；否则保持 `lifecycle: 'idle'`（零幽灵轮）并在全会话 `pointReady` 时补发安全点。
- **`quota_paused` 预检门控**：对 `paused(quota_paused)` 且确认下界仍 `>= effectiveMaxSessionTokens` 的对话，除 `cancel` 与空 `interrupt([])` 外任何唤醒性 `directive()` 均在联合预检零副作用返回 **`429 session-token-quota-reached { limit, actual }`**。

### 3.3 11 个无序正交行为槽与 `DirectiveOptions`

| `type` | 载荷 | 运行期生效规则 |
|---|---|---|
| `'message'` | `{ content: string \| InputContentPart[] }` | 注入纯文本或图文多模态用户消息（纯文本模型含图报 `400 modality-not-supported`） |
| `'model'` | `{ model: '<provider>/<model>' }` | 须属于 `Profile.models.allowed`（报 `400 model-not-allowed { model, allowedModels }`）；切换模型省略 `effort` 时清除不兼容继承 `effort` 为 `null` 并钳位继承 `maxOutputTokens` |
| `'effort'` | `{ effort: ReasoningEffort \| null }` | 字符串须属于目标模型 `reasoningEfforts`（报 `400 effort-not-allowed { effort, model, supportedEfforts }`）；`null` 清空 |
| `'maxOutputTokens'` | `{ maxOutputTokens: number \| null }` | 正整数不超模型上限（越界报 `400 invalid-sampling { maxOutputTokens, limit }`）；`null` 回落钳位 Profile 默认 |
| `'instructions'` | `{ preset?: string \| null }` | 切换或清除 `Profile.instructionPresets` 预设（未注册报 `400 invalid-instruction-preset`） |
| `'settlePolicy'` | `{ preset: string \| null }` | 热切或关闭 `CompletionGate` 命名预设（未注册报 **`400 invalid-settle-preset`**） |
| `'tools'` | `{ tools: string[] \| null }` | 收窄为当前 `toolPool` 子集（越界报 `403 tool-outside-pool`）；`null` 解除收窄 |
| `'allowAskUser'` | `{ allowAskUser: boolean }` | 单调受限：仅当 `Profile.humanInteraction.allowAskUser === true` 时可设为 `true`（否则 `400 invalid-directive`） |
| `'skills'` | `{ skills: string[] }` | 切换当前对话固定技能列表（Layer 3） |
| `'timeout'` | `{ turnDurationMs: number \| null }` | 调整或取消当前对话 `turnDurationMs` |
| `'sessionQuota'` | `{ maxSessionTokens: number \| null }` | 动态调整或解除会话级 Tier 3 Token 水位 |

- **`DirectiveOptions` 允许键**：仅 `{ requestId?, branchId?, reclaimQueuedInputs?, cancelRunningTools?, cascadeChildren?, discardUncommittedDraft? }`（`session.directive` 另接受 `conversationId?`）。TypeScript 严格校验未知键，传入已移除的旧字段将直接报 **`400 invalid-input`**（永久终结非根子树请使用 `conv.terminate()` / `conversations.terminate(id)`）。

### 3.4 冻结的单目标 `session.resume(id?)` 与整会话原子 `session.resumeAll()`

三语言在 `v0.20.0` 彻底统一 `resume` 与 `resumeAll` 的目标选择、配额预检、原子提交与结构化回执 `ResumeResult`：

```ts
type ResumeResult =
  | { readonly conversationId: string; readonly turnId: string; readonly status: 'resumed' }
  | { readonly conversationId: string; readonly status: 'draining' };
```

- **`session.resume(conversationId?)` / `conv.resume()`**（Python 位置参数或关键字参数均可）：
  - 前置校验会话已打开且 `ensureCompatible()` 通过；**省略 `conversationId` 时三语言严格仅作用于当前 `foregroundConversationId`**（若后台专家暂停而前台为 `idle` 且无可排空队列，无参 `session.resume()` 报 `409 not-paused`，绝不误唤醒后台专家）；
  - 状态矩阵：不存在 → `404 conversation-not-found`；已关闭/关闭屏障 → `409 conversation-closed`；`paused(quota_paused)` 且确认下界 `>= effectiveMaxSessionTokens`（按目标所属 Profile 回落）→ **`429 session-token-quota-reached { limit, actual }`**；其他 `paused` → 恢复原轮并返回 `{ conversationId, turnId, status: 'resumed' }`；`idle` 且有待排空 `pending-directive` 或无挂起 `ask_user` 的 `wake: 'always'` 收件箱 → 启动排空并返回 `{ conversationId, status: 'draining' }`；其余 `idle`/`active` → **`409 not-paused { conversationId, lifecycle }`**。
- **`session.resumeAll()` / `session.resume_all()`（单锁原子批量恢复与排空）**：
  1. 前置校验会话已打开且 `ensureCompatible()` 通过（**即便当前 0 个可恢复目标，漂移会话仍必报 `409 implementation-incompatible`，绝不静默返回 `[]`**）；
  2. 在单一串行提交锁内按 `conversationId` ASCII 升序扫描活跃分支全部未关闭且非关闭屏障中的候选目标（`paused` 或有待排空工作的 `idle`）；为空时幂等返回 `[]`；
  3. **整批原子预检（零半数唤醒）**：在写提交任意目标前，先对批次内全部 `paused(quota_paused)` 目标逐一按其所属 Profile 校验 `effectiveMaxSessionTokens`（任一超限整批原子拒收 `429 session-token-quota-reached { limit, actual }`），并同步完成全部 `paused` 目标的 `bindingFallback` 预检；
  4. 在同一持锁区间原子提交全部 `paused -> active` 迁移（含 HITL 结算、回落绑定物化与 `waitGraph` 镜像边同步）并标记 `idle` 目标排空；放锁后启动驱动并返回 ASCII 升序的 **`ResumeResult[]`**（两种回执均仅承诺已原子启动动作，不等待整轮结束）。

---

## 4. 通用 `CompletionGate` 结算裁决器（含 Step ② 委派完成门）

`CompletionPolicy` 的三种模式（`'open'`、`'strict'`、`'collaborative'`）统一通过四步顺序流水线完成轮次结算：

### 4.1 Step ② 委派驱动完成门（O(本轮委派数) 索引查询）

当对话 `P` 的本轮 `delegatorTurnId` 产生候选输出时，`CompletionGate` Step ② 通过按 `(delegatorCid, delegatorTurnId)` 索引化的定向查询（零全历史 `delegation:*` 扫描与盘读），仅检视**本轮实际发出的正式委派记录 `delegation:<callRef>`**（彻底解耦于对话树 `parentId`，宿主独立唤醒长驻子对话绝不阻塞 `P`），并严格遵循**唯一 4 级优先级**（进门与每次唤醒共用）：

1. **异常/暂停抢占优先**：若存在尚未被 `P` 见过的已结案异常/暂停委派（`status ∈ { 'failed', 'cancelled', 'closed', 'paused' } && !deliveredToDelegator && !observedByDelegator`）→ 立即作废旧候选返回 `ReenterBoundary`，在 `BoundaryCommit` 写入原生 `role: 'event'` `delegation_settled`；
2. **等待未结案委派（`SuspendedWait` + POSIX `SIGTTIN`）**：否则若存在 `status ∈ { 'queued', 'running' }` 的未结案委派 → 进入 `SuspendedWait`（正常 `completed` 的兄弟委派绝不抢占未完成委派），按 `cancel > hasExternalBoundary(排除纯配置 steer) > stateChange > turnDurationMs` 竞态等待；
   - **POSIX `SIGTTIN` 严格非空传递 HITL 冻表**：当且仅当本轮全部未结案委派均满足递归谓词 `isDelegationHitlBlocked`（目标处于 `active` 且自身存在 `pending` `interaction:*`，或目标也处于 Step ② 等待且其非空未结案子委派全部递归满足）时，自动冻结 `P` 的 `turnDurationMs` 活跃计时时钟；`interaction:*` 变更、`delegation:*` 变更与进出 Step ② 均触发双向 `stateChange` 唤醒保障即时冻结/解冻；
3. **单批整合交付正常结局**：否则（本轮全部委派均已结案）若存在任意未见已结案委派 → 作废旧候选返回 `ReenterBoundary`，单批写入 `delegation_settled` 给 `P` 一次整合修订机会；
4. **已观测直通**：否则（无委派，或全部委派均已交付/经 `conversation_observe` 见过 `lastTurnId === targetTurnId` 标记 `observedByDelegator = true`）→ 直通 Step ③，**零额外模型采样**。

> **POSIX `WUNTRACED`、OTP `DOWN` 与 QNX 迟到隔离**：
> - **`WUNTRACED`**：受委派目标进入任意 `'paused'` 态时，在同一原子批次内将其运行中委派与队列中带 `delegationRef` 的排队委派（保留普通宿主 `followUp`）结案为 `status: 'paused', pauseReason` 并立即唤醒 `P`；后续宿主 `resume(target)` 完成绝不二次唤醒 `P`。
> - **OTP `DOWN`**：目标被 `terminate()` 或 `ephemeral` 关闭时，保留当轮真实终态并将其余未结委派结案为 `'closed'`。
> - **QNX 迟到回复隔离**：若发起轮 `delegatorTurnId` 已结束（`408`/取消/终结/恢复），目标迟到结案仅记录持久化结局审计，**绝不唤醒已 `'idle'` 的 `P` 或串入 `P` 的后续新轮**。

### 4.2 Step ③ 契约模式、`TaskBoard` 守卫与宿主 `onBeforeSettle`

1. **Step ③a（`strict` 模式纯文本拒收）**：模型漏调 `submit_turn_output` 时，写入原生 `role: 'event'` **`strict_mode_nudge`** 留在本轮纠正，零伪造 `role: 'user'`。
2. **Step ③b（`TaskBoard` 防悬空守卫）**：启用了 `TaskBoard` 且 `requireCleanOnSettle === true`（默认）且仍有 `in_progress` 项时，写入原生 `role: 'event'` **`task_board_settle_reminder`**（`meta: { rev }`，每个修订号至多提醒一次）。
3. **Step ③c（宿主裁决 `onBeforeSettle` / `settlePresets`）**：`activeBinding.settlePreset` 为字符串用对应预设、`null` 跳过、`undefined` 用 `onBeforeSettle`。`TurnSettleContext` 提供只读 `candidate`、`bounceCount`、`maxSettleBounces`、`preset`、`conversationMetadata`、`taskBoard`、`signal` 与零污染 **`ctx.probe(...)`**（默认 `toolsMode: 'inherit'` 命中 KV Cache，可选 `'disabled'`）。

| `SettleDecision` 返回值 | 运行时精确行为 |
|---|---|
| `{ action: 'settle', normalizedOutput? }` | 放行结项，提交 `turn_completed` 并回 `idle`（`ephemeral` 回 `closed`） |
| `{ action: 'continue', feedback, source? }` | 绝不提前进 `idle` 或唤醒观察者；写入原生 `role: 'event'` **`completion_settle_feedback`**（JSON `{ action: 'continue', feedback, bounceCount, maxBounces, preset? }`）留在本轮继续推理；达到 `maxSettleBounces` 收敛 |
| `{ action: 'pause', reason? }` | 安全置入 **`Paused(host_pause)`** 并持久化 `pauseNote = reason`，保留待结算候选状态（同时按 `WUNTRACED` 结案自身承接的委派） |

### 4.3 `Paused(host_pause)` 冷恢复无损重入

进入 `Paused(host_pause)` 后即使进程重启冷打开，再调用 `session.resume()` 或发送 `steer` 解冻：
- 若宿主通过 `steer([{ type: 'settlePolicy', preset: null }])` 关闭门控，原已通过 `submit_turn_output` 校验的候选**无需模型重调工具**即可直接结算完成；
- 若保持门控开启，则以原候选重新进入 `CompletionGate` 复审或按新 `steer` 指示继续修正。

### 4.4 实战用法：用 `CompletionGate` 实现自定义 Goal 收敛循环

```ts
// TypeScript：声明带可热切 Goal 预设的 Profile
const goalProfile = defineProfile({
  id: 'goal-worker',
  instructions: 'Complete the assigned engineering goal thoroughly.',
  models: { default: 'anthropic/sonnet' },
  tools: ['run_tests', 'edit_file'],
  taskBoard: true,
  completion: {
    mode: 'open',
    maxSettleBounces: 6,
    settlePresets: {
      'strict-goal': async ctx => {
        const verdict = await ctx.probe<{ achieved: boolean; gap: string }>({
          prompt: 'Inspect the candidate reply and tool evidence. Is the user goal 100% verified by test output?',
          outputSchema: {
            type: 'object',
            properties: { achieved: { type: 'boolean' }, gap: { type: 'string' } },
            required: ['achieved', 'gap'],
          },
        });
        if (verdict.output.achieved) return { action: 'settle' };
        if (ctx.bounceCount >= 4) return { action: 'pause', reason: `Need human review: ${verdict.output.gap}` };
        return { action: 'continue', feedback: `Goal gap remains: ${verdict.output.gap}`, source: 'goal-judge' };
      },
    },
  },
});

// 运行期通过统一 directive('followUp', behaviors) 按需激活 Goal 预设并提交任务：
await conv.directive('followUp', [
  { type: 'settlePolicy', preset: 'strict-goal' },
  { type: 'message', content: 'Implement and verify storage migration.' },
]);
// 若进入 Paused(host_pause)，人工确认后关闭门控直接放行：
await conv.steer([{ type: 'settlePolicy', preset: null }]);
```
