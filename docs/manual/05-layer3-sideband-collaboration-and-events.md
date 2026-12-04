# 05 · Layer 3：旁路原语、原生运行事件、八协作工具与收件箱投递

> 对应共同合同：[sideband-and-collaboration@0.6.0](../../openspec/specs/sideband-and-collaboration/spec.md) · [conversation-delegation@0.12.0](../../openspec/specs/conversation-delegation/spec.md)

Layer 3 解决多智能体系统最棘手的四个工程难题：**可配置双模式的非侵入旁路分析**、**Schema v7 一等公民 `role: "event"` 原生系统事件**、**监督树与委派等待解耦的八正交跨对话工具**，以及**无歧义的宿主异步收件箱投递 `postToInbox()`**。

---

## 1. `conversation.sideband()` 双模式三阶段引擎与 `probe()`

`conversation.sideband(spec)` 是跨对话咨询（`conversation_ask`）、选择性上下文压缩（Layer 4）、结算裁判（`ctx.probe()`）与宿主自定义旁路任务的统一内核原语，**严格单次采样、零工具执行循环、永不携带 Layer 7 尾部通知、绝不推进主对话 `<tool_changes>` 基准**。

### 1.1 三阶段执行协议、异常收口与 `whenIdle()` 归属

| 阶段 | 锁与并发边界 | 精确机制 |
|---|---|---|
| **Stage 1 · `captureSnapshot`** | 短锁同步捕获，**零阻塞前台推理** | 捕获目标对话最新闭合 `ContextUnit` 边界（`snapshotSeq`、`snapshotMsgIndex`）、当前 `activeCompactionView`、精确 `systemPrefix`、按内存 `bindingFallback` 解析后的有效模型与钳位 `maxOutputTokens`、有效 `tools` 与可见消息列表（含在途 `stagedEvents` 使连续两次旁路留痕立即可见） |
| **Stage 2 · `isolatedSample`** | **完全锁外**并发网络采样，计入目标对话在途旁路追踪 | 按 `toolsMode: 'inherit' \| 'disabled'`（默认 `'inherit'`）发送单次模型请求；若指定 `outputSchema` 则严格校验 JSON Schema（失败三语言统一报 **`400 invalid-output`**）；**采样成功后先原子提交 `request.result` 与 `attempt(succeeded)` 再进入 Stage 3**；用量纳入 Session 总用量，严禁消耗 Tier 1 单轮配额 |
| **Stage 3 · `onComplete(output, commit)`** | **在 `commitMutex` 之外执行回调**，返回后入锁单批提交 | 回调在 `commitMutex` 之外接收单次有效且回调结束后立即密封的 `SidebandCommit`（逃逸句柄再调三语言统一报 **`409 sideband-sealed`**），防止回调内调 `updateSurface`/`setOverrides` 死锁；若 `onComplete` 抛错则将 `sideband:<runId>` 结案为 `failed` 并丢弃暂存写回；目标已关闭/关闭屏障或分支已 `rewind` 切换则跳过写入。**全三语言按 `conversationId` 追踪在途 `sideband`/`probe`（Rust 采用 RAII `Drop` 守卫防取消泄漏），`conv.whenIdle()` 与 `session.whenIdle()` 均零轮询等待目标归属的在途旁路收口** |

### 1.2 双模式 `toolsMode: 'inherit' | 'disabled'`

`sideband`、`probe`、`SettleProbeOptions` 与 `Profile.context.compaction` 统一支持可选字段 **`toolsMode`**（默认 `'inherit'`）：

| 模式 | 出站请求与预算语义 | 典型场景 |
|---|---|---|
| **`'inherit'`（默认）** | 原样携带目标对话经三层覆盖栈解析后的完整有效 `tools` 定义数组并显式设置协议层 **`tool_choice: 'none'`**，零工具执行且保障远端 Prefix KV Cache（BP1/BP2/BP3）完整命中 | 与主对话同模型时的结算裁判 `ctx.probe()`、同模型压缩与跨对话问答 |
| **`'disabled'`** | **彻底省略出站请求中的 `tools` 与 `tool_choice`**，上下文预算亦不计入工具 Schema 开销；闭合历史中的工具调用与回执在出站投影阶段**确定性折叠为带标记纯文本块（完整保留 `assistant.content`）**，避免上游因缺 `tools` 报 HTTP 400 | 切换廉价小模型旁路分类/压缩、工具池庞大需极限省 Token 或不兼容 `tool_choice: 'none'` 的网关 |

### 1.3 `SidebandCommit` 受控写回与 `stagedEvents` 静止不变量

`SidebandCommit` 仅开放三项受控原子写回操作（密封后调任一方法报 **`409 sideband-sealed`**）：
1. **`recordEvent(spec)`**（Python/Rust `record_event(spec)`，接受 `{ event, content, meta?, parts? }`）：
   - 严格校验 `spec.event` 属于 **9 类持久化规范事件白名单 `PERSISTENT_RUNTIME_EVENT_KINDS`**，拒收未知事件名、3 类瞬态专属名、伪造 `createdAt` 或未知键（报 `400 invalid-input`）；
   - 维护全局不变量 **`lifecycle === 'idle' => stagedEvents.length === 0`**：
     - 目标已 `'closed'` 或处于关闭屏障中：静默跳过（零孤儿写入）；
     - 目标处于 `'idle'`：直接原子物化为一条持久化 `role: "event"` 主历史消息（保持 `stagedEvents = []` 与 `pointReady` 完整）；
     - 目标处于 `'active'` 或 `'paused'`：原子追加至持久化 `stagedEvents` 队列（对后续 `sideband` 快照立即可见），并在下次 `BoundaryCommit` 或任意迁回 `'idle'` 的提交（`completeTurn`/`failTurn`/`cancel`/`recover`）中按序物化为主历史消息并清空 `stagedEvents = []`。
2. **`commitCompactionView(view)`**：校验目标分支未变且 `view.snapshotSeq > current.coveredThroughSeq` 时 CAS 原子落盘最新压缩视图，过期候选静默丢弃。
3. **`setConversationMeta(namespace, value)`**：原子更新对话级非历史命名空间元数据。

### 1.4 零污染只读探针 `conversation.probe()`

`conv.probe({ prompt, outputSchema?, model?, effort?, maxOutputTokens?, toolsMode?, signal? })`（Rust `probe` / `probe_with(ProbeOptions)`）是省略 `onComplete` 的只读 `sideband` 封装：**零历史写入、不推进分支头**，按内存 `bindingFallback` 解析有效绑定并计入目标对话的 `conv.whenIdle()` 追踪范围。

```ts
// TypeScript：在主对话活跃运行时发起零工具 Schema 的小模型只读探针
const status = await conv.probe<{ stage: string; blocked: boolean }>({
  prompt: 'Summarize the current investigation stage as JSON.',
  model: 'anthropic/haiku',
  toolsMode: 'disabled',
  outputSchema: {
    type: 'object',
    properties: { stage: { type: 'string' }, blocked: { type: 'boolean' } },
    required: ['stage', 'blocked'],
  },
});
```

---

## 2. Schema v7 一等公民原生运行事件（`role: "event"`）

Solaris Agent 在 Schema v7 确立铁律：**`role: "user"` 严格且唯一表示外部人类/宿主指令输入**（子对话带 `prompt` 派生首轮任务消息保留为其自身 `role: "user"` 入口）。所有内部运行事件升级为一等公民 **`role: "event"`** 消息（`{ index, role: "event", event, content, meta?, parts?, turnId?, requestId?, createdAt }`，绝不写入 `toolCalls`/`callId`/`callRef`/`name`/`isError`）。

三语言包根统一导出封闭 **12 类规范事件表**（`RUNTIME_EVENT_KINDS = PERSISTENT_RUNTIME_EVENT_KINDS (9) + TRANSIENT_RUNTIME_EVENT_KINDS (3)`）：

| `event` 规范名 | 分类 | 产生边界 | 语义与线层投影 |
|---|---|---|---|
| `conversation_consulted` | 持久 | `conversation_ask` → `SidebandCommit.recordEvent` | 被咨询端留痕（`content` 含提问方、问题与答复） |
| `conversation_inbox_delivery` | 持久 | `BoundaryCommit` 排空 `inbox:*`（`conversation_send` / `postToInbox`） | 同批收件箱来信合并交付（含发送方、来源、结构化 `data` 与 `artifactRefs`） |
| `delegation_assigned` | 持久 | `conversation_delegate` 开启目标专责 Turn 首步 | 正式委派入场通知（确定性 JSON `{ delegationRef, fromConversationId, prompt, artifactRefs? }`） |
| `delegation_settled` | 持久 | `BoundaryCommit` / `CompletionGate` Step ② | 未观测已结案委派结果回传（`{ delegationRef, targetConversationId, targetTurnId, status, summary?, output?, error?, pauseReason? }`） |
| `route_handoff` | 持久 | `BoundaryCommit` 同轮真实工具回执后实际换路由 | 通知新模型仅续行最新未完成授权任务而不重复已完成工具（`meta: { fromModel, toModel }`） |
| `tool_scheduling_results` | 持久 + 瞬态 | `BoundaryCommit`（迟到终态）& 出站 `ModelPayload`（在途任务） | 三语言统一原生异步调度状态与结果注入（含多模态 `parts`） |
| `strict_mode_nudge` | 持久 | `CompletionGate` Step ③a | `strict` 模式纯文本拒收后留在本轮提示调用 `submit_turn_output` |
| `task_board_settle_reminder` | 持久 | `CompletionGate` Step ③b | `requireCleanOnSettle` 提醒清理 `in_progress` 任务项（`meta: { rev }`） |
| `completion_settle_feedback` | 持久 | `CompletionGate` Step ③c | `onBeforeSettle` 返回 `continue` 的结构化裁判反馈 JSON |
| `compacted_context_anchor` | **瞬态专属** | `CompactionView` 组装 `ModelPayload.messages` | `scope: "replaced_history_only"` 压缩摘要锚点；**线层原文透传不套 `<runtime_event>`** |
| `task_board_notice` | **瞬态专属 Layer 7** | 出站 `ModelPayload` 尾部 | 初始/压缩后/过期（`<task_board_notice reason="stale" ...>`）黑板提示 |
| `tool_changes_notice` | **瞬态专属 Layer 7** | 出站 `ModelPayload` 尾部 | `<tool_changes>` 动态工具增减差量提示 |

> **模型可见内容唯一性不变量**：所有模型推理所需字段均完整编码于 `content`（及 `parts`）；`meta` 仅供持久索引、观测与审计，L2 三协议线层永不序列化 `meta`。除 `compacted_context_anchor` 原文透传外，其余 11 类在线层统一封装为 `<runtime_event name="...">...</runtime_event>` 并保留有效图片 `parts`。

---

## 3. 八正交跨对话内置工具（`Profile.delegation`）

当 `Profile.delegation` 启用时，内核按 **3 档单调粘性规则** 在 Segment 2 固定顺序装配以下八个正交工具（`COLLABORATION_TOOL_NAMES`），并渲染精确同源的 Layer 4a 系统提示词（绝不向未挂载角色泄露工具名）：
- `canSpawn = hasDelegation && remainingDepth > 0 && maxOpenChildren > 0 && !allowedProfiles.isEmpty()` → 挂载 `conversation_spawn`；
- `canManageChildren = hasDelegation && (canSpawn || hasAnyDescendants)`（纯内存判定活跃分支曾存在子对话含已关闭，终结后代不缩表保 KV Cache）→ 挂载 `conversation_cancel`、`conversation_terminate`；
- `canConfigure = hasDelegation && delegation.allowConfigure === true && (canSpawn || hasAnyDescendants)` → 挂载 `conversation_configure`；
- `canComm = hasDelegation && (delegation.allowCommunication === true || canManageChildren)` → 挂载 `conversation_observe`、`conversation_ask`、`conversation_delegate`、`conversation_send`。

| Segment 2 顺序与工具名 | 挂载条件 | 调度车道 | 核心语义、参数与错误边界 |
|---|---|---|---|
| 1. **`conversation_spawn`** | `canSpawn` | `ImmediateControl` | `{ profileId, conversationId?, prompt?, retention?, remainingDepth?, tools?, skills?, allowAskUser?, model?, effort? }`（无 `metadata`/`maxOutputTokens`；`prompt` 可选非空白）。带 `prompt` 时**单批原子落盘**子对话（`active` + `createdBy`）、首轮 `msg:0`、`turn` 与 `delegation:<callRef>` 并回执 `turnId`/`delegationRef`；省略 `prompt` 创建 `idle` 子对话且不建委派等待边；受 `maxOpenChildren`（`409 max-open-children`）、`403 profile-not-allowed`、`409 max-depth-exceeded` 与 `resolveSpawn` 约束 |
| 2. **`conversation_configure`** | `canConfigure` | `ImmediateControl` | `{ targetId, model?, effort? }`（至少一项，不做 `.trim()`，不开放 `maxOutputTokens`）。单写锁原子校验严格后代（`403 not-descendant`）与非关闭（`409 target-closed`），复用 `conversations.configure()` 语义返回 `{ conversationId, lifecycle, applied, model, effort? }` |
| 3. **`conversation_cancel`** | `canManageChildren` | `ImmediateControl` | 仅取消严格后代子树（穿透已关闭中间节点），**不关闭 `persistent` 目标**；非后代报 `403 not-descendant` |
| 4. **`conversation_terminate`** | `canManageChildren` | `ImmediateControl` | `{ targetId }`（`additionalProperties: false`，不做 `.trim()`）。在当前分支不可逆终结严格后代子树，立即释放 `maxOpenChildren` 槽位，返回 `{ conversationId, lifecycle: 'closed', closedAt, closedSubtreeCount, alreadyClosed }`（对已全关后代子树幂等） |
| 5. **`conversation_observe`** | `canComm` | `ImmediateControl`（`wait=false`）或 **`SuspendWait`**（`wait=true`） | 零模型采样读取同树目标状态（含 `model`、`effort?`、`acceptsSend`［对齐关闭屏障］、`closedAt?`、`lastTurnId?`、`lastTurnStatus`、`lastTurnOutput`/`lastTurnError` 与按 `TaskBoard.visibility` 过滤的摘要）。`wait=true` 支持**委派结案唤醒**、仅中断性 `steer` 唤醒，并在 `PairReceipts` 精准标记 `observedByDelegator` 去重；检环失败报 **`409 deadlock-detected`** |
| 6. **`conversation_ask`** | `canComm` | `ConcurrentPool` | 基于 `sideband` 的闭合快照只读问答（禁止自指 `400 self-target-forbidden`；可咨询已 `'closed'` 对话），写入 `conversation_consulted` 留痕；仅在 `explicit` 等待图检环，**允许受委派子对话无阻塞只读咨询其委派方** |
| 7. **`conversation_delegate`** | `canComm` | `ImmediateControl` | `{ targetId, prompt, artifactRefs? }`（`prompt` 非空非空白，不做 `.trim()` `targetId`）。**结果型正式委派（`1 delegation = 1 dedicated Turn`）**：自指报 `400 self-target-forbidden`、已关报 `409 target-closed`、已暂停报 **`409 target-paused { conversationId, pauseReason }`**、成环报 **`409 deadlock-detected`**。目标空闲立启专责 Turn 写入 `delegation_assigned` 与 `delegation:<callRef>(running)`；目标忙碌则排入 FIFO 专责队列（`status: 'queued'`，**绝不混入 `inbox`**），结案经 `CompletionGate` Step ② 与 `delegation_settled` 精确交付原发起轮 |
| 8. **`conversation_send`** | `canComm` | `ImmediateControl` | `{ targetId, content, autoWake? (默认 true), artifactRefs? }`。纯 fire-and-forget 异步信箱投递（持久化 `wake = autoWake === false ? 'if_active' : 'always'`），**绝不创建 `delegation:*` 或进入 `CompletionGate`** |

### 监督树 vs 委派等待解耦、无环等待图与同树附件交接
- **正交解耦**：`parentId` 仅管辖树拓扑权限（`cancel`/`terminate`/`configure`）、`maxOpenChildren`、`maxDepth` 与 `session.whenIdle()`；正式任务等待由持久化记录 **`delegation:<callRef>`** 承载，不可变绑定 `(delegatorConversationId, delegatorTurnId)`，抗目标立刻启动下一轮与 `reparent` 迁移。
- **统一 `DependencyWaitGraph`（固定锁序 `commitMutex -> waitGraph`）**：在同一互斥锁内镜像维护 ① 显式同步边（`observe(wait=true)` / `conversation_ask`）与 ② 活跃未结案正式委派边（`activeDelegation`），**彻底移除隐式 `parentId -> activeChild` 边**（消除对等委派与 `reparent` 假死锁）。`observe(wait=true)` 与 `conversation_delegate` 在 `explicit ∪ activeDelegation` 上原子检环插边，`conversation_ask` 在 `explicit` 上检环，成环统一报 **`409 deadlock-detected`**。
- **同树多跳附件交接（`p1.<sha256>`）**：`conversation_send`、`conversation_delegate` 与宿主 `postToInbox` 携带 `artifactRefs` 时均校验本会话当前分支可达性（非法格式 `400 invalid-input`、不可达 `404 artifact-not-found`）并持久绑定最初原生产者 `producerCallRefs`（多跳转发不覆盖原生产者）。接收方（含无领域工具的受委派对话）自动挂载 `read_artifact` 按动态 `effectiveLimit` 分页续读原字节。

---

## 4. 宿主异步收件箱投递：`postToInbox()` / `post_to_inbox()`

`v0.20.0` 将宿主异步收件箱投递原语冻结命名为 **`session.postToInbox(options)`** / **`conv.postToInbox(options)`**（Python/Rust `post_to_inbox`，无旧名别名），使三大概念职责彻底正交无歧义：
- **`postToInbox()`**：宿主向对话收件箱投递外部非人类异步消息（CI 完成、定时巡检、Webhook、监控告警）；
- **`WatchEvent`**：内核向宿主推送的实时有界观察流；
- **`role: "event"`**：会话历史中的原生持久化/瞬态运行事件记录。

### 4.1 `PostToInboxOptions` 与统一回执 `PostToInboxResult`

| 字段 | 必填 | 说明与上限 |
|---|---|---|
| `conversationId` | 否 | 仅 `SessionPostToInboxOptions`（`session.postToInbox`）使用，省略则路由至 `foregroundConversationId` |
| `source` | 是 | 非空事件来源标识（如 `'ci/github-actions'`、`'cron/hourly-monitor'`） |
| `content` | 是 | 非空事件说明正文 |
| `data` | 否 | 可选结构化 JSON 对象，序列化上限 **`64 KiB`** |
| `artifactRefs` | 否 | 可选同会话已提交附件引用列表（`<sha256>` 或 `p1.<sha256>`）；提交前校验格式（`400 invalid-input`）与本分支可达性（`404 artifact-not-found`） |
| `coalesceKey` | 否 | 合并键：命中目标收件箱尚未交付的同键记录时原地合并更新正文/数据、递增 `coalesceCount`、对 `artifactRefs` 保序去重并集，且 `wake` 按 **`'never' < 'if_active' < 'always'`** 单调升级 |
| `requestId` | 否 | 幂等去重键（同载荷重提返回原回执且 `replayed: true`，异载荷报 `409 request-id-conflict`） |
| `wake` | 否 | `PostToInboxWakeMode = 'always' \| 'if_active' \| 'never'`（默认 `'always'`） |

统一结构化回执 `PostToInboxResult`：`{ conversationId, messageId, status: 'woken' | 'queued', delivery: 'woke_idle_turn' | 'queued_active_turn' | 'queued_idle' | 'queued_paused', woke, coalesced, coalesceCount, commitSeq, replayed, requestId?, turnId? }`。在 `BoundaryCommit` 排空时物化为原生 `role: "event"`（`event: "conversation_inbox_delivery"`）记录。

### 4.2 三态 `wake` 唤醒矩阵与安全保护

| 目标对话当前状态 | `wake: 'always'`（默认） | `wake: 'if_active'` | `wake: 'never'` |
|---|---|---|---|
| **`idle`** | 写入收件箱并**立即开启新轮次**（`delivery: 'woke_idle_turn'`, `status: 'woken'`, `woke: true`, `turnId`） | 静默入箱不唤醒（`delivery: 'queued_idle'`, `woke: false`） | 静默入箱（`delivery: 'queued_idle'`, `woke: false`），**绝不唤醒 `Coalescing`、`CompletionGate` 或 `conversation_observe(wait=true)`** |
| **`active`（正常运行）** | 入箱并通知步边界汇入（`delivery: 'queued_active_turn'`, `status: 'woken'`, `woke: true`） | 入箱并通知步边界汇入（`delivery: 'queued_active_turn'`） | 静默入箱，仅待后续正常步边界顺带排空（`woke: false`） |
| **`active`（挂起在 `ask_user`）** | 仅入箱（`woke: false`），**严格保护未决 `ask_user` 不被提前打断** | 仅入箱并保护 `ask_user`（`woke: false`） | 仅入箱并保护 `ask_user`（`woke: false`） |
| **`paused`（任意原因）** | **严禁绕过暂停态唤醒**：静默入箱（`delivery: 'queued_paused'`, `woke: false`），待宿主显式 `resume`/`steer` 后消费 | 静默入箱（`delivery: 'queued_paused'`, `woke: false`） | 静默入箱（`delivery: 'queued_paused'`, `woke: false`） |
| **`closed` 或关闭屏障中** | 拒绝 **`409 target-closed`** | 拒绝 **`409 target-closed`** | 拒绝 **`409 target-closed`** |

```ts
// TypeScript：高频告警合并投递至对话收件箱，不打破 Paused 或 ask_user 状态
const res = await session.postToInbox({
  conversationId: 'main',
  source: 'ci/nightly-build',
  content: 'Integration suite failed with 2 regressions.',
  data: { runId: 9042, failedTests: ['lock_race', 'fork_tail'] },
  coalesceKey: 'ci:nightly-build',
  wake: 'always',
});
// res.delivery: 'woke_idle_turn' | 'queued_active_turn' | 'queued_idle' | 'queued_paused'
// res.woke, res.coalesced, res.coalesceCount, res.turnId
```
