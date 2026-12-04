# Design: `v0.19.0`（Schema v7 架构收口）

## Context

`v0.19.0` 是进入 `1.0.0` 稳定期前的架构收口版本。三语言原生实现（TypeScript、Python、Rust）需在一次 **Schema v7** 升级中同时消除历史兼容拐杖与跨语言行为分歧，保持 6 层严格无环依赖（`L0 errors/util → L1 definitions/records → L2 storage/llm → L3 surface → L4 runtime → L5 observation → session → server`，三语言 `surface/` 零依赖 `storage`、Rust `runtime/` 零内部 SCC）、零新增第三方依赖与 Rust `llm/` 零 `unsafe`。

## Decisions

### 1. Pillar 1：原生运行事件（`role: "event"`，`SESSION_SCHEMA_VERSION = 7`）

#### 1.1 持久化与中性消息契约
- `SESSION_SCHEMA_VERSION = 7`，`implementationHash` descriptor `version = 7`。预检在解析任何 `conversation:*` / `msg:*` 之前执行：`schemaVersion !== 7` 一律报 `409 session-schema-unsupported { found, supported: 7 }`。
- 侧车索引升版：TS `INDEX_VERSION = 6` (`journal-dense-v6`)、Python `INDEX_VERSION = 9` (`journal-v7-meta`)、Rust `INDEX_VERSION = 9` (`journal-v9`)。`MessageMeta` 移除 `synthetic`，新增可选 `event?: string`；`AttemptMeta`（Python/Rust）补齐 5 维 `Option<u64>`/`int | None` 用量与 `finalFields: string[]`。
- 持久化事件消息记录（`conv:<cid>:msg:<index>`）与 `messages()`/`messagesPage()` 项：
  ```json
  {
    "index": 12,
    "role": "event",
    "event": "delegation_settled",
    "content": "{\"delegationRef\":\"call_1\",...}",
    "meta": { "delegationRef": "call_1", "targetConversationId": "c1", "targetTurnId": "t1", "status": "completed" },
    "parts": [{ "type": "text", "text": "..." }, { "type": "image", "artifactRef": "..." }],
    "turnId": "turn_p1",
    "requestId": "req_p1",
    "createdAt": "2026-12-04T00:00:00.000Z"
  }
  ```
  - 严禁在 `role: "event"` 上写入 `synthetic`、`toolCalls`、`callId`、`callRef`、`name`、`isError`。
  - 省略为空的 `meta`、`parts`、`turnId`、`requestId`。
  - **模型可见内容唯一性不变量**：12 类事件中所有模型推理所需的信息（含 `delegationRef`/`fromConversationId`/`artifactRefs` 等）**必须完整编码于 `content`（及 `parts`）**；`meta` 仅用于持久索引、观测与审计，L2 线层统一仅投影 `content` + 有效多模态 `parts`，绝不隐式拼接 `meta`。
- **封闭 12 类规范事件表（`RUNTIME_EVENT_KINDS`，9 类持久化 + 3 类瞬态专属）**：

| `event` 规范名 | 持久 vs 瞬态 | 产生边界 | 载荷与语义规范 |
|---|---|---|---|
| `conversation_consulted` | 持久 | `conversation_ask` -> `SidebandCommit.recordEvent` | `content` 含提问方、问题与答复；目标 `idle` 直接物化至主历史，`active`/`paused` 入 `stagedEvents` 并在下次 `BoundaryCommit` 或回归 `idle` 时同批物化清空，`closed`/关闭屏障中跳过 |
| `conversation_inbox_delivery` | 持久 | `BoundaryCommit` 排空 `conv:<cid>:inbox:*` | 合并同批待消费 `conversation_send` / `postEvent` 信箱项（`content` 含发送方、`artifactRefs` 与正文） |
| `delegation_assigned` | 持久 | `conversation_delegate` 在目标专责 Turn 首步注入 | `content` 为确定性 JSON `{ delegationRef, fromConversationId, prompt, artifactRefs? }`（确保目标模型直接看见 `artifactRefs`、`fromConversationId` 与 `delegationRef`），`meta` 存 `{ delegationRef, fromConversationId, fromTurnId, artifactRefs? }` |
| `delegation_settled` | 持久 | `BoundaryCommit` / `CompletionGate` 注入未观测已结案委派 | `content` 为 JSON `{ delegationRef, targetConversationId, targetTurnId, status, summary?, output?, error?, pauseReason? }`（`summary` 上限 4096 UTF-8 字节） |
| `compacted_context_anchor` | 瞬态专属 | `CompactionView` 组装 `ModelPayload.messages` | 单条 `role: "event"`，`content` 与 `meta` 均声明 `scope: "replaced_history_only"`（+ 有效图片 `parts`）；线层原样透传 `content` 不套 `<runtime_event>` |
| `route_handoff` | 持久 | `BoundaryCommit` 同轮真实工具回执后实际换路由（非纯 effort 变更） | 单条 `role: "event"`，`content` 为交接说明，`meta: { fromModel, toModel }`；自然阻断重复插入 |
| `tool_scheduling_results` | 持久 + 瞬态 | `BoundaryCommit`（迟到终态）& 出站 `ModelPayload`（在途任务） | 三语言统一原生 `role: "event"`（含多模态 `parts`）；彻底消除 TS `scheduleProjection.ts` 动态注入 `role: "system"` + `role: "user"` 的分歧 |
| `strict_mode_nudge` | 持久 | `CompletionGate` Step ③a（`mode: 'strict'` 纯文本拒收） | 统一三语言原 `completion_gate_reminder`/`completion_output_required` 分裂 |
| `task_board_settle_reminder` | 持久 | `CompletionGate` Step ③b（黑板存在未清 `in_progress`） | 统一三语言原 `completion_gate_reminder`/`completion_output_required` 分裂，`meta: { rev }` |
| `completion_settle_feedback` | 持久 | `CompletionGate` Step ③c（`onBeforeSettle` 返回 `continue`） | 三语言统一 `content` JSON `{ action: "continue", feedback, bounceCount, maxBounces, preset? }` |
| `task_board_notice` | 瞬态专属 Layer 7 | 出站 `ModelPayload` 尾部 | 统一三语言 stale XML 标签为 `<task_board_notice reason="stale" ...>` |
| `tool_changes_notice` | 瞬态专属 Layer 7 | 出站 `ModelPayload` 尾部 | 出站 Layer 7 尾部，L2 剥离后折回尾部 `user` 消息 |

#### 1.2 `stagedEvents` 静止不变量与 `SidebandCommit.recordEvent` 白名单
- **`SidebandCommit.recordEvent(spec)` 校验**：MUST 校验 `spec.event` 严格属于上述 **9 类持久化事件子集**（拒绝未知名称以及 3 类瞬态专属名 `compacted_context_anchor` / `task_board_notice` / `tool_changes_notice`，报 `400 invalid-input`）。
- **全局不变量 `lifecycle === 'idle' => stagedEvents.length === 0`**：
  - 目标处于 `idle` 时，`recordEvent` 直接原子物化为持久化 `role: "event"` 主历史消息（保持 `stagedEvents = []`）；
  - 目标处于 `active` 或 `paused` 时，`recordEvent` 原子追加至 `stagedEvents`（对后续 `sideband` 立即可见）；
  - 任意 `persistent` 对话从 `active` 或 `paused` 迁回 `idle` 的原子提交（`completeTurn`、`failTurn`、`cancel`、`recover`），MUST 在同一原子批次内将非空 `stagedEvents` 按序物化为持久化 `role: "event"` 主历史消息并置 `stagedEvents = []`；
  - `ephemeral` 自动关闭与 `conversations.close()` 继续清空 `stagedEvents = []`；
  - 三语言 `pointReady()` 与 `hasOpenWork()` 统一检查 `stagedEvents.length === 0`。

#### 1.3 L2 共享 `llm/projection` 四步管线简化
1. **剥离尾部 Layer 7 通知**：从尾部循环剥离 `msg.role === "event" && (msg.event === "task_board_notice" || msg.event === "tool_changes_notice")`。
2. **`buildProtocolToolIdMap`**：仅扫描真实 `assistant.toolCalls[].id` 与 `role === "tool".callId`（零合成表、零 ID 劫持路径）。
3. **逐消息线层投影**：
   - `role === "event"` 仅基于 `content` 与有效多模态 `parts` 投影为线层 `role: "user"`：
     - `event === "compacted_context_anchor"`：原样透传 `content` + 有效图片 `parts`（纯文本模型按既有图片降级规则降级为占位文本）；
     - 其余 11 类事件：封装为 `<runtime_event name="${event}">${content}</runtime_event>` + 有效图片 `parts`；
     - **Anthropic `lastPureUserIdx` 精确规则**：仅当投影出的 `user` 消息**独立不含 `tool_result` 块**时（如位于前缀的 `compacted_context_anchor`，或紧跟纯文本 `assistant` 之后的 `conversation_inbox_delivery`/`delegation_settled`）才刷新 `lastPureUserIdx`；当 `role: "event"`（尤其是 `route_handoff`）紧随 `role: "tool"` 而被合并进含 `tool_result` 的同一条 `user` 消息时，该消息仍含 `tool_result`、**MUST NOT 刷新 `lastPureUserIdx`**，从而确保跨路由工具续行遇前序无签名 `assistant(tool_use)` 时安全降级省略 `thinking`，杜绝 Anthropic HTTP 400！
     - 相邻 `user`（含投影的 `role: "event"`）按三协议既有规则合并。
   - 删除三语言全部 `syntheticCalls` / `recordSyntheticCalls` / `clearRealToolCalls` / `resolveSyntheticToolProjection` 代码。
4. **折回尾部 Layer 7 通知**：在 BP3 定位与 Anthropic thinking 校验后按原序折叠追加至尾部 `user` 消息。

#### 1.4 `ContextUnit`、闭合边界、公开读接口与配额
- `ContextUnit`：每条持久化 `role: "event"` 构成独立原子 `event` 单元（绝不拼入 `tool_step`）；`compacted_context_anchor` 为单条瞬态 `role: "event"`；`closedStepEnds`（三语言含 TS `records/closure.ts`）将 `role: "event"` 视为完整闭合边界。
- `VALID_MESSAGE_ROLES = { "user", "assistant", "tool", "event", "system" }`。
- `MessageSummary`：`{ index, role, turnId, createdAt, hasToolCalls, toolCallCount, contentBytes, preview, event?, callRef?, name?, isError? }`（移除 `synthetic`；`role === "event"` 携带 `event` 与 ISO `createdAt`；仅 `role === "tool"` 的 `createdAt` 为 `null`）。
- `recall_context`：`RecallItem.role` / `RecallPage.role` 纳入 `"event"` 并透传 `event`；`artifactSource` 的 `message_image.role` 纳入 `"event"`。
- 删除 TS 死代码 `kind: 'interrupt'` / `isInterruptNote`。
- `RESERVED_TOOL_NAMES` 三语言同步为完全一致超集（包含 `conversation_delegate`、`conversation_configure`、`conversation_close`、`route_handoff`、`compacted_context_anchor`、`tool_scheduling_results`、`task_board_notice`、`tool_changes_notice`、`strict_mode_nudge`、`task_board_settle_reminder`、`completion_settle_feedback`、`completion_gate_reminder`、`completion_output_required`、`delegation_assigned`、`delegation_settled` 等内置与事件名）。

---

### 2. Pillar 2：按委派子 Turn 解耦 `CompletionGate`、`1 delegation = 1 dedicated Turn` 与统一 `DependencyWaitGraph`

#### 2.1 持久化记录 `delegation:<callRef>`
在会话时间线记录集合中新增一等持久化记录 `delegation:<callRef>`（以发起方 `callRef` 为主键，天然全局唯一、幂等且随 `rewind` / `forkSession` 精确按分支快照回退）：
```json
{
  "delegationRef": "<callRef>",
  "kind": "spawn" | "delegate",
  "delegatorConversationId": "<P>",
  "delegatorTurnId": "<T_p>",
  "targetConversationId": "<C>",
  "targetTurnId": "<T_c>" | null,
  "status": "queued" | "running" | "completed" | "failed" | "cancelled" | "closed" | "paused",
  "artifactRefs": ["p1.<sha256>"],
  "producerCallRefs": { "p1.<sha256>": "orig_call_ref" },
  "createdAt": "2026-12-04T00:00:00.000Z",
  "settledAt": "2026-12-04T00:00:01.000Z" | null,
  "pauseReason": "quota_paused" | "host_pause" | "user_interrupt" | "implementation-drift" | null,
  "outcome": {
    "status": "completed" | "failed" | "cancelled" | "closed" | "paused",
    "summary": "...",
    "output": {},
    "error": { "code": "...", "message": "..." },
    "pauseReason": "..."
  } | null,
  "deliveredToDelegator": false,
  "observedByDelegator": false
}
```
- **`outcome` 确定性填充与字节边界**：
  - 普通文本回复完成轮次：仅填充经 UTF-8 码点边界钳位至 `<= 4,096` 字节的 `summary`，省略 `output`；
  - 结构化契约（`submit_turn_output`）完成轮次：填充有界 `output`（序列化上限 `<= 8,192` 字节，超限时退化为 `{ _truncated: true, bytes }`）及可选短 `summary`（若存在助手正文则钳位填充，否则省略）；
  - 失败/取消/关闭/暂停轮次：按实际结局填充 `error`（经有界脱敏）或 `pauseReason`。
- **附件交接对齐**：`delegation:<callRef>` 持久化经校验的 `artifactRefs` 与原生产者映射 `producerCallRefs`（与 `conversation_send` 对齐）；`read_artifact` 挂载判定（`hasTransferredArtifacts`）与同会话产物原生产者解析（`resolveSessionArtifactProducer`）统一扫描 `inbox:* ∪ delegation:*`，确保无领域工具的受委派对话可直接挂载并调用 `read_artifact` 读取及多跳转发交接产物。
- **`pointReady()` 边界**：仅未结案委派（`status ∈ { "queued", "running" }`）阻塞 `pointReady()` / `rewind`；已结案（含因 QNX 隔离未交付）的 `delegation:*` 绝不阻塞 `pointReady()`。

#### 2.2 两类正式委派入口与原子提交
- **统一输入非空白校验**：`conversation_spawn.prompt`（存在时）、`conversation_delegate.prompt` 与 `conversation_send.content` 均须非空且非纯空白（`trim().length === 0` 报 `400 invalid-arguments`）。
1. **`conversation_spawn`**：
   - 三语言统一参数 Schema（`additionalProperties: false`，`required: ["profileId"]`）：
     `{ profileId, conversationId?, prompt?, retention?, remainingDepth?, tools?, skills?, allowAskUser?, model?, effort? }`（移除分歧的 `initialMessage` 与未用 `instructions`）。
   - 若提供非空白 `prompt`：Phase 2 在**单次原子提交批次**内同时落盘 `conversation:<childId>`（`lifecycle: "active"`, `activeTurnId: childTurnId`, `messageCount: 1`, `createdBy: { kind: "delegation", callerId, turnId, callRef }`）、`conv:<childId>:msg:0`（`role: "user"`, `content: prompt`）、`conv:<childId>:turn:<childTurnId>`（`status: "running"`）及 `delegation:<callRef>`（`kind: "spawn"`, `status: "running"`, `targetTurnId: childTurnId`），同步向 `DependencyWaitGraph` 镜像登记边 `(callerId -> childId, callRef)` 后启动子驱动；回执包含 `{ conversationId, parentId, profileId, depth, retention, lifecycle: "active", acceptsSend: true, model, effort?, turnId, delegationRef: callRef }`。
   - 若省略 `prompt`：单批原子落盘 `conversation:<childId>`（`lifecycle: "idle"`, `createdBy`），不创建 `turn:*` 与 `delegation:*`，不产生任何完成门等待边；回执省略 `turnId` 与 `delegationRef`。
2. **`conversation_delegate`**（第 8 个内置协作工具）：
   - 随 `canComm` 挂载，Segment 2 顺序：`conversation_spawn → conversation_configure → conversation_cancel → conversation_close → conversation_observe → conversation_ask → conversation_delegate → conversation_send`；Layer 4a 提示词同源说明其与 `conversation_send` 的正交区别。
   - 参数 Schema（`additionalProperties: false`，`required: ["targetId", "prompt"]`）：`{ targetId: non-empty string, prompt: non-empty string, artifactRefs?: string[] }`。
   - 校验顺序（单写串行锁内原子核验，严格遵守固定锁序 `commitMutex -> waitGraph`）：自指报 **`400 self-target-forbidden`**（`details: { conversationId }`）→ 不存在报 `404 conversation-not-found` → `closed` 或关闭屏障中报 `409 target-closed { conversationId, retention, canAsk: true, closedAt? }` → `paused` 报 `409 target-paused { conversationId, pauseReason }` → `artifactRefs` 格式/分支可达性校验与原生产者解析（`400 invalid-input` / `404 artifact-not-found`）→ 在 `waitGraph` 锁内原子检测 `explicit ∪ activeDelegation` 成环（成环报 `409 deadlock-detected`）并预插镜像边 `(callerId -> targetId, callRef)`（日志提交失败时回滚移除）。
   - 执行（`1 delegation = 1 dedicated Turn`）：
     - 若目标 `idle` 且无更早排队 `pending-directive` 且无挂起 `ask_user`：同批原子落盘 `conversation:<C>`（`lifecycle: "active"`, `activeTurnId: childTurnId`）、`conv:<C>:msg:<n>`（`role: "event"`, `event: "delegation_assigned"`, `content: JSON.stringify({ delegationRef: callRef, fromConversationId: P, prompt, ...(artifactRefs?.length ? { artifactRefs } : {}) })`, `meta: { delegationRef: callRef, fromConversationId: P, fromTurnId: T_p, artifactRefs? }`）、`conv:<C>:turn:<childTurnId>`（`status: "running"`）与 `delegation:<callRef>`（`kind: "delegate"`, `status: "running"`, `targetTurnId: childTurnId`, `artifactRefs?`, `producerCallRefs?`），启动目标驱动；回执 `{ delegationRef: callRef, targetConversationId: C, status: "running", turnId: childTurnId }`。
     - 否则（目标 `active` / 有排队工作 / 有挂起 `ask_user`）：同批原子落盘 `delegation:<callRef>`（`kind: "delegate"`, `status: "queued"`, `targetTurnId: null`, `artifactRefs?`, `producerCallRefs?`）及一条挂入目标 FIFO `pending-directive` 队列的专责委派项（携带 `delegationRef: callRef`、`prompt`、`artifactRefs?`、`fromConversationId`、`fromTurnId`，绝不写入 `conv:<C>:inbox:*`）；回执 `{ delegationRef: callRef, targetConversationId: C, status: "queued" }`。
   - 目标 `drainNextFollowUp` FIFO 顺序：先折叠队首纯绑定 `pending-directive`，再按严格提交 FIFO 弹出下一条含 `message` 的 `pending-directive` 或排队 `delegation`（单次仅开 1 个独立 Turn，并在同一原子批次内写入 `delegation_assigned` 与更新 `delegation:<callRef>` 为 `status: "running", targetTurnId: childTurnId`）；仅当 `pending-directive` 队列为空时才检查 `wake: "always"` 收件箱。
3. **`conversation_send`**：
   - 三语言统一参数 Schema（`additionalProperties: false`，`required: ["targetId", "content"]`）：`{ targetId, content, autoWake?: boolean (default true), artifactRefs?: string[] }`（移除 TS 单数 `artifactRef` 与 Py/Rust 未用 `wakeMode`）。
   - 持久化 `wake = autoWake === false ? "if_active" : "always"`（修复 Python 缺写与 Rust 恒写 `"always"`）；纯 OTP `cast` 批量吸收信箱，永不创建 `delegation:*` 或 `CompletionGate` 等待边。

#### 2.3 结案、去重、QNX 隔离与 POSIX `WUNTRACED` / `SIGTTIN` / OTP `DOWN`
- **原子结案触发点**（所有以下路径在更新目标 `turn` / `conversation` 的同一原子批次内同步结算匹配的 `delegation:*`，并在锁序 `commitMutex -> waitGraph` 下移除对应镜像边，同时发射 `stateChange` 通知）：
  1. 目标 `T_c` 终结（`completed` / `failed` / `cancelled`）：更新 `targetConversationId === C && targetTurnId === T_c && status === "running"` 的 `delegation:*` 为对应终态并填入 `outcome`；
  2. 目标 `C` 关闭（`conversations.close` / `ephemeral` 自动关闭，OTP `DOWN`）：对全部 `targetConversationId ∈ closingSubtree && status ∈ { "queued", "running" }` 的未结案委派结算为 `status: "closed"`（若 `T_c` 同时以 `completed`/`failed`/`cancelled` 终结导致 `ephemeral` 自动关闭，则先保留 `T_c` 真实终态 `completed`/`failed`/`cancelled`，再将其余未启队列委派结案为 `closed`）；
  3. 目标 `C` 取消或打断且回收排队输入（`cancel` 或 `interrupt` 的 `reclaimQueuedInputs: true`）：凡被回收的含 `delegationRef` 排队项，同批将对应 `delegation:<callRef>` 结算为 `status: "cancelled"` 并唤醒发起方；
  4. 目标 `C` 进入 `lifecycle === "paused"`（`quota_paused` / `host_pause` / `user_interrupt` / `implementation-drift`，POSIX `WUNTRACED`）：
     - 将绑定到 `C` 当前运行轮的 `status === "running"` 委派结算为 `status: "paused"`, `pauseReason`, `outcome: { status: "paused", pauseReason }`；
     - 同时**仅**回收并取消 `C` 队列中携带 `delegationRef` 的 `status === "queued"` 委派排队项（保留普通宿主 `followUp` 不受影响！），将对应 `delegation:<callRef>` 结算为 `status: "paused"`, `pauseReason`；
     - 立即通知 `P` 唤醒；此后即便宿主 `resume(C)` 使原 `T_c` 最终 `completed`，因该 `delegation:<callRef>` 已结案，绝不再二次交付或唤醒 `P`；
  5. `recover()` 崩溃恢复（完整覆盖 `running` 与 3 类 `queued` 委派）：
     - 被结算为 `failed(interrupted-by-crash)` 的目标轮次同步将其 `running` 委派结算为 `failed`；
     - 恢复期 `ephemeral` 目标自动关闭并回收队列时，其未启 `queued` 委派结算为 `closed`；
     - `compatible === false` 且带存活 `pending` HITL 的目标被 `recover()` 停泊为 `paused(implementation-drift)` 时，其 `running` 与 `queued` 委派按 `WUNTRACED` 结算为 `status: "paused", pauseReason: "implementation-drift"`（并回收其委派排队项）；
     - 凡 `status === "queued"` 且其发起方轮次 `delegatorTurnId` 在本次恢复中已被结案（或已非运行态）的未启委派，统一结算为 `status: "cancelled"` 并回收其委派排队项（防止恢复排空期为已死父轮凭空启动新轮次）。
- **QNX 迟到回复隔离**：
  - `delegation_settled` 仅当 `P.lifecycle === "active" && P.activeTurnId === delegation.delegatorTurnId` 且 `!deliveredToDelegator && !observedByDelegator` 时，在 `P` 的 `BoundaryCommit` 原子写入 `role: "event", event: "delegation_settled"` 并将 `deliveredToDelegator` 置 `true`；
  - 若 `P` 已处于 `idle`、`closed`、或已推进至 `activeTurnId !== delegation.delegatorTurnId`，严禁唤醒 `P` 或向 `P` 写入 `delegation_settled`；发起方轮次终结时同步从 `waitGraph` 移除该轮全部镜像委派边。
- **`ObserveItem.lastTurnId` 与 `conversation_observe` 观测去重**：
  - 三语言 `ObserveItem` 正式新增可选 `lastTurnId?: string`（与既有 `lastTurnStatus`/`lastTurnOutput`/`lastTurnError` 保持一致）。
  - `conversation_observe(wait=true)` 新增唤醒条件：当存在归属 `(callerId, callerTurnId)`、指向任一 `targetIds` 且已结案未见（`status ∉ { "queued", "running" } && !deliveredToDelegator && !observedByDelegator`）的 `delegation:*` 时立即唤醒返回（防止 `C` 完成 `T_c` 后瞬间启动 `T_{c+1}` 使 `observe(wait=true)` 误沉睡）。
  - 仅当 `observe` 成功回执落盘于 `PairReceipts`、目标 `delegation` 归属 `(P, delegatorTurnId)` 且已结案、`delegation.targetTurnId !== null`、且本次 `ObserveItem` 精确满足 `item.lastTurnId === delegation.targetTurnId && (item.lastTurnStatus !== "running" || item.lifecycle === "paused")` 时，同批标记 `observedByDelegator = true`（若 `C` 已进入 `T_{c+1}` 导致 `item.lastTurnId !== delegation.targetTurnId`，或 `observe` 超时/被取消，绝不置 `observedByDelegator`，由后续 `BoundaryCommit` 投递 `delegation_settled`）。
- **`CompletionGate` Step ② 唯一 4 级判定序（进门与每次唤醒共用；三语言统一补齐 TS `enterSuspendPhase` + `turnDurationMs`）**：
  1. 若存在未见**异常/暂停**已结案委派（`status ∈ { "failed", "cancelled", "closed", "paused" } && !deliveredToDelegator && !observedByDelegator`）：立即抢占返回 `ReenterBoundary`（清空 `pendingReplyCandidate` 与 `acceptedContractOutput`）；
  2. 否则若存在未结案委派（`status ∈ { "queued", "running" }`）：进入/保持 `SuspendedWait`（标记本对话 `inDelegationGateWait = true` 并发出 `stateChange` 通知，退出时在 `finally` 清除并再次发出 `stateChange` 通知；正常 `completed` 的兄弟委派绝不抢占尚未完成的其余委派）：
     - **POSIX `SIGTTIN` 严格非空传递 HITL 谓词**：定义 `isDelegationHitlBlocked(d, visited)`（`d.status ∈ { "queued", "running" }`，目标 `C`）为真 **当且仅当** `C.lifecycle === "active"` 且满足：① `C` 自身存在至少 1 条 `status === "pending"` 的 `interaction:*` 记录；或 ② `C` 当前处于 `inDelegationGateWait === true`，其当前活跃轮 `(C, C.activeTurnId)` 的未结案委派集合**非空**，且其中每一条均递归满足 `isDelegationHitlBlocked(childD, visited ∪ { C })`。当且仅当本轮全部未结案委派均满足 `isDelegationHitlBlocked` 时调用 `quotaTracker.enterHitlWait()`（布尔守卫严格 1:1 配对，`finally` 保障释放）；
     - **双向唤醒源**：三语言在 `interaction:*` 创建/解决/过期/取消（补齐 TS `InteractionChannel -> waitGraph.notify`）、`delegation:*` 状态变更及对话进出 `inDelegationGateWait` 时均触发 `stateChange` 通知；
     - 竞态等待：`cancel` > `hasExternalBoundary`（中断性 `steer`/`interrupt`/可唤醒 `inbox`，排除纯配置 `steer`）> `stateChange` > `turnDurationMs`（超期三语言统一报 `408 turn-duration-exceeded`）；
  3. 否则（本轮全部委派均已结案）若存在任意未见已结案委派（`!deliveredToDelegator && !observedByDelegator`）：返回 `ReenterBoundary`（清空候选）单批整合交付全部结果；
  4. 否则：直通 Step ③（零额外采样）。
- **统一 `DependencyWaitGraph`（固定锁序 `commitMutex -> waitGraph`）**：
  - `waitGraph` 互斥锁内统一维护 `explicit` 边（`observe(wait=true)` / `conversation_ask`）与 `activeDelegation` 镜像边（`(delegatorId -> targetId, callRef)`）；
  - `observe(wait=true)` 与 `conversation_delegate` 在 `waitGraph` 锁内基于 `explicit ∪ activeDelegation` 原子检环并插边（成环报 `409 deadlock-detected`），杜绝多线程 TOCTOU 竞态；
  - `conversation_ask` 在 `explicit` 上检环（保留 `A -(observe)-> B -(observe)-> C -(ask)-> A` 检测，同时允许受委派子对话无阻塞只读咨询委派方）；
  - 移除隐式 `parent -> activeChild` 边与 TS `wouldCycleOnReparent`；`reparent(C -> B)` 不改变任何在途 `delegation.delegatorConversationId`。

---

### 3. Pillar 3：三语言 `usage-statistics` 齐平、`maxSessionTokens` 确认下界与统一错误码

#### 3.1 `usage-statistics@0.4.0` 三语言完全对齐
- Python（`observation/usage.py` + `records/summary.py` + `storage/journal_index.py`）与 Rust（`records/attempt.rs` + `records/summary.rs` + `storage/journal_index.rs`）全面升级至与 `openspec/specs/usage-statistics/spec.md` 100% 一致的聚合模型：
  - 返回 `{ scope: { conversationId?, turnId?, purpose? }, snapshot: { commitSeq }, totals, byModel, byConversation, byPurpose }`；
  - 支持 `purpose` 过滤；
  - `totals` 及每组 `usage` 为 `{ attempts, incompleteAttempts, tokens: { input, output, cacheRead, cacheWrite, reasoning, total }, cache: { eligibleAttempts, eligibleInputTokens, hitTokens, hitRate, attemptCoverage, inputCoverage, nonReadInputTokens } }`；
  - 全部唯一 `(requestRef, number)` 尝试均纳入（含无用量 `failed`/`cancelled`/`pending`），保留 `None`/`null` 与 `0` 区分，正确提取并持久化 `finalFields`（修复 Python `records/summary.py:299-313` 错写与 Rust 缺失），形态去重冲突报 `503 corrupt-session`，安全整数求和超过 `9007199254740991` 报 `503 usage-overflow`；
  - 三语言均遵守：顶层 `attempt.usage === null` 或 `attempt.finalFields === null` 视同无观测/无确认（修正 TS 误报 `corrupt-session`），仅 `usage` 内部字段值为 `null` 才报 `503 corrupt-session`；分组排序统一采用 ASCII/UTF-8 码点升序（修正 TS `localeCompare`）。
- 侧车索引 `AttemptMeta` 补齐真实 `finalFields` 与可空五维字段，使暖开与冷开（删除侧车索引）`usage()` 逐字节等价。

#### 3.2 `maxSessionTokens` 确认下界核算与 `resume()` / `directive()` 完整门控矩阵
- 三语言统一实现独立的 `confirmedSessionTokensLowerBound`：遍历全会话所有物理分支唯一 attempt，仅对 `finalFields` 中已确认的 `input` 与 `output` 求和（每条 attempt 贡献 `(final.has("input") ? input : 0) + (final.has("output") ? output : 0)`；安全整数求和超 `2^53 - 1` 报 `503 usage-overflow`）。有效上限 `effectiveMaxSessionTokens` 按 `session:meta.limitOverrides?.maxSessionTokens` 覆盖 `profile.limits.maxSessionTokens` 解析。
- 严禁读取 `totals.tokens.total`（避免单个不完整 attempt 将 `total` 置 `null` 导致 Python 崩溃或 Rust 静默归零），且未确认的临时流式快照不触发 `quota_paused`。
- **`resume(conversationId?)` 三语言统一状态矩阵**：
  1. 目标 `closed` 或处于关闭屏障 → `409 conversation-closed`；
  2. 目标 `idle` 且存在待排空 `pending-directive` 或（无挂起 `ask_user` 时的）`wake: "always"` 收件箱 → 执行队列排空（同步补齐 Python `resume` 检查 `wake: "always"` 收件箱）；
  3. 其余 `idle` 或 `active` → **`409 not-paused`**；
  4. 目标 `paused` 且 `pauseReason === "quota_paused"` 且 `effectiveMaxSessionTokens` 已设且 `confirmedSessionTokensLowerBound >= effectiveMaxSessionTokens` → **`429 session-token-quota-reached`**（三语言统一 `details: { limit: effectiveMaxSessionTokens, actual: confirmedSessionTokensLowerBound }`，TS 同步替代 `{ totalTokens, maxSessionTokens }`）；
  5. 其余 `paused` → 恢复原轮次执行。
- **`directive()` 对 `paused(quota_paused)` 的 `Joint Preflight` 门控**：除 `cancel` 与空 `interrupt([])` 外，对处于 `paused(quota_paused)` 且确认下界仍 `>= effectiveMaxSessionTokens` 的对话提交任何唤醒性指令（`followUp`/`steer`/非空 `interrupt`）MUST 在预检阶段零副作用拒绝并返回 **`429 session-token-quota-reached { limit, actual }`**（宿主须先经 `session.updateLimits` 提升或清除 `maxSessionTokens`，或经 `conversations.configure()` 静默调参）。

#### 3.3 统一三语言错误码、HTTP 状态与恢复语义表

| 场景 / 概念 | 统一错误码 | 统一 HTTP Status | 对齐修复语言 |
|---|---|---|---|
| 旧版或未来版卷 | `session-schema-unsupported` | `409` (`{ found, supported: 7 }`) | 全三语言升至 `supported: 7` |
| `rewind` 存在开放工作 | `rewind-busy` | `409` | TS（原 `session-busy`） |
| `rewind` 未知安全点 | `rewind-point-not-found` | `404` | TS（原 `point-not-found`） |
| `rewind` `current === null` | `corrupt-session` | `503` | Py/Rust（原 `404 rewind-point-not-found`） |
| `rewind` 非法 `operationId` | `invalid-request-id` | `400` | TS（补校验）、Py/Rust（补正则与 128 长度） |
| `rewind` 同 `operationId` 异参 | `request-id-conflict` | `409` | Py/Rust（补比对 `expectedHead`） |
| 恢复期 `pending` `attempt:*` | `status: "failed"`, `error.code: "interrupted-by-crash"` | — | TS（原 `stop-unknown`）、Py/Rust（原 `status: "interrupted"`） |
| 恢复期运行中 `turn:*` | `status: "failed"`, `error.code: "interrupted-by-crash"` | — | TS（原 `recovered-interrupted`） |
| 恢复期未派发 `call:*` | `status: "not-executed"`, `error.code: "not-executed"` | — | Py/Rust（原 `interrupted-by-crash`） |
| 恢复期已派发幂等 `call:*` | `status: "failed"`, `error.code: "interrupted-by-crash"` | — | TS（原 `recovered-interrupted`） |
| 恢复期已派发非幂等 `call:*` | `status: "failed"`, `error.code: "interrupted-unknown"`, `effectUncertain: true` | — | Py（原缺失 `effectUncertain`）、Rust（原 `interrupted-by-crash`） |
| 活态取消/关闭已派发非幂等 `call:*` | `status: "failed"`, `error.code: "result-unknown"`, `effectUncertain: true` | — | TS/Py（对齐 Rust 与 spec） |
| 跨对话等待成环 | `deadlock-detected` | `409` | Py（原 `400`） |
| 跨对话工具自指（`send`/`ask`/`delegate`） | `self-target-forbidden` | `400` (`{ conversationId }`) | 全三语言统一含 `conversation_delegate` |
| 操作被取消 | `cancelled` | `499` | TS（原默认 `400`） |
| Directive 同槽冲突 | `conflicting-behaviors` | `400` | TS（原 `409`） |
| Directive 未知结算预设 | `invalid-settle-preset` | `400` | 根规格对齐三语言既有实现 |
| `sideband` 结构化输出校验失败 | `invalid-output` | `400` | TS（原 `422 invalid-sideband-output`，对齐 Py/Rust） |
| `reparent` 非法根/关闭目标 | `invalid-reparent` | `409` | Py/Rust（原 `400`，对齐 TS） |
| `reparent` 形成树环 | `reparent-cycle` | `409` | Py/Rust（原 `400 conversation-cycle`） |
| 委派深度超限 | `max-depth-exceeded` | `409` | Py/Rust（原 `delegation-depth-exceeded`/`conversation-depth-exceeded`） |
| 委派 Profile 越权 | `profile-not-allowed` | `403` | Py/Rust（原 `400 delegation-profile-not-allowed`） |
| `sideband` 已密封写回 | `sideband-sealed` | `409` | TS（原 `sideband-commit-closed`） |
| 后台任务未找到 | `background-task-not-found` | `404` | Py/Rust（原 `404 invalid-arguments`） |
| 产物未找到 | `artifact-not-found` | `404` | TS `imageArtifact.ts:331`（原 `503`） |
| Profile 未找到 | `profile-not-found` | `404` | TS `snapshot.ts` & Rust `snapshot.rs`（原 `400`） |
| `resume` 目标非暂停（且无可排空空闲队列） | `not-paused` | `409` | TS（对齐 Py/Rust） |
| `conversation_delegate` 目标已暂停 | `target-paused` | `409` (`{ conversationId, pauseReason }`) | 全三语言新增 |
| `quota_paused` 未提额恢复或唤醒指令 | `session-token-quota-reached` | `429` (`{ limit, actual }`) | Py/Rust 补齐 + TS 对齐 `details` 键名 + 三语言 `directive` 预检 |
| 用量求和溢出 | `usage-overflow` | `503` | Py/Rust（对齐 TS） |
| 严格/拒绝模式下热更收窄在用 `effort` | `effort-in-use` | `409` (`{ sessionId, conversationId, profileId, model, effort, supportedEfforts }`) | 全三语言新增 |
| 自定义 `bindingFallback` 返回非法决策或抛错 | `invalid-fallback-binding` | `400` | 全三语言新增 |

---

### 4. Pillar 4：实时默认模型观测、开放式绑定回落与运行时 12 项深度加固

#### 4.1 `server.modelDefaults()` 与开放式 `AgentServerOptions.bindingFallback`
- **零副作用实时只读观测 `server.modelDefaults()`（Py/Rust `model_defaults()`）**：
  - 按 `HostSurfaceSnapshot` 代次构建一次并缓存只读投影（真 O(1) 读取、零磁盘读、零凭据泄露，避免每次查询按模型 O(N²) 重复归一化或重排）：
    ```ts
    type ModelDefaultsSnapshot = {
      readonly generation: number;
      readonly defaultProfileId: string;
      readonly profiles: Readonly<Record<string, ProfileModelDefaults>>;
      readonly models: Readonly<Record<string, ModelCapabilitySummary>>;
    };
    type ProfileModelDefaults = {
      readonly profileId: string;
      readonly defaultModel: string;
      readonly defaultEffort: ReasoningEffort | null;
      readonly fallbackEffort: ReasoningEffort | null; // 内置回落策略针对该 Profile 默认模型推导出的档位（不预测自定义回调决策）
      readonly defaultMaxOutputTokens: number | null;
      readonly allowedModels: readonly string[];
    };
    type ModelCapabilitySummary = {
      readonly model: string;
      readonly providerId: string;
      readonly protocol: ProviderType;
      readonly contextTokens: number;
      readonly maxOutputTokens: number;
      readonly reasoningEfforts: readonly ReasoningEffort[];
      readonly inputModalities: readonly InputModality[];
    };
    ```
- **统一三级 `resolveFallbackEffort(profile, targetEntry)` 规则**（用户明确裁定；**仅用于 `bindingFallback` 内置回落与 `server.modelDefaults().profiles[id].fallbackEffort` 观测——不预测自定义回调决策，亦不改变新对话出生省略 `effort` 的既有规则［若 Profile 配置了兼容 `defaultEffort` 则采用之，无可用配置默认时即使模型仅支持唯一 1 档亦不自动发 `effort`］**）：
  1. 若 `profile.models.defaultEffort` 已配置且属于 `targetEntry.reasoningEfforts ?? []` -> 采用 `profile.models.defaultEffort`；
  2. 否则若 `(targetEntry.reasoningEfforts ?? []).length === 1` -> 采用该唯一支持档位 `supported[0]`；
  3. 否则（`supported.length === 0` 或 `supported.length > 1` 且无合法配置默认）-> 采用终极默认兜底 **`null`**（出站不传 `effort`，交由上游 LLM 服务自身默认档位决定）。
- **开放式 `AgentServerOptions.bindingFallback`**（默认 `'fallback'`；可选 `'fallback' | 'strict' | ResolveBindingFallback`）：
  - 单一纯函数 `resolveBindingWithFallback(surface, policy, phase, ctx)` 被全部入口共享，其中 `phase ∈ { 'surface_update', 'open', 'rebind', 'rewind', 'execution' }`：
    - `isSurfaceShrunk(prev, next)` 新增检测同键模型的 `reasoningEfforts` 是否存在被移除档位；
    - **在途 `pendingSpawn` 预留（不走回落）**：三语言将 `pendingSpawn` 预留扩展为 `{ profileKey, model, effort? }`；因属在途显式创建调用而非既有持久化绑定，`updateSurface` 收缩到在途 `pendingSpawn` 的 `model`/`effort` 时**无论 `bindingFallback` 策略为何**均以 `409 model-in-use` / `409 effort-in-use` 拒绝；
    - 当既有持久化绑定（`conversation:<cid>.activeBinding` 或已持久化排队 `pending-directive.nextBinding`）因配置变更而失效（`reason: 'model-unavailable' | 'effort-unsupported'`）：
      - `'strict'` 或回调返回 `{ action: 'reject' }`：`surface_update` 报 `409 model-in-use` / `409 effort-in-use`；`open` 标 `compatible = false`；`rebind` 报 `400 invalid-model` / `400 effort-not-allowed`；`rewind`/`execution` 报 `409 implementation-incompatible`；
      - `'fallback'`：保持原模型（`effort-unsupported`）或回落至 `profile.models.default`（`model-unavailable`），采用上述三级 `effectiveDefaultEffort(profile, targetEntry)` 并钳位 `maxOutputTokens`；
      - 自定义同步回调 `resolveBindingFallback(ctx)`：接收只读 `{ reason, phase, sessionId, conversationId, profileId, currentBinding, liveDefaults }`（其中 `liveDefaults` 基于目标/候选 `HostSurfaceSnapshot` 实时生成——**在 `phase === 'surface_update'` 中回调应读取 `ctx.liveDefaults` 而非尚未切换的 `server.modelDefaults()`**），返回 `{ action: 'fallback', model?, effort?, maxOutputTokens? }`（省略字段沿用 `'fallback'` 对所选模型的默认值；显式 `effort: null` 清空档位）或 `{ action: 'reject' }`；SDK 严格校验返回值在目标快照与 Profile 下合法，非法返回或回调抛出异常在 `surface_update`/`rebind`/`rewind`/`execution` fail-closed 报 `400 invalid-fallback-binding`，在只读 `open` 阶段记 `compatible = false` 保护只读检视与取消；
    - **全入口一致性、活跃相位保真、已 `'closed'` 对话不可变性与跨重启幂等**：
      - 严格区分**真正冷开（`openSession`）**与**已打开活会话的在线评估**：`phase: 'open'` 仅在冷开（及冷开即漂移未 `rebind` 的会话）使用；已打开兼容会话在 `updateSurface` 提交期使用 `phase: 'surface_update'`、运行期使用 `phase: 'execution'`，确保相位敏感回调（`surface_update`/`execution` 允许回落、真正冷开 `open` 拒绝）在热更后让现有活句柄继续可用，而真正 `close()` + `openSession()` 时仍按 `phase: 'open'` 严格拒绝；三语言诊断字段统一为 `invalidFallbackBindings`；
      - `extractActiveBranchImplementationSeeds` 与 `checkSessionReferentialIntegrity` 统一按对应有效阶段调用 `resolveBindingWithFallback` 解析有效模型，确保 `updateSurface` 推进 `BINDING_KEY` 后会话保持 `compatible === true`；
      - `rewind()` 单哈希漂移门禁比较的是“经回落后的有效目标实体集合”与当前活跃分支实体集合：若目标有效实体均为当前活跃分支子集（`reintroducesEntity === false`），直接放行；若发生模型回落且同时重引入了当前活跃分支未覆盖的其他 Profile/模型（含自定义回调回落至未覆盖新模型），受 v7 单哈希保守边界限制无法独立证明其余重引入实体未漂移，确定性报 `409 implementation-incompatible`；
      - **写边界（仅对 `lifecycle !== 'closed'` 对话物化写回，已 `'closed'` 对话绝不改写）**：`directive`（含 `Joint Preflight` 重放既有排队 `pending-directive` 后）、`configure`（仅未显式覆写的已失效继承字段与既有排队投影后）、`BoundaryCommit`（含叠加排队 `steer`/`interrupt` 增量后）、`drainNextFollowUp`（含叠加每条排队 `followUp` 增量后）、`rewind`（仅目标分支未关闭对话）与 `rebind`（仅活跃分支未关闭对话）原子落盘回落后的 `activeBinding`、对账 `BINDING_KEY` 并发射携带可选 `fallbackReason` 的 `conversation_binding` 事件（同轮工具回执后发生模型回落自然触发 `route_handoff`）；
      - **全部只读与辅助消费点（内存等效解析，零盘写）**：`probe()`、`sideband()`、`conversation_ask()`、`context()`/`contextBudget()`、继承主模型的 `compact()`、`recall_context` 辅助合成与 `resolveToolOutputLimit`/`recoveryContextTokens` 均按同一函数在内存解析等效绑定，并对继承 `maxOutputTokens` 统一三语言钳位 `min(inherited, effectiveEntry.maxOutputTokens)`；纯观测快照 `conversations()`/`activity()`/`ObserveItem`/`SessionInspector` 忠实反映持久化 `activeBinding`（随写边界落盘与 `conversation_binding` 事件同步更新）；
      - 当次调用显式传入非法 `model`/`effort`/`maxOutputTokens` 绝不走回落，仍严格报 `400`。

#### 4.2 紧凑取消墓碑、`<= 512 KiB` 可恢复分批关闭、`reparent` 全子树屏障与根守卫
- **紧凑取消墓碑（零正文复制）**：取消 `conv:<cid>:inbox:*` 与 `pending-directive:*` 仅写入剥离 `content`/`data`/`behaviors`/`message` 的紧凑终态对象（信箱保留 `messageId`/`toConversationId`/`status: 'cancelled'`/`cancelledAt` 及身份键 `fromConversationId?`/`source?`/`requestId?`/`coalesceKey?`；指令保留 `requestId`/`conversationId`/`control`/`status: 'cancelled'`/`cancelledAt`/`fingerprint?`/`payloadHash?`/`delegationRef?`），同时保全 `requestId` 幂等重放与异载荷冲突检查（`post-event:`/`conv:<cid>:event-req:` 与 `directive:` 独立幂等记录完整保留）。
- **有界单批 / 可恢复分批关闭三条原子不变量 + 持久子树关闭意图（`subtree-close:<targetId>`）**：计算全子树关闭变更总序列化字节；`<= 512 KiB`（`524_288` B）沿用单批次原子落盘；`> 512 KiB` 时严格遵守：① **Batch 1 原子写入紧凑持久关闭意图记录 `subtree-close:<targetId>`（`{ targetConversationId, status: 'closing', startedAt }`，并在最终收口批次置 `status: 'completed'` / 墓碑清除）**，同步封口目标根 `targetId` 为 `'closed'` 并回退失焦 `foregroundConversationId`，使即便 Phase 1 封口后代本身跨越多批并在 Batch 1 后崩溃，**所有尚未落盘 `'closed'` 的后代在重开与恢复期亦立即被拒绝新接纳，并由 `recover()` 识别该持久意图自动按 `<= 512 KiB` 分批把全部剩余后代封为 `'closed'` 与清扫完毕后收口意图记录**（既不漏后代，也不误关 `ephemeral` 父节点合法遗留的 `persistent` 子节点）；② 每条未配对工具取消回执 `conv:<tid>:msg:<idx>` MUST 与对应 `conversation:<tid>.messageCount` 递增同批原子提交；③ `safePoint: true`、`subtree-close:<targetId>` 收口清除与 `cancel({ closeConversation: true })` 的 `directive` 幂等回执 MUST 仅在**最终收口批次**提交（杜绝中途崩溃后重试 `replayed: true` 跳过未清残留）；其余结案与紧凑取消墓碑按 `<= 512 KiB` 确定性分批提交，`pointReady()` 在存在未清除 `subtree-close:*` 时恒为 `false`，保证断电可恢复收敛至 `pointReady() === true`。
- **`reparent` 全子树关闭屏障**：`reparent(conversationId, newParentId)` 遍历 `subtree(conversationId)` 全部节点核验无任一节点处于 `closingConversations` 关闭屏障（任一命中报 `409 conversation-closed`）。
- **`ephemeral` 自动关闭根守卫**：三语言在 `ephemeral` 自动关闭分支统一增加 `cid !== sessionMeta.rootConversationId` 纵深守卫。

#### 4.3 压缩 Schema / 预算裁剪 / O(1) 确认校准 / 关闭语义 / 溢出分类 / 召回预算 / Sideband 提交序 / 定时器竞态
- **OpenAI `strict: true` `COMPACTION_PLAN_SCHEMA`**：根与 `span` 均设 `additionalProperties: false` 且全属性 `required`（`span.required = ["action", "startUnitId", "endUnitId", "summary", "preservedRefs"]`，`summary: { type: ["string", "null"] }`，`preservedRefs: { anyOf: [{ type: "array", items: { type: "string" } }, { type: "null" }] }`）；TS `runtime/tools/schema.ts` 补齐 `anyOf`、联合 `type: string[]` 与 `additionalProperties: false` 支持；同步更新三语言 `selective-compaction.md` 与 plan 校验器（**`keep` 与 `compact` 两种跨度均 MUST 接受 `preservedRefs: null` 与 `[]`**［修复 TS `compactionPlan.ts:252`］，`keep` 放行 `summary: null`/`""`，`compact` 严格要求非空白 `summary`）。
- **压缩前缀预算拟合**：压缩发前以目标压缩模型 `availableInputBudget` 估算载荷；若全量 `[u_1..u_N]` 超预算，二分/线性定位能装入 `availableInputBudget` 的最长连续完整闭合前缀 `[u_1..u_k]`（`1 <= k < N`）执行压缩（尾部 `[u_{k+1}..u_N]` 自然保留）；若 `[u_1]` 单独也超预算，零模型请求直接失败并发射 `compaction_settled({ status: 'failed', reason: 'compaction-input-too-large' })`。
- **严格 O(1) 追加维护与查询的确认输入校准与防晚到污染**：
  - 入围条件同时要求 `"input" ∈ attempt.finalFields`、`usage.input > 0` 且关联冻结请求 `requestCommitSeq > max(compactionView?.coveredThroughSeq ?? 0, compactionViewCommitSeq ?? 0)`；
  - 三语言 `SecondaryMetaIndex` 按 `(branchId, conversationId)` 维护每对话最新一条合格校准样本槽位，按 **`(requestCommitSeq, attemptNumber)` 单调推进**（未确认 `input` 与晚到旧视图尝试一律跳过，绝不覆盖更新的既有合法槽位；同视图同路由下 `actualInput <= rawEst` 的更新确认样本则正常推进使系数回落 `1.0`）：每次日志追加更新为严格 O(1)，每次校准查询为严格 O(1) 且零盘读，`rewind` / 冷重建一次性恢复目标分支槽位，冷暖开 100% 等价。
- **省略 `Profile.context.compaction` 禁用全部自动压缩**：三语言（修复 TS `boundary.ts`）统一当 `profile.context?.compaction === undefined` 时彻底禁用软水位后台压缩、硬水位阻塞压缩与上游 `context-overflow` 自动压缩恢复，仅允许显式 `conversation.compact()`。
- **收紧 `isContextOverflow`**：将 `OVERFLOW_EXCLUSION_TOKENS` 提升至全表匹配之前；将 `"request size exceeds"` 与 `"request exceeds the maximum size"` 移入需同时含 `"token"` / `"context"` / `"prompt"` 证据词的守卫分支。
- **Python & Rust `recall_context` 发前窗口预算检查**：在调用 `run_sideband(purpose="recall")` 前估算载荷对比目标模型 `availableInputBudget`，预算不足时零模型请求平滑回退至 verbatim / `p1.` 续读结果。
- **TS `runtime/sideband.ts` 提交顺序对齐与 `sideband:<runId>` 终态守卫**：采样与输出校验通过后，先原子提交 `request.result` + `attempt(status: 'succeeded')`（并推送 `usage` 事件），再在 `commitMutex` 外调用 `onComplete(output, commit)`；若正常返回，在独立原子提交中落盘 `commit` 变更并将 `sideband:<runId>` 置为 `status: 'completed'`；若 `onComplete` 抛出异常，在 `catch` 中原子将 `sideband:<runId>` 结算为 `status: 'failed'`（保持已落盘的 `request.result` 与 `attempt(succeeded)` 不变），杜绝 `sideband:*` 滞留 `'running'` 毒化 `pointReady()` / `rewind` / `rebind`。
- **TS `runtime/execution/sampling.ts` `runBlocking` 定时器竞态修复**：采用显式 `deadlineFired` 标志与提前唤醒重设机制（对齐 `quotas.ts`），消除 `setTimeout` 提前唤醒导致虚假 `408 turn-duration-exceeded` 或悬空定时。

## Risks / Trade-offs

- **既有测试影响面**：
  1. Schema v7 为干净破坏性升版，既有检查 `synthetic: true`、`stagedBackfills`、`recordSyntheticExchange`、`initialMessage`（Py/Rust）、`artifactRef`（TS）、扁平 `usage()`（Py/Rust）及旧错误码（含 TS `invalid-sideband-output`、`sideband-commit-closed`、`session-token-quota-reached` details）的测试需同步升级至 Schema v7 新契约；
  2. 若干既有 `conversation_spawn` 测试在父轮未先 `observe` 即返回候选文本，落地 `delegation_settled` 重入 `BoundaryCommit` 后需更新其 mock 状态判断逻辑；
  3. 默认 `bindingFallback: 'fallback'` 启用后，既有显式验证 `updateSurface` 返回 `409 model-in-use` 或 `rewind` 返回 `409 implementation-incompatible`（因模型移除）的测试需显式传入 `bindingFallback: 'strict'`，并同步新增默认 `'fallback'`、三级 `effort` 兜底、自定义回调与 `server.modelDefaults()` 测试；
  4. 明确无迁移层符合 `0.x.x` 政策，为 `1.0.0` 留出干净无包袱的持久数据模型。
