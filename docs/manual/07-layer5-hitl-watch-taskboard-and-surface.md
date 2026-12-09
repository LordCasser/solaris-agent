# 07 · Layer 5：HITL 交互通道、TaskBoard、会话覆盖、有界 Watch 与只读表面

> 对应共同合同：[human-interaction@1.0.0](../../openspec/specs/human-interaction/spec.md) · [session-service@1.0.0](../../openspec/specs/session-service/spec.md) · [tool-conversations@1.0.0](../../openspec/specs/tool-conversations/spec.md) · [usage-statistics@1.0.0](../../openspec/specs/usage-statistics/spec.md)

Layer 5 是内核面向外部世界（人类审批、前端 UI、运行时工具开关、状态大盘与计费审计）的完整出站与控制界面，严格遵循**非破坏性持久读取、三层覆盖隔离、有界背压保护、严格存储封装与零副作用纯投影**五项原则。

---

## 1. 持久化非破坏性 HITL：`session.interactions`

所有需要人类介入的挂起点（`ask_user` 提问与 `tool_approval` 工具审批）均由传输无关的持久化队列 **`session.interactions`**（`InteractionChannel`）统一托管。

### 1.1 两类内置交互与槽位隔离

| `kind` | 触发条件 | 调度车道与槽位语义 | 超时默认降级（必填有限 `expiresAt`） |
|---|---|---|---|
| **`ask_user`** | `Profile.humanInteraction.allowAskUser === true` 且模型调用内置 `ask_user` | **`SuspendWait` 零槽位挂起**：不占用 `maxConcurrentTools` 槽位，不阻塞同批其他工具，**自动暂停自身及全部受阻上游委派方（POSIX `SIGTTIN`）的 Tier 1 `turnDurationMs` 计时** | 默认 `300_000 ms`；`onAskTimeout: 'return_timeout_notice'`（默认，向模型返回非报错超时说明让其自行降级）或 `'fail_tool'` |
| **`tool_approval`** | `approvalPolicy`（优先级 `Tool > Profile > 'never'`）返回 `'always'` 或动态返回 `true` / `{ status: 'require_approval' }` | 等待审批期间**立即释放 `ConcurrentPool` 槽位**供已获准的兄弟工具先行；动态返回 `false` / `{ status: 'deny' }` 直接拒执且不建待决单 | 默认 `300_000 ms`；固定 `onApprovalTimeout: 'deny_and_fail'`（**安全默认拒绝，绝不执行外部副作用**） |

### 1.2 持久化非破坏性消费契约与关闭屏障守卫

1. **先落盘后挂起 + 双向 `waitGraph` 唤醒**：每张交互单在挂起对话或通知宿主前，必先将 `interaction:<interactionId>`（`status: 'pending'`）经 `SessionJournal` `fsync` 落盘；交互单创建、解决、过期或取消均触发 `stateChange` 通知，实时驱动上游委派方在 `CompletionGate` Step ② 的 POSIX `SIGTTIN` 时钟冻结与解冻。
2. **拉/推非阅后即焚**：
   - `interactions.listPending({ conversationId?, kind? })` 与 `interactions.get(id)` 为纯同步无副作用读取；
   - `interactions.subscribe({ conversationId?, kind?, replayPending?, signal? })` 支持重放全部未决单；
   - `createAgentServer({ onInteraction })` 允许同步/异步钩子，甚至在回调内同步原地 `resolve()` 自动审批。
3. **幂等、409 冲突与关闭屏障**：
   - `interactions.resolve(id, resolution)` 校验载荷结构并核验目标对话未关闭且不处于 `closingConversations` 关闭屏障（否则报 **`409 conversation-closed`**），落盘后再唤醒挂起协程。
   - 对已结算的同一 `id` 提交规范 JSON 完全相同的回复 → 幂等返回原 `InteractionRecord`；提交不同回复或在超时/取消后迟到回复 → 拒绝 **`409 interaction-already-settled`**。
4. **32 位定时器安全与重启续跑**：长截止时间分段防溢出；进程重启后，未过期 `pending` 单在 `session.recover()` 按剩余窗口重挂定时器（若会话处于 `compatible === false` 漂移态，带存活 `pending` 单的对话停泊为 `paused(implementation-drift)`），已过期单在阶段一确定性降级结算。

```ts
// TypeScript：订阅并结算审批单与提问单
for await (const req of session.interactions.subscribe({ replayPending: true, signal })) {
  if (req.kind === 'tool_approval') {
    const ok = await promptOperatorApprove(req.payload);
    await session.interactions.resolve(req.interactionId, { kind: 'tool_approval', approved: ok });
  } else if (req.kind === 'ask_user') {
    const answer = await promptUserQuestion(req.payload);
    await session.interactions.resolve(req.interactionId, { kind: 'ask_user', answer });
  }
}
```

---

## 2. 可选每对话结构化任务黑板：`TaskBoard`

`TaskBoard` 为业务宿主提供**“某对话当前正在执行什么事务（`activeHeadline`）+ 结构化多步进度清单”**的内核级原语，同时严格守护远端 Prefix KV Cache。

### 2.1 三档渐进式配置（`Profile.taskBoard`）

| 配置值 | 实际生效行为 |
|---|---|
| 省略或 `false`（默认） | **零开销关闭**：不装配 `task_board` 工具、不注入任何提示词、不写任何黑板存储记录 |
| `true` | 开启默认配置：`{ visibility: 'tree', staleStepsReminder: 4, requireCleanOnSettle: true, maxItems: 24 }` |
| `TaskBoardOptions` 对象 | 精细覆写：`visibility`（`'tree' \| 'ancestors' \| 'self'`）、`staleStepsReminder`（`0` 禁用过期提醒）、`requireCleanOnSettle`（结算前防悬空 `in_progress` 守卫）、`maxItems`（条目上限） |

### 2.2 数据结构、工具车道与拓扑可见性

- **持久化键**：`conv:<cid>:board`（随同文件分支 `rewind` 自动回滚继承），字段包含单调修订号 `rev`、五态计数汇总 `summary`（`pending | in_progress | done | blocked | skipped`）、有序 `items`（`id <= 64`、`title <= 240`、`note <= 1000`）与自动派生的 **`activeHeadline`**（首个 `in_progress` 项标题或 `null`）。
- **预置与读写**：宿主可在 `createSession({ initialTasks })`、`conversations.create({ initialTasks })` 或 `resolveSpawn` 预置初始任务；模型经第 1 车道（`ImmediateControl`）内置工具 `task_board({ action: 'update' | 'read', ... })` 维护自身黑板。
- **跨对话拓扑可见性（`visibility`）**：`'tree'`（默认）同树可读；`'ancestors'` 仅自身及祖先可读（越权返 **`403 board-access-denied`**）；`'self'` 仅自身可读（宿主只读 API 与 `WatchStream` 恒可读）。
- **保 KV Cache 的第 7 层增量投影**：黑板变更绝不写入 `system` 提示词；仅在 `initial`、`compacted` 或 `stale`（统一 XML 标签 `<task_board_notice reason="stale" ...>`）时作为瞬态 `role: 'event'` `task_board_notice` 附带在 Layer 7 末尾；`requireCleanOnSettle` 提醒以持久化原生 `role: 'event'` `task_board_settle_reminder` 注入。

---

## 3. 三层会话工具覆盖栈（`session.setOverrides`）与 6 态视图（`session.listTools`）

面向“当前会话临时禁用某个 MCP（仅停留内存或仅随本会话落盘）”与“全局配置禁用（`server.updateSurface`）”的解耦需求，SDK 提供**三层优先级覆盖栈**：

```text
Layer 3（最高）：scope: 'memory'   → 仅驻留当前进程内存；冷重开/重启后自动清空（零日志写入）
Layer 2（中间）：scope: 'session'  → 持久化为 Journal 记录 session:overrides；随 recover / rewind / forkSession 继承
Layer 1（基底）：HostSurface       → server.updateSurface(...) 设置的全局 toolGroups / registeredTools 默认状态
```

### 3.1 `session.setOverrides(patch)` 规则与边界

`patch` 结构为 `{ scope: 'memory' | 'session', toolGroups?: Record<string, { enabled?: boolean, delivery?: 'eager' | 'deferred' } | null>, tools?: Record<string, { enabled?: boolean, delivery?: 'eager' | 'deferred' } | null> }`（对键传 `null` 清除该层覆盖，违规报 `400 invalid-override`）：

1. **细粒度优先**：单工具规则优先于工具组规则；同一层级内局部合并，禁止对 `'default'` 组名设置 `toolGroups` 覆盖或对保留工具名设置 `tools` 覆盖。
2. **恪守 `toolPool` 边界**：`'locked'` 对话绝不能通过覆盖层启用池外工具；`'dynamic'` 对话对匹配 `allowedGroups` 的待命组可在本会话显式开启 `enabled: true`。
3. **立即可见与生效时机**：更新即发射 `tools_changed` 事件，并在下一步 `BoundaryCommit` 与 3 点执行前复检中立即生效（排队或待批工具将被拦截为 `tool-disabled`）。

```ts
// TypeScript：在当前会话仅内存中临时禁用 mcp:github，不改动全局配置或磁盘日志
await session.setOverrides({
  scope: 'memory',
  toolGroups: { 'mcp:github': { enabled: false } },
});
```

### 3.2 `session.listTools(conversationId?, filter?)` 六态实时枚举视图

每条 `SessionToolView` 均携带 `name`、`owner`（`'system' | 'registered'`）、`kind`、`group`、`delivery`、`fingerprint`、精确的 6 态 **`status`** 与覆盖来源 **`overrideScope: 'memory' | 'session' | 'none'`**（省略 `conversationId` 默认前台对话）：

| `status` | 精确语义 |
|---|---|
| **`'active'`** | 当前对话可直接调用且以完整 Schema 注入模型（eager、已由 `search_tools` 准入，或当前挂载的 `owner: 'system'` 系统工具） |
| **`'deferred'`** | 属于当前对话有效工具池，等待模型经 `search_tools` 按需发现 |
| **`'narrowed_by_binding'`** | 处于工具池与覆盖层允许范围内，但被当前对话 `Directive({ type: 'tools', tools: [...] })` 显式收窄排除 |
| **`'disabled_by_session'`** | 因 `scope: 'memory'` 或 `scope: 'session'` 会话覆盖被禁用（查看 `overrideScope` 定位来源层） |
| **`'disabled_by_server'`** | 因 `HostSurface` 侧工具组 `enabled: false` 处于全局禁用/待命状态 |
| **`'outside_pool'`** | 超出当前对话 `toolPool` 边界（如 `'locked'` 池外新增组或未命中 `allowedGroups`） |

---

## 4. 18 事件统一有界观察流：`session.watch()`

`session.watch({ conversationId?, signal? })` 向宿主提供统一实时事件流，既可观察整会话也可精确过滤单个子对话：

### 4.1 18 类标准事件全表

| 事件 `type` | 持久化性质 | 核心字段与用途 |
|---|---|---|
| `snapshot` | 首帧必发 | 建立订阅立即推送当前 `commitSeq` 完整 `ActivityView`（含每个对话的 **`model`、可选 `effort`**、`activeHeadline` 与 `taskBoard` 摘要） |
| `activity` | 边界快照 | 活动摘要变更推送（TS 附发） |
| `delta` | 瞬态预览 | 模型流式增量（`conversationId`、`turnId`、`requestRef`、`attempt`、`kind: 'text' \| 'reasoning'`、`blockIndex`、`text` 与每尝试 1-based `sequence`），不落盘 |
| `turn_started` | 持久边界 | 轮次启动（`commitSeq`、`conversationId`、`turnId`、`requestId`、`branchId`） |
| `turn_completed` | 持久边界 | 轮次完成（含 `output` 与 `outputKind: 'reply' \| 'contract'`） |
| `turn_failed` | 持久边界 | 轮次失败（`code`、顶层经白名单净化的可选 `details`，Python/Rust 同时保留 `error.details`） |
| `turn_cancelled` | 持久边界 | 轮次取消 |
| `conversation_state` | 持久边界 | `lifecycle` 与 11 相位 `phase` 跃迁，含 4 类 `pauseReason`（含 `'implementation-drift'`）、`pauseNote`、`activeTurnId` |
| **`conversation_binding`** | **持久边界** | **第 18 类事件（`ConversationBindingWatchEvent`）**：持久化提交实际改变已存在对话的有效绑定三元组时派生 `{ type: 'conversation_binding', commitSeq, conversationId, model, effort?, maxOutputTokens?, changedFields, fallbackReason? }`（`changedFields` 按 ASCII 升序；`effort` 为空时省略键；由 `bindingFallback` 触发时携带 `fallbackReason: 'effort-unsupported' \| 'model-unavailable'`） |
| `tool` | 持久边界 | 工具调用状态摘要（`requestId`、`callRef`、`callId?`、`name`、`status`［5 态：`running`/`succeeded`/`failed`/`not-executed`/`backgrounded`］、`dispatchStarted`、`interactionId?`、`errorCode?`、`error?`、`effectUncertain?`、`argumentsBytes?`、`argumentsOversized?`、`rawArguments?`［`<= 4,096` UTF-8 字节］与 Async ReAct `schedule`） |
| `usage` | 持久边界（含会计提交） | 任意 `attempt`（`turn \| sideband \| probe \| compaction \| recall`）首次进入终态（`succeeded \| failed \| cancelled`）且携带合法 5 维非负安全整数计量时派生 `{ commitSeq, conversationId, turnId?, requestRef, attempt, purpose, model, status, usage, finalFields? }`，在同批终态 `turn_*` 与随后的 `attempt_retry` 之前交付 |
| `attempt_retry` | 瞬态重试通知 | 失败 `attempt:<requestRef>:k` 持久提交后、退避睡眠前推送 `{ commitSeq, conversationId, turnId?, requestRef, purpose, model, failedAttempt, nextAttempt, maxAttempts, delayMs, code, hadDelta, details? }`（`hadDelta === true` 提示宿主清空旧流式草稿） |
| `tool_progress` | 瞬态进度 | 领域工具调用 `ctx.reportProgress(summary)` 触发（`summary` 512 码点截断，零日志落盘） |
| `interaction` | 持久边界 | HITL 交互单创建/结算/超时/取消（完整 `InteractionRecord`） |
| `task_board` | 持久边界 | 黑板修订变更（`rev`、`activeHeadline`、`summary`、`items`） |
| `tools_changed` | 运行时变更通知 | `server.updateSurface`（规范变化）或 `session.setOverrides` 触发（同 Schema 闭包刷新不发此事件） |
| `skills_changed` | 运行时变更通知 | `server.updateSurface` 或 `SkillLoader` 重载导致未关闭对话可见技能规范描述符变化时按受影响对话发射（ASCII 排序，不含正文与路径） |
| `compaction_started` / `compaction_settled` | 成对通知 | 压缩起止（`trigger: 'background' \| 'blocking' \| 'manual'`、`status: 'committed' \| 'noop' \| 'cancelled' \| 'failed'`、`beforeTokens`/`afterTokens`、`reason?`、`stopReason?`；凡发 `started` 必成对发 `settled`） |

### 4.2 事件过滤、无损因果合并与有界背压（`session-service@1.2.0` / `503 slow-observer`）

- **订阅期事件类型过滤（`includeTypes` / `excludeTypes`）**：支持按 19 个规范判别值过滤（互斥，`snapshot` 遵循统一过滤不变量，非法类型或空 `includeTypes` 报 `400 invalid-input`）；后台编排/审计观测器使用 `excludeTypes: ['delta']` 即可彻底隔离高频逐字 `delta`；零 `delta` 订阅者时运行时经无锁类型位掩码跳过事件构造（不改变 `deltaTracker` 与 `attempt_retry.hadDelta`）。四语言同步支持作用域绑定的 `ConversationHandle.watch`。
- **可选无损因果屏障合并（`coalesceDeltas`，默认 `false`）**：开启后对同一队列中尚未出队且具有相同六元组 `(conversationId, turnId, requestRef, attempt, kind, blockIndex)` 的 `delta` 无损拼接 `text` 并按单调高水位更新 `sequence`，在同对话非合并事件、会话级事件或出队时立即清除屏障；合并先于条目上限校验，且在修改前严格校验 `maxQueueBytes`。
- **两级有界队列配置**：每个订阅者独立持有有界缓冲——默认 **`128` 条事件**（`DEFAULT_WATCH_QUEUE_ITEMS`）且总序列化字节不超过 **`1 MiB`**（`DEFAULT_WATCH_QUEUE_BYTES`），可通过 `AgentServerOptions.watch`（进程默认，非法报 `400 invalid-server-config`，不进入 `implementationHash` v7）与单次订阅 `WatchOptions`（单订阅覆盖，非法报 `400 invalid-input`）在硬边界 `[1, 16_384]` 条与 `[1 KiB, 64 MiB]` 内配置。
- **显式结流补差**：慢消费端溢出时清空其未读缓冲并以 **`503 slow-observer`**（`{ constraint: 'observation', lastCommitSeq }`，`lastCommitSeq` 从 `0` 起仅在实际交付携带 `commitSeq` 的帧后推进）显式结流，绝不阻塞会话执行或其他订阅者；重连 `session.watch()` 立即取得最新 `snapshot` 并用只读查询按 `(lastCommitSeq, snapshot.commitSeq]` 补差。

---

## 5. 统一 `whenIdle()`、三语言齐平 `usage-statistics@1.0.0` 与只读观察表面

### 5.1 统一工作范围与零轮询 `whenIdle()` / `conv.whenIdle()`

三语言在 `Session` 与 `ConversationHandle` 上提供完全一致、**零轮询事件驱动**的停稳等待入口：
- **`session.whenIdle()`**（Python `when_idle` / Rust `when_idle`）：等待整会话所有对话均无活跃 `TurnDriver`、无在途 `compactor`、无待排空 `followUp` 或可唤醒 `wake: 'always'` 收件箱、无本进程内存 `closingConversations` 屏障，**且无在途 `sideband` / `probe`**。
- **`conv.whenIdle()`**（`ConversationHandle.whenIdle()` / `when_idle()`）：严格等价于 `session.whenIdle()` 按目标 `conversationId` 过滤的视图（含归属目标 `cid` 的在途 `sideband`/`probe` 与 `compactor`，Rust 通过 RAII `Drop` 守卫杜绝 Future 取消导致计数泄漏），**绝不被无关忙碌兄弟对话阻塞**。
- `paused` 对话与仅存崩溃未恢复的持久 `subtree-close:*` 意图（无本进程内存关闭任务）不无限阻塞 `whenIdle()`；漂移会话（`compatible === false`）绝不绕过兼容性守卫排空队列。

### 5.2 三语言齐平 `usage-statistics@1.0.0`

Python、Rust 与 TypeScript 全面对齐 `usage-statistics@1.0.0` 聚合模型（跨越全部物理分支统计真实历史消耗，`rewind` 不抹除实际已发生费用，暖/冷开逐字节等价）：

```ts
type UsageQuery = { readonly conversationId?: string; readonly turnId?: string; readonly purpose?: string };
type UsageMetric = { readonly observed: number | null; readonly reportedAttempts: number; readonly finalAttempts: number };
type UsageTokens = {
  readonly input: UsageMetric;
  readonly output: UsageMetric;
  readonly cacheRead: UsageMetric;
  readonly cacheWrite: UsageMetric;
  readonly reasoning: UsageMetric;
  readonly total: number | null; // 任一尝试缺确认 input 或 output 时为 null，绝不误补零
};
type UsageCache = {
  readonly eligibleAttempts: number;
  readonly eligibleInputTokens: number;
  readonly hitTokens: number;
  readonly hitRate: number | null;
  readonly attemptCoverage: number | null;
  readonly inputCoverage: number | null;
  readonly nonReadInputTokens: number | null;
};
type UsageTotals = { readonly attempts: number; readonly incompleteAttempts: number; readonly tokens: UsageTokens; readonly cache: UsageCache };
type UsageView = {
  readonly scope: UsageQuery;
  readonly snapshot: { readonly commitSeq: number };
  readonly totals: UsageTotals;
  readonly byModel: UsageModelGroup[];
  readonly byPurpose: UsagePurposeGroup[];
  readonly byConversation: UsageConversationGroup[];
};
```

- 纳入全部唯一 `(requestRef, number)` 尝试（含无用量 `failed`/`cancelled`/`pending` 尝试）；保留 `null` 与 `0` 区分；顶层 `attempt.usage === null` 或 `finalFields === null` 宽容视作无观测，内层字段为 `null` 报 `503 corrupt-session`；安全整数求和超 `2^53 - 1` 报 **`503 usage-overflow`**；各分组严格按 Unicode 标量码点升序排序。

### 5.3 零副作用纯同步只读观察表面与存储封装边界

> **封装与隔离保证**：三语言 `Session` 不对外暴露可写 `journal` 或底层可变记录表（TS 私有 `journal`、Python 私有 `_journal` 且无公有 `journal`/`records`、Rust 封装于 `SessionCore`）；`AgentServer` / `Session` 的全部只读目录视图（`modelDefaults()`、`profiles()`/`profiles`、`providers`、`listTools()`、`listSkills()`）均返回冻结或深拷贝隔离副本，本地改写绝不污染活动 `HostSurfaceSnapshot`。

| 方法 | 返回结构与关键语义 |
|---|---|
| `session.view()` | 会话级 `metadata`、派生 `updatedAt`、`schemaVersion: 7`、`rootConversationId`、`foregroundConversationId`、`maxSessionTokens`、绑定与实现兼容诊断（含 `invalidFallbackBindings?`）、安全点概览 |
| `branches()`（`Session` / `SessionInspector`） | 按 `(createdSeq ASC, branchId ASCII ASC)` 返回全部活跃与冻结分支拓扑摘要，零日志正文 `pread` |
| `artifactSource(artifactRef, opts?)`（`Session` / `SessionInspector`） | 纯内存零磁盘 I/O 的分支归属产物溯源查询（8 级确定性 CAS 决胜序：`p1.` → `tool_evidence` → `tool_arguments` → `tool_prepared` → `response_body` → `tool_continuation` → `tool_image` → `message_image`［已纳入 `role: "event"` 图片］）；未归属返 `null` |
| `readArtifact(artifactRef, opts?)`（`Session` / `SessionInspector`） | 受控验签只读产物分片读取（附带与 `artifactSource` 一致的 `source` 溯源元数据）；防符号链接与整文件 SHA-256 验签，支持 `offset`/`limit`（默认 1 MiB，上限 20 MiB） |
| `session.listTools(cid?, filter?)` / `server.listTools(filter?)` | 当前对话 6 态实时工具视图（含 `overrideScope`）或服务器级注册工具目录 |
| `session.messages({ conversationId?, limit?, cursor? })` | 统一公开分页 `{ messages, nextCursor }`（支持 `VALID_MESSAGE_ROLES = user \| assistant \| tool \| event \| system`；无更多页恒为 `null`；游标跨会话/分支报 `400 invalid-cursor`） |
| `messagesPage(query)`（`Session` / `ConversationHandle` / `SessionInspector`） | 索引化四模式消息分页（`latest` / `before` / `after` / `around`），按紧凑 UTF-8 JSON 字节计量 `maxBytes`（`404 branch-not-found` / `404 conversation-not-found`） |
| `messageSummaries(opts?)`（`Session` / `ConversationHandle` / `SessionInspector`） | 暖索引零正文 `pread` 轻量摘要分页（移除旧合成字段，新增可选 **`event?: string`**；`role: "event"` 携带 `event` 与 ISO `createdAt`，仅 `role: "tool"` 的 `createdAt` 为 `null`） |
| `toolFactsByRefs(callRefs, opts?)`（`Session` / `ConversationHandle` / `SessionInspector`） | 按引用批量读取工具事实（上限 256 条），支持 `includeValues` / `includeArguments`（自有产物缺失/篡改报 `503 artifact-unavailable`） |
| `server.listSessionSummaries()` | 不加锁、零磁盘写入、逐项容错的会话摘要列表（`status: 'ok' \| 'unsupported_schema' \| 'corrupt'`），兼容跳读旧 v6 卷与并发 `ENOENT` |
| `server.inspectSession(sessionId)` | 100% 无锁只读检视句柄 `SessionInspector`（单次钉死 `(fd, snapshotLimitOffset)`、`schemaVersion === 7` 预检、全套同步只读投影与幂等 `close()` → `503 session-closed`） |
| `turns(opts?)` / `activity(cid?)` / `taskBoard(cid?)` / `context(cid?)` / `usage(query?)` / `toolFacts(opts?)` / `response(requestRef)` | 完整只读轨迹、实时活动（含 `model`/`effort?`）、黑板、预算、五维用量、工具事实与冻结模型响应投影；`turns()` 对 15 类模型失败按单表读时派生 `retryable` |
