# 07 · Layer 5：HITL 交互通道、TaskBoard、会话覆盖、有界 Watch 与只读表面

> 对应共同合同：[human-interaction@0.1.0](../../openspec/specs/human-interaction/spec.md) · [session-service@0.13.0](../../openspec/specs/session-service/spec.md) · [tool-conversations@0.11.0](../../openspec/specs/tool-conversations/spec.md) · [usage-statistics@0.3.0](../../openspec/specs/usage-statistics/spec.md)

Layer 5 是内核面向外部世界（人类审批、前端 UI、运行时工具开关、状态大盘与计费审计）的完整出站与控制界面，严格遵循**非破坏性持久读取、三层覆盖隔离、有界背压保护与零副作用纯投影**四项原则。

---

## 1. 持久化非破坏性 HITL：`session.interactions`

所有需要人类介入的挂起点（`ask_user` 提问与 `tool_approval` 工具审批）均由传输无关的持久化队列 **`session.interactions`**（`InteractionChannel`）统一托管。

### 1.1 两类内置交互与槽位隔离

| `kind` | 触发条件 | 调度车道与槽位语义 | 超时默认降级（必填有限 `expiresAt`） |
|---|---|---|---|
| **`ask_user`** | `Profile.humanInteraction.allowAskUser === true` 且模型调用内置 `ask_user` | **`SuspendWait` 零槽位挂起**：不占用 `maxConcurrentTools` 槽位，不阻塞同批其他工具，且**自动暂停 Tier 1 `turnDurationMs` 计时** | 默认 `300_000 ms`；`onAskTimeout: 'return_timeout_notice'`（默认，向模型返回非报错超时说明让其自行降级）或 `'fail_tool'` |
| **`tool_approval`** | `approvalPolicy`（优先级 `Tool > Profile > 'never'`）返回 `'always'` 或动态返回 `true` / `{ status: 'require_approval' }` | 等待审批期间**立即释放 `ConcurrentPool` 槽位**供已获准的兄弟工具先行；动态返回 `false` / `{ status: 'deny' }` 直接拒执且不建待决单 | 默认 `300_000 ms`；固定 `onApprovalTimeout: 'deny_and_fail'`（**安全默认拒绝，绝不执行外部副作用**） |

### 1.2 持久化非破坏性消费契约

1. **先落盘后挂起**：每张交互单在挂起对话或通知宿主前，必先将 `interaction:<interactionId>`（`status: 'pending'`）经 `SessionJournal` `fsync` 落盘。
2. **拉/推非阅后即焚**：
   - `interactions.listPending({ conversationId?, kind? })` 与 `interactions.get(id)` 为纯同步无副作用读取，反复拉取绝不销毁消息；
   - `interactions.subscribe({ conversationId?, kind?, replayPending?, signal? })` 支持连接建立时自动重放全部未决单，网络断连重连后仍可完整找回；
   - `createAgentServer({ onInteraction })` 支持同步/异步钩子，甚至允许在 `onInteraction` 内**同步原地 `resolve()`** 自动审批而无需二次往返。
3. **幂等与 409 冲突结算**：
   - `interactions.resolve(id, resolution)` 先校验载荷结构（`ask_user`: `{ answer?, selectedOptionIds?, data? }`；`tool_approval`: `{ approved: boolean, reason? }`），再经 `Journal` 落盘后才唤醒挂起协程。
   - 对已结算的同一 `id` 提交**规范 JSON 完全相同**的回复 → 幂等返回原 `InteractionRecord`；提交不同回复或在超时/取消后迟到回复 → 严格拒绝 **`409 interaction-already-settled`**。
4. **32 位定时器安全与重启续跑**：长截止时间采用分段定时器防 Node 32 位溢出；进程 `SIGKILL` 重启后，未过期 `pending` 单在 `session.recover()` 按剩余窗口重新挂载定时器，已过期单在恢复阶段一按 `timeoutBehavior` 确定性结算。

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

- **持久化键**：`conv:<cid>:board`（随同文件分支 `rewind` 自动回滚继承），字段包含单调修订号 `rev`、五态计数汇总 `summary`（`pending | in_progress | done | blocked | skipped`）、有序 `items`（`id <= 64` 字符、`title <= 240` 字符、`note <= 1000` 字符）以及自动派生的当前语义标题 **`activeHeadline`**（首个 `in_progress` 项标题，上限 240 字符，无进行中项则为 `null`）。
- **预置与读写**：
  - 宿主可在 `createSession({ initialTasks })` 或 `conversations.create({ initialTasks })` 预置初始任务项；
  - 模型经第 1 车道（`ImmediateControl` 零槽位）内置工具 `task_board({ action: 'update' | 'read', ... })` 维护自身黑板（允许与同批普通工具并发落盘）。
- **跨对话拓扑可见性（`visibility`）**：
  - `'tree'`（默认）：同一 `Session` 对话树内任意对话调用 `conversation_observe` 均可零模型采样读取目标对话的 `activeHeadline` 与 `taskBoard` 摘要；
  - `'ancestors'`：仅目标自身及其祖先对话可读，兄弟或无关分支越权读取返回 **`403 board-access-denied`**；
  - `'self'`：仅目标对话自身可读（宿主只读 API `session.taskBoard(cid)` / `conv.taskBoard()` / `WatchStream` 恒可读）。
- **保 KV Cache 的第 7 层增量投影**：黑板变更**绝不写入 `system` 提示词**；仅在 `initial`（有预置任务未见）、`compacted`（压缩后需恢复当前清单）或 `stale`（存在 `in_progress` 项且超过 `staleStepsReminder` 步未更新）时，在 **Layer 7 末尾** 瞬态附带通知（Anthropic 协议下严格折叠于第 3 缓存断点之后，兼顾缓存命中与 Extended Thinking）。

---

## 3. 三层会话工具覆盖栈（`session.setOverrides`）与 6 态视图（`session.listTools`）

面向“当前会话临时禁用某个 MCP（仅停留内存或仅随本会话落盘）”与“全局配置禁用（宿主写盘并调用 `server.updateSurface`）”的解耦需求，SDK 提供**三层优先级覆盖栈**：

```text
Layer 3（最高）：scope: 'memory'   → 仅驻留当前进程内存；冷重开/重启后自动清空（零日志写入）
Layer 2（中间）：scope: 'session'  → 持久化为 Journal 记录 session:overrides；随 recover / rewind / forkSession 继承
Layer 1（基底）：HostSurface       → server.updateSurface(...) 设置的全局 toolGroups / registeredTools 默认状态
```

### 3.1 `session.setOverrides(patch)` 规则与边界

`patch` 结构为 `{ scope: 'memory' | 'session', toolGroups?: Record<string, { enabled?: boolean, delivery?: 'eager' | 'deferred' } | null>, tools?: Record<string, { enabled?: boolean, delivery?: 'eager' | 'deferred' } | null> }`（对键传 `null` 清除该层覆盖，合法性不合规报 `400 invalid-override`）：

1. **细粒度优先**：同一工具同时命中单工具覆盖与工具组覆盖时，**单工具规则优先于工具组规则**；同一层级内按字段局部合并，禁止对 `'default'` 组名设置 `toolGroups` 覆盖或对系统保留工具名设置 `tools` 覆盖。
2. **恪守 `toolPool` 边界**：
   - **`'locked'` 对话**：允许在出生冻结白名单内禁用或重新启用，但**绝不能通过覆盖层启用池外工具**；
   - **`'dynamic'` 对话**：对匹配 `allowedGroups` 的工具组，即使服务器侧处于待命状态（`toolGroup.enabled === false`），会话层仍可通过覆盖显式开启 `enabled: true`（仅作用于本会话）。
3. **立即可见与生效时机**：更新完成即发射第 14 类 `WatchStream` 事件 `tools_changed(source: 'override')`，并在下一步 `BoundaryCommit` 与 3 点执行前复检中立即生效（正在队列中或等待审批的被禁用工具将被拦截为 `tool-disabled`）。

```ts
// TypeScript：在当前会话仅内存中临时禁用 mcp:github，不改动全局配置或磁盘日志
await session.setOverrides({
  scope: 'memory',
  toolGroups: { 'mcp:github': { enabled: false } },
});

// 或者持久化在本会话日志中（进程重启、rewind 或 fork 后保持禁用）：
await session.setOverrides({
  scope: 'session',
  toolGroups: { 'mcp:github': { enabled: false } },
});

// 清除覆盖、恢复跟随 HostSurface 全局状态：
await session.setOverrides({
  scope: 'session',
  toolGroups: { 'mcp:github': null },
});
```

### 3.2 `session.listTools(filter?)` 六态实时枚举视图

宿主可随时以纯同步零副作用方式调用 `session.listTools(conversationId?, { owner?, kind?, group? })`（省略 `conversationId` 默认前台焦点对话），每条 `SessionToolView` 均携带 `name`、`owner`（`'system' | 'registered'`）、`kind`、`group`、`delivery`、`fingerprint`、精确的 6 态 **`status`** 与覆盖来源 **`overrideScope: 'memory' | 'session' | 'none'`**（挂载的 SDK 系统工具按 `owner: 'system'`、`status: 'active'` 返回）：

| `status` | 精确语义 |
|---|---|
| **`'active'`** | 当前对话可直接调用且以完整 Schema 注入模型（eager、已由 `search_tools` 准入，或当前挂载的 `owner: 'system'` 系统工具） |
| **`'deferred'`** | 属于当前对话有效工具池，等待模型经 `search_tools` 按需发现 |
| **`'narrowed_by_binding'`** | 处于工具池与覆盖层允许范围内，但被当前对话 `Directive({ type: 'tools', tools: [...] })` 显式收窄排除 |
| **`'disabled_by_session'`** | 因 `scope: 'memory'` 或 `scope: 'session'` 会话覆盖被禁用（可查看 `overrideScope` 定位具体来源层） |
| **`'disabled_by_server'`** | 因 `HostSurface` 侧工具组 `enabled: false` 处于全局禁用/待命状态 |
| **`'outside_pool'`** | 超出当前对话 `toolPool` 边界（如 `'locked'` 池外新增组或未命中 `allowedGroups`） |

---

## 4. 17 事件统一有界观察流：`session.watch()`

`session.watch({ conversationId?, signal? })` 向宿主提供统一实时事件流，既可观察整会话也可精确过滤单个子对话：

### 4.1 17 类标准事件全表

| 事件 `type` | 持久化性质 | 核心字段与用途 |
|---|---|---|
| `snapshot` | 首帧必发 | 建立订阅立即推送当前 `commitSeq` 完整 `ActivityView`（含每个对话的 `activeHeadline` 与 `taskBoard` 摘要） |
| `activity` | 边界快照 | 活动摘要变更推送（TS 附发） |
| `delta` | 瞬态预览 | 模型流式增量（三语言统一携带 `conversationId`、`turnId`、`requestRef`、`attempt`、`kind: 'text' \| 'reasoning'`、`blockIndex`、`text` 与每尝试 1-based `sequence`），不落盘 |
| `turn_started` | 持久边界 | 轮次启动（`commitSeq`、`conversationId`、`turnId`、`requestId`、`branchId`） |
| `turn_completed` | 持久边界 | 轮次完成（含 `output` 与 `outputKind: 'reply' \| 'contract'`） |
| `turn_failed` | 持久边界 | 轮次失败（`code`、顶层经白名单净化的可选 `details`，Python/Rust 同时保留 `error.details`） |
| `turn_cancelled` | 持久边界 | 轮次取消 |
| `conversation_state` | 持久边界 | `lifecycle` 与 11 相位 `phase` 跃迁，含 `pauseReason`、`pauseNote`、`activeTurnId` |
| `tool` | 持久边界 | 工具调用状态摘要（`requestId`、`callRef`、`callId?`、`name`、`status`［5 态：`running`/`succeeded`/`failed`/`not-executed`/`backgrounded`］、`dispatchStarted`、`interactionId?`、`errorCode?`、`error?`、`effectUncertain?`、`argumentsBytes?`、`argumentsOversized?`、**`rawArguments?`（仅内联非标记且 `<= 4,096` UTF-8 字节）** 与 Async ReAct **`schedule?: { batchRef, ack?: 'running' \| 'queued', delivered?: boolean }`**；**绝不内联大体积参数或结果原文**） |
| **`usage`** | **持久边界（含会计提交）** | **第 16 类事件**：任意 `attempt`（`turn \| sideband \| probe \| compaction \| recall`）首次进入终态（`succeeded \| failed \| cancelled \| interrupted`）且携带合法 5 维非负安全整数计量时派生 `{ commitSeq, conversationId, turnId?, requestRef, attempt, purpose, model, status, usage, finalFields? }`，在同批终态 `turn_*` 与随后的 `attempt_retry` 之前交付 |
| **`attempt_retry`** | **瞬态重试通知** | **第 17 类事件**：失败 `attempt:<requestRef>:k` 持久提交返回 `commitSeq` 且会话未关闭后、退避睡眠前推送 `{ commitSeq, conversationId, turnId?, requestRef, purpose, model, failedAttempt, nextAttempt, maxAttempts, delayMs, code, hadDelta, details? }`（`hadDelta === true` 通知宿主清空旧尝试流式草稿；非 `turn` 用途省略 `turnId` 且 `hadDelta === false`） |
| `tool_progress` | 瞬态进度 | 领域工具调用 `ctx.reportProgress(summary)` 触发（`summary` 512 码点截断，零日志落盘；后台已交接任务终结前继续沿原 `callRef` 推送） |
| `interaction` | 持久边界 | HITL 交互单创建/结算/超时/取消（完整 `InteractionRecord`） |
| `task_board` | 持久边界 | 黑板修订变更（`rev`、`activeHeadline`、`summary`、`items`） |
| **`tools_changed`** | **运行时变更通知** | `server.updateSurface`（规范变化）或 `session.setOverrides` 触发，携带 `{ conversationId, generation, overridesRev, addedGroups, removedGroups, disabledGroups, enabledGroups, addedTools, removedTools }`（同 Schema 闭包刷新不发此事件） |
| **`skills_changed`** | **运行时变更通知** | `server.updateSurface`（含 `skills` 与 `profiles` 权限变更）或 `SkillLoader` 重载导致未关闭对话有效可见技能完整规范描述符变化时按受影响对话发射，携带 `{ conversationId, generation, addedSkills, removedSkills, updatedSkills }`（ASCII 排序，不含正文与宿主路径） |
| `compaction_started` / `compaction_settled` | 成对通知 | 压缩起止（`trigger: 'background' \| 'blocking' \| 'manual'`、`status: 'committed' \| 'noop' \| 'cancelled' \| 'failed'`、`beforeTokens`/`afterTokens`；凡发 `started` 必成对发 `settled`） |

### 4.2 有界背压与断流补差协议（`503 slow-observer`）

- **硬队列上限**：每个订阅者独立持有有界缓冲——最多 **`128` 条事件**（`MAX_WATCH_QUEUE`）且总序列化字节不超过 **`1 MiB`**（`MAX_WATCH_QUEUE_BYTES`），持久通知与流式 `delta` 共用同一预算。
- **绝不阻塞执行、绝不静默丢事件**：一旦慢消费端溢出，内核立即清空该订阅者未读缓冲并以结构化错误 **`503 slow-observer`**（`details: { constraint: 'observation', lastCommitSeq }`）显式结流；会话执行和其他订阅者完全不受影响。
- **确定性重连补差**：宿主捕获 `slow-observer` 后，重新调用 `session.watch()` 立即取得最新 `snapshot`（带最新 `commitSeq`），若需补齐 `(lastCommitSeq, snapshot.commitSeq]` 期间的明细事实，直接调用下方只读查询入口即可。

---

## 5. 零副作用纯同步只读观察表面

以下全部查询均从当前已提交内存快照纯同步投影，**零网络请求、零日志写入、零隐式恢复**：

| 方法 | 返回结构与关键语义 |
|---|---|
| `session.view()` | 会话级 `metadata`、派生 `updatedAt`、根/前台对话 ID、绑定状态、安全点概览 |
| `branches()`（`Session` / `SessionInspector`） | 按 `(createdSeq ASC, branchId ASCII ASC)` 返回全部活跃与冻结分支拓扑摘要（`branchId`/`head`/`baseHead`/`headSeq`/`baseSeq`/`createdSeq`/`frozen`/`isCurrent`），零日志正文 `pread` |
| `artifactSource(artifactRef, opts?)`（`Session` / `SessionInspector`） | 纯内存零磁盘 I/O 的分支归属产物溯源查询（8 级确定性 CAS 决胜序：`p1.` → `tool_evidence` → `tool_arguments` → `tool_prepared` → `response_body` → `tool_continuation` → `tool_image` → `message_image`）；未归属返 `null`/`None`，非法格式报 `400`，未知分支报 `404`，关闭报 `503` |
| `readArtifact(artifactRef, opts?)`（`Session` / `SessionInspector`） | 受控验签只读产物分片读取（支持 `p1.<64-hex>` 与 `<64-hex>` 工具证据/参数/预处理参数/响应正文 `.json`、续读文本与真实外置多模态图片 `.bin`，并附带与 `artifactSource` 一致的 `source` 溯源元数据）；按目标分支校验已提交归属（排除内联 `<= 8 KiB` 图片与排队指令附件），切片前强制防符号链接与整文件 SHA-256 验签，支持 `offset`/`limit`（默认 1 MiB，上限 20 MiB） |
| `session.listTools(filter?)` / `server.listTools(filter?)` | 分别返回当前对话 6 态实时工具视图（含 `overrideScope`）或服务器级全量工具目录（含 `owner`/`kind`/`group`/`delivery`/`fingerprint`） |
| `session.messages({ conversationId?, limit?, cursor? })` | 统一公开分页 `{ messages, nextCursor }`（无更多页恒为 `null`）；游标绑定 `(sessionId, branchId, head, untilCommit, nextIndex)` 固定快照，跨会话/冲突分支报 `400 invalid-cursor`；工具回执固定字段集 `{ index, role: 'tool', content, turnId, callRef, callId, name, isError }` |
| `messagesPage(query)`（`Session` / `ConversationHandle` / `SessionInspector`） | 索引化四模式消息分页（`latest` / `before` / `after` / `around`），按紧凑 UTF-8 JSON 字节计量 `maxBytes`（`around` 超限即停保无洞连续、单条保底推进、饱和无下溢 `hasOlder`/`hasNewer`、默认目标分支 `foregroundConversationId`、持久化 `tool.callId`、零内嵌工具证据、`404 branch-not-found` / `404 conversation-not-found`） |
| `messageSummaries(opts?)`（`Session` / `ConversationHandle` / `SessionInspector`） | 暖索引零 `journal.jsonl` 正文 `pread` 的轻量消息摘要分页（含 `preview` 标量码点截断 `0..=512`、纯图片 `contentBytes = 0` & `"[image]"`、`tool.createdAt = null`、`cursor >= totalMatching` 返空页） |
| `toolFactsByRefs(callRefs, opts?)`（`Session` / `ConversationHandle` / `SessionInspector`） | 按引用批量读取工具事实（上限 256 条、按首次出现稳定去重、按分支与对话范围过滤）；默认零 `artifacts/` 读并返回 `callId`/`evidenceBytes`/`artifactRef`/`continuation`/`effectUncertain`/`argumentsBytes`/`argumentsArtifactRef`/`argumentsOversized`/`preparedArtifactRef`/`schedule`，传 `includeValues: true` 或 `includeArguments: true` 时自有产物缺失/符号链接/篡改快速返 `503 artifact-unavailable` |
| `server.listSessionSummaries()` | 不加锁、零磁盘写入、逐项容错的会话摘要列表（`status: 'ok' \| 'unsupported_schema' \| 'corrupt'`），优先读 `manifest.summary` + 精确尾部推进（含 `updateMetadata` 更新与清空），自动跳过并发 `ENOENT` |
| `server.inspectSession(sessionId)` | 100% 无锁只读检视句柄 `SessionInspector`（单次钉死 `(fd, snapshotLimitOffset)`、容忍半尾行与代际轮换、11 字段 `InspectorSessionView`、同步 `branches`/`turns`/`messagesPage`/`messageSummaries`/`toolFacts`（含 `includeArguments`）/`toolFactsByRefs`/`toolValue`/`artifactSource`/`readArtifact`/`view`/`usage`/`listSafePoints` 等与幂等 `close()` -> `503 session-closed`） |
| `turns(opts?)`（`Session` / `SessionInspector`） | 按物理接纳顺序的轮次与输入视图列表，三语言齐平支持可选 `branchId`（省略 `conversationId` 统一解析目标分支 `foregroundConversationId`，未知对话/分支分别返 `404`） |
| `session.activity(conversationId?)` | 实时活动快照（各对话相位、在途请求与工具、`activeHeadline`、`taskBoard` 计数摘要） |
| `session.taskBoard(conversationId?)` | 当前分支最新的 `TaskBoardRecord`（未启用返回 `null`） |
| `session.context(conversationId?)` / `conv.contextBudget()` | 实时上下文窗口预算占用估算 |
| `session.usage(query?)` | **五维总量语义**（`input` / `output` / `cacheRead` / `cacheWrite` / `reasoning`）逐字段确认计量；缺失字段保留未知绝不补零；支持按 `conversationId`、`turnId`、模型与用途（`turn \| sideband \| probe \| compaction \| recall`）分组聚合 |
| `toolFacts(opts?)`（`Session` / `SessionInspector`；Rust 非破坏性扩展 `tool_facts_with_options`） / `session.toolFact(callRef)` | 已提交工具事实与错误详情（三语言全分支支持可选 `branchId` 与 `includeArguments`，省略 `conversationId` 统一返回目标分支全部对话） |
| `session.response(requestRef)` | 冻结模型响应完整有序 `blocks`（含正文与 `reasoning` 块） |
