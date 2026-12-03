# 05 · Layer 3：旁路原语、跨对话协作与宿主异步事件

> 对应共同合同：[sideband-and-collaboration@0.2.0](../../openspec/specs/sideband-and-collaboration/spec.md) · [conversation-delegation@0.7.0](../../openspec/specs/conversation-delegation/spec.md)

Layer 3 解决多智能体系统最棘手的三个工程难题：**可配置双模式的非侵入旁路分析**、**绝不伪造人类用户消息的跨对话注入**，以及**无死锁多对话协作与外部异步事件收敛**。

---

## 1. `conversation.sideband()` 双模式三阶段引擎与 `probe()`

`conversation.sideband(spec)` 是跨对话咨询（`conversation_ask`）、选择性上下文压缩（Layer 4）、结算裁判（`ctx.probe()`）与宿主自定义旁路任务的统一内核原语，**严格单次采样、零工具执行循环、永不携带 Layer 7 尾部通知、绝不推进主对话 `<tool_changes>` 基准**。

### 1.1 三阶段执行协议

| 阶段 | 锁与并发边界 | 精确机制 |
|---|---|---|
| **Stage 1 · `captureSnapshot`** | 短锁同步捕获，**零阻塞前台推理** | 捕获目标对话当前最新闭合 `ContextUnit` 边界（`snapshotSeq`、`snapshotMsgIndex`）、当前 `activeCompactionView`、精确的 `systemPrefix`、按当前 `HostSurfaceSnapshot` 与三层覆盖栈解析得到的有效 `tools` 与可见消息列表 |
| **Stage 2 · `isolatedSample`** | **完全锁外**并发网络采样 | 按 `toolsMode: 'inherit' \| 'disabled'`（默认 `'inherit'`，见 §1.2）发送单次模型请求；若指定 `outputSchema` 则严格校验 JSON Schema；计费记录（`sideband:<cid>:<runId>`、`request:<ref>`、`attempt:<ref>:1`）纳入 Session 总用量，**严禁消耗 Tier 1 单轮配额** |
| **Stage 3 · `onComplete(output, commit)`** | **在 `commitMutex` 之外执行回调**，返回后入锁单批提交 | 回调在 `commitMutex` **之外**接收单次有效且回调结束后封口（`sealed`）的 `SidebandCommit`（外泄句柄再调报 `409 sideband-commit-closed`），**防止宿主在回调内调用 `updateSurface` 或 `setOverrides` 触发死锁**；回调返回后在 `commitMutex` 下原子落盘所收集变更。若采样期间对话已关闭、分支已 `rewind` 切换或 `onComplete` 抛错，**所有暂存写入整体丢弃** |

### 1.2 双模式 `toolsMode: 'inherit' | 'disabled'`

`sideband`、`probe`、`SettleProbeOptions` 与 `Profile.context.compaction` 统一支持可选字段 **`toolsMode`**（默认 `'inherit'`；`conversation_ask` 缺省 `'inherit'`）：

| 模式 | 出站请求与预算语义 | 典型场景 |
|---|---|---|
| **`'inherit'`（默认）** | 原样携带目标对话经三层覆盖栈解析后的完整有效 `tools` 定义数组并显式设置协议层 **`tool_choice: 'none'`**，零工具执行且保障远端 Prefix KV Cache（BP1/BP2/BP3）完整命中 | 与主对话同模型时的结算裁判 `ctx.probe()`、同模型压缩与跨对话问答 |
| **`'disabled'`** | **彻底省略出站请求中的 `tools` 与 `tool_choice`**，上下文预算亦不计入工具 Schema 开销；若闭合历史包含 `tool_calls`/`tool_use` 或 `role: 'tool'`/`tool_result` 消息，在出站投影阶段将其**确定性折叠为带标记的纯文本块（完整保留原有 `assistant.content`）**，避免 Anthropic 或 OpenAI 网关因缺 `tools` 报 HTTP 400 | 切换廉价小模型旁路分类/压缩、工具池庞大需极限省 Token 或不兼容 `tool_choice: 'none'` 的第三方网关 |

### 1.3 `SidebandCommit` 受控写回能力

`SidebandCommit` 仅开放三项严格受限的原子操作：
1. `recordSyntheticExchange(spec)`：
   - 若目标对话处于 `idle` 或 `paused`：直接物化为成对 `synthetic: true` 消息追加至历史。
   - 若目标对话处于 `active`：暂存至 `conversation.stagedBackfills`，待主循环下一次到达 **`BoundaryCommit`** 时单批原子刷入主历史（绝不在前台采样中途破坏消息配对）。
2. `commitCompactionView(view)`：执行分支与单调序号 CAS（要求 `branchId` 一致且 `view.coveredThroughSeq > current.coveredThroughSeq`），成功返回 `true`，并发落后返回 `false`。
3. `setConversationMeta(namespace, value)`：写入命名空间隔离的结构化对话私有元数据（`conversation.meta[namespace]`）。

### 1.4 零污染只读探针 `conversation.probe()`

`conv.probe({ prompt, outputSchema?, model?, effort?, maxOutputTokens?, toolsMode?, signal? })` 是省略 `onComplete` 的 `sideband` 便捷封装：
- **零历史写入、不推进分支头**，仅记录纯计费 `request:*`/`attempt:*`；
- 默认 `toolsMode: 'inherit'` 复用前缀缓存，也可显式传 `toolsMode: 'disabled'` 切换到轻量小模型执行零工具 Schema 旁路分类，**绝不打断或污染对话正在进行的主轮**。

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

## 2. 成对合成工具记录协议（Zero Fake `role: 'user'`）

Solaris Agent 强制执行一条铁律：**`role: 'user'` 专属于真实外部人类/宿主指令输入**。内核绝不通过塞入假 `role: 'user'` 文本来模拟系统通知、跨对话消息或自检提醒。

所有非人类注入一律持久化为 **`synthetic: true` 的成对 `assistant(tool_calls) + role: 'tool'` 消息对**：

| 合成保留符（工具名） | 产生来源 | 语义说明 |
|---|---|---|
| `conversation_consulted` | `conversation_ask` 被咨询端留痕 | 让被咨询对话在后续轮次知晓“曾就某问题被某对话咨询并给出了某回答” |
| `conversation_inbox_delivery` | `conversation_send` 与宿主 `postEvent` | 在 `BoundaryCommit` 消费未交付收件箱来信，原样携带来源、结构化 `data` 与可续读 `artifactRefs` |
| `completion_gate_reminder` | `strict` 模式漏调 `submit_turn_output` | 留在本轮提示模型按 `outputSchema` 提交结构化产出 |
| `completion_settle_feedback` | `CompletionGate` `onBeforeSettle` 返回 `continue` 或 `TaskBoard` 悬空提醒 | 留在本轮注入裁判反馈，避免假进 `idle` 或误唤醒父观察者 |

> **模型协议兼容保障**：在 `chat-completions` 出站投影时，对所有含 `tool_calls` 的 `synthetic: true` 助手消息自动补齐 `"reasoning_content": ""`；在 `anthropic-messages` 出站时若尾部为无签名合成助手消息，自动省略当步 `thinking` 避免 HTTP 400。

---

## 3. 五正交跨对话内置工具（`Profile.delegation`）

当 `Profile.delegation` 配置启用后，内核同源装配以下五个正交内置工具并注入第 4a 层协作提示词：

| 工具名 | 调度车道 | 核心语义、权限与边界 |
|---|---|---|
| **`conversation_spawn`** | `ConcurrentPool` | 派生指定 `profileId`（须在 `allowedProfiles` 内）的子对话；**严禁模型传入 `metadata`**（自动由统一 `resolveSpawn` 或继承父对话生成）；支持受控可选 `skills?: string[]`（受限于 `parentVisibleSkills ∩ childAllowedSkills`，且可结合 `delegation.inheritSkills: 'intersect'` 与宿主 `resolveSpawn` 覆写）；子对话 `toolPool` 基于父边界严格单调求交（`'locked'` 父对话或显式 `tools` 强制 `'locked'`；`'dynamic'` 子对话物化 `allowedTools` 与 `allowedGroups`）；受 `maxActiveChildren`、`maxDepth`/`remainingDepth` 守卫约束；支持同父轮幂等 `key`（`spawn-key:<parentTurnId>:<key>`）防止重试重复创建 |
| **`conversation_observe`** | `ImmediateControl`（`wait=false`）或 **`SuspendWait`**（`wait=true`） | 零模型采样读取同树目标对话状态（`lifecycle`、`phase`、最近输出、`activeHeadline` 及按 `TaskBoard.visibility` 过滤的黑板摘要，越权读黑板返 `403 board-access-denied`）。`wait: true` 挂起零槽位等待，**由全部四源唤醒**（目标终态、目标新收件、外部宿主 `steer`/`interrupt`/`cancel`、超时）；挂起前经 `DependencyWaitGraph` 同步检测环路，成环（含自等、双边环、多跳祖先环）立即返回 **`400 deadlock-detected`** 普通工具回执 |
| **`conversation_ask`** | `ConcurrentPool` | 向同树目标对话（禁止自问 `400 self-target-forbidden`；允许只读咨询已关闭的 `'ephemeral'` 子对话）发起基于 `sideband` 的闭合快照问答，双端通过 `conversation_consulted` 留痕；占用发送方调用配额并经过 `DependencyWaitGraph` 检环 |
| **`conversation_send`** | `ConcurrentPool` | 向同树目标对话异步投递线索（支持可选 `artifactRef` 同树附件交接）：写入目标持久化 `Inbox`（四态零丢弃），若目标处于 `idle` 自动唤醒其开启新轮次，若目标 `active` 则在下一步 `BoundaryCommit` 消费 |
| **`conversation_cancel`** | `ImmediateControl` | 仅允许取消调用方的**直接后代**对话（越权取消兄弟/祖先/自身立即返回 `403 not-descendant`） |

### 同树附件显式交接（`p1.`）
当上游对话 `A` 产出超过其当前模型动态输出上限（默认 `contextTokens` 的 `10%`，缺省兜底 `64 KiB`、硬上限 `256 KiB`）的大工具附件（引用形如 `p1.<sha256>`，由 `sha256("p1\0" + sessionId + "\0" + callRef + "\0" + kind)` 生成），并通过 `conversation_send` 或 `postEvent` 的 `artifactRefs` 将该引用显式交接给同树对话 `B` 后（投递记录持久绑定最初真实原生产者的 `callRef`），`B` 可直接调用统一终态自限页内置工具 `read_artifact({ artifactRef, offset?, limit? })` 按 UTF-8 码点边界分页续读原附件，每页完整 JSON 严格受接收方当前模型的动态 `effectiveLimit`（按内部序列化字节）约束且永不二次截断，无需将几百 KiB 原始文本复制进提示词。

---

## 4. 宿主异步外部事件投递：`postEvent`

`session.postEvent(options)`（及 `conv.postEvent(options)`）专为**非人类异步系统事件**设计（如定时任务触发、CI 构建完成、监控阈值告警、Webhook 回调、后台任务通知），彻底解决“不想伪造人类 `user` 消息又想在安全边界唤醒对话”的痛点。

### 4.1 `PostEventOptions` 与约束

| 字段 | 必填 | 说明与上限 |
|---|---|---|
| `conversationId` | 否 | 仅 `session.postEvent` 使用，省略则路由至 `foregroundConversationId` |
| `source` | 是 | 非空事件来源标识（如 `'ci/github-actions'`、`'cron/hourly-monitor'`） |
| `content` | 是 | 非空事件说明正文 |
| `data` | 否 | 可选结构化 JSON 对象，序列化上限 **`64 KiB`**（`MAX_POST_EVENT_DATA_BYTES`） |
| `artifactRefs` | 否 | 可选同会话已提交附件引用列表；**提交前严格校验全部引用属于本会话且磁盘可达**（非法格式报 `400`、不存在报 `404`），交付后接收对话可直接用 `read_artifact` 分页读取 |
| `coalesceKey` | 否 | 合并键：若目标收件箱内已存在同 `coalesceKey` 且尚未交付的待处理事件，**原地更新正文/数据、递增 `coalesceCount += 1`，且 `wake` 策略单调升级（`never < if_active < always`）**，防止高频告警刷爆收件箱 |
| `requestId` | 否 | 幂等去重键（同 ID 重提返回原 `PostEventResult` 且 `replayed: true`） |
| `wake` | 否 | 三态唤醒策略（默认 `'always'`），见下表 |

### 4.2 三态 `wake` 唤醒矩阵与安全保护

| 目标对话当前状态 | `wake: 'always'`（默认） | `wake: 'if_active'` | `wake: 'never'` |
|---|---|---|---|
| **`idle`** | 写入收件箱并**立即唤醒新轮次**（`delivery: 'woke_idle_turn'`） | 静默入箱不唤醒（`delivery: 'queued_idle'`） | 静默入箱不唤醒（`delivery: 'queued_idle'`），**绝不误唤醒父对话 `conversation_observe(wait=true)`** |
| **`active`（正常运行）** | 入箱，下一步 `BoundaryCommit` 消费（`delivery: 'queued_active_turn'`） | 入箱，下一步 `BoundaryCommit` 消费（`delivery: 'queued_active_turn'`） | 入箱，下一步 `BoundaryCommit` 消费（`delivery: 'queued_active_turn'`） |
| **`active`（挂起在 `ask_user`）** | 入箱并**严格保护未决 `ask_user` 不被提前打断** | 入箱并保护未决 `ask_user` | 入箱并保护未决 `ask_user` |
| **`paused`（任意原因）** | **严禁绕过暂停态唤醒**：静默入箱（`delivery: 'queued_paused'`），待宿主显式 `resume`/`steer` 后消费 | 静默入箱（`delivery: 'queued_paused'`） | 静默入箱（`delivery: 'queued_paused'`） |
| **`closed`** | 拒绝 **`409 target-closed`** | 拒绝 **`409 target-closed`** | 拒绝 **`409 target-closed`** |

```ts
// TypeScript：高频行情/告警合并投递，仅在空闲或活跃时唤醒，不打破 Paused 状态
const res = await session.postEvent({
  conversationId: 'main',
  source: 'ci/nightly-build',
  content: 'Integration suite failed with 2 regressions.',
  data: { runId: 9042, failedTests: ['lock_race', 'fork_tail'] },
  coalesceKey: 'ci:nightly-build',
  wake: 'always',
});
// res.delivery: 'woke_idle_turn' | 'queued_active_turn' | 'queued_idle' | 'queued_paused'
// res.coalesced, res.coalesceCount
```
