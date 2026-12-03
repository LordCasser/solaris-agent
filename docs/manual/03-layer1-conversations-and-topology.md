# 03 · Layer 1：统一会话、对话树拓扑与三维配额

> 对应共同合同：[conversation-runtime@0.6.0](../../openspec/specs/conversation-runtime/spec.md) · [session-configuration@0.7.0](../../openspec/specs/session-configuration/spec.md)

Layer 1 是 Solaris Agent 的实体模型核心：以**统一 `Session` + 树形 `Conversation` 注册表 + 声明式 `Profile`** 彻底替代早期四通道（`generation` / `workflow` / `interactive` / `loop`）与内置 IAM。根对话 `'main'`、宿主直接创建的专职子对话与模型委派派生的子对话在内核中 **100% 同构**。

---

## 1. 声明式 `Profile` 全字段参考手册

宿主通过 `defineProfile` / `define_profile` 声明角色画像。结构字段计入 `implementationHash`（Descriptor v6），软文本与增量目录项（`instructions`、`instructionPresets`、`knowledge`、`limits`、`context` 等）修改零 `409`，宿主函数回调（`completion.validate`、`completion.onBeforeSettle`、`completion.settlePresets`）作为显式函数槽保留。

| 顶级字段 | 类型与默认值 | 职责与硬约束 |
|---|---|---|
| `id` | `string`（必填） | 匹配 `PROFILE_ID`，同服务内唯一 |
| `instructions` | `string`（必填） | 角色核心系统指令（装入上下文 Layer 1） |
| `instructionPresets` | `Record<string, string>` | 命名指令预设，可在运行期经 `Directive` `{ type: 'instructions', preset }` 切换 |
| `models` | `{ default, allowed?, defaultEffort?, maxOutputTokens? }` | `default` 必须属于 `providers` 目录；若声明 `allowed`，`default` 必须在 `allowed` 中 |
| `tools` | `string[]`（默认 `[]`） | 本角色允许装配的静态核心领域工具白名单（不含 20 个保留名，**仅允许引用 `'default'` 核心组已注册工具**） |
| `deferredTools` | `string[]` | 初始仅向模型暴露摘要、需经内置 `search_tools` 按需准入后才在下一请求装入完整 Schema 与 `usagePrompt` 的静态核心工具子集（须属于 `tools` 且位于 `'default'` 核心组） |
| **`toolPool`** | `{ mode?: 'locked' \| 'dynamic', groups?: string[], dynamicDelivery?: 'deferred' \| 'eager', discovery?: 'auto' \| 'always' }` | **中性工具池策略**：默认 `{ mode: 'locked', dynamicDelivery: 'deferred', discovery: 'auto' }`。`'locked'` 在对话创建时刻一次性冻结允许的工具白名单；`'dynamic'` 按 `groups`（支持精确键或单尾通配 `prefix:*` / `*`）实时跟随 `HostSurfaceSnapshot.toolGroups` 扩张与收缩；`discovery: 'always'` 在空延迟集时亦常驻 `search_tools` |
| `completion` | `{ mode: 'open' \| 'strict' \| 'collaborative', outputSchema?, validate?, onBeforeSettle?, settlePresets?, maxSettleBounces? }` | 轮次闭合策略（默认 `{ mode: 'open' }`）；`strict`/`collaborative` 必填 `outputSchema` 并自动装配 `submit_turn_output`；三种模式均支持通用 `CompletionGate`（详见 [第 04 章](04-layer2-react-scheduler-directives-and-settle.md#4-通用-completiongate-结算裁决器)） |
| `retention` | `'persistent' \| 'ephemeral'`（默认 `'persistent'`） | `'persistent'` 完轮回 `idle` 并持续保留上下文与槽位直至显式关闭；`'ephemeral'` 完轮自动归档为 `closed` 并立即释放父对话活跃子槽位 |
| `delegation` | `{ allowedProfiles?, maxDepth, maxActiveChildren, defaultRetention?, allowCommunication?, inheritSkills?: 'none' \| 'intersect' }` | 开启后同源装配五正交跨对话协作工具；`inheritSkills: 'intersect'` 在子对话出生时自动继承 `parentPinnedSkills ∩ childAllowedSkills`（详见 [第 05 章](05-layer3-sideband-collaboration-and-events.md#3-五正交跨对话内置工具)） |
| `toolScheduling` | `{ maxConcurrentTools?, serialTools? }` | `maxConcurrentTools`（默认 `1`）定义 `ConcurrentPool` 最大并行槽位；`serialTools` 声明需进入 `ExclusiveSerial` 严格互斥执行的工具名 |
| `background` | `{ maxTasks?, allowDetach? }` | 配合工具的 `background` 声明启用长驻后台任务表并按需自动挂载 `background_task` 控制工具 |
| `humanInteraction` | `{ allowAskUser?, askTimeoutMs?, onAskTimeout?, approvalTimeoutMs?, onApprovalTimeout?, approvalPolicy? }` | 默认 `askTimeoutMs = 300_000`、`approvalTimeoutMs = 300_000`、`onAskTimeout = 'return_timeout_notice'`、`onApprovalTimeout = 'deny_and_fail'`（详见 [第 07 章](07-layer5-hitl-watch-taskboard-and-surface.md#1-持久化非破坏性-hitl-interactionchannel)） |
| `taskBoard` | `boolean \| TaskBoardOptions`（默认禁用） | `true` 展开为 `{ visibility: 'tree', staleStepsReminder: 4, requireCleanOnSettle: true, maxItems: 24 }`（详见 [第 07 章](07-layer5-hitl-watch-taskboard-and-surface.md#2-可选每对话结构化任务黑板-taskboard)） |
| `knowledge` | `{ staticText?, defaultSkills?, allowedSkills?, disclosure?: 'auto' \| 'inline' \| 'search_only', catalogBudgetTokens?: number \| null }` | 纯声明式技能选择器（引用 `HostSurface.skills`，支持 `SKILL_PATTERN` 如 `domain/*`、默认 2048 tokens 非静默两阶段披露；已移除 `skillsDirectory`/`onDemandSkills`/`discoverableSkills`，详见 [第 06 章](06-layer4-context-compaction-and-recall.md#5-按需发现与大附件续读工具)） |
| `context` | `{ headroomTokens?, compaction?, recall? }` | `compaction` 默认 `backgroundTriggerRatio: 0.75`、`blockingLimitRatio: 0.95`；`recall: { synthesis?: boolean }` 控制 `recall_context` 辅助合成 |
| `limits` | `TurnQuotaOptions & WatchdogOptions & SessionLimitOptions` | 三维解耦配额（见本文 §4） |

---

## 2. `Conversation` 四态生命周期与 `ConversationRegistry`

### 2.1 对话生命周期状态机

每个 `Conversation` 在 `SessionJournal`（`conversation:<cid>`）中持有严格四态 `lifecycle`：

```text
          create / spawn
                |
                v
           +---------+   followUp / postEvent(wake) / inbox
           |  idle   |---------------------------------------+
           +---------+                                       |
             ^     |                                         v
   turn完成  |     | cancel(closeConversation:true)     +----------+
 (persistent)|     |                                    |  active  |
             |     v                                    +----------+
             |  +--------+   ephemeral 完轮 / cancel(close) |   ^
             +--| closed |<---------------------------------+   |
                +--------+                                  |   |
                     ^          interrupt([]) / quota_paused|   | steer / resume()
                     |          / host_pause                v   |
                     | cancel(closeConversation:true)   +----------+
                     +----------------------------------|  paused  |
                                                        +----------+
```

- **`paused` 三类显式原因（`pauseReason`）**：
  - `'user_interrupt'`：宿主发送空行为集 `interrupt([])` 主动挂起。
  - `'quota_paused'`：会话累计 Token 达到 `maxSessionTokens` 水位线自动挂起（保留 Tier 1 计数器，宿主可通过 `session.updateLimits({ maxSessionTokens })` 扩容后再 `resume()`）。
  - `'host_pause'`：`CompletionGate` `onBeforeSettle` 返回 `{ action: 'pause', reason? }` 挂起并持久化可选 `pauseNote`（详见 [第 04 章](04-layer2-react-scheduler-directives-and-settle.md#44-pausedhost_pause-冷恢复无损重入)）。
- **停稳语义（`whenIdle()`）**：对话处于 `idle`、`paused` 或 `closed` 且无在途调度/后台任务/未消费唤醒时均视为停稳，**`paused` 绝不会让 `session.whenIdle()` 死等**。

### 2.2 树拓扑不变量与守卫

`Session.conversations`（`ConversationRegistry`）强制维护以下五条硬不变量：

1. **单焦点路由（`foregroundConversationId`）**：会话初始化时指向根对话 `'main'`；`session.submit()` / `session.directive()` 省略 `conversationId` 时默认路由至前台焦点，宿主可经 `conversations.setForeground(cid)` 切换焦点，也可在任意调用中显式传入 `conversationId` 旁路直达任意对话。
2. **中性 `toolPool` 边界与委派单调衰减（取代 `birthTools`）**：
   - `ConversationRecord.toolPool` 持久化该对话的权威工具池边界（`SESSION_SCHEMA_VERSION = 6`）：
     - **`mode: 'locked'`（默认）**：对话创建时刻一次性物化 `tools: string[]` 白名单快照，后续 `server.updateSurface` 注入新工具组**绝不会自动扩张**该对话工具池；仅允许通过 `session.setOverrides` 或 `Directive('tools')` 在冻结白名单内收窄/停用。
     - **`mode: 'dynamic'`**：根对话省略 `allowedTools`/`allowedGroups`，每次 `BoundaryCommit` 跟随绑定 `Profile.tools` 与 `Profile.toolPool.groups` 匹配当前 `HostSurfaceSnapshot` 解析有效工具；动态工具默认以 `delivery: 'deferred'` 呈现并按需经 `search_tools` 发现。
   - **子对话严格单调衰减**：经 `conversation_spawn` 或 `conversations.create` 派生子对话时，子对话 `toolPool` 必须基于父对话工具池边界（不含内存覆盖与临时收窄）严格单调求交：
     - 父对话为 `'locked'`，或调用方显式指定了 `tools` 收窄列表 → 子对话**强制降级为 `'locked'`** 并冻结交集白名单；
     - 父子均为 `'dynamic'` 且未指定显式 `tools` 收窄 → 子对话保留 `'dynamic'` 但**必须物化** `allowedTools = parentTools ∩ childProfile.tools` 与 `allowedGroups = intersectGroupPatterns(parentGroups, childGroups)`，绝不突破父权限边界。
3. **活跃子槽位与深度守卫**：
   - 未关闭的 `'persistent'` 与活跃的 `'ephemeral'` 子对话均占用父对话 `maxActiveChildren`（超限报 `409 max-active-children` / `delegation-capacity`）；仅当子对话进入 `'closed'` 才释放槽位。
   - 每个对话持久记录 `depth` 与 `remainingDepth`（超限报 `409 conversation-depth-exceeded` / `delegation-depth-exceeded`）。
4. **取消隔离**：模型调用 `conversation_cancel` 仅允许取消当前对话的**直接后代**，越权取消兄弟/祖先/自身立即返回结构化 **`403 not-descendant`**。
5. **四不变量原子 `reparent(cid, newParentId)`**：迁移父子关系时单批原子校验：① 禁止将根对话移为子对话、禁止移至自身或自身后代形成环（`400 conversation-cycle` / `invalid-reparent`）；② 目标父对话未关闭且 `maxActiveChildren` 有余量；③ **`remainingDepth` 严格单调不增**（即使迁移到更浅的父节点，已耗尽的 `remainingDepth = 0` 绝不会凭空复活权限）；④ `toolPool` 保持原边界不膨胀。

---

## 3. 宿主权威 `Conversation.metadata`、统一 `resolveSpawn` 与三入口对称技能注入

SDK 零内置 IAM，通过只读 `Conversation.metadata` 把业务隔离上下文（租户 ID、工作树路径、沙盒 ID、工单号等）无损透传到全部宿主扩展点，并通过 `resolveSpawn` 与对称出生参数让单个通用 `Profile` 复用跨领域技能与预设而无需派生 Profile 变体乘法：

- **格式约束**：合法可持久化 JSON 对象，序列化后 **`<= 16 KiB`**（`MAX_CONVERSATION_METADATA_BYTES = 16384`），违规报 `400 invalid-metadata`。
- **防 Confused Deputy 铁律**：模型内置工具 `conversation_spawn` **严禁接受 `metadata` 参数**，任何来自模型参数注入的 `metadata` 字段均被拒绝；允许传入受控可选 `skills?: string[]`（严格受限于 `parentVisibleSkills ∩ childAllowedSkills` 且可由宿主 `resolveSpawn` 覆写）。
- **四回调一致只读透传**：三语言统一在以下四类宿主回调中提供只读 `conversationMetadata`（Python/Rust `conversation_metadata`）：
  1. `ToolDefinition.execute(args, ctx)` → `ctx.conversationMetadata`
  2. `ApprovalPolicy(args, ctx)` → `ctx.conversationMetadata`
  3. `CompletionPolicy.validate(candidate, ctx)` → `ctx.conversationMetadata`
  4. `CompletionPolicy.onBeforeSettle(ctx)` / `settlePresets` → `ctx.conversationMetadata`
- **三入口对称出生参数**：`createSession`、`conversations.create` 与 `conversation_spawn` 均支持注入初始固定技能 `skills`（写入 `activeBinding.loadedSkills` → Layer 3）与指令预设 `instructionPreset`（写入 `activeBinding.instructionPreset` → Layer 2 实时解析 `profile.instructionPresets`；`Directive({ type: 'instructions', preset: null })` 回归实时 `profile.instructions`）。
- **统一子对话派生解析钩子 `resolveSpawn`（已彻底移除 `resolveSpawnMetadata`）**：
  - 宿主在 `createAgentServer({ resolveSpawn })` 注册可选异步钩子，接收只读 `SpawnResolveContext`（`sessionId`、`parentConversationId`、`parentProfileId`、`parentMetadata`、`parentPinnedSkills`、`parentInstructionPreset`、`childConversationId`、`profileId`、`requestedSkills`、`signal`），返回 `SpawnResolution | null | undefined`（支持 `{ metadata?, skills?, instructionPreset?, initialTasks? }`；`metadata: null` 显式清空，省略则继承父 `metadata`；非法返回报 `400 invalid-spawn-resolution`）。
  - 当模型调用 `conversation_spawn` 时，内核严格沿用**两阶段短锁并发预留协议**：阶段一在提交锁内预占 `childConversationId` 与 `maxActiveChildren` 槽位 → 阶段二在锁外异步调用 `resolveSpawn` 并与调用/批次/会话取消信号竞态（`finally` 锁内原子释放预留）→ 阶段三重新持锁按实时不可变内存 `HostSurfaceSnapshot` 二次核验，原子落盘后触发首轮输入（零 `skills.json` 读写）。
- **会话级可变 `Session.metadata`（`session.updateMetadata(patch, { touchUpdatedAt? })`，`v0.11.0`）**：与对话级不可变 `Conversation.metadata` 严格隔离；支持顶层键 Merge-Patch（显式 `null` 删键、保留嵌套 `null`、紧凑 UTF-8 `<= 16 KiB`、空变更零落盘短路、默认 `touchUpdatedAt: false`、不发 `WatchStream` 事件、允许在活跃轮次与漂移会话调用），绝不修改任何 `conversation:<cid>.metadata`。

```ts
// TypeScript：为每个模型派生的子对话同时分配独立工作树、注入父对话领域技能与严格预设
const server = await createAgentServer({
  dataDir,
  skills: productionSkills,
  profiles, providers, registeredTools, resolveCredential,
  resolveSpawn: async ({ childConversationId, parentMetadata, parentPinnedSkills, profileId }) => {
    const worktreeDir = await provisionWorktree(String(parentMetadata?.repoRoot ?? ''), childConversationId);
    return {
      metadata: { ...parentMetadata, workspaceDir: worktreeDir },
      skills: parentPinnedSkills.filter(id => id.startsWith('domain/')),
      instructionPreset: profileId === 'verifier' ? 'strict' : undefined,
    };
  },
});
```

---

## 4. 三维解耦配额（`Profile.limits`）

SDK 将“自主步数限制”、“系统活性超时”与“全局成本防爆”彻底解耦为三层正交配额，互不误伤：

| 层级 | 字段 | 作用范围与触发语义 |
|---|---|---|
| **Tier 1 · 单轮软自主预算** | `maxTurnSteps`、`maxTurnModelCalls`、`maxTurnToolCalls`、`turnDurationMs`、`maxQueuedInputs` | 绑定单次 `Turn`，**每次对话回到 `idle` 自动归零**；超限仅终止本轮（`429 turn-step-limit` / `turn-model-limit` / `turn-tool-limit` / `408 turn-duration-exceeded`），不破坏会话。注意：**等待 `ask_user` 人类回复期间自动暂停 `turnDurationMs` 计时**；`sideband` 旁路调用不消耗 Tier 1 预算 |
| **Tier 2 · 单步活性看门狗与步内重试** | `streamIdleTimeoutMs`、`toolExecutionTimeoutMs`、`modelRetry` | 防网络假死、瞬态上游故障与僵死工具。`streamIdleTimeoutMs` 超时统一抛出可重试 `ModelError('stream-idle-timeout', retryable: true, { limit, elapsedMs })`；`modelRetry` 默认开启 `{ maxAttempts: 4, initialDelayMs: 500, maxDelayMs: 30_000, retryOnMidStream: true }`（显式 `maxAttempts: 1` 可关闭；排除 `implementationHash` v6 零 `409`；`updateLimits` 严拒未知/非标量键），按封闭 4 码与 `[0.5, 1.0]` 抖动退避（尊重 `Retry-After` 与 `cancel > interrupt > turnDurationMs > stream-idle-timeout` 抢占优先级）在同一步冻结请求内自动重试并发射 `attempt_retry`；长驻健康工具可通过 **`ctx.heartbeat()`** 重置 `toolExecutionTimeoutMs` |
| **Tier 3 · 会话总 Token 水位** | `maxSessionTokens`（也可在 `createSession` 覆写，或运行期通过 `session.updateLimits` / `Directive` `sessionQuota` 调整） | 累计整会话全用途 Token（含主轮、子对话与旁路）达到水位时，**绝不销毁会话**，而是将对话安全停驻于 **`Paused(quota_paused)`** 并保留 Tier 1 计数；宿主经 `session.updateLimits({ maxSessionTokens: higherOrNull })` 放宽水位后调用 `session.resume()` 无损续跑 |
