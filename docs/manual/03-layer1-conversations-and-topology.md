# 03 · Layer 1：统一会话、对话树拓扑与三维配额

> 对应共同合同：[conversation-runtime@0.12.0](../../openspec/specs/conversation-runtime/spec.md) · [session-configuration@0.10.0](../../openspec/specs/session-configuration/spec.md)

Layer 1 是 Solaris Agent 的实体模型核心：以**统一 `Session` + 树形 `Conversation` 注册表 + 声明式 `Profile`** 取代传统通道隔离与内置 IAM。根对话（`session:meta.rootConversationId`，缺省 `'main'`）、宿主直接创建的专职子对话与模型委派派生的子对话在内核中 **100% 同构**。

---

## 1. 声明式 `Profile` 全字段参考手册

宿主通过 `defineProfile` / `define_profile` 声明角色画像。结构字段计入 `implementationHash`（Descriptor v7），软文本与增量目录项（`instructions`、`instructionPresets`、`knowledge`、`limits`、`context`、`delegation.allowConfigure` 等）修改零 `409`，宿主函数回调（`completion.validate`、`completion.onBeforeSettle`、`completion.settlePresets`）作为显式函数槽保留。

| 顶级字段 | 类型与默认值 | 职责与硬约束 |
|---|---|---|
| `id` | `string`（必填） | 匹配 `PROFILE_ID`，同服务内唯一 |
| `instructions` | `string`（必填） | 角色核心系统指令（装入上下文 Layer 1） |
| `instructionPresets` | `Record<string, string>` | 命名指令预设，可在运行期经 `Directive` `{ type: 'instructions', preset }` 切换 |
| `models` | `{ default, allowed?, defaultEffort?, maxOutputTokens? }` | `default` 必须属于 `providers` 目录；若声明 `allowed`，`default` 必须在 `allowed` 中；新对话出生省略 `effort` 时，仅当 `defaultEffort` 已配置且被目标模型支持才采用，否则写入 `effort: null`（线层不发 `effort`） |
| `tools` | `string[]`（默认 `[]`） | 本角色允许装配的静态核心领域工具白名单（不得触发 `isReservedToolName`，**仅允许引用 `'default'` 核心组已注册工具**） |
| `deferredTools` | `string[]` | 初始仅向模型暴露摘要、需经内置 `search_tools` 按需准入后才在下一请求装入完整 Schema 与 `usagePrompt` 的静态核心工具子集（须属于 `tools` 且位于 `'default'` 核心组） |
| **`toolPool`** | `{ mode?: 'locked' \| 'dynamic', groups?: string[], dynamicDelivery?: 'deferred' \| 'eager', discovery?: 'auto' \| 'always' }` | **中性工具池策略**：默认 `{ mode: 'locked', dynamicDelivery: 'deferred', discovery: 'auto' }`。`'locked'` 在对话创建时刻一次性冻结允许的工具白名单；`'dynamic'` 按 `groups`（支持精确键或单尾通配 `prefix:*` / `*`）实时跟随 `HostSurfaceSnapshot.toolGroups` 扩张与收缩；`discovery: 'always'` 在空延迟集时亦常驻 `search_tools` |
| `completion` | `{ mode: 'open' \| 'strict' \| 'collaborative', outputSchema?, validate?, onBeforeSettle?, settlePresets?, maxSettleBounces? }` | 轮次闭合策略（默认 `{ mode: 'open' }`）；`strict`/`collaborative` 必填 `outputSchema` 并自动装配 `submit_turn_output`；三种模式均支持通用 `CompletionGate`（详见 [第 04 章](04-layer2-react-scheduler-directives-and-settle.md#4-通用-completiongate-结算裁决器含-step-②-委派完成门)） |
| `retention` | `'persistent' \| 'ephemeral'`（默认 `'persistent'`） | `'persistent'` 完轮回 `idle` 并持续保留上下文与槽位直至显式 `terminate()`；`'ephemeral'` 完轮自动归档为 `closed` 并立即释放父对话开放子槽位（**根对话严禁使用 `'ephemeral'`，报 `400 invalid-input`**） |
| **`delegation`** | `{ allowedProfiles?, maxDepth, maxOpenChildren, defaultRetention?, allowCommunication?, allowConfigure?, inheritSkills?: 'none' \| 'intersect' }` | 开启后按 3 档单调粘性规则同源装配八正交跨对话协作工具（`allowConfigure` 默认 `false` 控制 `conversation_configure`）；`maxOpenChildren`（Python 支持 camelCase/snake_case，混传报 `400 invalid-profile`）约束未关闭直接子对话名额上限；`inheritSkills: 'intersect'` 在子对话出生时自动继承 `parentPinnedSkills ∩ liveCatalog ∩ childAllowedSkills`（详见 [第 05 章](05-layer3-sideband-collaboration-and-events.md#3-八正交跨对话内置工具profiledelegation)） |
| `toolScheduling` | `{ maxConcurrentTools?, serialTools? }` | `maxConcurrentTools`（未配置 `toolScheduling` 为 `1`，配置对象时缺省为 `4`）定义 `ConcurrentPool` 最大并行槽位；`serialTools` 声明需进入 `ExclusiveSerial` 严格互斥执行的工具名 |
| `background` | `{ maxTasks?, allowDetach? }` | 配合工具的 `background` 声明启用长驻后台任务表并按需自动挂载 `background_task` 控制工具 |
| `humanInteraction` | `{ allowAskUser?, askTimeoutMs?, onAskTimeout?, approvalTimeoutMs?, onApprovalTimeout?, approvalPolicy? }` | 默认 `askTimeoutMs = 300_000`、`approvalTimeoutMs = 300_000`、`onAskTimeout = 'return_timeout_notice'`、`onApprovalTimeout = 'deny_and_fail'`（详见 [第 07 章](07-layer5-hitl-watch-taskboard-and-surface.md#1-持久化非破坏性-hitlsessioninteractions)） |
| `taskBoard` | `boolean \| TaskBoardOptions`（默认禁用） | `true` 展开为 `{ visibility: 'tree', staleStepsReminder: 4, requireCleanOnSettle: true, maxItems: 24 }`（详见 [第 07 章](07-layer5-hitl-watch-taskboard-and-surface.md#2-可选每对话结构化任务黑板taskboard)） |
| `knowledge` | `{ staticText?, defaultSkills?, allowedSkills?, disclosure?: 'auto' \| 'inline' \| 'search_only', catalogBudgetTokens?: number \| null }` | 纯声明式技能选择器（引用 `HostSurface.skills`，支持 `SKILL_PATTERN` 如 `domain/*`、默认 2048 tokens 非静默两阶段披露，详见 [第 06 章](06-layer4-context-compaction-and-recall.md#5-按需发现与大附件续读工具)） |
| **`context`** | `{ headroomTokens?, compaction?: { prompt?, backgroundTriggerRatio?, blockingLimitRatio?, model?, toolsMode?, maxOutputTokens?, effort? }, recall?, toolOutputContextRatio?, maxToolOutputBytes? }` | **省略 `compaction` 禁用全部自动压缩（`background` 与 `blocking`）**；启用时默认 `backgroundTriggerRatio: 0.75`、`blockingLimitRatio: 0.95`（要求 `0 < background < blocking < 1`）；`toolOutputContextRatio` 默认 `0.10`（`(0, 0.5]`），`maxToolOutputBytes` 默认 `262_144`（`[4_096, 262_144]`） |
| `limits` | `TurnQuotaOptions & WatchdogOptions & SessionLimitOptions & { modelRetry?: ModelRetryOptions }` | 三维解耦配额与步内重试策略（见本文 §5） |

---

## 2. Pre-1.0 冻结四动词生命周期边界与对话状态机

### 2.1 四动词正交边界（`close` / `cancel` / `terminate` / `deleteSession`）

`v0.20.0` 彻底消除历史命名歧义，在三语言冻结四动词的精确归属与可逆性边界（零旧名别名）：

| 动词 | 归属对象 | 可逆性 / 核心语义 | 持久化与槽位影响 |
|---|---|---|---|
| **`close()`** | **仅进程资源句柄**：`AgentServer`、`Session`、`SessionInspector`、`SkillLoader`、`VolumeLock` | **可逆释放**：释放内存句柄、文件描述符、后台 watcher 与 OS 锁。**`ConversationHandle` 不提供 `close()`** | 持久数据完整保留，随时可重新 `openSession` |
| **`cancel()`** | `ConversationHandle.cancel()` / `Session.directive('cancel', ...)` / 内置 `conversation_cancel` | **停止在途工作**：中止活跃轮与回收排队项（独立控制 `cascadeChildren` / `reclaimQueuedInputs` / `cancelRunningTools`） | **`persistent` 对话回归 `idle` 仍可继续 `submit()`**；`ephemeral` 按保留策略自动进入 `closed`（TS 已彻底移除旧版取消同时关闭参数，传入未知选项键报 `400 invalid-input`） |
| **`terminate()`** | `session.conversations.terminate(id)`、`conv.terminate()`、内置 `conversation_terminate` | **当前分支不可逆终结**：使当前分支的非根子树进入终态 `lifecycle: 'closed'`（终结根对话报 **`409 cannot-close-root`**） | 立即释放父级 `maxOpenChildren` 槽位；已提交历史与产物仍可读（可 `conversation_ask` 只读咨询）；后续写操作报 `409 conversation-closed` / `409 target-closed`；可经 `rewind()` 回退至终结前安全点开启新分支 |
| **`deleteSession()`** | `AgentServer.deleteSession(id)` | **物理删除**：要求静止状态（否则 `409 session-busy`），持锁原子移除整个会话目录/文件 | 持久数据物理清除不可恢复 |

### 2.2 对话四态生命周期与 4 类 `PauseReason`

每个 `Conversation` 在 `SessionJournal`（`conversation:<cid>`）中持有严格四态 `lifecycle`：

```text
          create / spawn
                |
                v
           +---------+   submit / followUp / postToInbox(wake) / delegate
           |  idle   |--------------------------------------------------+
           +---------+                                                  |
             ^     |                                                    v
   turn完成  |     | terminate() (非根)                            +----------+
 (persistent)|     |                                               |  active  |
             |     v                                               +----------+
             |  +--------+   ephemeral 完轮 / terminate() (非根)      |    ^
             +--| closed |<------------------------------------------+    |
                +--------+                                           |    |
                     ^          interrupt([]) / quota_paused /       |    | steer / resume()
                     |          host_pause / implementation-drift    v    |
                     | terminate() (非根)                        +----------+
                     +-------------------------------------------|  paused  |
                                                                 +----------+
```

- **4 类显式暂停原因（`PauseReason`）**：
  - `'user_interrupt'`：宿主发送空行为集 `interrupt([])` 主动挂起。
  - `'quota_paused'`：会话确认下界 Token 达到有效 `maxSessionTokens` 水位线自动挂起（保留 Tier 1 计数器，宿主可通过 `session.updateLimits({ maxSessionTokens })` 扩容或传 `null` 清除后再 `resume()`/`resumeAll()`）。
  - `'host_pause'`：`CompletionGate` `onBeforeSettle` 返回 `{ action: 'pause', reason? }` 挂起并持久化可选 `pauseNote`（详见 [第 04 章](04-layer2-react-scheduler-directives-and-settle.md#43-pausedhost_pause-冷恢复无损重入)）。
  - **`'implementation-drift'`**：冷开漂移（`compatible === false`）且存在存活 `pending` HITL 交互单的对话在 `recover()` 时停泊为此态（按 `WUNTRACED` 结案关联委派）。
- **停稳语义（`session.whenIdle()` / `conv.whenIdle()`）**：对话处于 `idle`、`paused` 或 `closed` 且目标范围无活跃驱动、无在途压缩、无在途 `sideband`/`probe`、无待排空 `followUp`/`wake: 'always'` 收件箱、无本进程内存 `closingConversations` 关闭屏障时视为停稳；`paused` 与崩溃遗留的持久 `subtree-close:*` 意图绝不会让 `whenIdle()` 无限挂起。

### 2.3 根对话存活不变量与 `<= 512 KiB` 可恢复分批终结

1. **根对话存活不变量**：
   - `createSession` 持久化 `session:meta.rootConversationId`（缺省 `'main'`，内核严禁硬编码字面量 `'main'` 做业务比较），并**拒绝使用 `retention: 'ephemeral'` 的 Profile 创建根对话**（报 `400 invalid-input`，`{ field: 'profile', reason: 'root-must-be-persistent' }`）；
   - 任何关闭根对话的尝试（`conversations.terminate(rootId)` / `root.terminate()`）一律以 **`409 cannot-close-root { conversationId }`** 零副作用拒绝；
   - 任意非根对话进入 `'closed'`（含 `ephemeral` 自动关闭）且其为当前 `foregroundConversationId` 时，在同一原子提交中将焦点回退至 `session:meta.rootConversationId`。
2. **收敛式子树终结与 `subtree-close:<targetId>` 持久意图屏障**：
   - 调用 `conversations.terminate(id)` / `conv.terminate()` 前先校验 `ensureCompatible()`，随即登记引用计数内存关闭屏障 `closingConversations`（支持重叠并发 `terminate()` 互不提前撤防；拦截并发 `submit`/`directive`/`configure`/`resume`/`spawn`/`delegate`/`create`/`drain`/`compact`/`setForeground`/`reparent`［覆盖 `newParentId` 及被移动整棵子树］/`send`/`postToInbox`/`rewind`/`rebind`/`InteractionChannel.resolve`），对整棵子树（穿透已关闭中间节点覆盖其下持久化孙对话）静默全部活跃 driver 与 compaction；
   - **紧凑零正文取消墓碑**：取消排队 `inbox:*` 与 `pending-directive:*` 剥离大正文（保留 `requestId`/`fingerprint`/`delegationRef` 等身份与幂等字段）；
   - **有界单批 / 可恢复分批落盘**：总序列化字节 `<= 512 KiB` 单批原子落盘；`> 512 KiB` 时严格遵守三条不变量：① Batch 1 原子写入紧凑持久意图记录 **`subtree-close:<targetId>`（`status: 'closing'`）**、封口目标根为 `'closed'` 与前台回退（即使跨批封后代途中崩溃，`recover()` 仍精确按该意图继续封口清扫，绝不误关自闭 `ephemeral` 父节点合法遗留的 `persistent` 子对话）；② 未配对工具取消回执与 `conversation:<tid>.messageCount` 递增同批原子提交；③ `safePoint: true` 与覆盖子树全部活跃 `subtree-close:*` 清除仅在最终收口批次提交（期间 `pointReady()` 恒为 `false`）；
   - 随后取消安全停止全子树全部后台任务（含 `detached`），所有写回路径守卫绝不复活已 `'closed'` 对话。

---

## 3. 对称出生绑定解析、非唤醒 `configure()` 与树拓扑守卫

### 3.1 统一出生绑定解析与 Rust `Unspecified` 枚举

`createSession`、`conversations.create` 与 `conversation_spawn` 共享单一绑定解析原语 **`resolveInitialBinding`**（绝不对模型名调用 `.trim()`）：
- 校验 `model` 处于 `profile.models.allowed ?? [default]`（否则 `400 model-not-allowed { model, allowedModels }`）；
- 省略 `entry.reasoningEfforts` 统一视作 `[]`；显式非法 `effort` 字符串报 `400 effort-not-allowed { effort, model, supportedEfforts }`；显式 `effort: null` 清空不回退 `defaultEffort`；**省略 `effort` 时仅采用兼容的 `profile.models.defaultEffort`，若未配置或不被所选模型支持则显式落盘 `effort: null`（线层省略 `effort` 由上游决定，即使目标模型仅支持唯一 1 档亦不自动发 `effort`）**；
- 宿主 `createSession` / `conversations.create` 支持可选 `maxOutputTokens`（显式越界报 `400 invalid-sampling { maxOutputTokens, limit }`；省略或 `null` 时按 `min(profile.models.maxOutputTokens, entry.maxOutputTokens)` 钳位，Profile 无默认上限时省略该键）；
- **Rust 三态覆盖枚举（Pre-1.0 冻结）**：`EffortOverride::{ #[default] Unspecified, Clear, Set(String) }` 与 `MaxOutputTokensOverride::{ #[default] Unspecified, Clear, Set(u64) }`——`Unspecified` 表示调用方省略（出生按 Profile 规则解析、配置补丁保留当前值），`Clear` 表示显式清除（`effort: null` / 重置回钳位 Profile 默认上限）；`MetadataOverride::Inherit` 保留用于 `SpawnResolution.metadata`。

### 3.2 专用非唤醒配置原语：`conversations.configure()` / `conv.configure()`

当宿主需在 `paused` 态静默修改模型/档位而不唤醒对话，或在 `idle`/`active` 态无幽灵轮、无工具打断地切换绑定时，使用 `conversations.configure(cid, patch)` / `conv.configure(patch)`（`patch: { model?, effort?, maxOutputTokens? }`，至少提供一项，拒绝未知键与 `model: null`/空串报 `400 invalid-arguments`；已关闭或关闭屏障中报 `409 conversation-closed`）：

- **三语言统一结构化回执 `ConfigureConversationResult`**：
  ```ts
  type ConfigureConversationResult = {
    readonly conversation: ConversationRecord; // 已提交记录快照
    readonly applied: 'immediate' | 'queued';  // 即时落盘 vs 入队待安全边界生效
    readonly model: string;
    readonly effort?: ReasoningEffort;         // 清空/null 时 MUST 省略该键（严禁序列化为 null）
    readonly maxOutputTokens?: number;         // 清空且 Profile 无默认上限时省略，否则为钳位后的整数默认上限
  };
  ```
- **三态精确语义**：
  - **`idle`**：无排队指令时直接校验并原位更新 + 安全点（`applied: 'immediate'`，零幽灵轮）；有未消费排队指令时严格按**持久化 FIFO 顺序**投影校验——队中全为纯配置时单批 FIFO 折叠落盘保持 `idle`（`applied: 'immediate'`），队中含消息 `followUp` 或排队 `delegation` 时按 FIFO 追尾入队（`applied: 'queued'` 并返回投影后预期绑定）；
  - **`paused`**：直接基于 `liveSurface` 原位更新 `activeBinding` 与对账 `BINDING_KEY`，**严格保持 `lifecycle: 'paused'`、既有 `pauseReason`/`pauseNote` 不变，绝不唤醒**（`applied: 'immediate'`）；
  - **`active`**：按 `activeBinding → queued interrupt → queued steer` 投影并同时通过 `pinnedCoreSurface` 与 `liveSurface` 双校验，持久化一条非中断纯配置 `steer`（绝不提前打断在途工具批合并），等待下一个安全 `BoundaryCommit` 生效（`applied: 'queued'`）。

### 3.3 `ConversationRegistry` 五项树拓扑硬不变量

1. **单焦点路由（`foregroundConversationId`）**：初始化指向 `session:meta.rootConversationId`；`session.submit()` / `session.directive()` / `session.resume()` 省略 `conversationId` 时严格路由至前台焦点；`setForeground(cid)` 拒绝不存在、关闭屏障中或已 `'closed'` 对话。
2. **中性 `toolPool` 边界与委派单调衰减**：`ConversationRecord.toolPool` 持久化 `'locked'`（默认，冻结白名单）或 `'dynamic'`（跟随 `HostSurfaceSnapshot.toolGroups`）；子对话经 `conversation_spawn` 派生时严格基于父对话工具池边界单调求交（`locked` 父或显式 `tools` 强制 `locked`；`dynamic` 子物化 `allowedTools` 与前缀交集 `allowedGroups`）。
3. **直接子对话开放名额上限（`maxOpenChildren`）**：包含所有未关闭的直接子对话（`idle | active | paused`）及在途派生预留（`pendingSpawn`）；长驻专家回到 `idle` 继续占位，经 `terminate()` / `conversation_terminate` 或 `ephemeral` 自动关闭进入 `'closed'` 后立即释放名额；三语言全路径（`create`、`spawn`、**`reparent`**）越界统一报 **`409 max-open-children`** 并携带结构化 `details: { parentId, limit }`。
4. **代数深度与严格后代边界**：`depth` 与单调递减的 `remainingDepth` 越界统一报 **`409 max-depth-exceeded`**；模型调用 `conversation_cancel`、`conversation_terminate`、`conversation_configure` 仅允许严格祖先对后代发起，在单写锁内原子校验（非后代报 **`403 not-descendant`**）。
5. **动态重挂载四项原子预检（`reparent(cid, newParentId)`）**：同一原子事务校验：① 目标非根且目标、**被移动整棵子树 `subtree(cid)` 全部节点**及 `newParentId` 均未关闭且不处于 `closingConversations` 关闭屏障（屏障中报 `409 conversation-closed`，根/已关闭报 **`409 invalid-reparent`**）；② `newParentId` 非自身且非后代（成环统一报 **`409 reparent-cycle`**）；③ 目标子树相对高度不越过 `maxDepth` 且不突破原出生 `remainingDepth`（`409 max-depth-exceeded`）；④ `newParentId` 未满 `maxOpenChildren`（`409 max-open-children { parentId, limit }`）。`reparent` 仅迁移监督树权属与名额，**保留目标上任何在途正式委派 `delegation:<callRef>` 向原发起轮次交付不变**。

---

## 4. 宿主权威 `Conversation.metadata`、两阶段 `resolveSpawn` 与 `Session.metadata`

SDK 零内置 IAM，通过只读 `Conversation.metadata` 把业务隔离上下文无损透传到全部宿主扩展点：

- **格式与安全约束**：合法可持久化 JSON 对象，序列化上限 **`16 KiB`**（`MAX_CONVERSATION_METADATA_BYTES = 16384`，违规报 `400 invalid-metadata`）。模型内置工具 `conversation_spawn` **严禁暴露 `metadata` 或 `maxOutputTokens` 参数**（传入即报 `400 invalid-arguments`），仅允许受控传入 `model?`/`effort?`/`skills?`。
- **四回调一致只读透传**：`ToolDefinition.execute(args, ctx)`、`ApprovalPolicy(args, ctx)`、`CompletionPolicy.validate(candidate, ctx)`、`CompletionPolicy.onBeforeSettle(ctx)` / `settlePresets` 均透传只读 `conversationMetadata`。
- **三入口对称出生参数**：`createSession`、`conversations.create` 与 `conversation_spawn` 均支持注入 `model`、`effort`、`skills`（写入 `activeBinding.loadedSkills`）与 `instructionPreset`（`createSession`/`conversations.create` 另支持 `maxOutputTokens`）。
- **两阶段统一派生钩子 `resolveSpawn(ctx)`**：
  - Phase 1 在提交锁内预检拓扑/权限/模型/技能并预留 `childConversationId`、`maxOpenChildren` 槽位、`pendingSpawnProfiles` 与 **`pendingSpawnModels`（含 `effort?`）** → 锁外异步调用 `resolveSpawn(ctx)`（透传实时 `parentModel`、`parentEffort`、`requestedModel?`、`requestedEffort?`、`parentMetadata?`、`parentPinnedSkills`、`parentInstructionPreset`、`requestedSkills?`、`signal`，在 `finally` 锁内释放全部预留）→ Phase 2 锁内基于实时 `HostSurfaceSnapshot` 二次核验，并在**单次原子提交批次**内完成子对话落盘（含可选 `prompt` 的首轮消息、`turn` 与 `delegation:<callRef>`）；
  - 返回 `SpawnResolution | null | undefined`：顶层 `null`/`undefined` 全部沿用默认；字段级支持 `{ metadata?, model?, effort?, maxOutputTokens?, skills?, instructionPreset?, initialTasks? }`（显式 `model: null` 或非法类型报 `400 invalid-spawn-resolution`）。
- **会话级可变 `Session.metadata`（`session.updateMetadata(patch, { touchUpdatedAt? })`）**：与对话级不可变 `Conversation.metadata` 隔离；顶层 Merge-Patch（显式 `null` 删键、`<= 16 KiB`、默认 `touchUpdatedAt: false`、支持活跃轮与漂移会话调用）。

```ts
// TypeScript：为每个模型派生的子对话分配独立工作树、按需覆写模型/档位并注入领域技能
const server = await createAgentServer({
  dataDir,
  skills: productionSkills,
  profiles, providers, registeredTools, resolveCredential,
  resolveSpawn: async ctx => {
    const worktreeDir = await provisionWorktree(String(ctx.parentMetadata?.repoRoot ?? ''), ctx.childConversationId);
    return {
      metadata: { ...ctx.parentMetadata, workspaceDir: worktreeDir },
      model: ctx.requestedModel ?? ctx.parentModel,
      effort: ctx.profileId === 'verifier' ? 'high' : undefined,
      skills: ctx.parentPinnedSkills.filter(id => id.startsWith('domain/')),
      instructionPreset: ctx.profileId === 'verifier' ? 'strict' : undefined,
    };
  },
});
```

---

## 5. 三维解耦配额（`Profile.limits`）

SDK 将“自主步数限制”、“系统活性超时”与“全局成本防爆”彻底解耦为三层正交配额：

| 层级 | 字段 | 作用范围与触发语义 |
|---|---|---|
| **Tier 1 · 单轮软自主预算** | `maxTurnSteps`、`maxTurnModelCalls`、`maxTurnToolCalls`、`turnDurationMs`、`maxQueuedInputs` | 绑定单次 `Turn`，**每次对话回到 `idle` 自动归零**；超限仅终止本轮（`429 turn-step-limit` / `turn-model-limit` / `turn-tool-limit` / `408 turn-duration-exceeded`），不破坏会话。步内重试不重扣 `maxTurnSteps`；等待自身 `ask_user` 或全部未结案委派处于 HITL 阻塞（POSIX `SIGTTIN`）期间**自动冻结 `turnDurationMs` 活跃计时时钟**；`sideband` 不消耗 Tier 1 预算 |
| **Tier 2 · 单步活性看门狗与步内重试** | `streamIdleTimeoutMs`、`toolExecutionTimeoutMs`、`modelRetry` | `streamIdleTimeoutMs` 超时三语言统一抛出可重试 `ModelError('stream-idle-timeout', retryable: true, { limit, elapsedMs })`；`modelRetry` 默认 `{ maxAttempts: 4, initialDelayMs: 500, maxDelayMs: 30_000, retryOnMidStream: true }`（`maxAttempts: 1` 关闭；要求 `effectiveMaxDelayMs >= effectiveInitialDelayMs`；排除 `implementationHash` v7 零 `409`；`updateLimits` 传入 `modelRetry` 报 `400 invalid-limits`），按封闭 4 码自动退避重试并发射 `attempt_retry`；长驻健康工具可通过 **`ctx.heartbeat()`** 重置 `toolExecutionTimeoutMs` |
| **Tier 3 · 会话总 Token 水位（确认下界口径）** | `maxSessionTokens`（可在 `Profile.limits`、`createSession`、`session.updateLimits({ maxSessionTokens: number \| null })` 或 `Directive('sessionQuota')` 配置） | 三语言全路径（`BoundaryCommit`/`resume`/`resumeAll`/`directive`）统一按**显式会话覆写优先（显式 `null` 清除 Profile 默认；未设覆写时回落目标所属 `profile.limits.maxSessionTokens`）**解析有效上限，并与整会话全部物理分支唯一 `attempt` 上**仅由 `finalFields` 最终确认的 `input + output` 之和（`confirmedSessionTokensLowerBound`）**比对（免疫 `incompleteAttempts` 使 `totals.tokens.total === null`；求和溢出报 `503 usage-overflow`）。达上限时安全停驻 **`Paused(quota_paused)`**；未提额/清除前对 `quota_paused` 目标调 `resume()`、`resumeAll()` 或任何唤醒性 `directive()`（除 `cancel` 与空 `interrupt([])`）统一零副作用报 **`429 session-token-quota-reached { limit, actual }`** |
