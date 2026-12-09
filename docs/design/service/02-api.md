# 2. 会话服务接口（Pre-1.0 冻结 SDK API）与参考 HTTP 契约

> **职责边界说明**：Solaris Agent 核心包只导出进程内原生编程接口；HTTP 路由、SSE 流编码、消息队列/IM 通知对接以及业务身份认证均由宿主应用负责（参考映射见 [参考交付层](../delivery-reference.md)）。本章定义 **`v0.20.0`（Schema v7 + Pre-1.0 公开 API 冻结）**下 TypeScript、Rust、Python 三语言对齐的公开接口契约。

## 2.1 原生 SDK 冻结接口体系

三语言 SDK 遵循各自语言的命名与异步惯例（TypeScript `camelCase` Promise/AsyncIterable、Python `snake_case` `async def`、Rust `snake_case` `Future`/`Stream`），且全部 Rust 公开 `async fn` 满足编译期 `Send` 保证。公开能力按职责划分为六组：

### 2.1.1 服务装配、只读目录与会话生命周期（AgentServer & Session Workspace API）

| 接口方法 | 核心语义与 Pre-1.0 冻结边界 |
|---|---|
| `createAgentServer(options)` | 初始化服务实例：声明式 `storage`（`'per-session-dir' \| 'flat'` 与 `'volume' \| 'session'` 双粒度排他锁）、`providers`（含模型级多协议覆写）、`profiles`、核心 `tools`、动态 `toolGroups`、内存 `skills` / `SkillLoader`、唯一子对话派生解析钩子 `resolveSpawn` 与开放式 **`bindingFallback`**（默认 `'fallback'` \| `'strict'` \| 自定义同步回调） |
| `server.profiles()` / `listTools()` / `listSkills()` | 返回深度冻结或独立深拷贝的只读目录隔离副本（修改返回值绝不影响活动 `HostSurfaceSnapshot`）；TS `profiles()` 强制 `assertOpen()`，Rust `profiles()` 按 `id` ASCII 升序返回独立克隆向量 |
| `server.modelDefaults()` | 按 `HostSurfaceSnapshot` 代次缓存的真 O(1)、零磁盘读、零密钥泄露观测接口，返回 `{ generation, defaultProfileId, profiles, models }`（其中 `profiles[id]` 包含 `{ profileId, defaultModel, defaultEffort, fallbackEffort, defaultMaxOutputTokens, allowedModels }`；`fallbackEffort` 严格表示内置回落策略推导档位，不改变新对话出生无默认时省略 `effort` 的规则） |
| `server.updateSurface(patch)` | 单一原子热更新（仅扫描当前活跃分支、排队指令与在途 `pendingSpawn`），支持 O(1) `surfaceShrunk` 快路径与 `bindingFallback(phase: 'surface_update')` |
| `server.listSessionSummaries()` / `server.inspectSession(id)` | 逐项容错分页列举会话摘要（含 `unsupportedSchema`）与 100% 无锁只读 `SessionInspector`（不持排他锁、零日志写） |
| `createSession(options)` | 初始化 Schema v7 会话工作区（持久化 `rootConversationId`，拒绝 `retention: 'ephemeral'` 根 Profile；支持对称 `model`/`effort`/`maxOutputTokens`、`metadata`、`initialTasks`、`maxSessionTokens` 覆写［省略时不落盘以回落 Profile 限额］）；同 UUID 幂等返回 |
| `openSession(sessionId)` | 打开已存在的 Schema v7 会话句柄（`schemaVersion !== 7` 零副作用报 `409 session-schema-unsupported { found, supported: 7 }`；不隐式新建、不自动 `recover`；底层 `Journal` 私有封装，Python 移除公有 `session.journal`/`session.records`） |
| `forkSession(sourceId, options?)` | 从静止源会话当前头或任意历史 `pointId` 安全点提取分支切片、重排为单一未冻结分支、重写 `sessionId`（隔离 `Conversation.metadata`）并硬链接/复制引用附件返回独立新 `Session` |
| `session.recover()` | 显式执行两阶段恢复（含未竟 `subtree-close:*` 分块续清、过期 HITL 结算、统一保守尝试/工具/委派收口、`stagedEvents` 物化与 `idle` 严格 FIFO 排空） |
| `session.resume(conversationId?)` / `conv.resume()` | **单目标恢复（缺省严格仅作用于前台 `foregroundConversationId`）**：统一返回 `ResumeResult`（`{ conversationId, turnId, status: "resumed" }` 或 `{ conversationId, status: "draining" }`）；后台专家暂停而前台空闲无排队时无参 `resume()` 报 `409 not-paused`；`quota_paused` 未提额按目标 Profile 有效上限报 `429 session-token-quota-reached { limit, actual }` |
| `session.resumeAll()` / `resume_all()` | **整会话单锁原子批量恢复与排空**：前置 `ensureCompatible()`（漂移会话即使 0 目标亦报 `409 implementation-incompatible`）；在单写锁内对活跃分支全部 `paused` 与待排空 `idle` 目标执行整批原子配额与 `bindingFallback` 预检（任一失败整批拒绝零半数唤醒），随后原子迁移并按 `conversationId` ASCII 升序返回 `ResumeResult[]`（无目标幂等返回 `[]`） |
| `session.whenIdle()` / `conv.whenIdle()` | **零轮询精确停稳等待**：共享同一工作范围定义（按整会话 vs 单个 `conversationId` 过滤），等待活跃主循环、`compactor`、待排空 `followUp`/`wake: 'always'` 收件箱、内存 `closingConversations` 屏障及**归属目标的在途 `sideband`/`probe`**；不等待无关兄弟对话，不挂起于未恢复持久 `subtree-close:*` |
| `session.updateMetadata` / `updateLimits` / `setOverrides` / `rebind` | 原子合并更新会话元数据、标量限额覆写（支持 `{ maxSessionTokens: null }` 清除 Profile 默认限额，拒绝 `modelRetry` 报 `400 invalid-limits`）、三层工具覆盖栈（`memory`/`session`）与静止态 `implementationHash` v7 重绑定 |
| `server.deleteSession(sessionId)` | 物理删除完全静止的会话；忙碌时报 `409 session-busy` |
| `close()` | **仅用于可逆释放进程资源句柄**（`AgentServer`、`Session`、`SessionInspector`、`SkillLoader`、`VolumeLock`），持久数据完整保留；**`ConversationHandle` 严禁暴露 `close()`** |

### 2.1.2 对话注册表与统一 5 动词 `ConversationHandle`

| 接口方法 | 核心语义与拓扑边界 |
|---|---|
| `conversations.create(opts)` | 宿主显式创建新 `Conversation`（支持 `conversationId?`、`profileId`、`parentId`、`retention`、`model?`/`effort?`/`maxOutputTokens?`、`skills?`、`instructionPreset?`、`allowAskUser?`），校验 `maxOpenChildren`（越界报 `409 max-open-children { parentId, limit }`）与深度，初始处于 `'idle'` |
| `conversations.list()` / `conversations.get(id)` | 枚举对话注册表全部快照，或获取指定 `ConversationHandle` |
| `conversations.configure(id, patch)` / `conv.configure(patch)` | **专用非唤醒配置原语**：接受 `{ model?, effort?, maxOutputTokens? }`（Rust 共用 `EffortOverride::Unspecified \| Clear \| Set` 与 `MaxOutputTokensOverride::Unspecified \| Clear \| Set`），三语言统一返回结构化回执 **`{ conversation, applied: "immediate" \| "queued", model, effort?, maxOutputTokens? }`**（生效/投影 `effort` 为空时省略 `effort` 键；`maxOutputTokens` 清除且无 Profile 上限时省略该键）；`idle` 严格按持久化 FIFO 零幽灵轮、`paused` 原位静默不唤醒、`active` 双表面校验后安全边界排队 |
| `conversations.terminate(id)` / `conv.terminate()` | **当前分支不可逆子树终结（取代旧名 `close()`）**：对根对话报 `409 cannot-close-root`；对非根对话登记引用计数内存关闭屏障，收敛静默全子树驱动与压缩（穿透已关闭中间节点），`<= 512 KiB` 单批或 `> 512 KiB` 经 `subtree-close:<targetId>` 分块原子落盘至 `'closed'`，立即释放 `maxOpenChildren` 槽位，返回终结后的目标 `ConversationRecord` |
| `setForeground(conversationId)` / `reparent(cid, newParentId)` | 动态切换前台焦点（拒绝已关闭/关闭屏障中目标）；通过四项原子预检（含全子树关闭屏障、`409 reparent-cycle`、`409 max-depth-exceeded`、`409 max-open-children { parentId, limit }`）迁移父级监督归属（保留在途 `delegation:*` 原发起者归属） |
| **`ConversationHandle` 统一 5 动词** | 三语言统一暴露 **`submit`**（仅接消息文本或图文块数组，任意 `DirectiveBehavior[]` 追尾统一使用 `directive('followUp', ...)`）、**`steer`**、**`interrupt`**、**`directive`**、**`cancel`**（Rust 补齐 `steer`/`steer_message`/`interrupt` 及 `Send` 守卫） |

### 2.1.3 统一控制事务（`Directive`）与异步收件箱投递（`postToInbox`）

```ts
export interface DirectiveInput {
  readonly requestId?: string;
  readonly control: 'followUp' | 'steer' | 'interrupt' | 'cancel';
  /** 省略时路由至当前 foregroundConversationId */
  readonly conversationId?: string;
  /** 仅 cancel / interrupt 支持独立布尔控制（不支持经 cancel 终结对话，非法未知选项报 400 invalid-input） */
  readonly reclaimQueuedInputs?: boolean;
  readonly cancelRunningTools?: boolean;
  readonly cascadeChildren?: boolean;
  /** 无序正交行为集（message / model / effort / maxOutputTokens / instructions / settlePolicy / tools / allowAskUser / skills / timeout / sessionQuota） */
  readonly behaviors?: readonly BehaviorItem[];
}
```

- **宿主异步外部收件箱投递 `session.postToInbox(opts)` / `conv.postToInbox(opts)`**（Python/Rust `post_to_inbox`）：接收 `{ source, content, data?, artifactRefs?, coalesceKey?, requestId?, wake?: 'always' | 'if_active' | 'never' }`，返回 `{ conversationId, messageId, status, delivery, woke, coalesced, coalesceCount, commitSeq, replayed, requestId?, turnId? }`，在 `BoundaryCommit` 物化为原生 `role: "event"`（`event: "conversation_inbox_delivery"`），尊重 `Paused` 与挂起 `ask_user` 边界。

### 2.1.4 统一 HITL 交互通道（`session.interactions` API）

| 接口方法 | 核心语义与防丢单、防阻塞保证 |
|---|---|
| `interactions.listPending(filter?)` / `get(id)` | **非破坏性读取**：查询当前 `'pending'` 待回复记录或单条详情，读取不消费、不销毁消息 |
| `interactions.subscribe(options?)` | 实时事件流订阅（默认 `replayPending: true` 建流首帧重放全部 `'pending'` 记录） |
| `interactions.resolve(interactionId, payload)` | **唯一幂等回复确认入口**：原子落盘 `'resolved'` 并触发 `stateChange`；同载荷重试幂等成功，冲突或已 `'expired'`/`'cancelled'` 报 **`409 interaction-already-settled`**，对话已关闭或处于关闭屏障报 `409 conversation-closed` |

### 2.1.5 对话级旁路采样、探针与显式压缩（Sideband / Probe / Compact API）

| 接口方法 | 核心语义与隔离保证 |
|---|---|
| `conv.sideband(spec)` | 无锁捕获闭合快照（叠加 `stagedEvents` + 内存 `bindingFallback`），支持 `toolsMode: 'inherit' \| 'disabled'`，先提交 `request.result` + `attempt(succeeded)`，再于锁外执行 `onComplete(output, commit)`（`SidebandCommit.recordEvent` 9 类持久化白名单，结束后密封报 `409 sideband-sealed`；Schema 校验失败报 `400 invalid-output`） |
| `conv.probe(options?)` | 基于 `sideband` 的只读非侵入进度探针，纳入 `conv.whenIdle()` |
| `conv.compact(options?)` | 显式手动区间压缩，支持 `{ focus?, prompt?, model?, toolsMode?, maxOutputTokens?, effort? }`，参数先检后抢占在途默认后台压缩 |
| `context(opts?)` / `contextBudget(requestRef?)` | 协议感知实时投影自省（省略 `requestRef`，含 L4 校准与内存 `bindingFallback`）或历史冻结请求静态预算快照读取 |

### 2.1.6 时间线、索引化轨迹读路径与 18 事件 `watch`

| 接口方法 | 核心语义与只读边界 |
|---|---|
| `branches()` / `listSafePoints(opts?)` / `rewind(opts)` | 分支拓扑枚举、安全点分页（未知分支报 `404 branch-not-found`）与空闲态原子分叉（含 `ensureCompatible()` 与目标分支引用完整性/`bindingFallback` 门禁） |
| `messagesPage(opts)` / `messageSummaries(opts)` | 索引化四模式分页（`latest`/`before`/`after`/`around`，支持 `maxBytes`、原生 `role: "event"`、冻结 `branchId`）与零正文盘读轻量大纲（含 `event?`，移除旧版 `synthetic`，按 Unicode 码点截断） |
| `turns(opts?)` / `toolFacts(opts?)` / `toolFactsByRefs(refs)` | 轮次列表（三语言统一 15 码读时派生 `retryable` 与白名单净化顶层 `details`）与闭合工具事实（可选 `includeArguments`） |
| `artifactSource(ref)` / `readArtifact(ref, opts?)` | 零盘读附件溯源（含 `message_image(role: "event")`）与验签安全字节切片（附 `source`） |
| `listTools(cid?, filter?)` / `activity()` / `taskBoard()` / `response(ref)` / `usage(filter?)` | 6 态实时工具视图、活动快照、任务黑板、模型响应与三语言齐平 `usage-statistics@1.0.0`（支持 `conversationId`/`turnId`/`purpose` 过滤与 `503 usage-overflow`） |
| `watch(scope?)` | 订阅 **18 类事件族**的有界实时观察流（支持整会话或指定 `conversationId`） |

## 2.2 观察流一致性与慢消费者背压保护

1. **首帧完整快照对齐**：建流首帧固定投递带物理 `commitSeq` 的 `snapshot`（含各对话 `model`、`effort?`、`activeHeadline` 与可选 `taskBoard` 摘要）。
2. **内存增量预览与已提交记录严格区分**：`delta` 仅反映在途网络 `attempt` 的内存预览（带 `blockIndex` 与单调 `sequence`）；遭遇抢占、步内 `attempt_retry` 或崩溃时未提交预览作废，重连后以最新落盘 `snapshot` 为准。
3. **统一有界缓冲、事件过滤、无损合并与慢消费者断流（`503 slow-observer`）**：每个观察者共享同一有界缓冲预算——**默认最多 `128` 条待交付事件或 `1 MiB` 序列化字节**（可通过 `AgentServerOptions.watch` 与单次订阅 `WatchOptions` 在 `[1, 16_384]` 条与 `[1 KiB, 64 MiB]` 内配置，并支持订阅期 `includeTypes`/`excludeTypes` 19 类事件过滤及可选无损按对话流因果屏障 `coalesceDeltas`）；超限时立即清空缓冲并以 `503 slow-observer`（`details: { constraint: 'observation', lastCommitSeq }`）显式结流，绝不反压核心写入或静默丢弃已订阅事件。
