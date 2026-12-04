# 4. Session 存储引擎、Schema v7 正交键空间与显式恢复

> **架构状态说明**：本章定义 `v0.20.0`（**`SESSION_SCHEMA_VERSION = 7`**）会话工作区的磁盘文件布局、全对话 100% 同构的正交记录键空间（含原生一等公民 `role: "event"`、`delegation:<callRef>` 与持久子树关闭意图 `subtree-close:<targetId>`）、单写事件日志（`SessionJournal`）的原子与 `<= 512 KiB` 分块提交协议、L2 无策略衍生索引与 `Session` 存储封装边界，以及两阶段显式恢复流程。

## 4.1 目录布局、双粒度排他锁与存储封装原则

会话数据在宿主指定的 `dataDir` 下通过声明式 `storage` 配置组织（`lockScope`、`lockFile`、`layout`、`sessionsDir`、`journalFile`），默认采用 100% 自包含的 `'per-session-dir'` 布局（`<dataDir>/<sessionsDir>/<sessionId>/`，`sessionsDir` 默认 `'sessions'` 且允许 `''` 直接挂于 `dataDir` 下），并保留 `'flat'` 兼容布局：

- **中性排他锁（默认 `.lock`）与双粒度 `lockScope`（`'volume' | 'session'`）**：默认 `'volume'` 模式在 `dataDir/<lockFile>` 持有覆盖服务生命周期的操作系统级非阻塞排他锁（携带 `FD_CLOEXEC` / 不可继承属性，异常退出自动回收，冲突返 `409 volume-already-open`）；可选 `'session'` 模式将排他锁下沉至单会话（冲突返 `409 session-already-open`），支持多终端本地应用并发操作不同会话，并支持跨进程对活跃源会话的历史安全点执行零副作用只读 `forkSession(pointId)`。三语言 POSIX 加锁后均核对 `(dev, ino)` 防过期 inode 双写，解锁后绝不 `unlink` 锁路径。
- **启动期布局错配探测与大小写别名防线**：`createAgentServer` 启动时探测目录是否已存在另一布局持久化会话，错配时立即关锁并以 `409 storage-layout-mismatch` 拒绝；内存中维护底层文件身份反向表，防止大小写不敏感文件系统下对已打开会话的别名双写或误删。
- **`<journalFile>`（默认 `journal.jsonl`，Schema v7 唯一事实权威源）**：按物理提交序号 `commitSeq`（从 `1` 严格单调递增）顺序追加的 UTF-8 JSONL 事件日志。打开、分叉、检视或冷删除前先执行首行 Schema 门禁：`schemaVersion !== 7` 一律零副作用拒绝并返回 **`409 session-schema-unsupported { found, supported: 7 }`**（`listSessionSummaries` 以 `unsupportedSchema` 摘要容错返回，不设旧卷隐式迁移层）。
- **`artifacts/`（内容寻址不可变附件库）**：默认收敛于 `<sessionDir>/artifacts/`，存放超过 `64 KiB` 的工具 `rawArguments`、超过自适应上限的工具原始证据、大体积模型响应正文（`<sha256>.json`）及二进制多模态图片载荷（`<sha256>.bin`，日志仅存 `{ type: "image", mediaType, bytes, artifactRef }`）。零 `.skill-blobs/` 与零每会话 `skills.json`（技能目录驻留内存 `SkillLoader` / `HostSurfaceSnapshot.skills`）。
- **L2 可丢弃衍生读索引（`index/`，纯存储零业务策略）**：三语言分别维护独立的衍生侧车索引以支持 O(working_set) 惰性前缀冷开（**TS `INDEX_VERSION = 7` / `journal-dense-v7`**、**Python `INDEX_VERSION = 9`**、**Rust `INDEX_VERSION = 9`**），同步索引 `role: "event"` 的 `event` 字段、`AttemptMeta` 的可空五维用量与 `finalFields`，以及按 `(delegatorCid, delegatorTurnId)` 定向查询活跃委派所需元数据（实现 O(本轮委派数) `CompletionGate` 查询，零全历史 `delegation:*` 扫描）。索引物理存储与增量/重建路径**严格不包含任何 L4 业务校准阈值**（如 `4096` / `2.5`），仅记录单调推进的原始确认样本与压缩屏障，所有校准策略归属 L4 `runtime/context/selection`；任意损坏、缺失或版本失配时静默丢弃并回退流式重放，冷暖开结果逐字节等价。
- **内部存储封装边界**：三语言公开 `Session` 句柄严禁暴露底层可写 `Journal` 实例或内部可变记录表（TS 私有 `journal`、Python 私有 `_journal` 且无公有 `journal`/`records`、Rust 封装于 `SessionCore`），确保全部写入严格受控于提交串行锁与关闭屏障。

## 4.2 Schema v7 统一正交记录键空间（Unified Record Keyspace）

所有持久化状态收敛为一套**主/子对话 100% 同构的正交记录键空间**（每行 `journal.jsonl` 提交承载一组带逻辑 `key` 的 `Change[]` 变更项）：

| 记录键模式（Key Pattern） | 归属模块 | 核心持久化字段与设计意图 |
|---|---|---|
| `session:meta` | `Session` | `sessionId`、根 `rootConversationId`（缺省 `'main'`）/`profileId`、业务扩展 `metadata`、**`schemaVersion: 7`**、可选 `maxSessionTokens` 覆写（省略时继承目标 Profile 默认限额，显式 `null` 清除 Profile 限额）与 `updatedAt` |
| `session:foreground` | `ConversationRegistry` | `{ foregroundConversationId, updatedAt }`：当前前台焦点对话标识（目标关闭时自动原子回退至 `rootConversationId`） |
| `session:overrides` | `Session` | 会话级持久化工具/组覆盖层（配合内存覆盖层构成 `memory > session > HostSurface` 三层覆盖栈） |
| `branch:<branchId>` / `session:head` | `Timeline` | 会话级分支前驱截点 `baseCommitSeq` 及会话当前活动分支指针 `{ branchId, head }` |
| `conversation:<cid>` | `ConversationRegistry` | **统一对话控制记录（`ConversationRecord`）**：`conversationId`、`parentId: string \| null`、`depth`、`remainingDepth`、`profileId`、`metadata?`（`<= 16 KiB`）、`createdBy`、`toolPool`（`'locked'` \| `'dynamic'`）、`activeBinding`、`retention`（`'persistent'` \| `'ephemeral'`）、`lifecycle`（`'idle'` / `'active'` / `'paused'` / `'closed'`）、`activeTurnId`、`pauseReason?`（`quota_paused \| host_pause \| user_interrupt \| implementation-drift`）、`closedAt?`、`messageCount` 与 **`stagedEvents`**（活跃/暂停期暂存原生事件队列，全局强制不变量 `lifecycle === 'idle' => stagedEvents.length === 0`） |
| `spawn-key:<parentTurnId>:<key>` | `ConversationRegistry` | 独立幂等派生索引 `-> conversationId`：确保同一父轮重试 `conversation_spawn` 时幂等找回原对话 |
| `delegation:<callRef>` | `Collaboration` | **一等正式委派持久记录（Schema v7）**：`delegationRef`、`kind`（`'spawn' \| 'delegate'`）、`delegatorConversationId`、`delegatorTurnId`、`targetConversationId`、`targetTurnId: string \| null`、`status`（`'queued' \| 'running' \| 'completed' \| 'failed' \| 'cancelled' \| 'closed' \| 'paused'`）、`artifactRefs?`、`producerCallRefs?`、`pauseReason?`、有界 `outcome?`（文本 `summary <= 4096 B` / 契约 `output <= 8192 B`）、`deliveredToDelegator`、`observedByDelegator`；由 L2 按 `(delegatorCid, delegatorTurnId)` 索引化查询 |
| `subtree-close:<targetId>` | `ConversationRegistry` | **持久子树终结意图屏障（Schema v7）**：`{ targetConversationId, status: 'closing' \| 'completed', startedAt }`，用于超过 `512 KiB` 的大子树分块终结事务；未收口清除前拦截后代新接纳、`pointReady()` 恒为 `false`，崩溃重开由 `recover()` 接力封口清扫 |
| `conv:<cid>:turn:<turnId>` | `ReActLoop` | 对话单轮执行周期记录：唤醒源、本轮步数/模型调用/工具调用计数、终态状态及文本或结构化 `output` |
| `conv:<cid>:board` | `TaskBoard` | 可选对话级结构化任务黑板记录：单调修订号 `rev`、`activeHeadline`、五状态汇总计数 `summary` 与有序事务项 `items` |
| `conv:<cid>:msg:<index>` | `Conversation` | 统一对话消息序列：`role` 为 **`'user' \| 'assistant' \| 'tool' \| 'event' \| 'system'`**。真实 `assistant` 持久化源模型 `model`、可选 `modelBindingHash`、有序 `blocks` 与 `toolCalls`（单调用 `<= 256 KiB` 原样保真）；`role: 'tool'` 恒带持久化 `callId`、`callRef`、`name`、`isError`；**原生一等公民 `role: 'event'`** 携带 `{ index, role: 'event', event, content, meta?, parts?, turnId?, requestId?, createdAt }`（属于 9 类持久化规范事件白名单，严禁出现 `synthetic`/`toolCalls`/`callId`/`callRef`/`name`/`isError`） |
| `directive:<requestId>` / `pending-directive:*` | `Directive` | 幂等控制事务记录与持久化 FIFO 待消费队列（含专责委派排队项 `delegationRef`）；取消时采用零正文复制紧凑墓碑保留 `requestId` 冲突检测 |
| `interaction:<interactionId>` | `InteractionChannel` | **统一 HITL 待回复交互单（非破坏性持久记录）**：`conversationId`、`turnId`、`callRef`、`kind`（`'ask_user'` / `'tool_approval'`）、`payload`、必填有限截止时间 `expiresAt`、`timeoutBehavior` 及状态（`'pending'` / `'resolved'` / `'expired'` / `'cancelled'`） |
| `conv:<cid>:inbox:<msgId>` | 跨对话协同 / `postToInbox` | 异步 `conversation_send` 与宿主 `postToInbox` 消息记录：来源、正文、`data?`、`artifactRefs?`、`producerCallRefs?`、`coalesceKey?`/`coalesceCount`、`wake`（`'always' \| 'if_active' \| 'never'`）、投递状态（`'queued' \| 'delivered' \| 'cancelled'`）；取消时采用零正文复制紧凑墓碑 |
| `sideband:<runId>` | `SidebandRunner` | 旁路采样审计记录：`kind`、`conversationId`、`snapshotSeq`、关联 `requestRef`、结算状态（`'running' \| 'completed' \| 'failed' \| 'cancelled'`） |
| `compaction-view:<cid>:<viewId>` | `ContextManager` | 分支感知的选择性区间压缩视图：`coveredThroughSeq`（截点 `u_k.endSeq`）与符合 OpenAI `strict: true` 的有序 `spans`（`keep` / `compact` + `preservedRefs`） |
| `request:<requestRef>` / `attempt:<ref>:<n>` | `Sampler` | 冻结模型请求快照（含原始未校准 `estimatedInputTokens`、可选 `modelBindingHash`、完整模型身份与用途 `purpose`）与单次网络尝试记录（封闭 4 态 `status: 'pending' \| 'succeeded' \| 'failed' \| 'cancelled'`、五维可选 `usage` 与 `finalFields`） |
| `call:<callRef>` | `ToolScheduler` | 工具调用全生命周期记录：顶层 `callId`、5 态持久状态（`'running' \| 'succeeded' \| 'failed' \| 'not-executed' \| 'backgrounded'`）、参数快照（`> 64 KiB` 外置 `artifacts/`）、关联 `interactionId`、`dispatchStarted`、`effectUncertain?`、原始证据引用与自适应有界模型投影 |

流式增量预览（`delta`）、内存 `DependencyWaitGraph` 邻接关系、按 `cid` 计数的在途 `sideband`/`probe` 追踪表、内存关闭屏障 `closingConversations` 与并发信号量仅驻留当前服务进程内存，不写入磁盘日志。

## 4.3 单写事件日志提交协议与 512 KiB 分块终结事务

单个 `Session` 内的所有持久状态修改均通过单写串行队列执行：

1. **单行 JSON 原子批次**：每次提交写入一行以 `\n` 结尾的完整 UTF-8 JSON（含 `commitSeq`、`branchId`、`parentCommitSeq` 与 `changes[]`），单批硬上限 `1 MiB`。逻辑强耦合动作——如带 `prompt` 的 `conversation_spawn`（子对话 `active` + `msg:0` + `turn(running)` + `delegation:<callRef>`）或 `interaction:<id>` 创建与工具挂起——必须在**同一行**原子落盘。
2. **先持久化不可变附件，后提交日志引用**：大参数、原始证据、大正文响应或图片先写临时文件刷盘并原子重命名为 `artifacts/<sha256>`，再提交携带哈希引用的日志行；已提交记录引用缺失或哈希失配即判 `503 corrupt-session`。
3. **紧凑取消墓碑与 `<= 512 KiB` 可恢复分块子树终结**：
   - 取消 `conv:<cid>:inbox:*` 与 `pending-directive:*` 仅写入剥离 `content`/`data`/`behaviors`/`message` 的紧凑终态对象（保留 `requestId`/`fingerprint`/`delegationRef` 等幂等与归属键），防止大积压复制撑爆 `1 MiB` 单批上限。
   - 执行 `conversations.terminate()` / `conversation_terminate` 或 `ephemeral` 自动关闭时，若全子树结算变更总序列化字节 `<= 512 KiB`（`524_288` B）沿用单批原子提交；超过 `512 KiB` 时严格遵守三条可恢复分批不变量：
     1. **Batch 1 落盘持久意图屏障**：写入 `subtree-close:<targetId> (status: 'closing')`、同步封口目标根 `targetId` 为 `'closed'` 并回退失焦 `foregroundConversationId`，随后按 `<= 512 KiB` 分批将全部剩余非关闭后代置为 `'closed'` + `stagedEvents: []`；即便中途崩溃，任何尚未落盘 `'closed'` 的后代亦立即被禁止接纳新工作；
     2. **消息与计数同批原子绑定**：每条未配对工具取消回执 `conv:<tid>:msg:<idx>` 必须与对应 `conversation:<tid>.messageCount` 递增位于同一原子批次；
     3. **最终收口批次提交安全点与清除意图**：仅在全部结案记录与紧凑墓碑按 `<= 512 KiB` 落盘完毕后的最终批次，才写入 `safePoint: true` 并清除覆盖子树内全部活跃 `subtree-close:*` 意图（防止崩溃后误判 `pointReady` 或跳过残余清理）。
4. **落盘先于内存刷新与通道通知，写入故障立即熔断**：仅当 `fsync` 成功后才刷新内存索引与推送 `watch` / `InteractionChannel`；一旦底层写入失败立即熔断当前会话内存令牌并中止在途流。

## 4.4 只读查询零副作用与日志完整性校验

- **冷只读与无锁检视零副作用**：`openSession` 只读路径及 100% 无锁 `server.inspectSession(sessionId)` 仅解析到最后一个完整 `\n` 换行符，不截除末尾半行、不修改派生索引、不触发恢复或模型请求。
- **结构、索引与拓扑不变量核验**：每条按需读取的日志记录均经完整性校验；发现中间行损坏、跳号、非法内层 `null` 用量、附件哈希失配或拓扑矛盾时立即报 `503 corrupt-session`。

## 4.5 两阶段显式恢复过程（`recover`）

服务重启后不在后台自动唤醒历史会话。宿主显式调用 `session.recover()` 时，先安全截除崩溃瞬间可能遗留的未完成末尾半行字节，再执行两阶段确定性恢复：

### 第一阶段：无条件确定性收尾（纯本地状态收敛）

1. **未竟持久子树终结意图续清（`subtree-close:*`）**：扫描当前活跃分支全部活跃 `subtree-close:<targetId>` 意图记录，仅对该意图覆盖子树内的剩余非关闭后代按 `<= 512 KiB` 有界分批补齐封口与残余结算并收口清除意图（绝不误伤自闭 `ephemeral` 父节点合法遗留的 `persistent` 子对话）。
2. **已落盘取消、超时轮次与过期 HITL 结算**：将已取消/超期轮次关联的 `pending` `interaction:<id>` 标为 `'cancelled'`；将全部 `now >= expiresAt` 的 `pending` `interaction:<id>` 按持久化 `timeoutBehavior` 结算为 `'expired'`（`ask_user` 写超时未回复提示，`tool_approval` 安全默认拒绝）。
3. **三语言统一保守收敛（零自动重派）**：
   - 遗留 `pending` `attempt:*` 与运行中 `turn:*` 统一收敛为 `status: 'failed'`、`error.code: 'interrupted-by-crash'`（不再存在旧版 `'interrupted'` 状态）；
   - 未跨过派发线性化点的 `call:*`（`!dispatchStarted`）收敛为 `status: 'not-executed'`、`error.code: 'not-executed'`；
   - 已跨过派发线性化点的幂等 `call:*`（`replay === 'safe'`）收敛为 `status: 'failed'`、`error.code: 'interrupted-by-crash'`；
   - 已跨过派发线性化点的非幂等 `call:*`（`replay === 'unsafe'`）统一收敛为 `status: 'failed'`、`error.code: 'interrupted-unknown'` 与顶层 **`effectUncertain: true`**；
   - 同步完成 4 类遗留 `delegation:*` 结案：失败目标轮的 `running` 委派结案为 `'failed'`；自动关闭 `ephemeral` 目标的 `queued` 委派结案为 `'closed'`；因漂移停泊的 `paused(implementation-drift)` 目标其 `running`/`queued` 委派按 `WUNTRACED` 结案为 `'paused'`；发起轮已终止的未启 `queued` 委派结案为 `'cancelled'` 并回收排队项。
4. **`SidebandRun` 清理与 `stagedEvents` 静止不变量物化**：未完成提交的 `sideband:*` 结算为 `'failed'`；任何在恢复中迁回 `'idle'` 的 `persistent` 对话在同一原子批次内将非空 `stagedEvents` 按序物化为持久化 `role: "event"` 主历史消息并置 `stagedEvents = []`。

### 第二阶段：核验 `implementationHash` v7 与 `bindingFallback` 后续行

| 崩溃前对话所处状态 | `recover()` 第二阶段恢复行为 |
|---|---|
| **`idle`（含已完成前轮的持久子对话）** | 原样恢复控制记录与 `CompactionView`（`stagedEvents` 已清空）；在 `compatible === true` 下严格按**持久化 FIFO 顺序**排空排队纯绑定指令（零幽灵轮）、含消息 `followUp`、排队 `delegation` 或可唤醒 `wake: 'always'` 收件箱 |
| **存在未过期 `pending` 交互单** | 兼容时按 `expiresAt - now` 重新挂载倒计时并保留于 `interactions.listPending()`；若 `compatible === false` 则停泊为 `paused(implementation-drift)` 并按 `WUNTRACED` 结案其承接委派 |
| **`paused`（`user_interrupt` / `quota_paused` / `host_pause` / `implementation-drift`）** | 完整保留暂停状态，不自动发起模型采样，等待宿主显式调用 `resume(id?)`、`resumeAll()`、`directive` 或 `configure()` |
| **含未收口运行轮的 `active` 对话** | 阶段一已完成尝试、工具、委派与未配对回执的保守收敛并物化 `stagedEvents`，绝不自动重派外部动作 |

## 4.6 静止会话原子删除与安全点分叉边界

- **全对话静止物理删除（`deleteSession`）**：仅当全会话满足 `pointReady`（所有对话处于 `'idle' | 'closed'`、`stagedEvents` 为空、无未消费排队指令或待投递收件箱、无 `pending` HITL、无未结案 `delegation:*`、无活跃 `subtree-close:*` 意图且无在途 `SidebandRun`）时，在持锁期间将目标目录原子移至 `.delete-*` 隔离区，解锁后再物理删除；否则报 `409 session-busy`（或他进程持锁报 `409 session-already-open`）。
- **原生安全点跨会话分叉（`server.forkSession`）**：支持从静止头或任意历史 `pointId`（即使源会话后续活跃运行）提取分支路径切片，重排为单一未冻结分支、重写 `session:meta.sessionId` 与 `interaction:*`（可选覆盖 `metadata`，隔离 `Conversation.metadata`）并仅硬链接/复制被引用的 `<sha256>` 附件，返回独立新 `Session` 句柄。
