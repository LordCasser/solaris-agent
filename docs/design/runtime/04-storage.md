# 4. Session 存储引擎、统一记录键空间与显式恢复

> **架构状态说明**：本章定义会话工作区的磁盘文件布局、主/子对话完全同构的正交记录键空间、单写事件日志（`SessionJournal`）的原子提交协议、不可变附件与派生索引机制，以及面向多持久存续对话与待决 HITL 交互单的两阶段显式恢复流程。

## 4.1 目录布局、双粒度排他锁与唯一事实源原则

会话数据在宿主指定的 `dataDir` 下通过声明式 `storage` 配置组织（`lockScope`、`lockFile`、`layout`、`sessionsDir`、`journalFile`），默认采用高度内聚的 `'per-session-dir'` 布局（`<dataDir>/<sessionsDir>/<sessionId>/`，`sessionsDir` 默认 `'sessions'` 且允许 `''` 直接挂于 `dataDir` 下），并保留 `'flat'` 兼容布局：

- **中性排他锁（默认 `.lock`）与双粒度 `lockScope`（`'volume' | 'session'`）**：默认 `'volume'` 模式在 `dataDir/<lockFile>` 持有覆盖服务生命周期的操作系统级非阻塞排他锁（携带 `FD_CLOEXEC` / 不可继承属性，进程异常终止由 OS 回收，冲突返 `409 volume-already-open`）；可选 `'session'` 模式将排他锁下沉至单会话（默认 `<sessionDir>/<lockFile>`，冲突返 `409 session-already-open`），支持无守护进程的多终端本地应用共享同一 `dataDir` 并发操作不同会话，同时允许跨进程对活跃源会话的历史安全点执行零副作用只读 `forkSession(pointId)`。三语言 POSIX 加锁后均核对 `(dev, ino)` 防过期 inode 双写；锁文件属 SDK 内部资源，宿主进程不得直接打开或关闭锁文件。`server.close()` 先排空所有调度器、后台任务与异步压缩器再释放锁。
- **启动期布局错配探测与大小写别名防线**：`createAgentServer` 启动时探测目录中是否已存在另一布局的持久化会话（`'per-session-dir'` 遇遗留 `*.jsonl` 或 `'flat'` 遇 `<sid>/journal.jsonl`），错配时立即关锁并以 `409 storage-layout-mismatch` 拒绝启动；内存中维护基于日志底层文件身份（POSIX `(dev, ino)` / Windows 规范路径）的反向表，防止大小写不敏感文件系统下对已打开会话的大小写别名双写或误删。
- **`<journalFile>`（默认 `journal.jsonl`，唯一事实权威源）**：按物理提交序号 `commitSeq`（从 `1` 严格单调递增）顺序追加的 UTF-8 JSONL 事件日志（`'flat'` 布局下为 `<sessionId>.jsonl`）。运行时不引入任何在后台原地改写或压缩历史日志行的线程。
- **`artifacts/`（内容寻址不可变附件库）**：默认 `'per-session-dir'` 下统一收敛于 `<sessionDir>/artifacts/`（`'flat'` 下为 `<session>.artifacts/` / `<session>/artifacts/`），存放超过 `8192` 字节的大体积工具序列化参数、工具原始证据、模型大正文响应（`<sha256>.json`）以及二进制多模态图片载荷（`<sha256>.bin`，日志内仅持久化 `{ type: "image", mediaType, bytes, artifactRef }`）。
- **可选派生读索引（`index/`，Derived Read Index）**：各语言实现可维护用于加速冷打开与分页读取的派生索引目录（显式绑定 `sessionId` 身份，避免与 `journal.jsonl` basename 冲突）。打开会话或执行查询时严格核对派生索引记录的 `commitSeq`、`sessionId` 与校验摘要；一旦缺失、版本不符或摘要失配，立即整体丢弃并从主日志首行顺序重放还原，绝不采信半截派生视图。

## 4.2 统一正交记录键空间（Unified Record Keyspace）

早期版本将主对话与委派子对话拆分为异构键格式，将子对话的主键绑定在创建它的父轮次 `parentTurnId` 上，阻碍了跨轮上下文复用与拓扑迁移。最终架构将所有持久化状态收敛为一套**所有对话 100% 同构的正交记录键空间**（每行 `journal.jsonl` 提交承载一组带逻辑 `key` 的 `Change[]` 变更项）：

| 记录键模式（Key Pattern） | 归属模块 | 核心持久化字段与设计意图 |
|---|---|---|
| `session:meta` | `Session` | `sessionId`、根 `rootConversationId` / `profileId`、业务扩展 `metadata`、`schemaVersion: 6`、可选会话级成本水位配置与 `updatedAt`（技能目录驻留内存 `SkillLoader`/`HostSurface.skills`，零磁盘快照） |
| `session:foreground` | `ConversationRegistry` | `{ foregroundConversationId, updatedAt }`：记录当前前台焦点对话标识（默认初始化为 `rootConversationId`） |
| `branch:<branchId>` / `session:head` | `Timeline` | 会话级分支前驱截点 `baseCommitSeq` 及会话当前活动分支指针 `{ branchId, head }` |
| `conversation:<cid>` | `ConversationRegistry` | **统一对话控制记录（`ConversationRecord`）**：`conversationId`、`parentId: string \| null`、`depth`、`profileId`、可选只读属性 `metadata`（`<= 16 KiB` JSON 对象）、`toolPool`（`'locked'` \| `'dynamic'`）、`activeBinding`、`retention`（`'persistent'` \| `'ephemeral'`）、当前状态 `lifecycle`（`'idle'` / `'active'` / `'paused'` / `'closed'`）、当前 `activeTurnId` |
| `spawn-key:<parentTurnId>:<key>` | `ConversationRegistry` | 独立幂等派生索引 `-> conversationId`：确保同一父轮重试 `conversation_spawn` 时幂等找回原对话，同时保持 `conversation:<cid>` 主键与父轮次解耦 |
| `turn:<cid>:<turnId>` | `ReActLoop` | 对话单轮执行周期记录：唤醒源（`directiveId` 或收件箱 `messageIds`）、本轮已耗步数/采样计数、终态状态及文本或结构化 `output` |
| `conv:<cid>:board` | `TaskBoard` | 可选对话级结构化任务黑板记录：单调修订号 `rev`、当前活跃标题 `activeHeadline`、五状态汇总计数 `summary` 与有序事务项 `items`（随分支快照回滚继承） |
| `message:<cid>:<seq>` | `Conversation` | 统一对话消息序列：`role`（`user` / `assistant` / `tool`）、生成该响应的源模型身份 `model` 与可选路由指纹 `modelBindingHash`（真实非合成 `assistant` 落盘，用于全三协议跨模型/跨网关同源推理隔离）、有序 `blocks`（`text` / `reasoning` / `image`）、`toolCalls`、`synthetic?: boolean` 与所属上下文单元标识 `unitId` |
| `directive:<requestId>` | `Directive` | 外部幂等控制事务：`control`、目标 `conversationId`、无序归约后的 `normalizedBehaviors`、状态（`queued` / `pending` / `applied` / `discarded`） |
| `interaction:<interactionId>` | `InteractionChannel` | **统一 HITL 待回复交互单（非阅后即焚持久记录）**：`conversationId`、`turnId`、`callRef`、`kind`（`'ask_user'` / `'tool_approval'` / 扩展类型）、`payload`、必填有限截止时间 `expiresAt`、默认超时策略 `timeoutBehavior` 及状态（`pending` / `resolved` / `timed_out` / `cancelled`；未成功 `resolve` 落盘且未超时前始终保持 `pending` 可重复读取） |
| `inbox:<cid>:<msgId>` | 跨对话协同器 / 宿主事件入口 | 异步 `conversation_send` 与宿主 `post_event` 消息记录：来源（对话 `(senderCid, senderCallRef)` 或外部 `source`）、正文、可选结构化 `data`/`artifactRefs`、可选合并键 `coalesceKey`/`coalesceCount`、投递状态（`queued` / `delivered` / `cancelled`） |
| `sideband:<cid>:<runId>` | `SidebandRunner` | 旁路采样审计记录：`kind`（`ask`/`compact`/`probe`/自定义名）、快照截点 `snapshotSeq`、关联 `requestRef`、结算状态与产物摘要 |
| `staged-backfill:<cid>:<id>` | `SidebandRunner` | 活跃对话尚未到达 `BoundaryCommit` 刷入主消息序列的已完成旁路合成记录（刷入 `message:<cid>:<seq>` 时同批标为 `flushed`） |
| `compaction-view:<cid>:<viewId>` | `ContextManager` | 分支感知的选择性区间压缩视图：`coveredThroughSeq`（即 `snapshotSeq`）与有序区间段（`keep` 原文段 / `compact` 摘要段与 `preservedRefs`） |
| `request:<requestRef>` / `attempt:<ref>:<n>` | `Sampler` | 冻结模型请求快照（含当时 `activeBinding`、未校准静态 `estimatedInputTokens`、可选 `modelBindingHash` 与异步调度差量投影）与每次实际网络采样尝试的五项 Token 计数 |
| `call:<callRef>` | `ToolScheduler` | 工具调用全生命周期记录：所属调度轨、参数快照（`prepared`/`preparedArtifact`）、关联 `interactionId`、`dispatchStarted`、原始证据附件引用、8 KiB 有界模型投影、交付状态与 `DeliveryBarrier` 传输确认标记 |

流式增量预览（`delta`）、内存 `DependencyWaitGraph` 邻接关系与并发信号量仅驻留当前服务进程内存，不写入磁盘日志。

## 4.3 单写事件日志提交协议与写入顺序

单个 `Session` 内的所有持久状态修改均通过单写队列串行执行：

1. **单行 JSON 原子批次**：每次提交写入一行以 `\n` 结尾的完整 UTF-8 JSON（包含格式版本、`commitSeq`、`branchId`、`parentCommitSeq` 与 `changes[]` 数组），单批上限 `1 MiB`。逻辑强耦合的动作——如“创建子对话记录 + 登记 `spawn-key` 幂等映射 + 启动首轮 `Turn`”，或“创建 `interaction:<id>` 待决单 + 挂起工具调用状态”——必须在**同一行**原子落盘。
2. **先持久化不可变附件，后提交日志引用**：大体积工具参数或原始证据必须先写入同文件系统下的临时文件，刷盘后原子重命名为 `artifacts/<sha256>`，最后才向 `journal.jsonl` 提交携带该哈希引用的批次记录。未被已提交日志引用的孤立附件不影响恢复；已提交记录引用的附件若缺失或哈希失配，立即判定为 `corrupt-session`。
3. **并行波次与终态合并提交（Group Commit）**：同一微任务窗口内并行启动的首波工具派发标记（`dispatchStarted: true`），或整批最后一项工具终态与原序 `role: 'tool'` 回执，在核验单批 `1 MiB` 字节上限与恢复收口预算通过的前提下合并为一次日志追加。
4. **落盘先于内存刷新与通道通知**：提交计算在纯快照暂存区完成；仅当整行字节确认落盘后，运行时才更新内存状态并向 `watch` 流及 `InteractionChannel` 消费者推送事件。
5. **写入故障熔断**：一旦遭遇磁盘空间耗尽或底层写入异常，立即使当前会话的内存执行令牌（`invocation`）失效并中止全部在途流，严禁在失步内存状态上继续推进。

## 4.4 只读查询零副作用与日志完整性校验

- **冷只读查询零副作用**：通过 `openSession` 执行只读读取（如 `view`、`listConversations`、`interactions.listPending`、`messages`、`activity`、`usage`）仅顺序解析到最后一个完整 `\n` 换行符，不截除末尾半行、不补写状态、不调用模型或工具。
- **结构与拓扑不变量核验**：打开日志时校验 `commitSeq` 严格递增、分支前驱链连续、同一对话至多一个未闭合 `activeTurnId`、所有已闭合步工具调用一一配对以及父子对话拓扑无环且引用有效；任何中间行解析错误或结构矛盾立即标记为 `corrupt-session`。

## 4.5 两阶段显式恢复过程（`recover`）

服务重启后不在后台自动唤醒全部历史会话。当宿主显式调用 `session.recover()` 时，运行时先安全截除崩溃瞬间可能遗留的未完成末尾半行字节，随后执行两阶段恢复：

### 第一阶段：无条件确定性收尾（纯本地状态收敛）

1. **已落盘取消与超时轮次结算**：凡已写入 `cancel` 决定或已超过单轮截止时限的活跃 `Turn`，将其关联的未决 `interaction:<id>` 标为 `cancelled`，补齐配对停止回执并收尾回 `Idle`（若标记了关闭则归档至 `Closed`）。
2. **已过期 HITL 交互单默认回退结算**：扫描所有 `status === 'pending'` 且满足 `now >= expiresAt` 的 `interaction:<id>` 记录，按其持久化的 `timeoutBehavior` 确定性结算为 `timed_out`——`ask_user` 生成超时未回复提示回执，`tool_approval` 直接按未审批拒绝生成失败回执（绝不触发外部 `execute()`）。
3. **中断采样与未完成工具保守收敛（零自动重派）**：崩溃时尚未保存完整响应的模型采样尝试标记中止且绝不隐式重发；跨过派发线性化点（已写入 `dispatchStarted: true`）但尚无证据落盘的工具调用统一收敛为 `status: 'failed'`、`effectUncertain: true` 并生成配对错误回执；尚未跨过线性化点的工具调用统一收敛为 `not-executed`；`recover()` 绝不自动重新派发外部动作。
4. **半途 `SidebandRun` 清理**：崩溃前尚未完成 `onComplete` 提交的在途旁路采样直接标为 `aborted`，对源对话历史保持零副作用；已落盘 `staged-backfill` 的记录完整保留待步前汇入。

### 第二阶段：核验实现指纹兼容性后续行

核对当前服务部署的 `implementationHash`、模型目录及锁定的工具 Schema 与会话记录一致后，按各对话状态续行：

| 崩溃前对话所处状态 | `recover()` 第二阶段恢复行为 |
|---|---|
| **`Idle`（空闲待命态，含已完成前轮的持久子对话）** | 原样恢复对话控制记录与 `CompactionView`，保持 `Idle`；若存在排队纯绑定 `followUp` 原位吸收零幽灵轮，若存在含消息 `followUp` 或可唤醒收件箱来信则进入 `BoundaryCommit` 开启新 `Turn` |
| **存在未过期 `pending` 交互单（`ask_user` 或 `tool_approval`）** | 按剩余窗口 `expiresAt - now` 重新挂载超时计时器，该单继续保留在 `interactions.listPending()` 队列中供宿主拉取并调用 `resolve()` 唤醒（批准后经派发前原子复核校验工具仍在池内且指纹未变）；若已在阶段一超时产生回执，则直接携带超时回执恢复推理循环 |
| **`Paused`（空 `interrupt` 暂停或成本水位挂起）** | 完整保留暂停状态，不自动发起模型采样，等待宿主发送 `steer` 解冻（如需在 `Paused` 态静默修改模型/档位而不唤醒，调用 `conversations.configure()`） |
| **含未收口运行轮或工具调用的 `Active` 对话** | 阶段一已完成中断尝试、已派发无证据调用（`effectUncertain: true`）与未派发调用（`not-executed`）的保守收口配对；已保存证据的调用沿原证据补齐配对回执，绝不在恢复期自动重派外部工具 |

## 4.6 静止会话原子删除与备份边界

- **全对话静止删除（`deleteSession`）**：仅当注册表内所有对话均处于 `Idle` 或 `Closed`、无排队 `Directive`、无 `pending` HITL 交互单、无未投递收件箱来信且无在途 `SidebandRun` 时（对未打开会话以只读方式按持久化记录校验 `pointReady`，崩溃残留非静止会话返 `409 session-busy`，须先 `open → recover → close`），才允许在持锁期间将目标会话目录或扁平锁文件原子重命名至 `.delete-*` 隔离清理区，释放锁后再物理删除（POSIX 下绝不在解锁后删除原锁文件）；否则以 `409 session-busy`（或他进程持锁返 `409 session-already-open`）拒绝。
- **原生安全点跨会话分叉（`server.forkSession`）与冷备边界**：物理冷备应在服务停机或确认无活跃写入后整体复制 `dataDir`。需要在同一 `AgentServer` 的 `dataDir` 内从静止会话头或任意历史 `pointId`（即使源会话正在后续轮次活跃运行）派生独立新会话时，应直接调用存储层原语 `server.forkSession(sourceSessionId, { pointId?, newSessionId?, metadata? })`——该原语沿目标安全点分支路径提取可见提交、连续重排为单一未冻结分支、将 `session:meta.sessionId` 与 `interaction:*` 重写为 `newSessionId`（支持覆盖 `metadata`），并仅硬链接（跨设备回退原子复制）被引用的 64 位 `<sha256>` 附件，杜绝手工目录克隆导致的 `sessionId` 冲突与废弃分支残留。
