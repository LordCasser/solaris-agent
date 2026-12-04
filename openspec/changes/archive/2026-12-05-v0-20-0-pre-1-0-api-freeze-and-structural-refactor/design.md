# Design: `v0.20.0`（Pre-1.0 公开 API 冻结、跨语言边界收口与结构重构专版）

## 1. 设计目标与硬约束

1. **零新业务功能，专注 1.0 前公开契约冻结与结构治理**：不新增运行时协议特性、不改变 `SESSION_SCHEMA_VERSION = 7` 日志记录格式、不引入任何新增第三方依赖（Python `pyproject.toml` 维持 `dependencies = []`、Rust `src/llm/` 维持 `0` `unsafe`）。
2. **既有 `v0.19.0` v7 卷平滑可读**：
   - `conversation_close` 历史调用消息与 `lifecycle: "closed"`、`closedAt`、`subtree-close:<targetId>` 等持久化记录字段维持原样，仅冻结公开编程接口动词（`terminate`）与新出站内置工具名（`conversation_terminate`），不触碰持久化状态枚举。
   - `implementationHash` v7 内部规范描述符键继续以 `"maxActiveChildren"` 编码 `profile.delegation.maxOpenChildren` 的值（内部哈希输入非公开 API），避免既有 `v0.19.0` v7 会话卷因字段改名误触发 `409 implementation-incompatible`。
   - `modelBindingHash` 线层身份与能力参数拆分会影响 v7 既落盘指纹，明确延期，不在本版变更。
3. **严格维持 6 层无环 DAG（三语言统一，0 向上依赖、0 SCC）**：
   `L0 (errors, util)` -> `L1 (definitions, records)` -> `L2 (storage, llm)` -> `L3 (surface)` -> `L4 (runtime)` -> `L5 (observation, session, server)`。

---

## 2. Pillar 1 · Pre-1.0 公开 API 冻结设计

### 2.1 四动词生命周期边界（`close` / `cancel` / `terminate` / `deleteSession`）

| 动词 | 归属对象 | 可逆性 / 语义 | 持久化影响 |
|---|---|---|---|
| `close()` | 仅资源句柄：`AgentServer`、`Session`、`SessionInspector`、`SkillLoader`、`VolumeLock` | **可逆释放**：释放本进程内存句柄、文件描述符、后台 watcher 与锁 | 持久数据完整保留，可重新 `openSession` |
| `cancel()` | `ConversationHandle` / `Session.directive('cancel', ...)` / 内置 `conversation_cancel` | **停止在途工作**：中止活跃轮/回收排队项，可选 `cascadeChildren` | `persistent` 对话回到 `idle` 仍可继续 `submit()`；`ephemeral` 按保留策略自动进入终态 `closed` |
| `terminate()` | `conversations.terminate(id)`、`conv.terminate()`、内置 `conversation_terminate` | **当前分支不可逆终结**：使当前分支的非根子树进入终态 `lifecycle: "closed"`，立即释放父级 `maxOpenChildren` 槽位（根对话报 `409 cannot-close-root`） | 已提交历史与产物仍可读；后续写操作报 `409 conversation-closed` / `409 target-closed`；经 `rewind()` 回退至终结前安全点可开启新分支 |
| `deleteSession()` | `AgentServer.deleteSession(id)` | **物理删除**：要求静止状态并从存储卷物理移除整会话文件 | 持久数据彻底删除不可恢复 |

- **TS 移除 `cancel({ closeConversation: true })`**：
  - 删除 `DirectiveOptions.closeConversation`；宿主通过 `onlyKeys` 传入 `closeConversation` 立即返回 `400 invalid-input`；
  - 读取历史 v7 日志中旧已结案 `pending-directive` 记录时安全忽略残留 `closeConversation` 字段；
  - `ConversationHandle` 不再提供 `close()` 方法（由 `check-package` 负向校验确保外部包消费编译/运行均不可调用）。
- **内置工具 `conversation_terminate`**：
  - 取代 `conversation_close` 挂载于 Segment 2（紧跟 `conversation_cancel`），复用同一单调粘性挂载条件 `canManageChildren = hasDelegation && (canSpawn || hasAnyDescendants)`、严格 Schema `{ targetId: non-empty string }`（`additionalProperties: false`、不做 `.trim()`）与回执 `{ conversationId, lifecycle: "closed", closedAt, closedSubtreeCount, alreadyClosed }`；
  - 更新 `RESERVED_TOOL_NAMES`、`COLLABORATION_TOOL_NAMES`、Layer 4a `delegation.md` / `MANAGE_AND_COMM_PROMPT`，以及三语言协作错误回执构造（匹配 `"max-open-children"` 且面向模型文案引用 `conversation_terminate`）；`isReservedToolName` 的 `conversation_*` 前缀守卫继续自动保留历史 `"conversation_close"` 防冲突。

### 2.2 `postToInbox()` / `post_to_inbox()`

- `Session` 与 `ConversationHandle` 原 `postEvent` / `post_event` 统一更名为 `postToInbox` / `post_to_inbox`（无旧名别名）：
  - TS：`PostToInboxOptions`、`SessionPostToInboxOptions`、`PostToInboxResult`、`PostToInboxDelivery`、`PostToInboxWakeMode`（移除旧 `PostEvent*` 根导出）；
  - Python：`session.post_to_inbox(...)`、`conv.post_to_inbox(...)`；
  - Rust：`session.post_to_inbox(opts)`、`conv.post_to_inbox(opts)` 及根导出 `PostToInboxOptions`（移除 `PostEventOptions`）。
- 投递回执字段完整保留：`{ conversationId, messageId, status, delivery, woke, coalesced, coalesceCount, commitSeq, replayed, requestId?, turnId? }`；各语言底层 v7 日志幂等记录键保持原格式不变以兼容既有 v7 卷。
- 概念划分：`postToInbox()` 投递外部收件箱消息、`WatchEvent` 表示宿主实时观察流、`role: "event"` 表示历史持久化运行事件。

### 2.3 `session.resume(id?)` 前台缺省与单锁原子 `session.resumeAll()`

- **统一回执类型 `ResumeResult`**：
  - 恢复暂停轮：`{ conversationId: string, turnId: string, status: "resumed" }`
  - 排空空闲已接纳工作：`{ conversationId: string, status: "draining" }`
  - 两种回执均仅承诺“已原子启动恢复或排空动作”，不等待整轮执行完成。
- **三语言统一 `effectiveMaxSessionTokens` 解析（修复 TS `undefined` vs `null` 混淆）**：
  - TypeScript 在 `createSession` 未显式传入 `maxSessionTokens` 时 MUST 省略 `session:meta.maxSessionTokens`（仅在显式传入 `createSession({ maxSessionTokens })`、`updateLimits` 或 `sessionQuota` 指令时落盘数字或显式 `null`；既有 `parseSessionMeta` 已支持该键可选，100% 兼容既有 v7 卷），并在全部 4 处配额检查站点（`resume`、`resumeAll`、`directive`、`BoundaryCommit`）统一按 `meta.maxSessionTokens !== undefined ? meta.maxSessionTokens : (profile.limits.maxSessionTokens ?? null)` 解析有效上限（使 `updateLimits({ maxSessionTokens: null })` 明确清除 Profile 默认限额，同时省略时准确回落至目标对话 Profile 的 `limits.maxSessionTokens`）。
- **单目标 `session.resume(conversationId?)` 与 `conv.resume()`**：
  - 签名对齐：Python `async def resume(self, conversation_id: str | None = None) -> dict[str, Any]`（取消 `*` 强制仅关键字限制，位置参数与关键字参数均可用）；TS `async resume(conversationId?: string): Promise<ResumeResult>`；Rust `pub async fn resume(self: &Arc<Self>, conversation_id: Option<&str>) -> Result<Value>`。
  - 省略 `conversationId` 时，三语言严格仅作用于当前 `foregroundConversationId`；前置校验会话已打开且 `ensureCompatible()` 通过；按目标对话所属 Profile 解析 `effectiveMaxSessionTokens` 对比 `confirmedSessionTokensLowerBound`（超限零副作用报 `429 session-token-quota-reached { limit, actual }`）；不存在报 `404 conversation-not-found`、已关闭或处于关闭屏障报 `409 conversation-closed`、其余非暂停且无可排空工作报 `409 not-paused { conversationId, lifecycle }`。
- **整会话 `session.resumeAll()` / `session.resume_all()`（单锁原子预检与提交协议，杜绝 TOCTOU 与半数唤醒）**：
  1. 前置校验会话已打开且 `ensureCompatible()` 通过（即使当前 0 个可恢复目标，`compatible === false` 仍 MUST 报 `409 implementation-incompatible`，绝不静默返回 `[]`）；
  2. Rust 在进入最终单锁提交前，先锁外对当前候选 `paused` 对话的旧驱动逐一 `wait_until_stopped().await`（绝不等待 `active` 驱动，且不跨 `.await` 持锁）；
  3. 持有单一 `commitMutex` / 状态锁：
     - 重新核验会话已打开与 `ensureCompatible()`；
     - 扫描当前活跃分支全部未关闭且不在关闭屏障内的对话（按 `conversationId` ASCII 升序），筛选全部 `paused` 或（`idle` 且存在待排空 `pending-directive` 或无挂起 `ask_user` 的 `wake: "always"` 收件箱）目标集合；若为空，直接释放锁幂等返回 `[]`；
     - **全批次原子预检（在任意写提交之前完成）**：对批次内每个 `paused` 目标按其自身 Profile 解析 `effectiveMaxSessionTokens`，若为 `quota_paused` 且 `confirmedSessionTokensLowerBound >= effectiveMaxSessionTokens` 则整批原子拒绝返回 `429 session-token-quota-reached { limit, actual }`；同时对批次内所有 `paused` 目标完成 `bindingFallback` 预检（任一拒收或非法回落整批原子失败，零半数唤醒）；
     - 在同一持锁区间内顺序原子提交全部 `paused -> active` 状态迁移（含各目标过期/存活 HITL 结算、回落绑定物化与 `waitGraph` 镜像委派边同步），并标记所有 `idle` 目标进入排空；
  4. 释放锁后，为已提交的 `paused -> active` 目标启动驱动（返回 `{ conversationId, turnId, status: "resumed" }`），为 `idle` 目标触发排空（返回 `{ conversationId, status: "draining" }`），按 `conversationId` ASCII 升序返回 `ResumeResult[]`（Python `list[dict[str, Any]]`，Rust `Vec<Value>`）。

### 2.4 `maxOpenChildren` 与 `409 max-open-children`

- `Profile.delegation.maxOpenChildren`（Rust `DelegationOptions.max_open_children: u32`，Python 接受 `"maxOpenChildren"` / `"max_open_children"` 并在双别名混传时以 `400 invalid-profile` 拒绝；TS `surface/snapshot.ts` 复用统一 `validateDelegation` 确保绕过 `defineProfile` 的原始对象同样拒绝旧键 `maxActiveChildren` 与非法 `maxOpenChildren`）彻底取代 `maxActiveChildren`（零旧名别名）。
- 精确定义：*"每个父对话可同时占用的直接子对话名额上限，包含所有未关闭的直接子对话（`idle | active | paused`）以及正在创建的派生预留（`pendingSpawn`）；长驻专家回到 `idle` 后继续占位，终结进入 `lifecycle: 'closed'` 后立即释放。"*
- 越界错误码统一为 **`409 max-open-children`**，且三语言全部路径（`create`、`spawn` Phase 1 & 2、**含 Python 与 Rust `reparent`**）统一携带结构化 `details: { parentId, limit }`。

### 2.5 `ConversationHandle` 统一 5 动词与 Rust `Unspecified`

- **三语言 `ConversationHandle` 统一 5 动词**：
  - `submit(content, options?)`：仅接受与 `session.submit` 相同的消息内容（TS `string | readonly InputContentPart[]`，Python `str | list[dict]`，Rust `submit(&str, ...)` + `submit_parts(Vec<ContentPart>, ...)`），返回标准接纳回执。TS 移除 `ConversationHandle.followUp()`；任意 `DirectiveBehavior[]` 追尾交由已有 `conv.directive('followUp', behaviors, options)`。
  - `steer(...)`：补齐 Rust `ConversationHandle::steer(&self, behaviors: Vec<Value>, request_id: Option<&str>)` 及 `steer_message(&self, content: &str, request_id: Option<&str>)`（均带编译期 `Send` 守卫）。
  - `interrupt(...)`：补齐 Rust `ConversationHandle::interrupt(&self, behaviors: Vec<Value>, options: DirectiveOptions)`（带编译期 `Send` 守卫）。
  - `directive(...)`：通用正交控制入口。
  - `cancel(...)`：仅中止工作（不终结 `persistent` 对话）。
- **Rust 共用覆盖枚举**：
  - `EffortOverride::{ #[default] Unspecified, Clear, Set(String) }`
  - `MaxOutputTokensOverride::{ #[default] Unspecified, Clear, Set(u64) }`
  - 文档明确：`Unspecified` 表示调用方省略该项（出生时按 Profile 默认规则解析，配置补丁时保留当前值）；`Clear` 表示显式清除覆写（`effort` 设为 `null` 不发；`maxOutputTokens` 清除显式覆写回落至钳位后的 Profile 默认上限或省略）；`MetadataOverride::Inherit` 仅用于 `SpawnResolution.metadata` 保持语义准确不变。

---

## 3. Pillar 2 · 跨语言边界收口设计

1. **宿主 `configure()` 统一回执与可选字段省略规则**：
   - 三语言 `conversations.configure(id, patch)` 与 `conv.configure(patch)` 统一返回：
     `{ conversation: ConversationRecord, applied: "immediate" | "queued", model: string, effort?: ReasoningEffort, maxOutputTokens?: number }`
   - **可选字段省略规则（与 `conversation_binding` 一致）**：当生效或投影后的 `effort` 为空/被清除（`null`）时，**MUST 省略 `effort` 键（严禁序列化为 `null`）**；当 `maxOutputTokens` 被清除（`null`）且所属 Profile 未配置 `profile.models.maxOutputTokens`（无上限）时 **MUST 省略 `maxOutputTokens` 键**，若所属 Profile 配置了 `profile.models.maxOutputTokens` 则返回钳位后的有效整数上限 `min(profile.models.maxOutputTokens, entry.maxOutputTokens)`。
2. **`idle` 态排队配置折叠、排空与 `Joint Preflight` 统一为纯 FIFO**：
   - **全部三种语言**在 `conv.lifecycle === 'idle'`（无运行中轮次）下：
     - `Joint Preflight`（`followUp` 投影：TS `directive.ts:885`、Python `directive.py:485`、Rust `directive.rs:677`）MUST 严格按持久化 FIFO 顺序（`(sequence/order, createdAt, requestId)`）重放已有排队 `pending-directive`，不再按 `interrupt > steer > followUp` 二次重排；
     - `idle` 态 `configure()` 折叠与 `drain` 排空（TS `configure.ts` / `driverDrain.ts`、Rust `configure.rs` / `drain.rs`、Python 既有逻辑）均严格遵循持久化 FIFO 顺序；仅活跃运行中轮次（`active`）保持 `interrupt > steer > followUp` 抢占序。
3. **`session.whenIdle()` 与 `ConversationHandle.whenIdle()` 统一工作范围与零轮询通知（含在途 `sideband`/`probe` 与 `compaction`）**：
   - 三语言在 `Session` 上统一追踪**按 `conversationId` 归属的在途 `sideband` / `probe` 计数**与在途 `compaction` 状态，使 `conv.whenIdle()` 严格等价于 `session.whenIdle()` 按 `conversationId` 过滤的视图（等待目标 `cid` 的活跃 `TurnDriver`、在途 `compaction`、待排空 `followUp` / `wake: 'always'` 收件箱、内存 `closingConversations` 关闭屏障，**以及归属 `cid` 的在途 `sideband` / `probe`**；绝不等待无关兄弟对话，绝不挂起于崩溃未恢复的持久 `subtree-close:*`）：
     - **TypeScript**：将 `inFlightSidebands` 从 `Set<string>` 升级为 `Map<string, string>`（`runId -> conversationId`），`try/finally` 在 `onComplete` 与 `SidebandCommit` 落盘后删除并触发零轮询状态通知；消除 `whenIdle()` / `conv.whenIdle()` 中的 `setTimeout(..., 10)` 轮询改为事件驱动唤醒。
     - **Python**：在 `Session` 维护 `_in_flight_sidebands_by_conv: dict[str, int]`（在 `run_sideband_for` 中以 `try/finally` 增减并在 `finally` 调用 `notify_state_change()`），`session.when_idle()` 补齐等待 `self.compactor` 全部在途任务及 `_in_flight_sidebands_by_conv` 清零，`when_conversation_idle(cid)` 同步等待 `cid` 的 `compactor` 与 `_in_flight_sidebands_by_conv.get(cid, 0) == 0`。
     - **Rust**：在 `Session` 维护 `in_flight_sidebands: Mutex<HashMap<String, usize>>` 并以 **RAII `Drop` 守卫**注册/释放计数且在 `Drop` 内调用 `state_notify.notify_waiters()`（保障 `Future` 被取消/丢弃时绝不泄漏计数或永久挂起）；`ConversationCompactor` 任务结案时同步通知 `state_notify`；`Session::when_idle()` 与 `when_conversation_idle(cid)` 统一纳入在途 `sideband`/`probe` 与 `compactor`。
4. **三语言存储封装与只读目录投影隔离**：
   - **Python**：将 `Session.journal` 改为私有 `self._journal`，移除公有 `session.journal` 与 `session.records` 属性（包内模块经 `session._journal` 或内部辅助访问，含拆分后的 `commit_batches.py`）；`AgentServer` 与 `Session` 的对外只读目录属性（`providers`、`profiles`、`registered_tools`、`skills`）返回深度拷贝隔离副本（保留可调用引用），内部热路径全部直读私有 `self._surface.*` 避免每步 O(N) 深拷贝，并移除对外裸露活动可变 `surface` / `core_tools`。
   - **TypeScript**：`AgentServer.profiles()` 补充 `assertOpen()` 并返回深度冻结/隔离副本（禁止通过 `server.profiles()[0].models.default = ...` 或 `.delegation.maxOpenChildren = ...` 原地篡改活动 `HostSurfaceSnapshot`）；`Session.journal` 保持私有。
   - **Rust**：`AgentServer::profiles(&self) -> Vec<ProfileDefinition>`（按 `id` ASCII 升序返回独立克隆向量，与 TS `profiles()` 及 Rust `list_tools`/`list_skills` 一致）与 `AgentServer::is_closed(&self) -> bool` 补齐公开表面；`SessionCore` 保持 `pub(super)` 封装。
5. **三语言公开导出卫生与 3 项冻结消费端黄金验收**：
   - 补齐 Python `__init__.py` 与 Rust `lib.rs` 导出 `REASONING_EFFORTS`，Rust 补齐全部新异步方法编译期 `Send` 校验，TS 清理 `index.ts` 旧 `PostEvent*` / 重复 `MessagePage` 遗留，三语言 `check-package` 源码外消费脚本同步验证正负导出与新冻结 API；
   - 三语言各自在独立测试文件中实测通过 **3 项冻结消费端黄金用例**（G1 单档位无默认出生不发 `effort`；G2 后台专家暂停时无参 `resume()` 只作用于前台 + `resume(id)` + `resumeAll()` 整批配额预检；G3 `cancel()` persistent 子对话后仍可 `submit()`、`terminate()` 后拒绝 `409 conversation-closed` 且释放 `maxOpenChildren`）。

---

## 4. Pillar 3 · 边界解耦与结构重构设计

1. **O(本轮委派数) 索引化 `CompletionGate` 查询（三语言同步）**：
   - **TS**：`LifecycleMeta` 新增 `delegatorTurnId?`/`deliveredToDelegator?`/`observedByDelegator?`（TS 侧车 `INDEX_VERSION` `6 -> 7` 且 `VALIDATION_FAMILY` `'journal-dense-v6' -> 'journal-dense-v7'` 自动自愈重建），`SecondaryMetaIndex` / `BranchMetaView` 维护 `(delegatorCid, delegatorTurnId) -> Set<callRef>` 桶，**`OverlayRecords`（`records/metaIndex.ts`）同步实现 `delegationsForTurn`**（过滤被覆盖键并叠加 Overlay 委派），`loadDelegationsForTurn` 仅按需读取本轮委派。
   - **Python**：复用 `SecondaryMetaIndex` 既有 `d_meta` 字段维护内存索引 `active_delegations_by_turn: dict[tuple[str, str], set[str]]`（在追加、墓碑/`None` 删除、`rewind` 与暖开重建时同步维护，零索引格式变动），`load_delegations_for_delegator_turn` / `load_open_delegations_for_turn` / `load_unseen_settled_delegations_for_turn` 仅读取本轮命中键。
   - **Rust**：在 `SecondaryMetaIndex` 维护内存索引 `active_delegations_by_turn: HashMap<(String, String), BTreeSet<String>>`（在追加、墓碑/`null` 删除、`rewind` 与暖开安装时同步维护，零索引格式变动），`Journal::load_turn_delegations(cid, turn_id)` 直接按本轮键取数，消除全 `working_set` 线性扫描与深拷贝。
2. **输入校准策略与 L2 物理索引边界分离（暖/冷/`rewind` 逐字节等价）**：
   - Rust 将 `MIN_CALIBRATION_RAW_TOKENS`、`MAX_CALIBRATION_RATIO` 与 `resolve_input_token_calibration_ratio` 迁出 L2 `storage/journal.rs` 至 L4 `runtime/context/selection.rs`，L2 仅提供 `latest_confirmed_turn_attempt_sample(cid)` 与 `active_compaction_commit_seq(cid)`；
   - Python 从 L2 `storage/journal_meta.py` 移除 `raw_est < 4_096` 与压缩屏障过滤，保留单调最新确认样本与压缩屏障索引，所有策略阈值与路由校验统一归属 L4 `runtime/context/selection.py`；
   - **双重重建一致性不变量**：Python 与 Rust 的**增量追加路径**以及 **`rewind`/暖开重建路径**（`_rebuild_active_calibration_state` / `rebuild_calibration_slots_for_active_branch`）均 MUST 同步移除 `4_096` 与压缩屏障过滤，同时保留严格单调 `(requestCommitSeq, attemptNumber)` + `"input" in finalFields` + `actual_input > 0` + `!malformed` + `purpose == "turn"` 索引筛选（与 TS `secondaryIndex.ts` 保持一致），确保压缩前晚到尝试绝不覆盖压缩后新样本且暖/冷/`rewind` 行为逐字节一致。
3. **协议感知 `estimateInputTokens`（严格 L2 内部无环 DAG）**：
   - 强制 L2 内部单向依赖序：**`projection -> {chat_completions, openai_responses, anthropic_messages} -> estimate`**，三协议模块之间 **0 横向导入**，且 `protocol.ts` / `chat_completions.{py,rs}` **严禁反向重导出 `estimate`**（杜绝 `estimate <-> chat_completions` 2 节点 SCC），所有调用点与公开根入口（`index.ts`、`llm/__init__.py`、`llm.rs`）直接指向 `llm/estimate.{ts,py,rs}`；
   - `llm/estimate` 在调用任一协议纯线层编码器前，先复用 `projection` 剥离有效内联多模态图片 `parts`（避免 Base64 载荷灌入 JSON 字节估算），再按有效 `providerType`（`'chat-completions' | 'openai-responses' | 'anthropic-messages'`，省略缺省 `'chat-completions'`）派发计量出站字节并换算估算 Token，使 `openai-responses` 推理摘要与 `anthropic-messages` 块结构如实进入上下文预算评估。
4. **错层归位与单体大文件拆解（严格保持 0 向上依赖、0 SCC）**：
   - **TypeScript**：将 `raceWithAbort` 移出 `runtime/execution/types.ts` 消除 `compaction.ts <-> types.ts` 局部类型环；`SpawnResolveContext`/`SpawnResolution`/`ResolveSpawn` 移入 L1 `definitions/profile.ts`；`CommitMutex`/`ToolRetirementTracker` 拆至 `surface/concurrency.ts`；拆解 `session/conversation.ts`（-> `conversationHandle.ts`/`sidebandPort.ts`/`spawnDelegate.ts`/`subtreeStop.ts`）、`runtime/execution/turnDriver.ts`（-> `driverControl.ts`/`driverDrain.ts`/`turnDriver.ts`）、`session/session.ts`（抽出 `commitCoordinator.ts`）、`session/directive.ts`（-> `directiveValidation.ts`/`directive.ts`/`configure.ts`）、`server/agentServer.ts`（抽出 `sessionLifecycle.ts`）、`runtime/execution/recovery.ts`（抽出 `recoveryHitl.ts`）。
   - **Python**：拆解 `runtime/collaboration/settlement.py`（`materialize_staged_events_locked` 归 L1 `records/runtime_event.py`，`commit_bounded_settlement_batches` 归 L4 `runtime/execution/commit_batches.py`，`settlement.py` 仅保留委派结算）；将 **`definitions/mcp_client.py` 与 `definitions/mcp_tool.py` 一并**迁入 L4 `runtime/tools/`（消除 L1 异步 I/O 并防止产生 `L1 -> L4` 逆向边；移除 `definitions/__init__.py` 对其的重导出，由包根 `__init__.py` 直接导出）、将 `records/media.py` 物理磁盘写操作迁入 L4 `runtime/tools/image_artifact.py`；拆解 `session/directive.py`（-> `directive_validate.py`/`directive.py`/`drain_resume.py`/`stop_settlement.py`）、`server/agent_server.py`（抽出 `session_lifecycle.py`/`session_readonly.py`）、`session/registry.py`（抽出 `configure.py`/`spawn.py`）、`observation/indexed_reads.py`（抽出 `artifacts.py`）、`runtime/execution/recovery.py`（抽出 `recovery_hitl.py`）。
   - **Rust**：将 `records/delegation.rs` 结算编排迁入 L4 `runtime/collaboration/settlement.rs`，将 `configure` 参数解析从 `collaboration/cancel.rs` 抽入 `collaboration/configure.rs`；拆解 `storage/journal.rs`（-> `meta_index.rs`/`queries.rs` + 校准策略入 L4）、`session/registry.rs`（-> `registry/{mod,spawn,delegate,configure}.rs`）、`observation/indexed.rs`（-> `indexed/{mod,types,messages,tool_facts,artifacts,tests}.rs`）、`session/directive/control.rs`（-> `directive/{resume,stop,terminate_subtree,drain,tests}.rs`）、`runtime/execution/recovery.rs`（-> `recovery/{mod,hitl,phase1,phase2}.rs`）、`server/agent_server.rs`（抽出 `options.rs`/`readonly.rs`）。
   - 同步维护所有受影响及新增叶子目录 `README.md` 与各语言 `openspec/specs/native-runtime/spec.md`。
