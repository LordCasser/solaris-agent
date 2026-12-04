# 1. 系统边界、6 层无环架构、工具分层与协作护栏

> **架构状态说明**：本章定义 Solaris Agent `v0.20.0`（Schema v7 + Pre-1.0 冻结 API）的部署前提、核心领域实体、**三语言统一的严格 6 层无环 DAG 依赖架构（`L0 → L5`）**、**8 个内置协作工具与 12 类原生运行事件的隔离机制**、**中性工具池（`toolPool`）与业务鉴权外置护栏**，以及对接统一 HITL 交互通道的工具执行门与上下文自适应输出兜底。

## 1.1 部署范围与双粒度锁模型

Solaris Agent 作为进程内原生 SDK 运行在业务自有服务器、容器或无守护进程的本地多终端 CLI 进程中，数据目录（`dataDir`）挂载持久化存储卷，并支持声明式 `storage.lockScope` 两种部署形态：

1. **卷级独占写锁（默认 `lockScope: 'volume'`）与会话级独占写锁（可选 `lockScope: 'session'`）**：
   - 云端长驻服务默认采用 `lockScope: 'volume'`：同一 `dataDir` 在任意时刻仅允许一个 `AgentServer` 实例持有操作系统级非阻塞排他写锁（默认中性文件名 `.lock`，携带 `FD_CLOEXEC` / 不可继承属性，异常退出自动回收，冲突报 `409 volume-already-open`，绝不采用基于超时或 PID 文件的猜测式抢锁）。
   - 无守护进程的多终端本地应用（如多窗口 CLI）可声明 `lockScope: 'session'`：允许同一操作系统下多个独立 `AgentServer` 共享同一 `dataDir` 并发操作互不重叠的 `Session`，对单会话持有独立排他锁（同会话冲突返 `409 session-already-open`），同时支持跨进程对活跃源会话的历史安全点执行零副作用只读 `forkSession(pointId)`。
2. **多会话并发与单写日志串行**：同一服务进程内可并发打开并运行任意多个独立的 `Session`；单个 `Session` 内部可同时活跃多个 `Conversation`，它们的模型流式请求与外部工具调用在锁外并发执行，而状态变更统一经由会话级私有单写日志队列（`SessionJournal`）串行落盘。异构语言 SDK 禁止共用同一可写 `dataDir`（派生侧车索引编码按语言独立演进）。
3. **多副本扩展边界**：本地 OS 文件锁省去了跨节点分布式事务与外部消息总线（不构成跨主机分布式锁承诺）。若云端生产环境需水平扩展多个服务容器，应在接入网关层按 `sessionId` 实施一致性路由，确保同一会话在单时刻仅由一个节点挂载读写。
4. **默认零隐式高危能力**：SDK 核心不内置本地 Shell、代码解释器或任意外部网络工具；一切外部业务查询或变更工具均须由宿主显式注册并装配到指定 `Profile` 或动态工具组。

## 1.2 核心领域实体体系

运行时由一组职责正交、语义自洽的 Agent 领域实体构成：

| 领域实体 | 核心职责与持久化边界 |
|---|---|
| `AgentServer` | 运行时装配根实例：持有数据卷独占锁（`volume` 模式），管理不可变版本化 `HostSurfaceSnapshot`（Providers、Models、核心 `registeredTools`、动态 `toolGroups`、内存 `skills` / `SkillLoader`、`profiles`）、实时 O(1) `modelDefaults()` 投影、开放式 `bindingFallback` 策略与已打开会话句柄表；对外 `profiles()` 等只读目录属性返回不可变隔离副本 |
| `Profile` | 声明式角色画像与契约模板：定义角色指令、模型范围与默认推理强度、静态核心工具与中性 `toolPool`（`locked` \| `dynamic`）、纯声明式知识选择器 `knowledge`、人机交互配置 `humanInteraction`、委派配额（`maxOpenChildren`、`maxDepth`、`allowConfigure`、`inheritSkills`）、异步调度、上下文压缩配置、三维配额（含 `modelRetry`）与 `CompletionPolicy` |
| `Session` | 持久工作区与协作容器：私有封装单写事件日志 `journal.jsonl`（Schema v7）、不可变附件库 `artifacts/`、对话注册表（`ConversationRegistry`）、统一 HITL 交互通道（`InteractionChannel`）、三层会话覆盖栈（`memory > session > HostSurface`）、根对话 `rootConversationId` 与前台焦点 `foregroundConversationId` |
| `Conversation` | 有状态推理与执行载体：拥有唯一 `conversationId`、父子监督拓扑（`parentId`、`depth`）、存续策略（`retention: 'persistent' \| 'ephemeral'`）、中性工具池边界 `toolPool`、当前生效绑定 `activeBinding`、待物化运行事件 `stagedEvents`、异步推理循环（`ReActLoop`）、五轨调度器（`ToolScheduler`）与上下文管理器（`ContextManager`） |
| `Turn` | 单轮活跃执行周期：一个 `Conversation` 从 `idle` 被外部指令、正式委派或可唤醒收件箱拉起，直至满足 `CompletionPolicy` 与 `CompletionGate` 收敛回 `idle`（或 `ephemeral` 自动进入 `closed`）的一次自治闭环；每轮归零单轮软配额 |
| `DelegationRecord` | 正式结果型委派持久记录（`delegation:<callRef>`）：不可变绑定 `(delegatorConversationId, delegatorTurnId, callRef, targetConversationId, targetTurnId)`，承载 `1 delegation = 1 dedicated Turn` 生命周期、`artifactRefs`/`producerCallRefs` 交接与终态结案（与父子监督树解耦） |
| `Directive` | 幂等控制与配置变更事务：由控制切入时机 `Control`（`followUp` \| `steer` \| `interrupt` \| `cancel`）与无序正交行为集 `BehaviorSet` 组成 |
| `InteractionRequest` | 统一 HITL 交互通道上的持久化待决请求单（`interaction:<id>`）：承载 `ask_user` 提问或 `tool_approval` 审批，绑定有限截止时间 `expiresAt` 与默认超时回退策略 |
| `SidebandRun` | 对话级旁路采样实例（`sideband:<runId>`）：基于目标 `Conversation` 最新闭合上下文单元快照发起的无侵入采样（按 `cid` 计入 `whenIdle()`），通过锁外 `onComplete(output, commit)` 调用 `SidebandCommit.recordEvent` / `commitCompactionView` / `setConversationMeta` 安全写回 |
| `CompactionView` | 选择性区间压缩视图：由 `ContextManager` 维护的分支感知不可变投影，记录覆盖截点 `coveredThroughSeq` 及对闭合单元 `[u_1..u_k]` 的有序 `keep`/`compact` 跨度划分 |

## 1.3 严格 6 层无环 DAG 依赖架构（`L0 → L5`）

`v0.20.0` 在 TypeScript、Python、Rust 三套原生实现中全面收口为**严格 6 层单向无环 DAG（0 向上依赖、0 跨层逆向边、0 模块/子包 SCC 环路）**：

```mermaid
flowchart TB
    L5["L5 · 只读观测、会话门面与服务宿主\nobservation → session → server"]
    L4["L4 · 统一执行内核 (runtime)\nprompts / tools (含 MCP/媒体 I/O) → taskboard / interaction / scheduler → context (含校准策略) → modelRetry → sideband → collaboration (8工具+WaitGraph+settlement) → execution"]
    L3["L3 · 不可变宿主表面与工具池 (surface)\nHostSurfaceSnapshot · modelDefaults() · bindingFallback · SkillLoader · ToolPool · implementationHash v7"]
    L2["L2 · 物理存储与模型线协议 (storage, llm)\nstorage: Journal(v7) / 双粒度锁 / 衍生索引 / fork (纯存储无业务策略)\nllm: sse / usage / projection / wire → 三内置协议 → estimate (严格无环、零横向耦合)"]
    L1["L1 · 声明模型与持久记录 (definitions, records)\n纯无盘 I/O 声明工厂 · 8 协作工具常量 · Schema v7 记录 · 12 类 role:event · delegation:*"]
    L0["L0 · 基础契约与纯工具 (errors, util)\nServiceError / ModelError · 统一错误码表 · 规范 JSON · 时钟 · 异步辅助"]

    L5 --> L4 --> L3 --> L2 --> L1 --> L0
```

关键边界纪律（三语言强制门禁验收）：
- **L0/L1 纯净化**：L1 `definitions/` 与 `records/` 零磁盘/网络 I/O（Python MCP 客户端 `mcp_client.py`/`mcp_tool.py` 与图片写盘 `image_artifact.py`、Rust 委派多记录结算 `settlement.rs` 均归位 L4 `runtime/`），零上行依赖 L2–L5。
- **L2 策略清零与协议无环**：
  - `storage/` 仅维护物理日志、事务提交与纯数据结构索引（含 O(本轮委派) 内存索引与无业务阈值的原始确认尝试样本槽）；输入 Token 校准阈值（`4096` / `2.5`）与路由/屏障策略严格归属 L4 `runtime/context/selection`；
  - `llm/` 强制内部单向序 **`projection -> {chat_completions, openai_responses, anthropic_messages} -> estimate`**，三协议之间零横向导入，适配器模块严禁反向重导出 `estimate`；Rust `llm/` 维持 `0` `unsafe`。
- **L3 零存储耦合**：`surface/` 不依赖 `storage/`，统一承载版本化不可变 `HostSurfaceSnapshot`、代次缓存 O(1) `modelDefaults()`、开放式 `bindingFallback` 与纯内存 `SkillLoader`（经 `SkillSurfaceSink` 回调解耦 L5）。
- **L5 强封装边界**：三语言公开 `Session` 句柄私有化底层存储（TS 私有 `journal`、Python 私有 `_journal` 且无公有 `journal`/`records`、Rust 封装于 `SessionCore`）；`AgentServer` / `Session` 对外目录视图（`profiles()`、`modelDefaults()` 等）返回深度冻结或深拷贝隔离副本，防止宿主原地突变污染活动快照。

## 1.4 内置运行时工具、原生运行事件与领域业务工具的隔离

SDK 将全部工具统一归属单一工具抽象，明确划分为 SDK 内置系统工具（`owner: 'system'`）与宿主注册领域工具（`owner: 'registered'`）：

### 1.4.1 内置运行时工具（`owner: 'system'`）

内置运行时工具按当前对话 `Profile` 能力开关与活跃分支拓扑同源自动装配（同时同源注入第 4a 层系统提示词），并遵循确定性四段出站排序（其中 Segment 2 固定顺序中的跨对话协作段为全部 **8 个正交内置协作工具**）。宿主在装配期或 `updateSurface` 注册与 `RESERVED_TOOL_NAMES` 冲突的同名工具一律报 `400 reserved-tool-name`（`conversation_*` 命名空间同时自动持续保留历史名 `conversation_close`）：

| 内置工具名 | 所属调度轨 | 自动装配条件 | 核心意图与职责 |
|---|---|---|---|
| `ask_user` | `SuspendWait` | `humanInteraction.allowAskUser === true` | 通过统一 `InteractionChannel` 向外部用户发起提问/选项确认并零槽位等待；超时默认返回超时提示给 LLM（[第 20 章](20-human-interaction-channel.md)） |
| `submit_turn_output` | `ExclusiveTerminal` | `Profile.completion.mode` 为 `'strict'` 或 `'collaborative'` | 独占批次提交符合 `outputSchema` 的结构化产出并触发宿主 `validate` 校验门 |
| `task_board` | `ImmediateControl` | 开启 `Profile.taskBoard` | 结构化维护当前对话的事务进度黑板（`rev` / `activeHeadline` / 五状态计数） |
| `conversation_spawn` | `ImmediateControl` | `canSpawn`（开启 `delegation` 且 `remainingDepth > 0 && maxOpenChildren > 0 && allowedProfiles` 非空） | 按允许子 `Profile` 派生受监督子对话（支持 `prompt?`、`model?`、`effort?`、`skills?`、`retention?`、`remainingDepth?`）；带 `prompt` 时单批原子开启首轮与 `delegation:<callRef>` |
| `conversation_configure` | `ImmediateControl` | `canConfigure`（单调粘性：`delegation.allowConfigure === true && (canSpawn || hasAnyDescendants)`） | 严格祖先对后代对话发起非唤醒安全边界绑定调整（`model?`/`effort?`，复用 `conversations.configure()` 语义，不开放 `maxOutputTokens`） |
| `conversation_cancel` | `ImmediateControl` | `canManageChildren`（单调粘性：`delegation != None && (canSpawn || hasAnyDescendants)`） | 严格祖先停止后代子树在途工作（不终结 `persistent` 对话，仅 `ephemeral` 按策略关闭） |
| `conversation_terminate` | `ImmediateControl` | `canManageChildren`（单调粘性，紧跟 `conversation_cancel`） | 严格祖先幂等收敛地不可逆终结当前分支后代子树进入 `lifecycle: 'closed'`，立即释放 `maxOpenChildren` 槽位（穿透已关闭中间节点） |
| `conversation_observe` | `ImmediateControl` / `SuspendWait` | `canComm`（`delegation != None && (allowCommunication || canManageChildren)`） | 即时查询目标对话快照（含 `model`、`effort?`、`lastTurnId?`、`acceptsSend`、`closedAt?`），或 `wait=true` 零采样挂起等待进展与外部信号唤醒 |
| `conversation_ask` | `ConcurrentPool` | `canComm` | 基于目标对话 `sideband` 发起只读快照问答，在被问端留痕原生 `role: "event"` `conversation_consulted` |
| `conversation_delegate` | `ImmediateControl` | `canComm`（Segment 2 紧邻 `conversation_send` 前） | 向既有非关闭/非暂停对话派发正式结果型任务（`1 delegation = 1 dedicated Turn`、`artifactRefs` 交接、计入 `CompletionGate` Step ② 与 `DependencyWaitGraph`） |
| `conversation_send` | `ImmediateControl` | `canComm` | 纯 fire-and-forget OTP `cast` 异步信箱投递（`targetId`/`content`/`autoWake?`/`artifactRefs?`），不创建委派等待边 |
| `background_task` | `ImmediateControl` / `SuspendWait` | 开启长驻后台任务或装配 `kind: 'service'` 常驻工具时按需挂载 | 查询、取消、解绑（`detach`）或显式等待（`wait`）后台任务；未知任务报 `404 background-task-not-found` |
| `read_artifact` | `ExclusiveSerial` | 启用附件续读（含接收交接 `artifactRefs` 的无领域工具受委派对话自动挂载） | 按 UTF-8 安全字节范围分页精读本对话或同树交接的大体积原始产物 |
| `recall_context` | `ExclusiveSerial` | 启用压缩历史精读召回 | 检索并精读当前分支上已被压缩折叠的历史闭合单元（发前执行窗口预算预检） |
| `search_tools` | `ImmediateControl` | 存在未准入延迟工具或 `toolPool.discovery === 'always'` | 搜索并按需准入延迟工具（`delivery: 'deferred'`），准入序由 Journal `commitSeq` 确定性推导 |
| `search_skills` / `load_skill` | `ImmediateControl` | `Profile.knowledge` 存在按需技能 | 在 Turn-Start 锁定的内存 `HostSurfaceSnapshot.skills` 中检索并加载 `SKILL.md` 正文（保 KV Cache） |

### 1.4.2 Schema v7 原生一等公民运行事件（`role: "event"`）

Schema v7 采用原生一等公民消息角色 **`role: "event"`**（不再使用合成助手/工具对），建立封闭的 **12 类规范运行时事件表（`RUNTIME_EVENT_KINDS`）**：
- **9 类可持久化事件（`PERSISTENT_RUNTIME_EVENT_KINDS`）**：`conversation_consulted`、`conversation_inbox_delivery`、`delegation_assigned`、`delegation_settled`、`route_handoff`、`tool_scheduling_results`、`strict_mode_nudge`、`task_board_settle_reminder`、`completion_settle_feedback`。
- **3 类瞬态专属事件（`TRANSIENT_RUNTIME_EVENT_KINDS`，仅出站投影、绝不落盘）**：`compacted_context_anchor`、`task_board_notice`、`tool_changes_notice`。

所有 `role: "event"` 均不挂载到出站 `tools[]` 可调声明表内，在 L2 共享 `llm/projection` 中统一以 `<runtime_event name="...">...</runtime_event>`（`compacted_context_anchor` 原文透传）投影为线层 `user` 块（详见 [第 7.3 节](07-models.md#73-解耦式-l2-llm-架构原生-role-event-四步线层投影与同源门控) 与 [第 12.1 节](12-agent-communication.md#121-为什么跨对话与运行时事件采用原生-role-event)）。

### 1.4.3 领域业务工具（`owner: 'registered'`）与中性工具池（`toolPool`）

1. **全局注册池与动态工具组**：宿主在 `AgentServerOptions` 注册核心工具（固定归属 `'default'` 组）及可选动态 `toolGroups`（声明 `kind`［默认 `'custom'`，MCP 为 `'mcp'`］、`delivery`［`'eager' | 'deferred'`］、可选 `usagePrompt`［仅在已激活/已准入时注入第 4b 层］与 `approvalPolicy`），支持通过 `server.updateSurface(patch)` 原子热更新。
2. **中性工具池边界（`toolPool`）与三层覆盖栈**：每个对话在 Schema v7 持久化其工具池配置 **`toolPool`**（`{ mode: 'locked', tools }` 缺省锁止，或 `{ mode: 'dynamic', allowedTools?, allowedGroups? }` 允许随 `HostSurface` 动态刷新）；委派派生时子对话 `toolPool` 基于父边界单调求交收敛（`locked` 父不可派生 `dynamic` 子，`reparent` 永不扩张工具池）。运行时结合三层覆盖栈（`memory > session > HostSurface`）与 `activeBinding.tools` 实时解析 6 态工具状态（`server.listTools` / `session.listTools`）。
3. **3 点执行前复检与远端 MCP 热换**：动态工具与 MCP 工具组在准入、审批恢复与实际派发前均执行原子复检（中途禁用或 Schema 变更立即拦截为 `tool-disabled` / `tool-changed`，不静默执行过期定义）。

## 1.5 职责边界：业务鉴权外置与对话间协作护栏

Solaris Agent 不在 SDK 内部内置业务身份鉴权（`Principal`）、三态授权回调或数据血缘撤权过滤；业务权限完全由宿主在调用 SDK 前或工具 `execute` 内部自行裁决。SDK 聚焦保障 **`Conversation` 之间的结构与协作不变量**：

1. **父子拓扑与开放槽位护栏**：校验根对话存活不变量（不可终结，拒 `409 cannot-close-root`）、`reparent` 不形成环路（`409 reparent-cycle`）且全子树不在关闭屏障内、委派深度不越过 `maxDepth` / `remainingDepth`（`409 max-depth-exceeded`）、父对话未关闭直接子对话数（含在途 `pendingSpawn` 预留）严格小于 `maxOpenChildren`（`409 max-open-children { parentId, limit }`）；
2. **严格后代管理与协作边界**：`conversation_cancel`、`conversation_terminate` 与 `conversation_configure` 在单写锁内原子核验严格后代关系（违者报 `403 not-descendant`）；`conversation_ask` / `conversation_delegate` / `conversation_send` 禁止自指（`400 self-target-forbidden`）并按状态校验 `409 target-closed` / `409 target-paused`；
3. **无环等待图护栏（`DependencyWaitGraph`）**：按固定锁序 `commitMutex -> waitGraph` 统一维护 `explicit` 边（`observe(wait=true)` / `ask`）与 `activeDelegation` 镜像边（绝不以隐式 `parent -> activeChild` 误报死锁），拦截自环与多方传递环并统一报 `409 deadlock-detected`；
4. **单对话能力与协议闭合护栏**：严格维持 `toolPool`、单调 `allowAskUser` 上限、`activeBinding` 与工具配对闭合完整性。

## 1.6 工具执行门与对接统一通道的审批挂起门

模型输出的每一个领域工具调用在触发宿主 `execute()` 函数前，依次经过四步确定性执行门校验：

```mermaid
flowchart LR
    Step1["1. 参数解析、3点工具池/覆盖复检与大参数外置\n(> 64 KiB call.rawArguments 外置 artifacts/)"] --> Step2["2. 轮次状态与单轮配额核验"]
    Step2 --> Step3{"3. 人工审批策略判定\n(allow / deny / require_approval)"}
    Step3 -- "require_approval" --> Hold["向 InteractionChannel 投递 tool_approval 单\n立即释放 ConcurrentPool 槽位并 await\n(绑定有限 approvalTimeoutMs)"]
    Hold -- "resolve({approved:true}) + 复检通过" --> Step4["4. 落盘 dispatchStarted: true\n调用宿主 execute()"]
    Step3 -- "allow" --> Step4
    Hold -- "驳回 或 超时未审批" --> Fail["安全默认拒绝：跳过 execute()\n生成 isError:true 回执返回 LLM"]
    Step3 -- "deny" --> Fail
```

1. **工具范围 3 点复检与大参数完整保真**：核验工具处于当前有效工具池且未被会话/服务覆盖禁用、JSON Schema 严格合法；`call:<ref>.rawArguments` 超过 `64 KiB`（按外置 JSON 序列化字节判定）原子写入 `artifacts/<sha256>`，同时消息历史 `conv:<cid>:msg:<idx>.toolCalls[].arguments` 对单调用提供最高 `256 KiB` 原样保真（超限或单批物理预算不足时退化为严格 `<= 8 KiB` 的确定性合法 JSON 摘要，绝不半截切坏 JSON）。
2. **轮次资格与单轮配额核验**：核对所属对话未处于取消/终结路径、未超出单轮工具调用上限 `maxTurnToolCalls`。
3. **对接统一 `InteractionChannel` 的权限审批门（详见 [第 20.3.3 节](20-human-interaction-channel.md#2033-内置机制二tool_approval-释放并发槽位审批门)）**：
   - 命中 `approvalPolicy` 时向 `session.interactions` 写入 `kind: 'tool_approval'` 待决单（尚未写 `dispatchStarted`，崩溃完全安全），立即释放 `ConcurrentPool` 槽位并异步等待；
   - 获批后复检工具仍可用且指纹未变再推进至第 4 步；驳回或到达 `approvalTimeoutMs` 超时时安全默认拒绝（Fail-Closed），跳过 `execute()` 并返回错误回执给 LLM。
4. **派发前持久留痕与保守崩溃收敛（零自动重派）**：调用外部 `execute()` 前必须先持久化 `dispatchStarted: true`。崩溃后调用 `recover()` **绝不自动重派外部工具**：未跨过派发线性化点（`!dispatchStarted`）收敛为 `status: 'not-executed'`；已派发幂等调用（`replay === 'safe'`）收敛为 `status: 'failed', error.code: 'interrupted-by-crash'`；已派发非幂等调用（`replay === 'unsafe'`）统一收敛为 `status: 'failed', error.code: 'interrupted-unknown', effectUncertain: true`（活态 `cancel`/`terminate` 排空超时未归的非幂等调用统一落盘 `error.code: 'result-unknown', effectUncertain: true`）。

## 1.7 工具原始证据与 10% 上下文自适应有界模型投影分离

1. **按当前模型上下文比例自适应兜底（`resolveToolOutputLimit`）**：工具输出、`read_artifact`、`load_skill` 与 `recall_context` 不再锁死固定 `8 KiB`，而是依据当前生效模型 `contextTokens` 的 **`10%`** 占比确定性计算单调用有界投影上限（`floor(contextTokens * 0.10 * 4.0)`，默认兜底 `64 KiB`、硬上限 `256 KiB`、并行批次总上限 `<= 384 KiB`，支持通过 `Profile.context.{toolOutputContextRatio, maxToolOutputBytes}` 软调优），防止普通代码文件被过早截断，同时守住单批上下文与 `1 MiB` 日志物理红线。
2. **全量证据不可变附件化**：原始输出超出当前自适应上限时，完整原子写入 `artifacts/<sha256>`，调用记录保存 `{ artifactRef, bytes }` 并在有界模型回执中附带 `p1.<sha256>` / `<sha256>` 引用供模型按需调用 `read_artifact({ artifactRef, offset, limit })` 分页精读或经 `conversation_send`/`conversation_delegate` 在同树内多跳转发。
3. **单批原子闭合**：原始证据引用、有界模型投影与工具状态更新在同一 JSONL 提交行原子落盘。
