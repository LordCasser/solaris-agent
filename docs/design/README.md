# Solaris Agent 运行时架构总纲

> **架构状态与基线说明**：本文档集定义 Solaris Agent **分层对话中心型运行时架构（Layered Conversation-Centric Agent Runtime）**，作为 TypeScript、Rust、Python 三套原生 SDK 的统一设计依据。当前仓库代码树已交付 **`v1.0.0`**（稳定主版本，Schema v7 + 冻结公开 API + 严格 6 层无环 DAG），覆盖 `SESSION_SCHEMA_VERSION = 7`、原生 `role: "event"` 12 类运行事件、与监督树解耦的委派专属轮（`conversation_delegate` + `delegation:<callRef>` + 8 个内置协作工具）、四动词正交生命周期（`close` / `cancel` / `terminate` / `deleteSession`）、`postToInbox`、前台缺省 `resume(id?)` + 单锁原子 `resumeAll()`、`maxOpenChildren`、宿主结构化 `configure()` 回执、实时 `server.modelDefaults()` 与开放式 `bindingFallback`、协议感知 L2 `llm/estimate`、L2/L4 输入校准策略分离、`usage-statistics@1.0.0` 以及全三语言 0 向上依赖 / 0 SCC 的 6 层 DAG。跨语言共同合同登记于根 [OpenSpec](../../openspec/README.md)，各阶段验收证据登记于 [实现矩阵](../implementation-matrix.md)，矢量架构图见 [docs/diagrams/](../diagrams/README.md)。

Solaris Agent 是嵌入在自有服务进程内的多智能体运行时 SDK，提供 TypeScript、Rust、Python 三语言原生实现。架构遵循**“运行时原语与业务策略解耦”**的核心原则：
- **不固化业务流程通道**：取消早期 `generation`、`workflow`、`interactive`、`loop` 四类预置通道封装，围绕统一的**对话实体（`Conversation`）**构建自顶向下自洽的分层体系；多阶段确定性编排、外部业务时钟触发与具体通知媒介交由宿主编排层自由组合。
- **不越位承担业务层鉴权与传输绑定**：业务身份认证、数据权限控制以及外部通知协议（HTTP、IM、工单、MQ）均由宿主业务方自行掌控；SDK 核心聚焦维护 **`Conversation` 之间的拓扑、委派与协作合理性**，并提供传输无关的**统一 HITL 交互通道（`InteractionChannel`）**与防永久阻塞超时回退原语。

## 1. 六大核心架构原则

整个 Solaris Agent 运行时的模块边界、状态转移与数据流严格建立在以下六条自洽原则之上：

1. **统一对话实体、四动词正交生命周期与动态焦点路由（Unified Conversation Entity）**
   `Session` 是承载持久化日志与多对话协作的隔离工作区；`Conversation` 是会话内唯一的有状态推理与执行载体。默认根对话（持久化于 `session:meta.rootConversationId`，缺省 `'main'`，受根存活不变量保护不可终结）、模型委派派生的子对话（`conversation_spawn`）与宿主直接创建的专项对话拥有完全同构的执行引擎、上下文管理器与持久化结构。公开生命周期严格收敛为四个正交动词：**`close()`**（仅可逆释放进程资源句柄：`AgentServer`、`Session`、`SessionInspector`、`SkillLoader`、`VolumeLock`）、**`cancel()`**（仅停止在途工作与排队项，不终结 `persistent` 对话）、**`terminate()`**（当前分支不可逆终结非根子树进入 `lifecycle: 'closed'`，立即释放父级 `maxOpenChildren` 槽位）与 **`deleteSession()`**（物理删除静止会话）。
2. **以声明式角色画像（`Profile`）与轮次交付策略（`CompletionPolicy`）替代固化通道**
   每个 `Conversation` 绑定一份声明式 `Profile`，描述其角色指令、可用模型范围与绑定回落基线（`server.modelDefaults()` / `AgentServerOptions.bindingFallback`）、中性工具池边界（`toolPool`: `locked` | `dynamic`）、纯声明式技能选择器（`knowledge`）、是否允许向用户发起询问（`allowAskUser`）、派生深度与直接开放子槽位上限（`maxOpenChildren`）、异步工具并发与互斥策略、上下文压缩配置及轮次交付策略（`open` | `strict` | `collaborative` + 全模式 `onBeforeSettle` / `settlePresets`）。
3. **推理与工具双平面并发及步前唯一汇合漏斗（`BoundaryCommit`）**
   每个 `Conversation` 内部由独占模型采样权的**前台异步推理循环（`ReActLoop`）**与跨步持续运行的**后台五轨工具调度器（`ToolScheduler`）**协同工作。外部干预统一抽象为 $\text{Directive} = \text{Control}(\text{followUp} \mid \text{steer} \mid \text{interrupt} \mid \text{cancel}) \times \text{BehaviorSet}$；对话句柄 `ConversationHandle` 在三语言统一暴露 5 个提交/控制动词（`submit` / `steer` / `interrupt` / `directive` / `cancel`）及独立配置原语 `configure()`（返回结构化回执 `{ conversation, applied, model, effort?, maxOutputTokens? }`）。活跃轮次遵循 `interrupt > steer > followUp` 抢占序，空闲态（`idle`）的联合预检、配置折叠与排空统一严格遵循持久化 FIFO 顺序。一切对 `activeBinding`、收件箱消费、`stagedEvents` 物化及对话历史的实质更新，均且仅在发起下一次采样前的唯一同步边界 `BoundaryCommit` 单批原子落盘。
4. **对话级旁路采样原语（`conversation.sideband`）与受控事务回调**
   跨对话只读咨询（`conversation_ask`）、后台异步上下文压缩、步前阻塞兜底压缩、非侵入进度探针（`probe`）及宿主自定义旁路分析，统一构建在对话实例原语 `conversation.sideband(options)` 之上。该原语在最新闭合上下文单元边界无锁捕获只读快照（`captureSnapshot`），支持 `toolsMode: 'inherit'`（保留锁定 `tools` Schema 并设 `tool_choice: 'none'` 复用远端 Prefix KV Cache）与 `'disabled'`（省 Token 折叠工具历史），先原子提交 `request.result` 与 `attempt(succeeded)`，再于锁外执行 `onComplete(output, commit)` 并通过 `SidebandCommit.recordEvent` / `commitCompactionView` / `setConversationMeta` 安全写回。
5. **统一 HITL 交互通道（`InteractionChannel`）、原生 `role: "event"` 与解耦委派专属轮**
   - **对人交互统一走非破坏性 `InteractionChannel`**：`ask_user` 询问工具与领域工具 `tool_approval` 权限审批统一写入持久化待回复队列（`interaction:<id>`）并零业务槽位 `await` 结果；推拉读取均不销毁消息，并强制绑定有限超时与默认回退（`ask_user` 超时返回用户未回复提示，`tool_approval` 默认安全拒绝），既防丢单又杜绝永久阻塞。
   - **原生 `role: "event"` 运行事件（Schema v7）**：`role: 'user'` 严格且唯一承载真实外部宿主输入（及 `conversation_spawn(prompt)` 子对话首轮任务）；全部运行时内部事件统一采用封闭 12 类规范事件表（`RUNTIME_EVENT_KINDS`：9 类持久化白名单 + 3 类瞬态专属），通过 `stagedEvents`（强制维护 `lifecycle === 'idle' => stagedEvents.length === 0`）与共享 L2 `llm/projection` 四步线层投影，彻底取代早期合成工具对编码。
   - **监督树与委派等待彻底解耦**：`parentId` 仅负责树拓扑管理权（`cancel` / `terminate` / `configure`）、`maxOpenChildren` 槽位与 `maxDepth`；正式结果型委派由带 `prompt` 的 `conversation_spawn` 与第 8 内置工具 `conversation_delegate` 承载（`1 delegation = 1 dedicated Turn`），通过持久化 `delegation:<callRef>` 与按 `(delegatorCid, delegatorTurnId)` 索引化的 `CompletionGate` Step ② 完成按子 Turn 终态结案、POSIX `WUNTRACED`/`SIGTTIN` 暂停感知、QNX 迟到隔离与 OTP `DOWN` 收口；纯异步信箱由 `conversation_send` 与宿主 `postToInbox()` 承载。
6. **单写事件日志权威、6 层严格无环 DAG 与容错恢复（`SessionJournal` & Strict 6-Layer DAG）**
   单个 `Session` 内所有状态演进通过单写串行队列向 `journal.jsonl`（Schema v7）追加原子变更集（大子树终结通过持久 `subtree-close:<targetId>` 意图屏障按 `<= 512 KiB` 可恢复分批落盘），崩溃后通过显式两阶段 `recover()` 确定性收敛。三语言源码树统一采用严格单向 **6 层无环 DAG（`L0 → L1 → L2 → L3 → L4 → L5`，0 向上依赖、0 SCC）**，内部存储 `Journal` 私有封装、目录视图不可变隔离，零轮询 `whenIdle()` 精确覆盖目标范围全部主循环、压缩器、内存关闭屏障与按 `cid` 追踪的在途 `sideband`/`probe`。

## 2. 严格 6 层无环 DAG 与子系统边界

![Solaris Agent 6 层严格无环源码依赖 DAG](../diagrams/source-dag.svg)

Solaris Agent 在 TypeScript、Python、Rust 三套原生实现中统一遵循以下 **6 层严格单向无环架构（`0` 向上依赖、`0` SCC）**，上层仅可依赖同层偏序前驱与下层公开边界：

```mermaid
flowchart TB
    L0["L0 · 基础契约与纯工具 (errors, util)\nServiceError / ModelError · 统一错误码与无散文诊断 · 规范 JSON · 时钟 · 异步辅助"]
    L1["L1 · 声明模型与持久记录 (definitions, records)\nProfile / Provider / Tool / Skill 声明 · 8 协作工具常量 · Schema v7 键空间 · 12 类 role:event · delegation:* · Timeline"]
    L2["L2 · 物理存储与模型线协议 (storage, llm)\nJournal(v7) / 双粒度锁 / 衍生索引(TS v7, Py&Rust v9) / fork · 无策略原始索引\n解耦式 sse / usage / projection / wire / 三内置协议 · 协议感知 llm/estimate (零反向导入)"]
    L3["L3 · 不可变宿主表面与工具池 (surface)\n版本化 HostSurfaceSnapshot · 实时 O(1) modelDefaults() · 开放式 bindingFallback · SkillLoader · ToolPool · implementationHash v7"]
    L4["L4 · 统一执行内核 (runtime)\nprompts / tools (含 MCP/媒体 I/O) → taskboard / interaction / scheduler(5轨) → context(含 L4 校准策略) → modelRetry → sideband → collaboration(8工具+WaitGraph+settlement) → execution(11相位 ReActLoop+CompletionGate+recovery)"]
    L5["L5 · 只读观测、会话门面与服务宿主 (observation, session, server)\nobservation(branches/turns/messagesPage/toolFacts/artifactSource/readArtifact/usage@1.0.0/18事件 WatchStream)\n→ session(私有 _journal · 5动词 Handle · terminate · configure · postToInbox · resume/resumeAll · 零轮询 whenIdle · SessionInspector)\n→ server(AgentServer · 不可变隔离 profiles() · modelDefaults() · bindingFallback · updateSurface · forkSession)"]

    L5 --> L4 --> L3 --> L2 --> L1 --> L0
```

### 核心子系统职责与跨模块交互契约表

| 核心子系统 | 架构层与专题章节 | 独占维护的状态与结构 | 输入接口 / 触发信号 | 输出效应与下游协作 |
|---|---|---|---|---|
| **工具双层目录与执行门** | L1/L3/L4 · [第 1 章](runtime/01-system.md) | 统一工具分类目录（`owner: 'system' \| 'registered'`、`kind`、`group`、`delivery`）、8 个内置协作工具、版本化 `HostSurfaceSnapshot` | 来自 `ToolScheduler` 的调用准入与 3 点执行前复检 | 核验参数 Schema、中性 `toolPool`（`locked`/`dynamic`）与三层覆盖栈边界；需审批时交由 `InteractionChannel` 挂起；按 10% 上下文自适应兜底拆分原始证据附件与有界模型投影 |
| **`AgentServer` / `Session` 与 `Profile`** | L3/L5 · [第 2 章](service/02-api.md)、[第 3 章](service/03-channels.md) | 不可变 `HostSurfaceSnapshot`、隔离副本 `profiles()`、`modelDefaults()`、`bindingFallback`、`Profile` 与 `CompletionPolicy` | 宿主管理会话、对话注册表、`directive` / `configure` / `postToInbox` / `resume` / `resumeAll` / `terminate`、`interactions`、`sideband`、`watch` | 路由 `conversationId`；执行四动词生命周期与单锁原子恢复；按 `allowAskUser` 同源控制 `ask_user`；在 `CompletionGate` 执行 `validate` 与 `onBeforeSettle` |
| **`SessionJournal` & `Timeline`** | L1/L2 · [第 4 章](runtime/04-storage.md)、[第 16 章](runtime/16-timeline-branches.md) | Schema v7 `journal.jsonl`、正交记录键空间（含 `role: "event"`、`delegation:<callRef>`、`subtree-close:<targetId>`、`interaction:<id>`）、`artifacts/`、分支头、安全点与可丢弃衍生索引 | 各模块暂存的 `Change[]` 变更集、`<= 512 KiB` 分块关闭批、静止态 `rewind`、`forkSession` 与显式 `recover()` | 私有 `_journal` 受控单行原子写入；L2 零策略原始索引支撑 L4 校准与 O(本轮委派) 查询；落盘后刷新视图并推送 `watch` 与 `InteractionChannel` 事件 |
| **`ConversationRegistry`（对话注册表）** | L4/L5 · [第 5 章](runtime/05-conversations.md) | `conversation:<cid>` 控制记录（含 `stagedEvents`）、父子监督拓扑、`foregroundConversationId`、`maxOpenChildren` 开放槽位与 `closingConversations` 内存屏障 | 宿主 `conversations.create/configure/terminate/reparent`、`setForeground`，或内置工具 `conversation_spawn/configure/cancel/terminate` | 维护根存活不变量、`persistent` 跨轮 `idle` 待命与 `maxOpenChildren` 实时占槽/终结释放；校验四项 `reparent` 预检与严格后代管理边界 |
| **`SidebandRunner` & 跨对话协同器** | L4 · [第 10 章](runtime/10-convenience.md)、[第 12 章](runtime/12-agent-communication.md) | 在途 `SidebandRun`（按 `cid` 计入 `whenIdle()`）、`stagedEvents`、`conv:<cid>:inbox:*`、`delegation:<callRef>` 与固定锁序 `commitMutex -> waitGraph` 的 `DependencyWaitGraph` | `conversation.sideband`、`probe`、8 个内置协作工具（含 `conversation_delegate`）、宿主 `postToInbox` 及外部控制信号 | 无锁捕获闭合快照发起隔离采样；先写 `attempt` 后锁外调 `onComplete` 并经 `SidebandCommit.recordEvent` 物化或暂存原生事件；驱动 `1 delegation = 1 dedicated Turn`、四源唤醒与 `explicit ∪ activeDelegation` 死锁检测 |
| **`InteractionChannel`（统一 HITL 通道）** | L4/L5 · [第 20 章](runtime/20-human-interaction-channel.md) | 持久化待决交互队列 `interaction:<id>`、`expiresAt` 超时定时器与宿主订阅者 | 内置工具 `ask_user`、执行门 `tool_approval`、宿主 `listPending` / `subscribe` / `resolve` | 非破坏性待回复队列与幂等 `resolve`；触发 `stateChange` 支撑传递 `SIGTTIN` 时钟冻结；超时自动确定性回退 |
| **`ContextManager` & L2 `llm/`** | L2/L4 · [第 7 章](runtime/07-models.md)、[第 8 章](runtime/08-context-budget.md)、[第 15 章](runtime/15-context.md)、[第 17 章](runtime/17-model-identity-and-usage.md) | 闭合 `ContextUnit`（含原子 `event` 单元）、`CompactionView`、L4 校准策略、L2 协议感知 `llm/estimate`、共享 `llm/projection` 与 `usage-statistics@1.0.0` | `BoundaryCommit` 组装请求、软/硬水位与上游溢出压缩、手动 `compact()`、`usage()` 查询 | 确定性八层装配与四段工具序；三内置协议原生投影 `role: "event"` 并实施同源 `(model, modelBindingHash)` 门控；OpenAI `strict: true` 压缩与最长前缀拟合 `[u_1..u_k]`；`confirmedSessionTokensLowerBound` 配额下界核算 |
| **`ReActLoop` & `ToolScheduler`** | L4 · [第 11 章](runtime/11-execution-boundaries.md)、[第 18 章](runtime/18-async-tool-scheduling.md)、[第 19 章](runtime/19-async-react-and-directive-state-machine.md) | 11 阶段推理状态机、`activeBinding`、五轨工具队列、`deferredResults`、O(本轮委派) `CompletionGate` Step ②、三层配额与 `modelRetry` | 经预检的 `Directive`、模型流式事件、工具/委派/HITL 结算回调、跨对话唤醒信号 | 驱动推理与工具并发重叠；在 `BoundaryCommit` 按序物化收件箱、`stagedEvents` 与 `delegation_settled`；在 `CompletionGate` 落实 4 级委派优先级 + `WUNTRACED`/`SIGTTIN`/QNX/OTP `DOWN` 与全模式结算策略 |

## 3. 典型端到端协作与数据流推演

### 3.1 对话派生、正式委派专属轮与四动词生命周期

1. **会话与根对话初始化**：宿主调用 `createSession` 指定持久化根 `Profile`（拒绝 `ephemeral` 根），运行时在 `ConversationRegistry` 登记 `session:meta.rootConversationId`（默认 `'main'`，`lifecycle: 'idle'`）并将 `foregroundConversationId` 指向根对话。
2. **启动轮次与单批原子派生**：宿主调用 `conv.submit('...')`（或 `session.directive({ control: 'followUp', ... })`），根对话进入 `BoundaryCommit` 开启 Turn 1 并归零单轮预算。推理中调用 `conversation_spawn({ profileId: 'db-expert', conversationId: 'c_db', prompt: '...' })`：运行时核验未关闭直接子对话数（含预留）`< maxOpenChildren` 与深度 `< maxDepth`，在**单次原子提交批次**内同步落盘 `conversation:c_db`（`lifecycle: 'active'`）、首轮 `msg:0`、`turn:<t1>` 与正式委派 `delegation:<callRef>`，并向 `DependencyWaitGraph` 登记 `activeDelegation` 边。
3. **按子 Turn 终态结案与无阻塞跨轮复用**：`c_db` 通过 `submit_turn_output` 与宿主 `validate` 后完成首轮 `t1` 并退回 `idle`（上下文与 Prefix KV Cache 完整保留，仍占 `maxOpenChildren` 槽位）；同批原子结算 `delegation:<callRef>` 并通过原生 `role: "event"`（`event: "delegation_settled"`）交付给根对话 Turn 1。后续轮次中，根对话若需再次向长驻 `c_db` 委派结果型子任务，调用 **`conversation_delegate`**（为 `c_db` 开启独立专属 Turn 2 并受 `CompletionGate` Step ② 等待）；若仅投递补充线索且不阻塞本轮，调用 **`conversation_send`**（纯 OTP `cast` 异步信箱）；若任务完毕需释放 `maxOpenChildren` 槽位，调用 **`conversation_terminate`**（或宿主 `c_db.terminate()`）不可逆终结当前分支上的 `c_db` 子树（而 `c_db.cancel()` 仅停工不终结）。

### 3.2 `InteractionChannel` 人机询问/审批与 `conversation.sideband` 协同

1. **统一 HITL 交互与传递时钟冻结**：开启 `allowAskUser: true` 的对话调用 `ask_user`，或领域工具命中 `approvalPolicy` 触发 `tool_approval` 时，统一向 `session.interactions` 写入带 `expiresAt` 的非破坏性待回复记录并零业务槽位挂起。若受委派子对话全部处于 HITL 等待态，委派方自动按 POSIX `SIGTTIN` 冻结 `turnDurationMs` 计时时钟；到期未回复时自动确定性降级（`ask_user` 返回超时提示，`tool_approval` 安全拒绝失败），杜绝永久卡死。
2. **原生事件旁路咨询与无锁异步压缩**：跨对话 `conversation_ask` 与 `ContextManager` 区间压缩统一构建在 `conversation.sideband` 之上：无锁捕获最新闭合单元快照、按 `toolsMode: 'inherit'` 保留锁定 `tools` 声明并设 `tool_choice: 'none'` 复用前缀缓存，先提交 `attempt(succeeded)` 再在锁外通过 `SidebandCommit.recordEvent` 写入或暂存（`stagedEvents`）原生 `role: "event"` `conversation_consulted` 记录，或通过 `commitCompactionView` 落盘 `CompactionView` 并无锁拼接并发尾部消息。

## 4. 专题章节导航目录

全书按自顶向下层次编排，保留稳定章节编号供跨语言实现与 OpenSpec 契约引用：

| 架构层次 | 章节编号与路径 | 核心规范内容 |
|---|---|---|
| **总纲与服务接口层** | [参考交付层](delivery-reference.md) | 进程内原生 SDK 接口与外部 HTTP/SSE 网关的职责边界、路由映射、18 类 Watch 事件与统一错误码约定 |
| | [1. 系统边界、6 层 DAG、工具分层与护栏](runtime/01-system.md) | 双粒度锁部署前提、严格 6 层无环 DAG（L0→L5）、8 个内置协作工具与 12 类原生事件、中性 `toolPool`、执行门与 10% 自适应输出兜底 |
| | [2. 会话服务接口（SDK API）](service/02-api.md) | Pre-1.0 冻结公开契约：四动词生命周期、`ConversationHandle` 5 动词、`configure` 结构化回执、`postToInbox`、`resume(id?)`/`resumeAll()`、`modelDefaults()`、`interactions`、`sideband`、`whenIdle()` 与 18 事件 `watch` |
| | [3. Profile 角色契约与宿主编排](service/03-channels.md) | 取消固化通道的演进背景、`Profile` 全结构（`toolPool`、`knowledge`、`delegation.{maxOpenChildren, allowConfigure, inheritSkills}`、`limits.modelRetry`、`context.compaction`）、`CompletionPolicy` 与宿主编排范式 |
| **存储、对话拓扑与交互层** | [4. Session 存储与统一记录键空间](runtime/04-storage.md) | Schema v7 `journal.jsonl`、正交记录键空间（`role: "event"`、`delegation:<callRef>`、`subtree-close:<targetId>`、`interaction:<id>`）、`<= 512 KiB` 分块关闭、私有 `_journal` 封装、衍生索引（TS v7 / Py & Rust v9）、`forkSession` 与两阶段显式 `recover()` |
| | [5. 对话注册表、生命周期与拓扑迁移](runtime/05-conversations.md) | `ConversationRecord`（含 `stagedEvents`）、根存活不变量、`persistent`/`ephemeral` 存续、四动词边界、`maxOpenChildren` 开放槽位、`maxDepth`、四项 `reparent` 原子预检与监督树/委派等待解耦 |
| | [10. Sideband 对话级旁路采样原语](runtime/10-convenience.md) | `conversation.sideband` 三阶段协议（闭合快照 + `stagedEvents` 叠加、双模式 `toolsMode`、先提交 `attempt` 后锁外 `SidebandCommit.recordEvent`）及四大内置机制配方 |
| | [12. 跨对话协同、原生运行事件与等待图](runtime/12-agent-communication.md) | Schema v7 封闭 12 类 `role: "event"` 规范、8 个内置协作工具、`conversation_delegate` 专属轮（`1 delegation = 1 dedicated Turn` + `WUNTRACED`/`SIGTTIN`/QNX/OTP `DOWN`）、四态 `conversation_send`、宿主 `postToInbox()`、全源唤醒 `observe` 与固定锁序 `DependencyWaitGraph` |
| | [20. 统一 HITL 交互通道与内置人机工具](runtime/20-human-interaction-channel.md) | 传输无关持久化非破坏性队列 `InteractionChannel`（幂等 `resolve` 与 `409 interaction-already-settled`）、按对话开关装配 `ask_user`、`tool_approval` 释放槽位审批、`SIGTTIN` 联动与默认超时回退 |
| **模型接入与上下文管理层** | [7. 模型接入、实时默认回落与协议投影](runtime/07-models.md) | `providerId/modelId` 与单逻辑 Provider 多协议模型级覆写、`server.modelDefaults()` 与开放式 `bindingFallback`、解耦式 L2 `llm/` 与四步 `llm/projection` 原生事件线投影、同源 `(model, modelBindingHash)` 门控、协议感知 `llm/estimate` 与 `modelRetry` |
| | [8. ContextManager 与选择性区间压缩](runtime/08-context-budget.md) | 协议感知窗口预算与 L2/L4 分离 O(1) 确认校准、闭合 `ContextUnit`（含原子 `event` 单元）、OpenAI `strict: true` `CompactionPlanSchema`、最长可容纳前缀拟合 `[u_1..u_k]`、解耦压缩预算/`effort` 与无锁尾部拼接 |
| | [15. 上下文八层组装与双层工具提示词](runtime/15-context.md) | 八层确定性组装顺序、四段工具序（Segment 2 八协作工具）、第 4a/4b 层双层工具提示词同源注入、实时内存 `SkillLoader` 与两阶段渐进披露、`recall_context` 窗口预算预检与实时/冻结预算自省 |
| | [17. 模型身份与五维用量统计](runtime/17-model-identity-and-usage.md) | `usage-statistics@1.0.0` 三语言齐平：五维无重叠 Token 与 7 字段 `cache`、`finalFields` 逐字段确认、`incompleteAttempts`、`503 usage-overflow` 与 `confirmedSessionTokensLowerBound` |
| **异步调度、配额与时间线层** | [11. 执行边界、分层配额与活性看门狗](runtime/11-execution-boundaries.md) | 执行标识体系、`Sampler` 短锁契约、单轮软预算（含 `SIGTTIN` 冻表）+ 单步/HITL 看门狗 + `modelRetry` + `maxSessionTokens` 确认下界与 `resume(id?)`/`resumeAll()` 门控 |
| | [16. Timeline 树状分支与原子 Rewind](runtime/16-timeline-branches.md) | 不可变前驱链、全会话多对话静止安全点判定（含 `stagedEvents`/活跃 `delegation:*`/`subtree-close:*`）、空闲态原子 `rewind` 与 `409 implementation-incompatible` 门禁及 `CompactionView` 分支继承 |
| | [18. 多轨异步工具调度与差量通知](runtime/18-async-tool-scheduling.md) | 四阶段解耦、单一自动重叠异步调度（业务工具零 Schema 注入 + 3 点执行前复检 + 按需 `background_task`）、原生 `tool_scheduling_results` 事件、零变动零注入协议与自适应聚拢窗 |
| | [19. 异步 ReAct 状态机与正交指令事务](runtime/19-async-react-and-directive-state-machine.md) | 前后台双平面 6 信号协调、五轨 `ToolScheduler`、`Control × BehaviorSet` 三段式正交事务引擎（`idle` 严格 FIFO vs `active` 抢占序）、11 阶段状态机、O(本轮委派) `CompletionGate` Step ② 与 18 事件有界 `WatchStream` |
| **质量验收与外围扩展** | [6. 跨语言实现验收规范](validation/06-validation.md) | 3 项 Pre-1.0 冻结消费端黄金验收、全子系统对抗性故障矩阵、`SIGKILL` 恢复验证、6 层 DAG 门禁与源码外打包消费验证 |
| | [9. 反馈驱动改进（候选扩展）](service/09-feedback.md) / [13. Report 统计](service/13-reports.md) / [14. 执行观测](service/14-observability.md) | 负面反馈事后分析机制、跨会话统计报表与实时/事后只读可观测性边界（含无锁 `SessionInspector`） |
| | [待排期特性](validation/deferred-features.md) / [异步调度实验（历史档案）](validation/typescript-async-tool-scheduling-experiment.md) / [后台工具实验（历史档案）](validation/typescript-background-tools-experiment.md) / [参考附录](references/appendix-references.md) / [审查记录](references/review-history.md) | 暂缓排期边界（含延期至未来 Schema v8 的 `modelBindingHash` 线层身份与能力分离）、历史实验报告、外部参考核实依据与架构评审档案 |
