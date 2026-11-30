# Solaris Agent 运行时架构总纲

> **架构状态与基线说明**：本文档集定义 Solaris Agent **分层对话中心型运行时架构（Layered Conversation-Centric Agent Runtime）**规范，作为 TypeScript、Rust、Python 三套原生 SDK 的统一架构权威。当前仓库代码树已全面交付至 `v0.8.0` 基线（含 Layers 1–5 统一运行时、三模型协议/多模态/WatchStream、通用 `CompletionGate`/`TaskBoard`/`forkSession`、声明式 `storage` 布局与 `lockScope: 'session'` 双粒度排他锁，以及动态 `HostSurface` 热更新 `updateSurface`、中性 `toolPool`、统一工具分类、三层会话覆盖栈、保 KV Cache 的 Layer 7 `<tool_changes>` 与双模式 `sideband.toolsMode`），跨语言共同合同登记于根 [OpenSpec](../../openspec/README.md)，各阶段验收证据登记于 [实现矩阵](../implementation-matrix.md)。

Solaris Agent 是嵌入在自有服务进程内的多智能体运行时 SDK，提供 TypeScript、Rust、Python 三语言原生实现。架构遵循**“运行时原语与业务策略解耦”**的核心原则：
- **不固化业务流程通道**：取消旧版 `generation`、`workflow`、`interactive`、`loop` 四类预置通道封装，围绕统一的**对话实体（`Conversation`）**构建自顶向下自洽的分层体系；多阶段确定性编排、外部业务时钟触发与具体通知媒介交由宿主编排层自由组合。
- **不越位承担业务层鉴权与传输绑定**：业务身份认证、数据权限控制以及外部通知协议（HTTP、IM、工单、MQ）均由宿主业务方自行掌控；SDK 核心仅聚焦维护 **`Conversation` 之间的拓扑与协作合理性**，并提供传输无关的**统一 HITL 交互通道（`InteractionChannel`）**与防永久阻塞超时回退原语。

## 1. 六大核心架构原则

整个 Solaris Agent 运行时的模块边界、状态转移与数据流严格建立在以下六条自洽原则之上：

1. **统一对话实体与动态焦点路由（Unified Conversation Entity）**
   `Session` 是承载持久化日志与多对话协作的隔离工作区；`Conversation` 是会话内唯一的有状态推理与执行载体。默认主对话 `'main'`、模型委派派生的子对话（`conversation_spawn`）与宿主直接创建的专项对话拥有完全同构的执行引擎、上下文管理器与持久化结构。`Session` 维护可动态切换的前台焦点标识（`foregroundConversationId`），同时允许宿主绕过焦点直接按任意 `conversationId` 投递控制指令、发起旁路采样或迁移父子归属关系（`reparent`）。
2. **以声明式角色画像（`Profile`）与轮次交付策略（`CompletionPolicy`）替代固化通道**
   每个 `Conversation` 在创建时绑定一份声明式 `Profile`，描述其角色指令、可用模型范围、领域工具白名单、是否允许向用户发起询问（`allowAskUser`）、派生深度与并发槽位上限、异步工具并发与互斥策略及轮次交付策略。轮次如何闭合由 `CompletionPolicy` 的三种模式唯一决定：`open`（自然对话回复结项）、`strict`（强制通过 `submit_turn_output` 提交结构化结果并通过宿主 `validate` 确定性校验）、`collaborative`（兼具多轮自然对话交互与最终结构化契约交付）。校验未通过时直接在当前对话内回传错误工具回执驱动模型原位修正，完整保留上下文与远端前缀缓存。
3. **推理与工具双平面并发及步前唯一汇合漏斗（`BoundaryCommit`）**
   每个 `Conversation` 内部由独占模型采样权的**前台异步推理循环（`ReActLoop`）**与跨步持续运行的**后台多轨工具调度器（`ToolScheduler`）**协同工作。外部干预统一抽象为 $\text{Directive} = \text{Control}(\text{followUp} \mid \text{steer} \mid \text{interrupt} \mid \text{cancel}) \times \text{BehaviorSet}$。一切对当前生效绑定（`activeBinding`）、收件箱消费、延迟旁路回执及对话历史的实质更新，均且仅在发起下一次采样前的唯一同步边界 `BoundaryCommit` 单行原子落盘。
4. **对话级旁路采样原语（`conversation.sideband`）与受控事务回调**
   跨对话只读咨询（`conversation_ask`）、后台异步上下文压缩、步前阻塞兜底压缩、非侵入进度探针及宿主自定义旁路分析，统一构建在对话实例原语 `conversation.sideband(options)` 之上。该原语在最新闭合上下文单元边界无锁捕获只读快照（`captureSnapshot`），**保留原对话锁定的工具 Schema 列表并设置协议层 `tool_choice: 'none'`** 以实现 100% 远端 Prefix KV Cache 复用，在完成可选 `outputSchema` 结构化校验后，通过可配置的 `onComplete(output, commit)` 在串行保护下安全提交结果。
5. **统一传输无关 HITL 交互通道（`InteractionChannel`）与跨对话合成工具回插**
   - **对人交互统一走非阅后即焚的 `InteractionChannel`**：所有需要外部人类参与的挂起点（按对话开关装配的 `ask_user` 询问工具、领域工具执行前的 `tool_approval` 权限审批）统一写入持久化待回复队列并 `await` 结果；推送与拉取读取均不销毁消息，网络或业务异常未能成功提交回复时消息始终保留在 `pending` 队列中，并强制配备默认超时行为（`ask_user` 超时默认向 LLM 返回用户超时未回复提示，`tool_approval` 超时默认拒绝并使工具调用失败），既防丢单又杜绝永久卡死。
   - **跨对话交互统一回插为合成工具对**：`role: 'user'` 专属于外部业务输入；跨对话咨询留痕（`conversation_consulted`）与收件箱来信（`conversation_inbox_delivery`）统一以 `synthetic: true` 的 `assistant(tool_calls) + role: 'tool'` 成对回插，发往 `idle` 待命对话的 `conversation_send` 自动入箱并按需唤醒新轮次。
6. **单写事件日志权威与对话间拓扑合理性护栏（`SessionJournal` & Topology Guardrails）**
   单个 `Session` 内所有状态演进通过串行队列向 `journal.jsonl` 追加单行原子变更集，崩溃后通过显式两阶段 `recover()` 确定性收敛。SDK 在运行时严格核验父子拓扑无环、委派深度与活跃槽位上限、后代子树取消边界、有向依赖等待图无死锁以及工具配对闭合完整性。

## 2. 五层架构全景与核心模块交互关系

Solaris Agent 自顶向下划分为**宿主编排与外部接入层**、**会话服务接口层**、**对话拓扑与交互通道层**、**对话执行与上下文层**以及**持久日志与外部适配层**五个层次：

```mermaid
flowchart TB
    subgraph L1_Host["1. 宿主编排与外部接入层（Host Orchestration & Integration Layer）"]
      HostApp["业务鉴权与流水线编排 · 外部事件/日历触发器 · HITL 消费对接 (HTTP/IM/工单/MQ)"]
    end

    subgraph L2_API["2. 会话服务接口层（Session Interface Layer）"]
      SessionAPI["Session 管理 · 对话注册操控 · 统一 Directive 入口 · InteractionChannel 消费与回填 · Sideband · Watch"]
    end

    subgraph L3_Topo["3. 对话拓扑与交互通道层（Topology, Collaboration & HITL Channel Layer）"]
      Reg["ConversationRegistry 对话注册表\n父子拓扑树 · 焦点路由 · reparent · 活跃子槽位与深度护栏"]
      HitlChan["InteractionChannel 统一 HITL 通道\n持久化待回复队列 (非阅后即焚) · 默认超时回退"]
      Collab["跨对话协同器与 DependencyWaitGraph\nconversation_ask / send / observe 全源唤醒与无环死锁检测"]
    end

    subgraph L4_Conv["4. 对话执行与上下文层（Per-Conversation Execution & Context Layer）"]
      ReAct["ReActLoop 异步推理状态机\nIdle..Closed 11 阶段 + CompletionPolicy 校验门"]
      Sched["ToolScheduler 五轨异步工具调度器\nImmediateControl / SuspendWait / ConcurrentPool / ExclusiveSerial / ExclusiveTerminal"]
      CtxMgr["ContextManager 上下文管理器\n闭合单元 ContextUnit + CompactionView 无锁尾部拼接 + 双层工具提示词"]
      Sideband["SidebandRunner 旁路采样器\ncaptureSnapshot → 保工具前缀采样 → SidebandCommit"]
    end

    subgraph L5_Base["5. 持久日志、配额看门狗与外部适配层（Journal, Quota & Adapter Layer）"]
      Gate["工具执行门与分层配额看门狗\n参数准备 · 单轮软配额 · 流与工具活性超时 · 会话可选成本水位"]
      Journal["SessionJournal 单写提交引擎\njournal.jsonl 原子批次 · SHA-256 artifacts/ · 树状分支时间线"]
      Adapters["模型协议适配器 (Sampler) · 领域业务工具与 MCP 适配器"]
    end

    HostApp <--> SessionAPI
    SessionAPI --> Reg & HitlChan
    Reg <--> Collab
    ReAct <-- "6 条跨平面协调信号" --> Sched
    Sched -- "ask_user / tool_approval 挂起等待" --> HitlChan
    Sched -- "协同类运行时工具" --> Collab
    Collab -- "conversation_ask" --> Sideband
    Collab -- "send 入箱与全源唤醒" --> ReAct
    ReAct -- "BoundaryCommit 组装与水位触发" --> CtxMgr
    CtxMgr -- "异步/阻塞压缩配方" --> Sideband
    Sideband -- "commitCompactionView / recordSyntheticExchange" --> CtxMgr
    ReAct & Sched & Sideband --> Gate --> Adapters
    Reg & HitlChan & ReAct & Sched & CtxMgr & Sideband & Collab --> Journal
```

### 核心模块职责与跨模块交互契约表

| 核心模块 | 对应专题章节 | 独占维护的状态与结构 | 输入接口 / 触发信号 | 输出效应与下游协作 |
|---|---|---|---|---|
| **工具双层目录与执行门** | [第 1 章](runtime/01-system.md) | 统一工具分类目录（`owner: 'system' \| 'registered'`、`kind`、`group`、`delivery`）与版本化 `HostSurfaceSnapshot` | 来自 `ToolScheduler` 的调用准入与 3 点执行前复检 | 核验参数 Schema、对话 `toolPool`（`locked`/`dynamic`）与三层覆盖栈边界（中途禁用/变更拦截为 `tool-disabled`/`tool-changed`）；需人工审批时交由 `InteractionChannel` 挂起等待；拆分原始证据附件与 8 KiB 模型投影 |
| **`SessionAPI` & `Profile` 目录** | [第 2 章](service/02-api.md)、[第 3 章](service/03-channels.md) | 已注册 `Profile` 定义、`CompletionPolicy`、`humanInteraction` 配置 | 宿主管理会话与对话、提交 `Directive`、消费回填 `interactions`、调用 `sideband`、订阅 `watch` | 路由 `conversationId` 至 `ConversationRegistry`；按 `allowAskUser` 控制 `ask_user` 工具与提示词装配；在 `CompletionGate` 执行宿主 `validate` |
| **`SessionJournal` & `Timeline`** | [第 4 章](runtime/04-storage.md)、[第 16 章](runtime/16-timeline-branches.md) | `journal.jsonl` 物理提交链、统一正交记录键空间、`artifacts/` 附件、分支头与静止安全点 | 各模块暂存的 `Change[]` 变更集、静止态 `rewind` 与显式 `recover()` | 单行原子写入磁盘；落盘后刷新内存视图并推送 `watch` / `InteractionChannel` 事件；按分支前驱链隔离历史与压缩视图 |
| **`ConversationRegistry`（对话注册表）** | [第 5 章](runtime/05-conversations.md) | `conversation:<cid>` 控制记录、父子拓扑关系、`foregroundConversationId`、活跃子对话槽位计数 | 宿主 `createConversation` / `setForeground` / `reparent`，或内置工具 `conversation_spawn` / `cancel` | 维护 `persistent` 对话跨轮 `Idle` 待命状态；校验父子拓扑无环、`maxActiveChildren` 即时槽位、`maxDepth` 层级与后代取消合理性 |
| **`SidebandRunner` & 跨对话协同器** | [第 10 章](runtime/10-convenience.md)、[第 12 章](runtime/12-agent-communication.md) | 在途 `SidebandRun`、串行提交锁、`stagedBackfills` 待汇合队列、`inbox:<cid>` 与有向 `DependencyWaitGraph` | `conversation.sideband`、`conversation_ask`、`conversation_send`、`conversation_observe(wait=true)` 及外部指令信号 | 无锁捕获闭合单元快照发起前缀复用采样；通过 `SidebandCommit` 回插合成工具对或提交压缩视图；驱动四源统一唤醒与环路死锁拦截 |
| **`InteractionChannel`（统一 HITL 通道）** | [第 20 章](runtime/20-human-interaction-channel.md) | 持久化待决交互队列 `interaction:<id>`、`expiresAt` 超时定时器与宿主消费监听器 | 内置工具 `ask_user`、执行门 `tool_approval`、宿主 `listPending` / `resolve` | 向宿主投递结构化交互单并挂起对应调用；正常回填时唤醒续行，超时未响应时按默认策略自动返回未回复提示或使工具调用失败 |
| **`ContextManager`（上下文管理器）** | [第 7 章](runtime/07-models.md)、[第 8 章](runtime/08-context-budget.md)、[第 15 章](runtime/15-context.md) | 闭合上下文单元序列 `[u_1..u_N]`、分支感知 `CompactionView`、单飞压缩句柄 | `BoundaryCommit` 阶段的 `assemble()` 请求、软水位异步压缩触发、硬水位阻塞兜底触发 | 按八层管线确定性装配模型请求（同源控制内置工具与业务工具提示词）；驱动结构化区间压缩并无锁拼接并发尾部消息 |
| **`ReActLoop` & `ToolScheduler`** | [第 11 章](runtime/11-execution-boundaries.md)、[第 18 章](runtime/18-async-tool-scheduling.md)、[第 19 章](runtime/19-async-react-and-directive-state-machine.md) | 11 阶段推理状态机、`activeBinding`、五轨工具队列、`deferredResults` 缓冲、三层配额与活性看门狗 | 经预检的 `Directive`、模型流式事件、工具与 HITL 结算回调、跨对话唤醒信号 | 驱动推理与工具并发重叠及槽位自动补位；在 `BoundaryCommit` 排空收件箱与 `stagedBackfills`；在 `CompletionGate` 执行排空与异常即时抢占；按轮重置单轮软预算 |

## 3. 典型端到端协作与数据流推演

### 3.1 对话派生、跨轮待命复用与焦点动态切换

1. **会话与主对话初始化**：宿主调用 `createSession` 指定根 `Profile`，运行时初始化 `Session` 工作区，在 `ConversationRegistry` 中登记处于 `Idle` 状态的 `'main'` 对话（`retention: 'persistent'`），并将 `foregroundConversationId` 指向 `'main'`。
2. **启动轮次与委派派生**：宿主提交 `session.directive({ requestId, control: 'followUp', behaviors: [{ type: 'message', content: '...' }] })`。`'main'` 进入 `BoundaryCommit` 开启新 `Turn`，单轮步数预算清零；推理中调用内置工具 `conversation_spawn({ key: 'sql-investigator', profile: 'db-expert', prompt: '...' })` 派生子对话 `c_db`。运行时核验当前非空闲直接子对话数 `< maxActiveChildren` 且层级未超 `maxDepth`，单行原子写入 `c_db` 记录并启动其首轮 `Turn`。
3. **契约校验与跨轮待命驻留**：`c_db`（配置为 `completion: { mode: 'strict', outputSchema, validate }`）调用 `submit_turn_output` 提交分析结论并通过 `validate` 核验后，本轮 `Turn` 完结，`c_db` **平滑退回 `Idle` 待命态而不销毁上下文**，同时立即释放占用的父级活跃子槽位，并唤醒正挂起在 `conversation_observe(wait=true)` 上的 `'main'`。
4. **后续轮次无缝唤醒或切入前台**：当后续轮次需要针对同一批表结构追加验证时，`'main'` 直接向 `c_db` 调用 `conversation_send` 自动唤醒 `c_db` 开启第 2 轮 `Turn`（100% 复用 `c_db` 既有上下文与远端前缀缓存）；或者由宿主调用 `session.setForeground('c_db')` 将前台焦点切至 `c_db` 直连对话，必要时调用 `session.reparent('c_db', null)` 将其剥离为独立顶层对话。

### 3.2 `InteractionChannel` 人机询问/审批与 `conversation.sideband` 协同

1. **统一 HITL 交互与超时防阻塞**：当开启了 `allowAskUser: true` 的对话调用内置工具 `ask_user` 向用户确认时间范围，或某领域工具命中 `approvalPolicy` 需要人工审批时，两者统一向 `session.interactions` 写入带 `expiresAt` 的 `InteractionRequest` 并释放业务并发槽位挂起等待。宿主可通过已配置的 MQ/IM 消费器拉取并调用 `interactions.resolve(id, result)` 回填；若用户在超时窗口内未响应，`ask_user` 自动向 LLM 返回“用户超时未回复”回执以便降级推进，而未审批工具自动按拒绝失败返回错误回执，绝不永久阻塞。
2. **无干扰旁路咨询与无锁异步压缩**：跨对话 `conversation_ask` 与 `ContextManager` 区间压缩统一构建在 `conversation.sideband` 之上——无锁捕获最新闭合单元快照、保留锁定 `tools` 声明并设 `tool_choice: 'none'` 100% 命中远端前缀缓存，通过 `onComplete` 将问答回插为 `conversation_consulted` 合成工具对或落盘 `CompactionView` 并无锁拼接并发尾部消息。

## 4. 专题章节导航目录

全书按自顶向下层次编排，保留稳定章节编号供跨语言实现与 OpenSpec 契约引用：

| 架构层次 | 章节编号与路径 | 核心规范内容 |
|---|---|---|
| **总纲与服务接口层** | [参考交付层](delivery-reference.md) | 进程内原生 SDK 接口与外部 HTTP/SSE 网关的职责边界、REST/SSE 路由映射与错误码约定 |
| | [1. 系统边界、工具分层与对话合理性护栏](runtime/01-system.md) | 单卷部署前提、核心运行时实体、业务鉴权外置原则、对话间合理性校验边界、双层工具隔离与执行门 |
| | [2. 会话服务接口（SDK API）](service/02-api.md) | 会话工作区生命周期、对话注册表操控、统一 `directive`、`interactions` 通道接口、`sideband` 与实时观察流 |
| | [3. Profile 角色契约与宿主编排](service/03-channels.md) | 取消固化通道的演进背景、`Profile` 结构（含 `humanInteraction` 开关）、`CompletionPolicy` 与宿主层标准编排范式 |
| **存储、对话拓扑与交互层** | [4. Session 存储与统一记录键空间](runtime/04-storage.md) | `journal.jsonl` 单行原子批次、正交记录键空间（含 `interaction:<id>`）、并行波次合并提交、不可变附件与两阶段显式 `recover()` |
| | [5. 对话注册表、生命周期与拓扑迁移](runtime/05-conversations.md) | `ConversationRecord` 结构、`persistent` 跨轮待命复用、焦点切换、`maxActiveChildren` 即时槽位、`maxDepth` 与 `reparent` 四重预检 |
| | [10. Sideband 对话级旁路采样原语](runtime/10-convenience.md) | `conversation.sideband` 三阶段协议（闭合快照捕获、保留工具前缀采样、`SidebandCommit` 串行回调）及四大内置机制配方 |
| | [12. 跨对话协同、合成回插与等待图](runtime/12-agent-communication.md) | 成对合成工具回插规范、双端留痕 `conversation_ask`、无静默丢弃四态 `conversation_send`、全源唤醒 `observe` 与动态 `DependencyWaitGraph` |
| | [20. 统一 HITL 交互通道与内置人机工具](runtime/20-human-interaction-channel.md) | 传输无关的持久化待回复队列 `InteractionChannel`（非阅后即焚读取与幂等 `resolve`）、按对话开关装配 `ask_user`、`tool_approval` 审批与默认超时回退 |
| **模型接入与上下文管理层** | [7. 模型接入与协议序列化](runtime/07-models.md) | `providerId/modelId` 目录、BYOK 凭证隔离、`tool_choice: 'none'` 前缀缓存保护、合成记录 `reasoning_content: ""` 兼容与有限重试 |
| | [8. ContextManager 与选择性区间压缩](runtime/08-context-budget.md) | 动态窗口预算 $B=W-O-H$、闭合上下文单元 `ContextUnit`、`CompactionPlanSchema` 结构化压缩、`snapshotSeq` 单调保护与无锁尾部拼接 |
| | [15. 上下文八层组装与双层工具提示词](runtime/15-context.md) | 八层确定性组装顺序、内置工具提示词（含 `ask_user` 条件注入）与领域业务工具提示词分层装配、按需技能与 `recall_context` |
| | [17. 模型身份与五维用量统计](runtime/17-model-identity-and-usage.md) | 五项无重叠 Token 口径、`finalFields` 流式确认、按会话/对话/轮次/旁路维度的用量与缓存覆盖率统计 |
| **异步调度、配额与时间线层** | [11. 执行边界、分层配额与活性看门狗](runtime/11-execution-boundaries.md) | 执行标识体系、采样器短锁契约、单轮软预算 + 单步活性看门狗（协同 HITL 超时计时） + 可热扩容会话成本水位三层模型 |
| | [16. Timeline 树状分支与原子 Rewind](runtime/16-timeline-branches.md) | 不可变前驱链、全会话多对话静止安全点判定、空闲态原子 `rewind` 与跨分支 `CompactionView` 继承规则 |
| | [18. 多轨异步工具调度与差量通知](runtime/18-async-tool-scheduling.md) | 四阶段解耦、单一自动重叠异步调度（业务工具零 Schema 注入 + 按需挂载后台控制）、零变动零注入协议、实测时延自适应合并窗与提交合并 |
| | [19. 异步 ReAct 状态机与正交指令事务](runtime/19-async-react-and-directive-state-machine.md) | 前后台双平面 6 信号协调、五轨 `ToolScheduler`、`Control × BehaviorSet` 三段式正交事务引擎与 11 阶段同构状态机完备转移表 |
| **质量验收与外围扩展** | [6. 跨语言实现验收规范](validation/06-validation.md) | 对抗性故障矩阵（含 HITL 默认超时回退与恢复）、`SIGKILL` 恢复验证、对话拓扑合理性与三语言一致性门禁 |
| | [9. 反馈驱动改进（候选扩展）](service/09-feedback.md) / [13. Report 统计](service/13-reports.md) / [14. 执行观测](service/14-observability.md) | 负面反馈事后分析闭环、跨会话统计报表与实时/事后可观测性边界 |
| | [待排期特性](validation/deferred-features.md) / [参考附录](references/appendix-references.md) / [审查记录](references/review-history.md) | 暂缓排期边界（如跨对话告警直通路由）、外部参考核实依据与架构评审档案 |
