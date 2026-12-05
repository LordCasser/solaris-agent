# Solaris Agent

**Solaris Agent 是面向云端与本地服务的进程内通用 Agent 运行时底座（Universal Agent Substrate）**，提供 **TypeScript、Python、Rust** 三套零核心第三方依赖的原生实现。

> **核心理念：作为 Agent 底座，任意模式的 Agent 都可以基于 Solaris 构建。**
>
> Solaris Agent **不固化“Agent 形态”或业务流程通道**——既不是只能聊天的对话框架，也不是写死节点图的静态编排器。它像操作系统内核一样，向上提供一组正交、可组合、带持久化与崩溃恢复保证的运行时原语（统一 `Conversation` 实体、声明式 `Profile`、11 相位 `ReActLoop`、五车道异步 `ToolScheduler`、非侵入 `sideband`、解耦监督树与委派专属轮、闭合单元选择性压缩、持久化 HITL 通道与同文件时间线分支）。业务应用只需按需装配 `Profile`、模型目录、领域工具、业务校验规则与外部入口，即可在同一个底座上构建任意形态的 Agent。

---

## 一、核心理念：以正交原语承载任意模式的 Agent

在真实工程里，“单次抽取”“多轮对话”“编码终端”“多阶段研判工作流”“多专家蜂群”“事件驱动守护进程”与“人工审批副驾驶”往往存在于同一个业务系统里，甚至会在同一条会话的生命周期内彼此转化。早期框架常把这些形态拆成互不兼容的孤立通道（如 `generation` / `workflow` / `interactive` / `loop`），导致上下文无法共享、工具与附件难以跨模式流转、恢复语义支离破碎。

Solaris Agent 的解法是**将“业务形态”彻底拆解为正交的运行时维度**，由声明式 `Profile` 与宿主控制面自由组合：

| 正交维度 | 控制参数 / 原语 | 决定什么 |
|---|---|---|
| **交付收敛规则** | `completion.mode`: `'open' \| 'strict' \| 'collaborative'` + `outputSchema` / `validate` / `onBeforeSettle` / `settlePresets` | 轮次何时算完成：自由自然语言收尾、强制结构化输出校验，还是宿主可编程自检弹回/暂停 |
| **对话存续策略** | `retention`: `'persistent' \| 'ephemeral'` + 四动词生命周期（`close` / `cancel` / `terminate` / `deleteSession`） | 对话是跨轮常驻保留 KV Cache，还是完成一次性任务后自动收尾释放名额 |
| **工具边界与演进** | `toolPool`: `'locked' \| 'dynamic'` + 三层覆盖栈 `setOverrides` + 实时内存 `SkillLoader` | 工具集合出生即锁止（高确定性流水线），还是按需发现/热更新（动态 MCP、长尾技能与编码终端） |
| **交互与控制平面** | 五动词 `ConversationHandle`（`submit` / `steer` / `interrupt` / `directive` / `cancel`）+ `configure()` + `postToInbox()` + `resume(id?)` / `resumeAll()` | 宿主与外部系统如何推动、中途修正、无打断调参、投递异步事件或批量恢复会话 |
| **多智能体拓扑** | 监督树（`parentId` / `maxOpenChildren` / `maxDepth` / `terminate`）与委派等待（`conversation_spawn` / `conversation_delegate` / `conversation_ask` / `conversation_send`）解耦 | 派生短命子调查、复用长驻专家（`1 delegation = 1 dedicated Turn`）、只读零污染咨询，或无阻塞异步投递 |
| **人机协同（HITL）** | `humanInteraction.allowAskUser` + `approvalPolicy`（`Tool > Profile > never`）+ `session.interactions` | 零业务槽位挂起等待人类回答/审批，带传递时钟冻结（`SIGTTIN`）与必填 `expiresAt` 超时确定性降级 |
| **记忆、预算与分支** | `context.compaction` + `recall_context` + 三维配额（单轮 / 看门狗 / `maxSessionTokens`）+ `timeline.rewind` / `forkSession` | 长上下文如何保真压缩与原文召回、如何防失控成本、以及如何在安全点回滚或分叉探索 |

### 任意模式的 Agent 如何基于 Solaris 装配

| Agent 模式 | 典型形态 | 在 Solaris 上的组合方式 | 底座自动兜底的工程保证 |
|---|---|---|---|
| **单次结构化生成 / 抽取** | NL2SQL、告警富化卡片、合规字段提取、代码生成接口 | `completion: { mode: 'strict', outputSchema, validate }` + `tools: []` + `conv.submit(input, { requestId })` | 断线后按原 `requestId` 幂等重查；未通过校验的流式半成品不对外公开；进程重启经 `recover()` 确定性收尾 |
| **多轮交互式助手 / Copilot** | 业务问答、分析副驾驶、多模态协作工作台 | `retention: 'persistent'` + `completion.mode: 'open'` + `submit` / `steer` / `interrupt` + `compaction` + `rewind` / `forkSession` + `watch()` | 忙时严格排队、同轮热切模型/推理强度、18 事件有界流式观测（背压保护 `503 slow-observer`）、安全点无损回退与多分支试错 |
| **自主编程与工具密集型 Agent** | Coding Agent、终端自主排障、自动化重构与测试修复 | `toolPool: { mode: 'dynamic' }` + `SkillLoader` + 五车道自动重叠 `ToolScheduler`（串行/并行/后台长任务 `background_task`）+ `TaskBoard` + `onBeforeSettle` 自检 + `tool_approval` | 业务工具零 Schema 污染；大参数 `<= 256 KiB` 完整保真；10% 上下文自适应输出 + `read_artifact` 分页；高危命令释放槽位挂起审批；1M 长上下文上游溢出单次阻塞压缩重发 |
| **确定性多阶段流水线 / DAG** | 告警研判 SOP、多步骤文档审校、带检查点的调查流水线 | 宿主代码按业务阶段依次推进多个 `Conversation`（`strict` + `submit_turn_output`），阶段间以 `conversations.configure()` 切换模型与档位，以 `toolFacts` / `readArtifact` / `artifactRef` 交接原始证据 | 每阶段结果与工具原始证据不可变落盘；进程 `SIGKILL` 后经 `recover()` 从精确阶段检查点续跑，绝不重复执行非幂等工具 |
| **主从委派与多专家蜂群 / Deep Research** | 深度研究、多学科协同分析、子任务并行拆分与汇总 | 主对话配置 `delegation`（`allowedProfiles` / `maxOpenChildren` / `maxDepth`），通过 `conversation_spawn(prompt)` 派生、`conversation_delegate` 复用长驻专家、`conversation_ask`（`sideband`）只读咨询、`conversation_send` 异步广播 | 监督树与委派等待彻底解耦；`CompletionGate` Step ② 按子 Turn 终态结案 + `DependencyWaitGraph` 死锁检测（`409 deadlock-detected`）+ `p1.<sha256>` 多跳附件交接；长驻专家 `idle` 保留 Prefix KV Cache |
| **事件驱动守护与周期巡检 Agent** | SRE 监控值守、MQ/Webhook 响应、定时巡检与报告生成 | 外部调度器/事件总线通过 `postToInbox({ content, coalesceKey, wake })` 投递事件或按周期新建/复用对话；配合 `storage.lockScope: 'session'` 多进程并发 | `coalesceKey` 原地合并防告警风暴；三维配额（单轮预算、流/工具看门狗与 `maxSessionTokens` 水位）防失控；崩溃后由排他锁与两阶段 `recover()` 收敛 |
| **受控人机协同（HITL）决策 Agent** | 生产变更审批、金融/法务人工复核、交互式澄清引导 | 开启 `humanInteraction: { allowAskUser: true }` 与 `approvalPolicy`，宿主经 `session.interactions.subscribe()` / `listPending()` / `resolve()` 对接 Web / IM / CLI / 工单系统 | 非破坏性持久化待回复队列防丢单；委派链子对话等待人类时按 POSIX `SIGTTIN` 自动冻结父轮时钟；超期按 `expiresAt` 确定性降级绝不永久卡死 |

### 底座与宿主应用的职责边界

| 关注面 | Solaris Agent 底座负责（Kernel） | 宿主业务应用负责（Host Application） |
|---|---|---|
| **持久状态与并发隔离** | 单写事件日志 `SessionJournal`（`SESSION_SCHEMA_VERSION = 7`、单行 `fsync`）、SHA-256 不可变附件、可丢弃派生索引、卷级/会话级 OS 排他锁（`.lock`）、两阶段显式 `recover()` | 部署形态、磁盘卷挂载、决定何时调用 `openSession` / `recover` / `rebind` / `close` / `deleteSession` |
| **传输协议与对外入口** | 进程内原生编程 API 与 18 事件有界 `WatchStream`（不绑定任何网络框架） | HTTP/SSE/WebSocket/gRPC/CLI/IM 路由、前端展示、消息推送与通知媒介 |
| **身份鉴权与安全策略** | **零内置 IAM**：提供宿主权威只读 `Conversation.metadata`、两阶段 `resolveSpawn` 与对话树拓扑边界守卫 | 登录认证、多租户隔离、数据行级权限、审批人鉴权、业务工具沙箱与实际写操作防护 |
| **模型接入与成本治理** | 三协议原生流式编解码、单逻辑 Provider 多协议覆写、步内指数退避重试、`modelDefaults()` & 开放式 `bindingFallback`、逐字段确认 `usage-statistics@1.0.0` | 通过 `resolveCredential(ref)` 按次注入密钥（永不落盘）、配置模型目录与预算配额 |
| **业务规则与领域知识** | `Profile` 装配、实时内存 `SkillLoader`（`agentskills.io`）、执行门校验、选择性压缩与召回 | 领域提示词、业务工具与 MCP 服务实现、`outputSchema` / `validate` / `onBeforeSettle` 业务裁决规则 |

---

## 二、分层架构详解

Solaris Agent 从两个正交视角保持清晰的分层：**对外按能力演进划分为“物理底座 + 服务装配面 + Layers 1–5”七层运行时能力栈**；**对内在 TypeScript、Python、Rust 三套源码中统一强制执行“L0 → L5”六层严格无环依赖图（0 向上依赖、0 循环依赖 SCC）**。

### 2.1 运行时能力分层（Runtime Capability Stack）

```text
+------------------------------------------------------------------------------------+
|  宿主应用层 (Host Application)                                                      |
|  业务 IAM / 权限 · HTTP/SSE/CLI/IM 网关 · 领域工具与 MCP · 业务编排 / 校验 / 审批    |
+====================================================================================+
|  Layer 5 · 人机交互、会话覆盖与全量可观测性                                          |
|  session.interactions (ask_user / tool_approval) · TaskBoard · setOverrides (3层)   |
|  18 事件有界 WatchStream · 零轮询 whenIdle() · usage-statistics@1.0.0               |
|  只读轨迹闭环 (branches / turns / messagesPage / toolFacts / readArtifact / inspect) |
+------------------------------------------------------------------------------------+
|  Layer 4 · 上下文八层装配、选择性单元压缩与零 LLM 召回                               |
|  8 层上下文拼装 · 4 段稳定工具序 · 保 KV Cache load_skill / search_skills            |
|  L2 协议感知估算 + L4 O(1) 动态校准 · 闭合 ContextUnit (含原子 event)               |
|  OpenAI strict: true 压缩规划 + 前缀拟合 · 上游溢出阻塞重发 · 10% 自适应输出 & 召回  |
+------------------------------------------------------------------------------------+
|  Layer 3 · 对话级旁路、原生事件体系与跨对话协作                                      |
|  KV Prefix 复用 sideband / probe · SidebandCommit.recordEvent · stagedEvents        |
|  Schema v7 封闭 12 类原生 role: "event" · 8 个正交协作工具 · 宿主 postToInbox()     |
|  监督树与委派等待解耦 (delegation:<callRef> · 1 delegation = 1 Turn · 无环等待图)   |
+------------------------------------------------------------------------------------+
|  Layer 2 · 11 相位 ReActLoop、五车道异步调度与正交指令事务                           |
|  前台 ReActLoop + 后台 5 车道 ToolScheduler (3 点执行前复检 · 零 Schema 污染)        |
|  BoundaryCommit 单一写漏斗 (route_handoff) · 统一 5 动词 Handle + configure()       |
|  前台缺省 resume(id?) + 单锁原子 resumeAll() · idle 严格 FIFO · CompletionGate      |
+------------------------------------------------------------------------------------+
|  Layer 1 · 统一会话、对话树拓扑与四动词生命周期                                      |
|  Session + ConversationRegistry · 根对话存活不变量 · 四动词 close/cancel/terminate  |
|  <= 512 KiB 分批终结 (subtree-close:*) · maxOpenChildren / maxDepth · 中性 toolPool |
|  对称出生绑定 (无默认不发 effort) · 两阶段 resolveSpawn · 三维解耦配额               |
+------------------------------------------------------------------------------------+
|  服务装配、动态 Host Surface 与解耦三协议层                                         |
|  不可变 HostSurfaceSnapshot · 实时 O(1) modelDefaults() · 开放式 bindingFallback    |
|  活跃分支收窄 updateSurface() · 统一内存 SkillLoader · 单逻辑 Provider 多协议覆写    |
|  解耦式流协议 (sse / usage / wire / projection / estimate) · 16 码 invalid-stream   |
+------------------------------------------------------------------------------------+
|  物理存储、双粒度排他锁与同文件时间线底座                                            |
|  SESSION_SCHEMA_VERSION = 7 单行 fsync Journal · SHA-256 不可变 artifacts/          |
|  100% 自包含 per-session-dir · 双粒度 OS 锁 (volume / session) · 派生索引 v7 / v9   |
|  同文件多分支 rewind · 跨进程无锁 inspectSession / forkSession · 两阶段 recover()    |
+------------------------------------------------------------------------------------+
```

逐层设计要点：

1. **物理存储、双粒度排他锁与时间线底座（[手册 01](docs/manual/01-storage-and-locking.md) · [手册 08](docs/manual/08-recovery-timeline-and-fork.md)）**
   - **单写事件日志权威**：单个 `Session` 内一切状态变更均通过串行单写队列追加至 `journal.jsonl`（`SESSION_SCHEMA_VERSION = 7`，单行原子 `fsync`），大载荷（`> 8 KiB` 图片、`> 64 KiB` 工具入参/证据/大请求体）内容寻址落盘至 `artifacts/<sha256>`，单会话目录 `per-session-dir` 100% 自包含。
   - **双粒度 OS 排他锁**：支持 `lockScope: 'volume'`（默认，单卷单进程）与 `lockScope: 'session'`（多终端/多进程共享 `dataDir` 并发操作不同会话），含 POSIX `(dev, ino)` 防脑裂与大小写不敏感文件系统别名防护。
   - **O(working_set) 惰性冷开与时间线分支**：基于可丢弃、可自愈派生侧车索引（TS v7 `journal-dense-v7` / Python & Rust v9），长会话毫秒级冷开且常规热路径不扫全量历史；支持安全点 `rewind` 切换分支、100% 无锁只读 `inspectSession` 与跨进程活跃源只读 `forkSession`；崩溃后通过两阶段显式 `recover()` 确定性收敛在途轮次、未配对工具、挂起 HITL、孤儿委派与未完结大子树终结意图。
2. **服务装配、动态 Host Surface 与解耦三协议层（[手册 02](docs/manual/02-server-assembly-and-models.md)）**
   - **不可变版本化宿主表面**：`AgentServer` 持有不可变 `HostSurfaceSnapshot`，所有对外只读目录视图均做深冻结或保留 callable 的深拷贝隔离，外部突变绝不污染运行时。`server.updateSurface(patch)` 以单一原子入口支持模型、工具、技能与 Profile 热更新（仅守护活跃分支、排队指令与在途派生，允许在线退役仅存于冻结历史分支的资源）。
   - **可观察默认与开放式回落**：`server.modelDefaults()` 提供 O(1) 按代次缓存的无密钥快照（其中 `fallbackEffort` 精确定义内置回落策略针对该 Profile 默认模型推导出的档位，且不改变未配置 `defaultEffort` 时新会话出生省略 `effort` 的规则）；`bindingFallback` 支持 `'fallback'`（默认）/ `'strict'` / 自定义同步回调，严格区分在线与冷开相位。
   - **原生三协议与解耦流式内核**：原生内置 `chat-completions`、无状态 `openai-responses`（固定 `store: false`）与 `anthropic-messages`（四断点缓存与签名隔离），支持单逻辑 Provider 按模型覆写协议/鉴权/端点；底层拆分为无环纯模块（`sse` HTML §9.2.6 增量分帧、`usage` 五维宽容归一、`wire` 错误信封与 `Retry-After`、`projection` 原生事件与同源 `(model, modelBindingHash)` 门控、`estimate` 协议感知静态估算），暴露封闭 16 枚举无散文 `invalid-stream` 诊断与 `DefaultProtocol` 原生代理（默认直连，支持 `none` / `env` / `custom`）。
3. **Layer 1 · 统一会话、对话树拓扑与四动词生命周期（[手册 03](docs/manual/03-layer1-conversations-and-topology.md)）**
   - **统一 `Conversation` 实体**：根对话（受根存活不变量保护，永不接受 `ephemeral` 且不可终结 `409 cannot-close-root`）、宿主创建对话与模型派生子对话完全同构。
   - **四动词正交生命周期**：`close()` 仅释放进程内资源句柄（持久数据可重开）；`cancel()` 仅停止在途工作（`persistent` 保持可用）；`terminate()`（`conversations.terminate(id)` / `conv.terminate()` / `conversation_terminate`）经 `<= 512 KiB` 可恢复分批提交与 `subtree-close:<targetId>` 持久意图屏障永久终结当前分支非根子树，并立即释放父级 `maxOpenChildren` 名额；`deleteSession()` 删除静止会话持久数据。
   - **中性工具池与三维配额**：`toolPool` 默认 `'locked'`（确定性边界）并可选 `'dynamic'`（动态组跟随，子对话单调求交衰减）；三维解耦配额独立治理单轮软预算（`maxTurnSteps` / `maxTurnModelCalls` / `turnDurationMs`）、单步流与工具看门狗（`streamIdleTimeoutMs` / `toolTimeoutMs` + `heartbeat()`）以及基于确认下界的会话总 Token 水位（`maxSessionTokens` -> `paused(quota_paused)`）。
4. **Layer 2 · 11 相位异步 `ReActLoop`、五车道调度器与正交指令事务（[手册 04](docs/manual/04-layer2-react-scheduler-directives-and-settle.md)）**
   - **双平面重叠并发**：每个活跃对话内部由前台 11 相位推理循环与后台五车道 `ToolScheduler`（即刻内置 / 并发领域 / 串行互斥 / 后台长任务 / 交互挂起）异步重叠协作，业务工具零 Schema 污染；派发前后执行 3 点原子复检，并由单一同步边界 `BoundaryCommit` 原子提交全部状态跃迁、同轮换路由 `route_handoff` 与上游 `context-overflow` 单次阻塞压缩重发。
   - **统一五动词句柄与精确控制面**：`ConversationHandle` 在三语言统一暴露 `submit` / `steer` / `interrupt` / `directive` / `cancel`，另配非唤醒结构化配置 `configure()`（返回 `{ conversation, applied, model, effort?, maxOutputTokens? }`）、前台缺省 `session.resume(id?)`（返回 `ResumeResult`）与单锁整批原子预检 `session.resumeAll()`。活跃轮次遵循 `interrupt > steer > followUp` 抢占序，空闲态（`idle`）的联合预检、配置折叠与排空统一遵循严格持久化 FIFO。
   - **可编程结算门（`CompletionGate`）**：全模式支持 `onBeforeSettle` 与可热切 `settlePresets` 驱动自检弹回或 `Paused(host_pause)`；Step ② 以 O(本轮委派数) 索引查询统筹全部委派子 Turn 的收敛裁决。
5. **Layer 3 · 旁路原语、原生 `role: "event"` 与跨对话协作（[手册 05](docs/manual/05-layer3-sideband-collaboration-and-events.md)）**
   - **对话级 `sideband` 与 `probe`**：在最新闭合单元边界无锁采样，支持 `toolsMode: 'inherit'`（复用远端 Prefix KV Cache）与 `'disabled'`（折叠工具省 Token），先落盘 `attempt(succeeded)` 再锁外执行 `onComplete`，经 `SidebandCommit.recordEvent` 受控写回。
   - **原生一等公民 `role: "event"`**：以 12 类封闭规范事件（9 类可持久化白名单 + 3 类瞬态事件）彻底取代早期合成工具对，`role: "user"` 仅承载真实外部输入；全退出路径保证 `lifecycle === 'idle' => stagedEvents.length === 0`。
   - **监督树与委派等待彻底解耦**：提供 8 个正交内置协作工具（`conversation_spawn`、`conversation_configure`、`conversation_cancel`、`conversation_terminate`、`conversation_observe`、`conversation_ask`、`conversation_delegate`、`conversation_send`，3 档单调粘性挂载）。`parentId` 仅管理拓扑与 `maxOpenChildren`；正式结果型委派走 `delegation:<callRef>`（`1 delegation = 1 dedicated Turn`、POSIX `WUNTRACED` / `SIGTTIN`、QNX 迟到隔离、OTP `DOWN` 与固定锁序无环 `DependencyWaitGraph`）；异步事件投递走 `conversation_send` 与宿主 `postToInbox()`。
6. **Layer 4 · 上下文八层装配、选择性压缩与零 LLM 召回（[手册 06](docs/manual/06-layer4-context-compaction-and-recall.md)）**
   - **确定性拼装与 KV Cache 保护**：固定八层上下文顺序与四段工具序，支持保前缀缓存的 `load_skill` 两阶段渐进披露与 Layer 7 差量尾部通知（`<tool_changes>`、`task_board_notice`）。
   - **协议感知估算与 O(1) 动态校准**：L2 `llm/estimate` 剥离活图后按目标协议线层编码精确估算，L4 `runtime/context/selection` 施加单调确认输入校准（`[1.0, 2.5]`，`rawEst >= 4,096` 与压缩屏障）。
   - **闭合单元选择性压缩与保真召回**：按不可拆分的闭合 `ContextUnit`（含原子 `event`）执行 OpenAI `strict: true` 规划与最长前缀拟合 `[u_1..u_k]`，后台 0.75 / 阻塞 0.95 双水位协同与无锁尾部拼接（省略 `Profile.context.compaction` 即禁用自动压缩）；工具输出按模型窗口 10% 自适应兜底（默认硬顶 `256 KiB`），配合终态自封顶 `read_artifact` 与发前预算预检的 `recall_context`。
7. **Layer 5 · 持久化 HITL、会话覆盖与全量可观测性（[手册 07](docs/manual/07-layer5-hitl-watch-taskboard-and-surface.md)）**
   - **传输无关 HITL**：`session.interactions` 将 `ask_user` 与 `tool_approval` 持久化落盘，支持推拉非破坏读取、幂等/409 冲突结算、`expiresAt` 超时确定性降级与 `SIGKILL` 恢复。
   - **全量可观测闭环**：提供 `TaskBoard`、三层会话覆盖栈 `setOverrides`、18 事件有界 `WatchStream`、零轮询 `session.whenIdle()` / `conv.whenIdle()`（按 `cid` 覆盖在途 `sideband`/`probe` 与 `compactor`）、三语言逐字段确认的 `usage-statistics@1.0.0`，以及零直读日志的只读轨迹闭环（`branches` / `turns` / `messagesPage` / `messageSummaries` / `toolFacts` / `toolFactsByRefs` / `artifactSource` / `readArtifact` / 无锁 `inspectSession`）。

### 2.2 源码级 6 层严格无环 DAG（Source Module Architecture）

TypeScript、Python、Rust 三套原生实现虽然遵循各自语言惯例与并发原语，但共享同一套**严格单向 6 层无环模块架构**，由自动化静态分析测试强制守卫：

```mermaid
flowchart TB
    L5["L5 · 观测、会话门面与服务宿主\nobservation → session → server\n只读轨迹与 WatchHub · 私有 _journal · 5 动词 Handle · 隔离目录 AgentServer"]
    L4["L4 · 统一执行内核\nruntime/\nprompts · tools(含 MCP/媒体 I/O) · taskboard · interaction · scheduler\ncontext(含校准策略) · sideband · collaboration(8 工具/WaitGraph/结算) · execution(ReAct/恢复)"]
    L3["L3 · 不可变宿主表面与工具池\nsurface/\nHostSurfaceSnapshot · modelDefaults() · bindingFallback · SkillLoader · ToolPool · implementationHash v7"]
    L2["L2 · 物理存储与模型线协议\nstorage/ · llm/\nJournal(v7) · 双粒度锁 · 派生索引 · fork (无业务校准策略)\nsse · usage · projection · wire · 三内置协议 → estimate (严格层内无环)"]
    L1["L1 · 声明模型与持久记录\ndefinitions/ · records/\nProfile / Provider / Tool / Skill 声明 · Schema v7 键空间 · 12 类 role:event · delegation:* (零磁盘/网络 I/O)"]
    L0["L0 · 基础错误契约与纯工具\nerrors/ · util/\nServiceError / ModelError · 无散文诊断白名单 · 规范 JSON · 时钟 · 异步原语"]

    L5 --> L4 --> L3 --> L2 --> L1 --> L0
```

| 架构层 | 目录 | 职责边界与自动化守卫不变量 |
|---|---|---|
| **L0** | `errors/`、`util/` | 统一错误类型与 HTTP 状态码表、无散文 `publicDiagnostics` 白名单、跨语言规范 JSON、可控时钟与基础异步工具；**零上层依赖** |
| **L1** | `definitions/`、`records/` | `Profile` / `Provider` / `Tool` / `Skill` 校验与规范描述符、Schema v7 记录键空间、12 类 `role: "event"` 与 `delegation:*` 纯数据结构；**严格零磁盘/网络 I/O** |
| **L2** | `storage/`、`llm/` | `storage/` 专注 `Journal`、锁、派生索引与 `fork`，**严禁包含业务校准阈值或压缩屏障策略**；`llm/` 严守 `projection → {chat, responses, anthropic} → estimate` 层内无环 DAG，**Rust `llm/` 全目录 `0 unsafe`** |
| **L3** | `surface/` | 版本化不可变 `HostSurfaceSnapshot`、`modelDefaults()`、`bindingFallback`、`SkillLoader`、`ToolPool` 与结构化 `implementationHash` v7；**零 `storage/` 依赖** |
| **L4** | `runtime/` | 提示词、工具执行门（含可选 MCP 客户端与媒体附件落盘）、任务板、HITL、五车道调度、上下文与 L4 校准策略、旁路、8 工具协作与结算编排、11 相位 `ReActLoop` 与两阶段恢复 |
| **L5** | `observation/` → `session/` → `server/` | 严格单向偏序 `observation ← session ← server`；`Session` 私有封装底层 `_journal` 不外泄可变存储，公开目录视图全部深冻结或深拷贝隔离 |

三语言均通过自动化测试强制断言：**`0` 向上依赖边、`0` 强连通分量（SCC，含 TypeScript `import type` 边）**。

---

## 三、可应用的典型业务领域

Solaris Agent 的设计目标不是做一个特定行业的成品应用，而是成为各类生产级 AI 系统的共同执行内核。以下领域的业务系统均可直接以公开包依赖接入：

| 应用领域 | 典型业务场景 | 核心依赖的 Solaris 底座能力 |
|---|---|---|
| **软件工程与自主研发** | 自主编码终端（Coding Agent）、自动化 PR 审查、重构与测试修复、CI/CD 故障定位 | 动态 `toolPool` + `SkillLoader` 热加载工程规范；五车道调度并行查代码/跑单测/管后台进程（`background_task`）；`TaskBoard` 进度追踪与 `onBeforeSettle` 自检；`tool_approval` 拦截危险命令；`rewind` / `forkSession` 多方案试错；1M 长上下文选择性压缩与 `<= 256 KiB` 历史参数完整保真 |
| **网络安全运营（SecOps / SOC）** | 告警自动富化与研判、威胁狩猎、恶意文件/固件深度逆向、事件应急响应 | 宿主确定性多阶段 `strict` 调查流水线 + `conversation_delegate` 多专家并行取证（日志、情报、样本分析）；工具原始证据不可变 SHA-256 存证与 `p1.` 多跳附件交接；`recover()` 保障长耗时取证进程重启不丢步；`usage-statistics@1.0.0` 逐单精确核算算力成本 |
| **数据智能与深度研究** | NL2SQL、BI 交互分析、金融/投研深度研报、多源学术与文档研究 | 同一会话无缝衔接单次结构化 `strict` 生成与多轮追问；跨协议多模型热切（快模型检索 + 深度推理模型综合，`route_handoff` + `bindingFallback`）；多模态 `image` 视觉块研读图表；只读 `probe()` / `conversation_ask` 零污染汇总研究进展 |
| **运维自动化与 AIOps** | 7×24 告警值守、根因定位（RCA）、周期巡检报告、受控变更与故障自愈 | 外部监控/MQ 通过 `postToInbox()` 投递事件并按 `coalesceKey` 合并防风暴；`modelRetry` 步内退避重试 + `DefaultProtocol` 内网代理；三维配额与看门狗防止长跑失控；生产写操作经 `tool_approval` 对接值班工程师 IM/工单审批并带超时安全拒绝 |
| **企业复杂业务流与数字员工** | 智能工单处置、法务合同与合规审查、供应链协同、内部知识与审批助手 | 零内置 IAM——通过只读 `Conversation.metadata` 与 `resolveSpawn` 透传租户与权限上下文；`InteractionChannel` 异步衔接企业 IM / Web / 工单系统；`sideband` 实现零干扰在线合规质检；无锁 `inspectSession` 与 `toolFacts` 满足全链路可审计要求 |
| **本地桌面、CLI 与嵌入式智能体产品** | 开发者本地 CLI、桌面副驾驶、离线/私有化一体机嵌入式 Agent 内核 | 零外部数据库与消息中间件依赖（单会话目录 100% 自包含）；Python 核心 `dependencies = []`、Rust 支持 `--no-default-features` 零 TLS 轻量化构建、TS 仅依赖 Node 24 内置 `node:sqlite`；`lockScope: 'session'` 原生支持多终端并发安全读写 |

---

## 四、三语言原生 SDK 概览

三种语言严格遵守根 [OpenSpec](openspec/README.md) 定义的同一套公开行为与 **12 项 `1.0.0` 共同 Schema**，内部并发模型、类型表示与工程结构各自遵循本语言最佳惯例（不承诺跨语言互开同一物理数据卷）。

| 语言 | 包名 / 版本 | 运行时前提 | 核心依赖与安全保证 | 并发与存储 I/O 模型 | 详尽文档 |
|---|---|---|---|---|---|
| **TypeScript** | `solaris-agent@1.0.0` | Node.js `>= 24.0.0`（原生 ESM，内置 `node:sqlite`） | 零必选第三方运行时依赖；可选 peer `@modelcontextprotocol/sdk`；`140` 源码文件 `0` 向上 / `0` SCC | 单事件循环 + `Promise`；冷开/分叉/检视/扫描/`SkillLoader` 全走非阻塞 `fs/promises`；零轮询事件驱动 `whenIdle()` | [typescript/README.md](typescript/README.md) |
| **Python** | `solaris-agent@1.0.0` | Python `>= 3.12` | 核心 `dependencies = []`（纯标准库零强依赖）；可选 `[aiohttp]`、`[mcp]` extra；`133` 模块 `0` 向上 / `0` SCC / L1 零 I/O | `asyncio` + `asyncio.to_thread` 卸载阻塞磁盘操作与取消安全 `asyncio.shield` 守卫；私有 `Session._journal` 与深拷贝目录隔离 | [python/README.md](python/README.md) |
| **Rust** | `solaris-agent@1.0.0` | Rust Edition 2024，MSRV `1.89` | 全部公开 `async fn` 编译期 `Send` 守卫；`src/llm/` 全目录 `0 unsafe`；可组合特性 `default-tls` / `rustls-no-provider` / `mcp`；`0` 向上 / `0` SCC | `tokio` 多线程运行时 + `spawn_blocking` + 取消安全 RAII `Drop` 守卫；短 `std::sync::Mutex` 状态转换、零持锁 I/O | [rust/README.md](rust/README.md) |

### 最小装配闭环示例（TypeScript）

下面以 TypeScript 展示基于 Solaris 底座装配一个支持多轮对话、受控工具与优雅释放的最小闭环（Python 与 Rust 采用完全同构的公开契约，详见对应语言包 README 与 [内核参考手册](docs/manual/README.md)）：

```ts
import { createAgentServer, defineProfile, defineTool } from 'solaris-agent';

// 1. 声明业务工具（底座负责 Schema 校验、并发车道调度、大结果落盘与审批门控）
const getOrderStatus = defineTool({
  name: 'get_order_status',
  description: '查询订单当前履约状态',
  parameters: {
    type: 'object',
    properties: { orderId: { type: 'string' } },
    required: ['orderId'],
  },
  execute: async ({ orderId }) => ({ orderId, status: 'shipped' }),
});

// 2. 声明角色画像（通过正交配置决定任意 Agent 形态）
const assistantProfile = defineProfile({
  id: 'support-assistant',
  instructions: '你是一位严谨的订单支持专家，必要时调用工具核实状态。',
  models: { default: 'openai/gpt-4o', allowed: ['openai/gpt-4o'] },
  tools: ['get_order_status'],
  retention: 'persistent',
  completion: { mode: 'open' },
});

// 3. 在进程内装配 AgentServer（零外部 DB / Broker 依赖）
const server = await createAgentServer({
  dataDir: './data/solaris',
  providers: [{
    id: 'openai',
    type: 'chat-completions',
    baseUrl: 'https://api.openai.com/v1',
    auth: { scheme: 'bearer', credentialRef: 'OPENAI_API_KEY' },
    models: [{ id: 'gpt-4o', contextTokens: 128_000, maxOutputTokens: 16_384 }],
  }],
  profiles: [assistantProfile],
  registeredTools: [getOrderStatus],
  resolveCredential: ref => process.env[ref] ?? '',
});

// 4. 创建持久化会话、提交工作并等待静默；finally 仅用 close() 释放内存句柄
const session = await server.createSession({ profileId: 'support-assistant' });
try {
  const main = session.conversations.get('main')!;
  await main.submit('帮我查一下订单 ORD-2026-001 的状态');
  await session.whenIdle();
} finally {
  await session.close();
  await server.close();
}
```

---

## 版本与兼容性

当前整体版本为 **`1.0.0`**，TypeScript、Python、Rust 三个语言包版本均为 `1.0.0`，全部 12 项跨语言共同 Schema 同步进入 **`1.0.0`** 稳定承诺基线（沿用 `SESSION_SCHEMA_VERSION = 7` 与按位稳定的 `implementationHash` v7，与 `0.19.0` / `0.20.0` v7 数据卷 100% 平滑兼容，零新增业务代码、零新增第三方依赖）。[变更与升级说明](CHANGELOG.md) · [发布记录](docs/release.md#发布记录)

### 1.0.0 稳定性与 SemVer 承诺

- **`1.0.0` 及之后（稳定主版本）**：同一大版本（`1.x.x`）内默认维持公开 API、共同 Schema 与可观察执行语义的向后兼容；兼容修复或内部重构递增 patch，兼容扩展递增 minor，常规破坏性变更一律延期至下一个大版本边界（`2.0.0`）。任何无法延期的例外必须明确记录原因、影响范围、升级路径与兼容性验证证据。
- **统一发包与独立 Schema**：正式发布时整体版本与三语言包版本同步递增，已发布的版本、tag 与归档记录绝不原地修改。12 项跨语言共同数据契约自 `1.0.0` 起各自独立维护 SemVer，仅在对应合同结构或语义变化时递增（兼容新增递增 minor，不兼容变更递增 major）。
- **包消费边界**：业务项目仅通过三语言公开包入口依赖 Solaris Agent；内部状态、日志物理编码与派生索引格式不属于公共 API，且不承诺跨语言互开同一物理数据卷。

### 整体版本与三语言包映射

| 整体版本 | TypeScript 包 | Python 包 | Rust crate | 状态 |
|---|---|---|---|---|
| `1.0.0` | `1.0.0` | `1.0.0` | `1.0.0` | **1.0.0 正式稳定基线（GA 候选，待打标 `v1.0.0`）**：通用 Agent 运行时底座正式稳定版；完整承继 `0.20.0` Pre-1.0 冻结公开 API、严格 6 层无环架构与 `SESSION_SCHEMA_VERSION = 7` / `implementationHash` v7（与 `0.19.0` / `0.20.0` 数据卷 100% 兼容）；全部 12 项共同 Schema 同步晋升 `1.0.0` 纳入稳定兼容性承诺，完成根/三语言 README 与全套文档体系重构 |

<details>
<summary>展开历史 0.x 版本映射记录（0.1.0 – 0.20.0）</summary>

| 整体版本 | TypeScript 包 | Python 包 | Rust crate | 状态 |
|---|---|---|---|---|
| `0.20.0` | `0.20.0` | `0.20.0` | `0.20.0` | 历史基线（tag `v0.20.0`）：Pre-1.0 公开 API 冻结、跨语言边界收口、结构重构与文档全量刷新专版（零新增业务功能、零新增依赖、沿用 `SESSION_SCHEMA_VERSION=7` 与按位稳定 `implementationHash` v7 兼容 `v0.19.0` 卷）——五项 API 冻结（`terminate()`/`conversation_terminate` 取代 `conv.close()`/`conversation_close` 与 TS `cancel({closeConversation})`；`postToInbox()` 取代 `postEvent()`；`resume(id?)` 前台缺省 + 单锁原子 `resumeAll()`；`maxOpenChildren`/`409 max-open-children`；`ConversationHandle` 五动词齐平 + Rust `Unspecified`）、跨语言边界收口（宿主 `configure()` 回执、`idle` 严格 FIFO、零轮询 `whenIdle()` 覆盖在途 `sideband`/`probe`+`compactor`、Python 私有 `Session._journal` & 三语言只读目录隔离）、O(本轮委派) 索引（TS 侧车 v7 `journal-dense-v7`）+ L2/L4 校准解耦 + L2 `llm/estimate` + 超大文件拆解（全三语言 6 层 0 向上/0 SCC），以及 `docs/manual/` 10 篇与 `docs/design/` 23 篇全面同步至 `v0.20.0`；升版 8 项共同 Schema |
| `0.19.0` | `0.19.0` | `0.19.0` | `0.19.0` | 历史基线（tag `v0.19.0`）：Schema v7 架构收口四大支柱 + 发布前精修三语言齐平——（1）原生 `role: "event"` 12 类规范事件表（9 持久 + 3 瞬态）与 `SidebandCommit.recordEvent`、`stagedEvents` 全退出物化、`ContextUnit` 原子 `"event"` 单元与精简三协议 `llm/projection`；（2）分离监督树与委派等待，新增 `delegation:<callRef>` 与第 8 内置工具 `conversation_delegate`（`1 delegation = 1 dedicated Turn`）、`conversation_spawn(prompt?)` 单批原子落盘、`CompletionGate` Step ②（`delegation_settled` / POSIX `WUNTRACED` / 传递 `SIGTTIN` HITL 冻表 / QNX 隔离 / OTP `DOWN`）与 `activeDelegation` 精确无环等待图；（3）三语言齐平 `usage-statistics@0.4.0`（含 7 字段 `cache`、`503 usage-overflow` 与 Unicode 标量码点排序）、`maxSessionTokens` 确认下界 + `429` 预检及统一 `effectUncertain`/错误码矩阵；（4）O(1) 缓存冻结 `server.modelDefaults()`（`fallbackEffort` 零旧名别名）与开放式 `bindingFallback`（默认 `'fallback'` / `'strict'` / 自定义同步回调，严格区分在线与真冷开相位）、`<= 512 KiB` 可恢复分批关闭与 `subtree-close:<targetId>` 持久意图屏障、紧凑取消墓碑、OpenAI `strict: true` 压缩规划与前缀预算拟合 `[u_1..u_k]`、严格 O(1) 单调确认输入校准及三语言公开导出/单对话 `whenIdle()` 卫生收口；升级至 `SESSION_SCHEMA_VERSION=7`、`implementationHash` v7 与侧车索引 TS v6 / Py & Rust v9，升版 11 项共同 Schema |
| `0.18.0` | `0.18.0` | `0.18.0` | `0.18.0` | 历史基线（tag `v0.18.0`）：五大支柱三语言齐平——（1）统一出生绑定解析 `resolveInitialBinding` 与三语言运行期 `resolveEffectiveEffort` 单源真相、`CreateConversationOptions`/`conversation_spawn`/`resolveSpawn`/`conversation_observe` 模型/`effort` 齐平、`wait_for_round` 收紧防纯配置打断、不唤醒 `paused`/零幽灵轮/双表面校验 `conversations.configure()`、受控可选第 7 内置工具 `conversation_configure`（`Profile.delegation.allowConfigure` 默认 `false`）与第 18 类 `WatchEvent` `conversation_binding`；（2）非合成助手持久化 `modelBindingHash`、全三协议（含 `chat-completions`）统一同源门控与空助手跳过、共享 L2 `llm/projection` 确定性 `buildProtocolToolIdMap` 与 `sanitizeWireToolArguments`、同轮换路由单次非授权 `route_handoff`；（3）`Profile.context.compaction.{maxOutputTokens, effort}` 与手动 `compact()` 齐平、移除 `4096` 硬锁与压缩盲目继承 `effort`、零散文 `isContextOverflow`、统一发前 `400 context-overflow` 与主采样上游溢出单次阻塞压缩重发、封闭 `compaction_settled`（含 `stop-length`）与 O(1) 同路由向上动态输入校准（侧车索引 TS v5 / Py & Rust v8）；（4）`updateSurface` 收窄至活跃分支+排队工作与三语言统一 `Session.rewind()` `409 implementation-incompatible` 门禁；（5）根规格去实现细节化与滞后文档清零；沿用 `SESSION_SCHEMA_VERSION=6`，升版 10 项共同 Schema |
| `0.17.0` | `0.17.0` | `0.17.0` | `0.17.0` | 历史基线（tag `v0.17.0`）：共享 L2 `llm/projection` 全三协议合成工具对与 Layer 7 线层 `user` 投影（防 ID 劫持、Chat 连续助手合并、Anthropic `lastPureUserIdx` 与垫片同步、Responses 双分支孤立推理守卫与 `pushUserParts`）、第 6 个内置委派工具 `conversation_close` 与 3 档单调粘性挂载、根存活不变量（持久化 `rootConversationId`、拒收 `ephemeral` 根、`409 cannot-close-root`、全路径前台回退）、收敛式子树关闭与引用计数 `closingConversations` 屏障（含 `ephemeral` 自动关闭清队列/detached 后台任务齐平与 TS `conversations.close()`）、`acceptsSend`/`closedAt` 与纯结构化 `target-closed` 有界回执，以及 Rust `reqwest` `default-tls`/`rustls-no-provider` 独立特性门控，沿用 `SESSION_SCHEMA_VERSION=6`，升版 5 项共同 Schema（`model-catalog@0.9.0`、`sideband-and-collaboration@0.3.0`、`conversation-delegation@0.9.0`、`conversation-runtime@0.9.0`、`tool-conversations@0.13.0`） |
| `0.16.0` | `0.16.0` | `0.16.0` | `0.16.0` | 历史基线（tag `v0.16.0`）：解耦式 L2 `llm/` 架构（独立纯 `sse` HTML §9.2.6 分帧、`usage` 宽容五维归一、`wire` 共享错误信封/HTTP `529` `Retry-After`/EOF 延迟驱动，三协议零横向耦合 + 纯同步解码器）、全三协议中转兼容加固（可空增量、幂等工具身份、无 `[DONE]` 闭合、Responses 独立 `itemId`/`callId` 与多段去重、Anthropic 未知块与未闭合块冲刷；纯 BYOK、零 Gemini 特例、无非流式回退）与无散文封闭 16 枚举 `invalid-stream` `details.reason` 白名单，沿用 `SESSION_SCHEMA_VERSION=6`，升版 2 项共同 Schema（`model-catalog@0.8.0`、`session-service@0.14.0`） |
| `0.15.0` | `0.15.0` | `0.15.0` | `0.15.0` | 历史基线（tag `v0.15.0`）：消除历史 `toolCalls[].arguments` 4,096 字符硬切（单调用 `<= 256 KiB` 原样保真、超限 `<= 8 KiB` 合法摘要、Anthropic 非破坏 `{"_raw": ...}`/`{"_value": ...}` 回放），工具输出/`read_artifact`/`load_skill`/`recall_context` 升级为当前模型 `contextTokens` 10% 占比自适应兜底（缺省 `64 KiB`、硬上限 `256 KiB`、并行 `<= 384 KiB`、可选 `Profile.context` 软配置）及全链路防 `413` 物理加固（消除冗余 `schedule.content`、TS `requestBody` 外置），沿用 `SESSION_SCHEMA_VERSION=6`，升版 3 项共同 Schema |
| `0.14.0` | `0.14.0` | `0.14.0` | `0.14.0` | 历史基线（tag `v0.14.0`）：单逻辑 Provider 多协议模型级可选接入覆写（`provider.models[]` 支持可选 `type`/`auth`/`baseUrl`/`endpoint`/`outputLimitField`，严格拒收显式 `null`、跨协议 `outputLimitField` 重置、跨层 `auth.header` 冲突校验、幂等 `resolveEffectiveProvider`、单协议 `model_binding_hash` 按位零漂移、`updateSurface` 头名大小写规范归一、全五类采样有效凭据与装饰器改写保真），沿用 `SESSION_SCHEMA_VERSION=6`，仅升版 `model-catalog@0.6.0` |
| `0.13.0` | `0.13.0` | `0.13.0` | `0.13.0` | 历史基线（tag `v0.13.0`）：步内模型退避重试 `modelRetry` + 第 17 类 `attempt_retry` 事件、零依赖 `Retry-After`、封闭无散文 `details.transport` 与默认零 `stderr`（Rust `llm/` 零 `unsafe`）、三语言 `delta`/15 码读时 `modelRetryable` 齐平与 `DefaultProtocol` 原生可选代理（默认直连，支持 `none`/`env`/`custom`），沿用 `SESSION_SCHEMA_VERSION=6`，升版 4 项共同 Schema |
| `0.12.0` | `0.12.0` | `0.12.0` | `0.12.0` | 历史基线（tag `v0.12.0`）：16 事件 `WatchStream`（新增步级 `usage`、增强 `tool` 含 `callId`/`<=4096B rawArguments`/`schedule`）、`ToolFact` `includeArguments`、零盘读 `artifactSource` + `ArtifactSlice.source`、三语言 binding-only `followUp` 零幽灵轮次收口与 Rust 全 46 个公开 `async fn` `Send` 保证，沿用 `SESSION_SCHEMA_VERSION=6`，升版 3 项共同 Schema |
| `0.11.1` | `0.11.1` | `0.11.1` | `0.11.1` | 历史基线（tag `v0.11.1`，补丁修复）：`openai-responses` 无损 `reasoning_text` 回放（`reasoningFormat`/`reasoningSummary`）、Layer 7 与全量 `synthetic: true` 工具对线层 `role: "user"` 投影、三语言协议齐平与入站 SSE 槽位防碰撞修复，沿用 `SESSION_SCHEMA_VERSION=6` 与全部 12 项共同 Schema 不变 |
| `0.11.0` | `0.11.0` | `0.11.0` | `0.11.0` | 历史基线（tag `v0.11.0`）：统一内存 `SkillLoader`（消除 `.skill-blobs/` 与 `skills.json`、新增 `skills_changed` 事件）、`Session.updateMetadata` 原子合并更新、只读轨迹闭环（`branches()`/`turns()`/`toolFacts(branchId)`/`readArtifact()`），沿用 `SESSION_SCHEMA_VERSION=6`，升版 6 项共同 Schema |
| `0.10.1` | `0.10.1` | `0.10.1` | `0.10.1` | 历史基线（tag `v0.10.1`）：Rust 统一递归按键排序规范 JSON（免疫下游 Cargo `serde_json/preserve_order` 特性统一，修复 `responseRef` 浅水合 `503 corrupt-session`），三语言共同 Schema 与 `SESSION_SCHEMA_VERSION=6` 不变 |
| `0.10.0` | `0.10.0` | `0.10.0` | `0.10.0` | 历史基线（tag `v0.10.0`），O(working_set) 惰性前缀冷开与 v6 派生索引、`messagesPage`/`toolFactsByRefs`/`messageSummaries`、非阻塞异步冷开/分叉、容错 `listSessionSummaries` 与无锁只读 `inspectSession`（沿用 `SESSION_SCHEMA_VERSION=6`）归档 |
| `0.9.0` | `0.9.0` | `0.9.0` | `0.9.0` | 历史基线，独立 `agentskills.io` 解析器、卷级 CAS `.skill-blobs/`、`resolveSpawn` + `inheritSkills`、保 KV Cache `load_skill`、统一终态 `read_artifact`、结构化 `implementation_hash` v6 与 `SESSION_SCHEMA_VERSION=6` 归档 |
| `0.8.0` | `0.8.0` | `0.8.0` | `0.8.0` | 历史基线，动态 Host Surface（`updateSurface`）、中性 `toolPool`（默认 `locked`/可选 `dynamic`）、统一工具分类、三层会话覆盖栈、`Layer 7 <tool_changes>`、`sideband.toolsMode` 与 `SESSION_SCHEMA_VERSION=5` 归档 |
| `0.7.0` | `0.7.0` | `0.7.0` | `0.7.0` | 历史基线，声明式 `storage` 布局（默认 `'per-session-dir'` + 中性 `.lock`）、`lockScope: 'session'` 多进程并发锁、跨进程只读安全点分叉与 `409 storage-layout-mismatch` 防护归档 |
| `0.6.0` | `0.6.0` | `0.6.0` | `0.6.0` | 历史基线，通用 `CompletionGate` 结算裁决器、可选 `TaskBoard`、`resolveSpawnMetadata`、公开 `DefaultProtocol` 与存储层 `forkSession` 归档 |
| `0.5.0` | `0.5.0` | `0.5.0` | `0.5.0` | 历史基线，内置三协议、多模态视觉块、统一有界 `WatchStream`、宿主 `postEvent` 与运行时加固归档 |
| `0.4.0` | `0.4.0` | `0.4.0` | `0.4.0` | 历史基线，Layers 1–5 统一 Conversation 运行时与三语言独立 Carbon 审查归档 |
| `0.3.0` | `0.3.0` | `0.3.0` | `0.3.0` | 历史基线，七项按需能力与核心交互归档（末代四通道版本） |
| `0.2.1` | `0.2.1` | `0.2.1` | `0.2.1` | 历史本地版本，Python 独立分发包 |
| `0.2.0` | `0.2.0` | `0.2.0` | `0.2.0` | 已冻结的发布基线：workflow 直接请求同 key 在途唯一、workflow 期限声明；`workflow-channel` 与 `session-configuration` schema 升至 `0.2.0` |
| `0.1.0` | `0.1.0` | `0.1.0` | `0.1.0` | 首个正式发布基线（tag `v0.1.0`） |

</details>

### 1.0.0 全部 12 项共同 Schema 映射

除治理合同 [multilanguage-sdk](openspec/specs/multilanguage-sdk/spec.md) 外，`1.0.0` 的全部 12 项跨语言共同 Schema 均已冻结并晋升至 **`1.0.0`**（历史四通道 `generation-channel`、`workflow-channel`、`interactive-channel`、`loop-channel` 已于 `0.4.0` 由统一 `Conversation` 运行时退役并归档）：

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `1.0.0` | `conversation-runtime` | `1.0.0` | [统一 Session / ConversationRegistry、四动词生命周期（`close`/`cancel`/`terminate`/`deleteSession`）、根对话存活不变量、`<= 512 KiB` 可恢复分批 `subtree-close:<targetId>`、`maxOpenChildren` / `409 max-open-children`、原生 `role: "event"` 与 `stagedEvents`、宿主 `configure()` 结构化回执、零轮询 `whenIdle()`、对称出生绑定、中性 `toolPool` 与三维配额](openspec/specs/conversation-runtime/spec.md) |
| `1.0.0` | `async-execution-engine` | `1.0.0` | [11 相位 ReActLoop、BoundaryCommit 单一写入漏斗（`route_handoff`、上游溢出阻塞重发）、五车道 ToolScheduler、O(本轮委派) `CompletionGate` Step ②、宿主 `postToInbox()`、`session.resume(id?)` 前台缺省 + 单锁原子 `session.resumeAll()`、`idle` 严格 FIFO vs `active` 抢占序、统一五动词 `ConversationHandle`、全用途步内重试与 Rust `Send` 约束](openspec/specs/async-execution-engine/spec.md) |
| `1.0.0` | `sideband-and-collaboration` | `1.0.0` | [Conversation 级非侵入 `sideband`（KV Prefix 一致、双模式 `toolsMode`、先落盘 `attempt` 后锁外 `onComplete`、`SidebandCommit.recordEvent` 9 类持久化事件白名单）、只读 `probe` 及按 `cid` 纳入 `whenIdle()`](openspec/specs/sideband-and-collaboration/spec.md) |
| `1.0.0` | `context-compaction` | `1.0.0` | [闭合 `ContextUnit`（含原子 `"event"`）、OpenAI `strict: true` `COMPACTION_PLAN_SCHEMA`、最长可容纳前缀拟合 `[u_1..u_k]`、严格 O(1) 单调确认输入校准（策略归位 L4 `runtime/context/selection`）、省略 `Profile.context.compaction` 禁用自动压缩、独立压缩预算与无锁尾部拼接](openspec/specs/context-compaction/spec.md) |
| `1.0.0` | `human-interaction` | `1.0.0` | [持久化非破坏性 `InteractionChannel`、`ask_user` 零槽位挂起与委派链传递 `SIGTTIN` 冻表、`tool_approval` 释放槽位审批与有界 `expiresAt` 超时确定性降级](openspec/specs/human-interaction/spec.md) |
| `1.0.0` | `session-service` | `1.0.0` | [会话生命周期、`SESSION_SCHEMA_VERSION = 7` 与按位稳定 `implementationHash` v7、派生索引（TS v7 / Py & Rust v9）、私有存储封装与不可变/深拷贝只读目录隔离、O(1) 缓存冻结 `server.modelDefaults()`（`fallbackEffort`）、18 事件有界 `watch`、完整只读轨迹闭环、无锁 `inspectSession`、`forkSession` 与显式两阶段 `recover()`](openspec/specs/session-service/spec.md) |
| `1.0.0` | `session-configuration` | `1.0.0` | [独立 `agentskills.io` 解析器、统一内存 `SkillLoader`、声明式 `Profile.knowledge` 与 `maxOpenChildren`、开放式 `bindingFallback`（`'fallback'` / `'strict'` / 自定义同步回调）与活跃分支收窄热更新 `updateSurface(patch)`](openspec/specs/session-configuration/spec.md) |
| `1.0.0` | `tool-conversations` | `1.0.0` | [本机与 MCP 工具、`RESERVED_TOOL_NAMES`（含 `conversation_terminate` 与 `conversation_*` 前缀保留）、历史 `toolCalls[].arguments` 完整保真、10% 上下文占比自适应工具输出兜底、`delegation:<callRef>` 产物交接与 `read_artifact`/`recall_context`/`load_skill`、Layer 7 `<tool_changes>` 与 3 点执行前复检](openspec/specs/tool-conversations/spec.md) |
| `1.0.0` | `timeline-branches` | `1.0.0` | [统一会话级同文件多分支时间线、安全截点（含 `stagedEvents`/活跃委派/`subtree-close:*`）、三语言统一 `rewind` `409 implementation-incompatible` 门禁与分支作用域清理、分支拓扑 `branches()`、冻结分支黑盒等价查询与 `CompactionView` 分支继承](openspec/specs/timeline-branches/spec.md) |
| `1.0.0` | `model-catalog` | `1.0.0` | [`providerId/modelId` 精确身份、单逻辑 Provider 多协议模型级覆写、三内置协议解耦式 L2 流式解码与封闭 16 枚举 `invalid-stream`、L2 `llm/projection` 原生事件投影与同源门控、L2 `llm/estimate` 协议感知输入估算（活图统一剥离）与 `DefaultProtocol` 原生可选代理](openspec/specs/model-catalog/spec.md) |
| `1.0.0` | `usage-statistics` | `1.0.0` | [全三语言齐平逐字段确认五维语义 Token 与 7 字段 `cache`、`scope`/`purpose` 过滤、`incompleteAttempts`、`503 usage-overflow` 安全整数溢出守护与真 Unicode 标量码点升序，暖冷逐字节等价](openspec/specs/usage-statistics/spec.md) |
| `1.0.0` | `conversation-delegation` | `1.0.0` | [八正交内置跨对话工具（`conversation_{spawn, configure, cancel, terminate, observe, ask, delegate, send}`）、分离监督树（`maxOpenChildren`）与委派等待（`delegation:<callRef>`、`1 delegation = 1 dedicated Turn`、`activeDelegation` 无环等待图）、`toolPool` 单调求交委派衰减与两阶段 `resolveSpawn`](openspec/specs/conversation-delegation/spec.md) |

Schema 版本只标识跨语言共同数据结构与可观察语义，不要求三种语言使用相同的内部类结构或 JSONL 物理记录格式。`implementationHash` 表示宿主执行实现指纹，内部日志 `version` 表示单语言存储格式版本，均不替代共同 Schema 版本。

<details>
<summary>展开历史 0.x 共同 Schema 映射记录（0.2.1 – 0.20.0）</summary>

**历史映射（`0.20.0` Pre-1.0 公开 API 冻结、跨语言边界收口与结构重构基线，tag `v0.20.0`）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.20.0` | `conversation-runtime` | `0.12.0` | [统一 Session / ConversationRegistry、**Pre-1.0 四动词生命周期契约（`close()` 仅留资源句柄、`cancel()` 停工作并彻底移除 TS `cancel({ closeConversation: true })`、`terminate()` 经 `conversations.terminate(id)` / `conv.terminate()` 永久终结非根子树、`deleteSession()` 删持久数据）、`maxOpenChildren` / `409 max-open-children`（补齐 Python/Rust `reparent` `details.limit`）、宿主 `configure()` 结构化回执 `{ conversation, applied, model, effort?, maxOutputTokens? }`、零轮询 `whenIdle()` / `ConversationHandle.whenIdle()` 同步覆盖按 `cid` 追踪的在途 `sideband`/`probe` 与 `compactor`、修复 TS `meta.maxSessionTokens` 省略继承 vs 显式 `null` 清除三态语义**、`SESSION_SCHEMA_VERSION=7` 原生 `role: "event"` 与 `stagedEvents`、`<= 512 KiB` 可恢复分批 `subtree-close:<targetId>`、对称出生绑定解析、中性 `toolPool` 与 `Profile.limits.modelRetry`](openspec/specs/conversation-runtime/spec.md) |
| `0.20.0` | `async-execution-engine` | `0.8.0` | [11 相位 ReActLoop、BoundaryCommit 单一漏斗、五车道 ToolScheduler、**`CompletionGate` Step ② O(本轮委派) 索引查询、宿主 `postToInbox()` / `post_to_inbox()`（取代 `postEvent` / `PostEvent*`）、`session.resume(id?)` 前台缺省 + 结构化 `ResumeResult`、单锁整批原子预检 `session.resumeAll()` / `resume_all()`（含 `compatible === false` 优先拦截与 unwinding `paused` driver 静默等待）、`idle` 态 `Joint Preflight`/`configure`/`drain` 严格持久化 FIFO、统一五动词 `ConversationHandle`（`submit`/`steer`/`interrupt`/`directive`/`cancel`，移除 TS `conv.followUp()`、补齐 Rust `steer`/`steer_message`/`interrupt`）与 Rust `EffortOverride::Unspecified` / `MaxOutputTokensOverride::Unspecified`**、全五用途步内退避重试与多线程异步句柄 `Send` 约束](openspec/specs/async-execution-engine/spec.md) |
| `0.20.0` | `sideband-and-collaboration` | `0.6.0` | [Conversation 级非侵入 `sideband`（锁外 `onComplete` 先提交 `attempt(succeeded)`、`SidebandCommit.recordEvent` 9 类持久化白名单、`toolsMode: 'inherit' \| 'disabled'`）与只读 `probe`（**按 `cid` 纳入 `session.whenIdle()` 与 `ConversationHandle.whenIdle()` 等待集合［含 Rust RAII `Drop` 守卫与 TS/Python `finally` 唤醒、独立于无关兄弟对话］，并统一以 `503 session-closed` 守卫关闭态调用**）](openspec/specs/sideband-and-collaboration/spec.md) |
| `0.20.0` | `context-compaction` | `0.4.0` | [闭合 ContextUnit 寻址（含原子 `"event"` 单元）、OpenAI `strict: true` `COMPACTION_PLAN_SCHEMA`、最长可容纳前缀拟合 `[u_1..u_k]`、严格 O(1) 单调确认输入校准（策略统一归位 L4 `runtime/context/selection`）、省略 `Profile.context.compaction` 禁用全部自动压缩、独立压缩预算与推理强度、上游溢出单次阻塞压缩重发与无锁尾部拼接](openspec/specs/context-compaction/spec.md) |
| `0.20.0` | `human-interaction` | `0.1.0` | [持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级](openspec/specs/human-interaction/spec.md) |
| `0.20.0` | `session-service` | `0.17.0` | [会话生命周期、**`SESSION_SCHEMA_VERSION=7` 与按位稳定 `implementationHash` v7（直接兼容 `v0.19.0` 卷零 `409`）、TS 侧车索引 v7 `journal-dense-v7` 与全热路径 `loadDelegations` 零历史已结案委派 `pread`、私有存储封装（Python 私有 `Session._journal` 移除公有 `session.journal`/`session.records`）、不可变/深拷贝只读目录隔离（TS `server.profiles()` `503 server-closed` + 深冻结、Python 保留 callable 深拷贝、Rust 新增 `AgentServer::profiles()` / `is_closed()` 与 `REASONING_EFFORTS`）**、O(1) 缓存冻结 `server.modelDefaults()`（`fallbackEffort`）、18 事件有界 `watch`、100% 自包含声明式 `storage`、`Session.updateMetadata`、完整只读轨迹闭环、`forkSession` 与显式 `recover`](openspec/specs/session-service/spec.md) |
| `0.20.0` | `session-configuration` | `0.10.0` | [独立 `agentskills.io` 解析器、统一内存 `SkillLoader`、声明式 `Profile.knowledge`、**`Profile.delegation.maxOpenChildren`（Python 支持 camelCase/snake_case 严拒双别名混传，TS 复用统一校验至 `surface/snapshot.ts`）**、开放式 `AgentServerOptions.bindingFallback`（默认 `'fallback'` / `'strict'` / 自定义同步回调）与活跃分支收窄热更新 `updateSurface(patch)`](openspec/specs/session-configuration/spec.md) |
| `0.20.0` | `tool-conversations` | `0.16.0` | [本机与 MCP 工具、**`RESERVED_TOOL_NAMES` 与 `COLLABORATION_TOOL_NAMES` 以 `conversation_terminate` 取代 `conversation_close`（`conversation_*` 前缀继续保留历史名称防碰撞）**、`delegation:<callRef>` 产物交接纳入 `read_artifact`、`recall_context` 发前预算预检、历史 `toolCalls[].arguments` 完整性、10% 上下文占比自适应输出兜底、`toolFacts`/`toolFactsByRefs`、Layer 7 `<tool_changes>` 与 3 点执行前复检](openspec/specs/tool-conversations/spec.md) |
| `0.20.0` | `timeline-branches` | `0.7.0` | [统一会话级同文件多分支时间线、安全截点（纳入未物化 `stagedEvents`、活跃 `delegation:*` 与未终结 `subtree-close:*`）、三语言统一 `rewind` `409 implementation-incompatible` 门禁与分支作用域 `subtree-close:*` 清理、分支拓扑枚举 `branches()`、冻结分支黑盒等价查询与 CompactionView 分支继承](openspec/specs/timeline-branches/spec.md) |
| `0.20.0` | `model-catalog` | `0.12.0` | [providerId/modelId 身份、单逻辑 Provider 多协议模型级可选接入覆写、`chat-completions` / 无状态 `openai-responses` / `anthropic-messages` 三内置协议（**新增严格无环 L2 `llm/estimate` 协议感知输入 Token 估算［`projection -> adapters -> estimate`，统一先剥离活图 `parts` 再按目标协议线层编码，计入 Responses `reasoningSummary` 与 Anthropic 块形态］**、共享 L2 `llm/projection` 原生投影 12 类 `role: "event"`、同源 `(model, modelBindingHash)` 门控、确定性 `buildProtocolToolIdMap` 与 `sanitizeWireToolArguments`、纯增量 SSE 分帧、封闭 16 枚举 `invalid-stream`）、`DefaultProtocol` 原生可选代理与源模型签名隔离](openspec/specs/model-catalog/spec.md) |
| `0.20.0` | `usage-statistics` | `0.4.0` | [全三语言齐平 `usage-statistics@0.4.0`：逐字段确认的五维总量语义 token 与 7 字段 `cache`、`scope`/`purpose` 过滤、`incompleteAttempts`、`UsageMetric`、`503 usage-overflow` 安全整数溢出守护与真 Unicode 标量码点升序，暖冷逐字节等价](openspec/specs/usage-statistics/spec.md) |
| `0.20.0` | `conversation-delegation` | `0.12.0` | [八正交内置跨对话工具（**`conversation_terminate` 取代 `conversation_close` 紧跟 `conversation_cancel`，同步更新 Layer 4a 提示词与协作错误回执；`maxOpenChildren` / `409 max-open-children` 明确区分监督树占用名额与委派等待**）、`conversation_delegate`（`1 delegation = 1 dedicated Turn`）、`conversation_spawn(prompt?)` 单批原子落盘、`conversation_configure`、`conversation_observe`、`conversation_ask`、`conversation_send`、精确有向 `activeDelegation` 无环等待图、`toolPool` 单调求交委派衰减与两阶段 `resolveSpawn`](openspec/specs/conversation-delegation/spec.md) |

**历史映射（`0.19.0` Schema v7 架构收口：原生 `role: "event"`、委派专属轮、实时全局模型默认回落与发布前精修基线，tag `v0.19.0`）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.19.0` | `conversation-runtime` | `0.11.0` | 统一 Session / ConversationRegistry、`SESSION_SCHEMA_VERSION=7` 原生 `role: "event"` 12 类封闭事件表与 `stagedEvents`（`idle => stagedEvents=[]`）、`<= 512 KiB` 可恢复分批子树关闭 + 持久化 `subtree-close:<targetId>` 意图屏障、零正文紧凑取消墓碑、`reparent` 全子树关闭屏障、`PauseReason` 补齐 `implementation-drift`、单对话 `ConversationHandle.whenIdle()`、`maxSessionTokens` 确认下界与 `updateLimits({ maxSessionTokens: null })` 清除支持 |
| `0.19.0` | `async-execution-engine` | `0.7.0` | 11 相位 ReActLoop、BoundaryCommit 单一漏斗（原生 `role: "event"` 边界交付、`maxSessionTokens` 确认下界与 5 态 `resume()`/`429` 预检、`CompletionGate` Step ② 委派驱动专属轮收口与 POSIX `WUNTRACED`/`SIGTTIN`/QNX/OTP `DOWN`）、五车道 ToolScheduler、全五用途步内退避重试、宿主 `postEvent`、正交 Directive 与多线程异步句柄 `Send` 约束 |
| `0.19.0` | `sideband-and-collaboration` | `0.5.0` | Conversation 级非侵入 `sideband`（先提交 `attempt(succeeded)` 后锁外 `onComplete`、`SidebandCommit.recordEvent` 9 类持久化白名单取代 `recordSyntheticExchange`、`toolsMode: 'inherit' \| 'disabled'`）与只读 `probe`（统一接入内存 `bindingFallback` 解析） |
| `0.19.0` | `context-compaction` | `0.4.0` | 闭合 ContextUnit 寻址（新增原子 `"event"` 单元）、OpenAI `strict: true` `COMPACTION_PLAN_SCHEMA`、最长可容纳前缀拟合 `[u_1..u_k]`、严格 O(1) 单调确认输入校准、省略 `Profile.context.compaction` 禁用自动压缩、独立压缩预算与上游溢出单次阻塞压缩重发 |
| `0.19.0` | `human-interaction` | `0.1.0` | 持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级 |
| `0.19.0` | `session-service` | `0.16.0` | 会话生命周期、`SESSION_SCHEMA_VERSION=7`、结构化 `implementationHash` v7、侧车派生索引 TS v6 / Py & Rust v9、O(1) 缓存冻结只读 `server.modelDefaults()`（`fallbackEffort` 零旧名别名）、`conversation_binding.fallbackReason`、统一 `effectUncertain` 与跨语言 HTTP 状态码矩阵、`MessageSummary` 去 `synthetic` 增 `event?` 与 18 事件有界 `watch` |
| `0.19.0` | `session-configuration` | `0.9.0` | 独立 `agentskills.io` 解析器、统一内存 `SkillLoader`、声明式 `Profile.knowledge`、开放式 `AgentServerOptions.bindingFallback`（默认 `'fallback'` / `'strict'` / 自定义同步回调，区分在线与真冷开相位）与活跃分支收窄热更新 `updateSurface(patch)` |
| `0.19.0` | `tool-conversations` | `0.15.0` | 本机与 MCP 工具、`RESERVED_TOOL_NAMES` 纳入 `conversation_delegate`、`delegation:<callRef>` 产物交接纳入 `read_artifact`、`recall_context` 发前窗口预算预检、`runtime/tools/schema` 严格校验、历史 `toolCalls[].arguments` 完整性与 10% 上下文占比自适应输出兜底 |
| `0.19.0` | `timeline-branches` | `0.7.0` | 统一会话级同文件多分支时间线、安全截点（纳入未物化 `stagedEvents`/活跃委派/`subtree-close:*`）、三语言统一 `rewind` `409 implementation-incompatible` 门禁与分支作用域 `subtree-close:*` 清理、分支拓扑 `branches()` 与 CompactionView 分支继承 |
| `0.19.0` | `model-catalog` | `0.11.0` | providerId/modelId 身份、单逻辑 Provider 多协议模型级可选接入覆写、三内置协议精简共享 L2 `llm/projection` 原生投影 12 类 `role: "event"`、收紧 `isContextOverflow`、同源门控、确定性 `buildProtocolToolIdMap` 与 `sanitizeWireToolArguments`、封闭 16 枚举 `invalid-stream` 与 `DefaultProtocol` 原生可选代理 |
| `0.19.0` | `usage-statistics` | `0.4.0` | 全三语言齐平 `usage-statistics@0.4.0`：逐字段确认五维 token 与 7 字段 `cache`、`scope`/`purpose` 过滤、`incompleteAttempts`、`503 usage-overflow` 与真 Unicode 标量码点排序 |
| `0.19.0` | `conversation-delegation` | `0.11.0` | 八正交内置跨对话工具（新增第 8 工具 `conversation_delegate`、`1 delegation = 1 dedicated Turn`、`conversation_spawn(prompt?)` 单批原子落盘、`conversation_observe` 补齐 `lastTurnId` 与委派结案唤醒）、分离监督树与精确 `activeDelegation` 无环等待图、`conversation_configure`、`conversation_close`、`toolPool` 单调求交委派衰减与两阶段 `resolveSpawn` |

**历史映射（`0.18.0` 子对话模型/推理强度全生命周期控制、跨协议热切上下文加固、1M 长上下文压缩闭环与 `updateSurface` 活跃分支收窄基线，tag `v0.18.0`）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.18.0` | `conversation-runtime` | `0.10.0` | 统一 Session / ConversationRegistry、对称出生模型/effort/maxOutputTokens 绑定解析与专用非唤醒配置原语 `conversations.configure()` / `handle.configure()`、`Profile.delegation.allowConfigure` 与 `Profile.context.compaction.{maxOutputTokens, effort}`、根对话存活不变量与收敛式子树关闭、中性 `toolPool`、统一工具分类、四回调透传 `Conversation.metadata`、统一 `resolveSpawn`、Turn-Start 锁定不可变内存 `HostSurfaceSnapshot`、全模式 `onBeforeSettle`/`settlePresets`、三维配额与 `Profile.limits.modelRetry` |
| `0.18.0` | `async-execution-engine` | `0.6.0` | 11 相位 ReActLoop、BoundaryCommit 单一漏斗（同轮工具循环实际换路由单次非授权 `route_handoff`、主采样上游 `context-overflow` 单次 `BlockingCompact` 全新 `request:<newRef>` 重发）、五车道 ToolScheduler（`wait_for_round` 收紧纯配置不打断在途工具）、全五用途步内退避重试、`CompletionGate`、宿主 `postEvent`、正交 Directive 与多线程异步句柄 `Send` 约束 |
| `0.18.0` | `sideband-and-collaboration` | `0.4.0` | Conversation 级非侵入 `sideband`（`toolsMode: 'inherit' \| 'disabled'` 与锁外 `onComplete`）、`SidebandCommit` 受控写回、成对合成工具记录（含 `route_handoff`）与只读 `probe` |
| `0.18.0` | `context-compaction` | `0.3.0` | 闭合 ContextUnit 寻址、解耦压缩预算与推理强度（移除 `4096` 硬锁，默认 `<= 32,768` 且省略 `effort`）、`Profile.context.compaction.{maxOutputTokens, effort}` 与手动 `compact()` 齐平、封闭 `compaction_settled` 诊断（含 `stop-length`）与 O(1) 同路由向上动态输入校准（`[1.0, 2.5]`） |
| `0.18.0` | `human-interaction` | `0.1.0` | 持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级 |
| `0.18.0` | `session-service` | `0.15.0` | 会话生命周期、100% 自包含声明式 `storage` 布局与双粒度排他锁、`SESSION_SCHEMA_VERSION=6`、根规格黑盒化与 18 事件有界 `watch`（含 `conversation_binding`）、`Session.updateMetadata`、完整只读轨迹闭环、无散文 `publicDiagnostics`、容错 `listSessionSummaries`、100% 无锁只读 `inspectSession`、结构化 `implementation_hash` v6、三层覆盖栈、`forkSession` 与保守显式 `recover` |
| `0.18.0` | `session-configuration` | `0.8.0` | 独立 `agentskills.io` 磁盘发现解析器、统一内存 `SkillLoader`、纯声明式 `Profile.knowledge` 权限选择器、三入口对称出生绑定解析与 `updateSurface(patch)` 活跃分支收窄（O(1) `surfaceShrunk` 快路径） |
| `0.18.0` | `tool-conversations` | `0.14.0` | 本机与 MCP 工具、`RESERVED_TOOL_NAMES` 纳入 `conversation_configure` 与 `route_handoff`、统一发前超窗拒绝 `400 context-overflow`、历史 `toolCalls[].arguments` 完整性、10% 上下文占比自适应工具输出兜底、顶层 `callId` 与 5 态持久状态、`toolFacts`/`toolFactsByRefs`、Layer 7 `<tool_changes>`、3 点执行前复检、可选 `TaskBoard`、多模态 `image` 块与历史召回 |
| `0.18.0` | `timeline-branches` | `0.6.0` | 统一会话级同文件多分支时间线、安全截点、三语言统一 `Session.rewind()` `ensureCompatible()` 与目标分支完整性/漂移门禁（`409 implementation-incompatible`）、三语言统一 `forkNode`、分支拓扑枚举 `branches()`、冻结分支黑盒等价查询与 CompactionView 分支继承 |
| `0.18.0` | `model-catalog` | `0.10.0` | providerId/modelId 身份、单逻辑 Provider 多协议模型级可选接入覆写、`chat-completions` / 无状态 `openai-responses` / `anthropic-messages` 三内置协议（真实助手持久化可选 `modelBindingHash`、全三协议同源门控与空助手跳过、共享 L2 `llm/projection` `buildProtocolToolIdMap` 与 `sanitizeWireToolArguments`、收紧 `isContextOverflow`、纯增量 SSE 分帧、宽容五维用量归一、中转兼容解码与封闭 16 枚举 `invalid-stream`）、`DefaultProtocol` 原生可选代理与源模型签名隔离 |
| `0.18.0` | `usage-statistics` | `0.3.0` | 逐字段确认的五维总量语义 token 与缓存用量、按 Conversation/Turn/用途只读统计与旁路/压缩计量 |
| `0.18.0` | `conversation-delegation` | `0.10.0` | 七正交内置跨对话工具（含 `conversation_configure`）、`conversation_spawn` 统一支持 `model`/`effort`、两阶段 `resolveSpawn` 透传父级实时绑定、`conversation_observe` 回显绑定与 `wait=true` 唤醒收窄、`conversation_close`、`toolPool` 单调求交委派衰减、`inheritSkills: 'intersect'`、`TaskBoard` 拓扑可见性、`reparent` 与无环等待图 |

**历史映射（`0.17.0` 全三协议合成消息线层投影、内置 `conversation_close`、收敛式子树关闭与根存活不变量基线，tag `v0.17.0`）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.17.0` | `conversation-runtime` | `0.9.0` | 统一 Session / ConversationRegistry、根对话存活不变量与收敛式子树关闭、中性 `toolPool`、统一工具分类、四回调透传 `Conversation.metadata`、统一 `resolveSpawn`、Turn-Start 锁定不可变内存 `HostSurfaceSnapshot`、全模式 `onBeforeSettle`/`settlePresets`、三维配额、`Profile.limits.modelRetry` 与动态工具输出上限软配置 |
| `0.17.0` | `async-execution-engine` | `0.5.0` | 11 相位 ReActLoop、BoundaryCommit 单一漏斗、五车道 ToolScheduler、步内可重试模型错误自动退避重试、`CompletionGate` 结算裁决/防悬空守卫/`Paused(host_pause)`、宿主 `postEvent`、正交 Directive 与多线程异步句柄 `Send` 约束 |
| `0.17.0` | `sideband-and-collaboration` | `0.3.0` | Conversation 级非侵入 `sideband`（`toolsMode: 'inherit' \| 'disabled'` 与锁外 `onComplete`）、`SidebandCommit` 受控写回、成对合成工具记录（全三内置协议线层无条件剥离 Layer 7 并将全部合成工具对投影为 `role: "user"`）与只读 `probe` |
| `0.17.0` | `context-compaction` | `0.2.0` | 闭合 ContextUnit 寻址、聚焦 `compact({ focus?, model? })` 抢占、紧凑 `maxOutputTokens <= 4096`、`replaced_history_only` 作用域锚点与无锁尾部拼接 |
| `0.17.0` | `human-interaction` | `0.1.0` | 持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级 |
| `0.17.0` | `session-service` | `0.14.0` | 会话生命周期、100% 自包含声明式 `storage` 布局与双粒度排他锁、`SESSION_SCHEMA_VERSION=6`、O(working_set) 惰性前缀冷开与可重算派生索引、`Session.updateMetadata`、完整只读轨迹闭环、按码白名单 `publicDiagnostics`、容错 `listSessionSummaries`、100% 无锁只读 `inspectSession`、结构化 `implementation_hash` v6、三层覆盖栈、`forkSession`、显式 `recover` 与 17 事件有界 `watch` |
| `0.17.0` | `session-configuration` | `0.7.0` | 独立 `agentskills.io` 磁盘发现解析器、统一内存 `SkillLoader`、纯声明式 `Profile.knowledge` 权限选择器、单一原子热更新 `updateSurface(patch)` 与三层配置覆盖栈 |
| `0.17.0` | `tool-conversations` | `0.13.0` | 本机与 MCP 工具、`RESERVED_TOOL_NAMES` / `COLLABORATION_TOOL_NAMES` 纳入 `conversation_close`、历史 `toolCalls[].arguments` 完整性、10% 上下文占比自适应工具输出兜底、顶层 `callId` 与 5 态持久状态、`toolFacts`/`toolFactsByRefs`、Layer 7 `<tool_changes>`、3 点执行前复检、可选 `TaskBoard`、多模态 `image` 块与历史召回 |
| `0.17.0` | `timeline-branches` | `0.5.0` | 同文件多分支时间线、安全截点、三语言统一 `rewind` `forkNode`、分支拓扑枚举 `branches()`、冻结分支索引化查询与时间线区间会计请求可见性、`404 branch-not-found`、CompactionView 分支继承与附件归属 |
| `0.17.0` | `model-catalog` | `0.9.0` | providerId/modelId 身份、单逻辑 Provider 多协议模型级可选接入覆写、三内置协议（共享 L2 `llm/projection` 合成消息与 Layer 7 线层投影、解耦纯增量 SSE 分帧、宽容五维用量归一、中转兼容流式解码与封闭 16 枚举 `invalid-stream` `details.reason`）、无散文 `details.transport`/默认零 `stderr`、`DefaultProtocol` 原生可选代理配置与源模型签名隔离 |
| `0.17.0` | `usage-statistics` | `0.3.0` | 逐字段确认的五维总量语义 token 与缓存用量、按 Conversation/Turn/用途只读统计与旁路/压缩计量 |
| `0.17.0` | `conversation-delegation` | `0.9.0` | 六正交内置跨对话工具（含 `conversation_close`）、3 档单调粘性挂载与精确同源 Layer 4a 提示词、`acceptsSend`/`closedAt`、纯结构化 `target-closed` 有界回执、`toolPool` 单调求交委派衰减、两阶段 `resolveSpawn` 与 `inheritSkills: 'intersect'`、`TaskBoard` 拓扑可见性、`reparent` 与无环等待图 |

**历史映射（`0.16.0` 解耦式 L2 流式线协议架构、中转兼容 SSE 解码与封闭枚举 `invalid-stream` 诊断基线，tag `v0.16.0`）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.16.0` | `conversation-runtime` | `0.8.0` | 统一 Session / ConversationRegistry、中性 `toolPool`（默认 `locked`/可选 `dynamic`）、统一工具分类、四回调透传 `Conversation.metadata`、统一 `resolveSpawn` 与三入口对称 `skills`/`instructionPreset`、Turn-Start 锁定不可变内存 `HostSurfaceSnapshot` 与 `liveCatalog ∩ profileAllowed` 渲染省略、全模式 `onBeforeSettle`/`settlePresets`、三维配额、`Profile.limits.modelRetry` 与 `Profile.context.{toolOutputContextRatio, maxToolOutputBytes}` 动态工具输出上限软配置 |
| `0.16.0` | `async-execution-engine` | `0.5.0` | 11 相位 ReActLoop、BoundaryCommit 单一漏斗、五车道 ToolScheduler、步内可重试模型错误自动退避重试（覆盖 `turn`/`sideband`/`probe`/`compaction`/`recall`、封闭 4 码集、多尝试递增编号与部分 `usage` 保真、`cancel > interrupt > turnDurationMs > stream-idle-timeout` 抢占优先级与 0ms 退避睡眠抢占、孤儿 `pending` 尝试崩溃恢复）、`CompletionGate` 结算裁决/防悬空守卫/`Paused(host_pause)`、宿主 `postEvent`、正交 Directive 与多线程异步句柄 `Send` 约束 |
| `0.16.0` | `sideband-and-collaboration` | `0.2.0` | Conversation 级非侵入 `sideband`（支持 `toolsMode: 'inherit' \| 'disabled'`、确定性历史工具折叠与锁外 `onComplete`）、`SidebandCommit` 受控写回、成对合成工具记录与只读 `probe` |
| `0.16.0` | `context-compaction` | `0.2.0` | 闭合 ContextUnit 寻址、聚焦 `compact({ focus?, model? })` 抢占、紧凑 `maxOutputTokens <= 4096`、`replaced_history_only` 作用域锚点与无锁尾部拼接 |
| `0.16.0` | `human-interaction` | `0.1.0` | 持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级 |
| `0.16.0` | `session-service` | `0.14.0` | 会话生命周期、100% 自包含声明式 `storage` 布局与双粒度排他锁、`SESSION_SCHEMA_VERSION=6`、O(working_set) 惰性前缀冷开与可重算派生索引、`Session.updateMetadata` 原子合并更新、完整只读轨迹闭环（`branches()`/`turns()`［三语言统一 15 码读时派生 `retryable` 与顶层净化 `details`］/`toolFacts(branchId)`/零盘读 `artifactSource()`/`readArtifact().source` 与 8 级确定性 CAS 决胜序）、按码白名单 `publicDiagnostics`（`invalid-stream` 互斥支持 2xx 非 SSE `{ status, code? }` 或封闭 16 枚举 SSE/L2 `{ reason }`）、非阻塞异步冷开/分叉、容错 `listSessionSummaries`、100% 无锁只读 `inspectSession`、结构化 `implementation_hash` v6、三层覆盖栈、`forkSession`、显式 `recover` 与 17 事件有界 `watch` |
| `0.16.0` | `session-configuration` | `0.7.0` | 独立 `agentskills.io` 磁盘发现解析器、统一内存 `SkillLoader`、纯声明式 `Profile.knowledge` 权限选择器、单一原子热更新 `updateSurface(patch)` 与三层配置覆盖栈 |
| `0.16.0` | `tool-conversations` | `0.12.0` | 本机与 MCP 工具、历史 `toolCalls[].arguments` 完整性（单调用 `<= 256 KiB` 完整保真、超限 `<= 8 KiB` 合法自描述 JSON 摘要、三语言统一 `> 64 KiB` 外置）、按当前模型 `contextTokens` 10% 占比自适应的工具输出/`read_artifact`/`load_skill`/`recall_context` 兜底、顶层 `callId` 与 5 态持久状态、`toolFacts`/`toolFactsByRefs`、Layer 7 `<tool_changes>`、3 点执行前复检、可选 `TaskBoard`、多模态 `image` 块与历史召回 |
| `0.16.0` | `timeline-branches` | `0.5.0` | 同文件多分支时间线、安全截点、三语言统一 `rewind` `forkNode`、分支拓扑枚举 `branches()`、冻结分支索引化分页/摘要/轮次/工具事实/产物归属与时间线区间会计请求可见性、`404 branch-not-found` 统一语义、CompactionView 分支继承与附件归属 |
| `0.16.0` | `model-catalog` | `0.8.0` | providerId/modelId 身份、单逻辑 Provider 多协议模型级可选接入覆写、`chat-completions` / 无状态 `openai-responses` / `anthropic-messages` 三内置协议（解耦纯增量 HTML SSE §9.2.6 分帧、宽容五维用量归一、中转兼容流式解码与三语言缺陷齐平、HTTP `429`/`503`/`529` `Retry-After`、Cloudflare/扁平错误信封、封闭 16 枚举 `invalid-stream` `details.reason`；纯 BYOK、零 Gemini 特例、无非流式回退）、封闭 7 枚举无散文 `details.transport`/默认零 `stderr`、`DefaultProtocol` 原生可选代理配置与源模型签名隔离 |
| `0.16.0` | `usage-statistics` | `0.3.0` | 逐字段确认的五维总量语义 token 与缓存用量、按 Conversation/Turn/用途只读统计与旁路/压缩计量 |
| `0.16.0` | `conversation-delegation` | `0.8.0` | 五正交跨对话工具、`toolPool` 单调求交委派衰减、基于实时内存 `HostSurfaceSnapshot` 的两阶段 `resolveSpawn` 与 `inheritSkills: 'intersect'`、`conversation_spawn` 受控 `skills` 传递、`TaskBoard` 拓扑可见性、`reparent` 与无环等待图 |

**历史映射（`0.15.0` 历史 `toolCalls[].arguments` 完整保真、Anthropic 非破坏回放与 10% 上下文自适应输出兜底基线，tag `v0.15.0`）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.15.0` | `conversation-runtime` | `0.8.0` | 统一 Session / ConversationRegistry、中性 `toolPool`、统一工具分类、四回调透传 `Conversation.metadata`、统一 `resolveSpawn`、Turn-Start 锁定不可变内存 `HostSurfaceSnapshot`、全模式 `onBeforeSettle`/`settlePresets`、三维配额、`Profile.limits.modelRetry` 与 `Profile.context.{toolOutputContextRatio, maxToolOutputBytes}` |
| `0.15.0` | `async-execution-engine` | `0.5.0` | 11 相位 ReActLoop、BoundaryCommit 单一漏斗、五车道 ToolScheduler、全五用途步内可重试模型错误自动退避重试、`CompletionGate`、宿主 `postEvent`、正交 Directive 与多线程异步句柄 `Send` 约束 |
| `0.15.0` | `sideband-and-collaboration` | `0.2.0` | Conversation 级非侵入 `sideband`（支持 `toolsMode: 'inherit' \| 'disabled'`、确定性历史工具折叠与锁外 `onComplete`）、`SidebandCommit` 受控写回、成对合成工具记录与只读 `probe` |
| `0.15.0` | `context-compaction` | `0.2.0` | 闭合 ContextUnit 寻址、聚焦 `compact({ focus?, model? })` 抢占、紧凑 `maxOutputTokens <= 4096`、`replaced_history_only` 作用域锚点与无锁尾部拼接 |
| `0.15.0` | `human-interaction` | `0.1.0` | 持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级 |
| `0.15.0` | `session-service` | `0.13.0` | 会话生命周期、100% 自包含声明式 `storage` 布局与双粒度排他锁、`SESSION_SCHEMA_VERSION=6`、O(working_set) 惰性前缀冷开与可重算派生索引、`Session.updateMetadata`、完整只读轨迹闭环（15 码读时 `retryable`、零盘读 `artifactSource()`、`readArtifact().source`）、按码白名单 `publicDiagnostics`、无锁只读 `inspectSession` 与 17 事件有界 `watch` |
| `0.15.0` | `session-configuration` | `0.7.0` | 独立 `agentskills.io` 磁盘发现解析器、统一内存 `SkillLoader`、纯声明式 `Profile.knowledge` 权限选择器、单一原子热更新 `updateSurface(patch)` 与三层配置覆盖栈 |
| `0.15.0` | `tool-conversations` | `0.12.0` | 本机与 MCP 工具、历史 `toolCalls[].arguments` 完整保真（`<= 256 KiB` 原样保真、超限 `<= 8 KiB` 合法摘要、统一 `> 64 KiB` 外置）、10% 上下文占比自适应工具输出/`read_artifact`/`load_skill`/`recall_context` 兜底、顶层 `callId` 与 5 态持久状态、`toolFacts`/`toolFactsByRefs`、Layer 7 `<tool_changes>`、可选 `TaskBoard` 与多模态 `image` 块 |
| `0.15.0` | `timeline-branches` | `0.5.0` | 同文件多分支时间线、安全截点、三语言统一 `rewind` `forkNode`、分支拓扑枚举 `branches()`、冻结分支索引化查询与时间线区间会计请求可见性、`404 branch-not-found`、CompactionView 分支继承与附件归属 |
| `0.15.0` | `model-catalog` | `0.7.0` | providerId/modelId 身份、单逻辑 Provider 多协议模型级可选接入覆写、三内置协议（Anthropic 严格有限 RFC 8259 JSON 非破坏 `{"_raw": ...}`/`{"_value": ...}` 回放）、零依赖 HTTP `Retry-After`、封闭 7 枚举无散文 `details.transport`/默认零 `stderr`、`DefaultProtocol` 原生可选代理配置与源模型签名隔离 |
| `0.15.0` | `usage-statistics` | `0.3.0` | 逐字段确认的五维总量语义 token 与缓存用量、按 Conversation/Turn/用途只读统计与旁路/压缩计量 |
| `0.15.0` | `conversation-delegation` | `0.8.0` | 五正交跨对话工具、`toolPool` 单调求交委派衰减、两阶段 `resolveSpawn` 与 `inheritSkills: 'intersect'`、`conversation_spawn` 受控 `skills` 传递、`TaskBoard` 拓扑可见性、`reparent` 与无环等待图 |

**历史映射（`0.14.0` 单逻辑 Provider 多协议模型级可选接入覆写基线，tag `v0.14.0`）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.14.0` | `conversation-runtime` | `0.7.0` | 统一 Session / ConversationRegistry、中性 `toolPool`、统一工具分类、四回调透传 `Conversation.metadata`、统一 `resolveSpawn`、Turn-Start 锁定不可变内存 `HostSurfaceSnapshot`、全模式 `onBeforeSettle`/`settlePresets`、三维配额与 `Profile.limits.modelRetry` |
| `0.14.0` | `async-execution-engine` | `0.5.0` | 11 相位 ReActLoop、BoundaryCommit 单一漏斗、五车道 ToolScheduler、全五用途步内可重试模型错误自动退避重试、`CompletionGate`、宿主 `postEvent`、正交 Directive 与多线程异步句柄 `Send` 约束 |
| `0.14.0` | `sideband-and-collaboration` | `0.2.0` | Conversation 级非侵入 `sideband`（支持 `toolsMode: 'inherit' \| 'disabled'`、确定性历史工具折叠与锁外 `onComplete`）、`SidebandCommit` 受控写回、成对合成工具记录与只读 `probe` |
| `0.14.0` | `context-compaction` | `0.2.0` | 闭合 ContextUnit 寻址、聚焦 `compact({ focus?, model? })` 抢占、紧凑 `maxOutputTokens <= 4096`、`replaced_history_only` 作用域锚点与无锁尾部拼接 |
| `0.14.0` | `human-interaction` | `0.1.0` | 持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级 |
| `0.14.0` | `session-service` | `0.13.0` | 会话生命周期、100% 自包含声明式 `storage` 布局与双粒度排他锁、`SESSION_SCHEMA_VERSION=6`、O(working_set) 惰性前缀冷开与可重算派生索引、`Session.updateMetadata`、完整只读轨迹闭环（15 码读时 `retryable`、零盘读 `artifactSource()`、`readArtifact().source`）、按码白名单 `publicDiagnostics`、无锁只读 `inspectSession` 与 17 事件有界 `watch` |
| `0.14.0` | `session-configuration` | `0.7.0` | 独立 `agentskills.io` 磁盘发现解析器、统一内存 `SkillLoader`、纯声明式 `Profile.knowledge` 权限选择器、单一原子热更新 `updateSurface(patch)` 与三层配置覆盖栈 |
| `0.14.0` | `tool-conversations` | `0.11.0` | 本机与 MCP 工具、顶层 `callId` 与 5 态持久状态、异步重叠 `schedule` 观测、`toolFacts` / `toolFactsByRefs` 可选 `includeArguments`、保 KV Cache `load_skill`、终态自封顶 `read_artifact`、Layer 7 `<tool_changes>`、可选 `TaskBoard` 与多模态 `image` 块 |
| `0.14.0` | `timeline-branches` | `0.5.0` | 同文件多分支时间线、安全截点、三语言统一 `rewind` `forkNode`、分支拓扑枚举 `branches()`、冻结分支索引化查询与时间线区间会计请求可见性、`404 branch-not-found`、CompactionView 分支继承与附件归属 |
| `0.14.0` | `model-catalog` | `0.6.0` | providerId/modelId 身份、单逻辑 Provider 多协议模型级可选接入覆写（`models[].{type, auth, baseUrl, endpoint, outputLimitField}` + 幂等 `resolveEffectiveProvider` + 单协议 `modelBindingHash` 按位零漂移）、三内置协议、零依赖 HTTP `Retry-After`、封闭 7 枚举无散文 `details.transport`/默认零 `stderr`、`DefaultProtocol` 原生可选代理配置与源模型签名隔离 |
| `0.14.0` | `usage-statistics` | `0.3.0` | 逐字段确认的五维总量语义 token 与缓存用量、按 Conversation/Turn/用途只读统计与旁路/压缩计量 |
| `0.14.0` | `conversation-delegation` | `0.8.0` | 五正交跨对话工具、`toolPool` 单调求交委派衰减、两阶段 `resolveSpawn` 与 `inheritSkills: 'intersect'`、`conversation_spawn` 受控 `skills` 传递、`TaskBoard` 拓扑可见性、`reparent` 与无环等待图 |

**历史映射（`0.13.0` 步内模型退避重试 `modelRetry`、结构化无散文 `details.transport` 与 `DefaultProtocol` 原生可选代理基线，tag `v0.13.0`）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.13.0` | `conversation-runtime` | `0.7.0` | 统一 Session / ConversationRegistry、中性 `toolPool`、统一工具分类、四回调透传 `Conversation.metadata`、统一 `resolveSpawn`、Turn-Start 锁定不可变内存 `HostSurfaceSnapshot`、全模式 `onBeforeSettle`/`settlePresets`、三维配额与 `Profile.limits.modelRetry` |
| `0.13.0` | `async-execution-engine` | `0.5.0` | 11 相位 ReActLoop、BoundaryCommit 单一漏斗、五车道 ToolScheduler、全五用途步内可重试模型错误自动退避重试（封闭 4 码集、0ms 抢占睡眠、多尝试部分 `usage` 保真与崩溃恢复）、`CompletionGate`、宿主 `postEvent`、正交 Directive 与多线程异步句柄 `Send` 约束 |
| `0.13.0` | `sideband-and-collaboration` | `0.2.0` | Conversation 级非侵入 `sideband`（支持 `toolsMode: 'inherit' \| 'disabled'`、确定性历史工具折叠与锁外 `onComplete`）、`SidebandCommit` 受控写回、成对合成工具记录与只读 `probe` |
| `0.13.0` | `context-compaction` | `0.2.0` | 闭合 ContextUnit 寻址、聚焦 `compact({ focus?, model? })` 抢占、紧凑 `maxOutputTokens <= 4096`、`replaced_history_only` 作用域锚点与无锁尾部拼接 |
| `0.13.0` | `human-interaction` | `0.1.0` | 持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级 |
| `0.13.0` | `session-service` | `0.13.0` | 会话生命周期、100% 自包含声明式 `storage` 布局与双粒度排他锁、`SESSION_SCHEMA_VERSION=6`、O(working_set) 惰性前缀冷开与可重算派生索引、`Session.updateMetadata`、完整只读轨迹闭环（15 码读时 `retryable`、零盘读 `artifactSource()`、`readArtifact().source`）、按码白名单 `publicDiagnostics`、无锁只读 `inspectSession` 与 17 事件有界 `watch`（含 `attempt_retry`、`usage`） |
| `0.13.0` | `session-configuration` | `0.7.0` | 独立 `agentskills.io` 磁盘发现解析器、统一内存 `SkillLoader`、纯声明式 `Profile.knowledge` 权限选择器、单一原子热更新 `updateSurface(patch)` 与三层配置覆盖栈 |
| `0.13.0` | `tool-conversations` | `0.11.0` | 本机与 MCP 工具、顶层 `callId` 与 5 态持久状态、异步重叠 `schedule` 观测、`toolFacts` / `toolFactsByRefs` 可选 `includeArguments`、保 KV Cache `load_skill`、终态自封顶 `read_artifact`、Layer 7 `<tool_changes>`、可选 `TaskBoard` 与多模态 `image` 块 |
| `0.13.0` | `timeline-branches` | `0.5.0` | 同文件多分支时间线、安全截点、三语言统一 `rewind` `forkNode`、分支拓扑枚举 `branches()`、冻结分支索引化查询与时间线区间会计请求可见性、`404 branch-not-found`、CompactionView 分支继承与附件归属 |
| `0.13.0` | `model-catalog` | `0.5.0` | providerId/modelId 身份、三内置协议、零依赖 HTTP `Retry-After`、封闭 7 枚举无散文 `details.transport` 与默认零 `stderr`（Rust `llm/` 零 `unsafe`）、`DefaultProtocol` 原生可选代理配置（`none`/`env`/`custom`）与源模型签名隔离 |
| `0.13.0` | `usage-statistics` | `0.3.0` | 逐字段确认的五维总量语义 token 与缓存用量、按 Conversation/Turn/用途只读统计与旁路/压缩计量 |
| `0.13.0` | `conversation-delegation` | `0.8.0` | 五正交跨对话工具、`toolPool` 单调求交委派衰减、两阶段 `resolveSpawn` 与 `inheritSkills: 'intersect'`、`conversation_spawn` 受控 `skills` 传递、`TaskBoard` 拓扑可见性、`reparent` 与无环等待图 |

**历史映射（`0.12.0` 16 事件 `WatchStream`、零盘读 `artifactSource`、binding-only `followUp` 收口与 Rust `Send` 保证基线，tag `v0.12.0`）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.12.0` | `conversation-runtime` | `0.6.0` | 统一 Session / ConversationRegistry、中性 `toolPool`（默认 `locked`/可选 `dynamic`）、统一工具分类、四回调透传 `Conversation.metadata`、统一 `resolveSpawn` 与三入口对称 `skills`/`instructionPreset`、Turn-Start 锁定不可变内存 `HostSurfaceSnapshot` 与 `liveCatalog ∩ profileAllowed` 渲染省略、全模式 `onBeforeSettle`/`settlePresets` 与三维配额 |
| `0.12.0` | `async-execution-engine` | `0.4.0` | 11 相位 ReActLoop、BoundaryCommit 单一漏斗、五车道 ToolScheduler、`CompletionGate` 结算裁决/防悬空守卫/`Paused(host_pause)`、宿主 `postEvent`、正交 Directive（含空闲/排空纯绑定 `followUp` 零幽灵轮次、跨模型 `effort`/输出上限归一、FIFO 队列与 `pointReady` 安全点及双漂移守卫）与多线程异步句柄 `Send` 约束 |
| `0.12.0` | `sideband-and-collaboration` | `0.2.0` | Conversation 级非侵入 `sideband`（支持 `toolsMode: 'inherit' \| 'disabled'`、确定性历史工具折叠与锁外 `onComplete`）、`SidebandCommit` 受控写回、成对合成工具记录与只读 `probe` |
| `0.12.0` | `context-compaction` | `0.2.0` | 闭合 ContextUnit 寻址、聚焦 `compact({ focus?, model? })` 抢占、紧凑 `maxOutputTokens <= 4096`、`replaced_history_only` 作用域锚点与无锁尾部拼接 |
| `0.12.0` | `human-interaction` | `0.1.0` | 持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级 |
| `0.12.0` | `session-service` | `0.12.0` | 会话生命周期、100% 自包含声明式 `storage` 布局与双粒度排他锁、`SESSION_SCHEMA_VERSION=6`、O(working_set) 惰性前缀冷开与可重算派生索引、`Session.updateMetadata` 原子合并更新、完整只读轨迹闭环（`branches()`/`turns()`/`toolFacts(branchId)`/零盘读 `artifactSource()`/`readArtifact().source` 与 8 级确定性 CAS 决胜序）、非阻塞异步冷开/分叉、容错 `listSessionSummaries`、100% 无锁只读 `inspectSession`、结构化 `implementation_hash` v6、三层覆盖栈、`forkSession`、显式 `recover` 与 16 事件有界 `watch` |
| `0.12.0` | `session-configuration` | `0.7.0` | 独立 `agentskills.io` 磁盘发现解析器、统一内存 `SkillLoader`、纯声明式 `Profile.knowledge` 权限选择器、单一原子热更新 `updateSurface(patch)` 与三层配置覆盖栈 |
| `0.12.0` | `tool-conversations` | `0.11.0` | 本机与 MCP 工具、顶层 `callId` 与 5 态持久状态、异步重叠 `schedule.ack`/`schedule.delivered: true` 观测、按引用批量读取 `toolFactsByRefs` 与 `toolFacts` 默认零盘读元数据及可选 `includeArguments` 验签还原、保 KV Cache 的 `load_skill({ id })`、非静默两阶段技能披露、统一终态自封顶 `read_artifact`、Layer 7 `<tool_changes>`、3 点执行前复检、可选 `TaskBoard`、多模态 `image` 块与历史召回 |
| `0.12.0` | `timeline-branches` | `0.5.0` | 同文件多分支时间线、安全截点、三语言统一 `rewind` `forkNode`、分支拓扑枚举 `branches()`、冻结分支索引化分页/摘要/轮次/工具事实/产物归属与时间线区间会计请求可见性、`404 branch-not-found` 统一语义、CompactionView 分支继承与附件归属 |
| `0.12.0` | `model-catalog` | `0.4.0` | providerId/modelId 身份、`chat-completions` / 无状态 `openai-responses`（含无损 `reasoning_text` 通道与 Layer 7/`synthetic` 线层投影） / `anthropic-messages` 三内置协议与 `DefaultProtocol` 公开装饰基元、源模型签名隔离 |
| `0.12.0` | `usage-statistics` | `0.3.0` | 逐字段确认的五维总量语义 token 与缓存用量、按 Conversation/Turn/用途只读统计与旁路/压缩计量 |
| `0.12.0` | `conversation-delegation` | `0.8.0` | 五正交跨对话工具、`toolPool` 单调求交委派衰减、基于实时内存 `HostSurfaceSnapshot` 的两阶段 `resolveSpawn` 与 `inheritSkills: 'intersect'`、`conversation_spawn` 受控 `skills` 传递、`TaskBoard` 拓扑可见性、`reparent` 与无环等待图 |

**历史映射（`0.11.1` `openai-responses` 推理内容回放与 Layer 7/`synthetic` 投影补丁基线，tag `v0.11.1`，与 `0.11.0` Schema 相同）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.11.1` | `conversation-runtime` | `0.6.0` | 统一 Session / ConversationRegistry、中性 `toolPool`（默认 `locked`/可选 `dynamic`）、统一工具分类、四回调透传 `Conversation.metadata`、统一 `resolveSpawn` 与三入口对称 `skills`/`instructionPreset`、Turn-Start 锁定不可变内存 `HostSurfaceSnapshot` 与 `liveCatalog ∩ profileAllowed` 渲染省略、全模式 `onBeforeSettle`/`settlePresets` 与三维配额 |
| `0.11.1` | `async-execution-engine` | `0.3.0` | 11 相位 ReActLoop、BoundaryCommit 单一漏斗、五车道 ToolScheduler、`CompletionGate` 结算裁决/防悬空守卫/`Paused(host_pause)`、宿主 `postEvent` 与含 `settlePolicy` 槽的正交 Directive |
| `0.11.1` | `sideband-and-collaboration` | `0.2.0` | Conversation 级非侵入 `sideband`（支持 `toolsMode: 'inherit' \| 'disabled'`、确定性历史工具折叠与锁外 `onComplete`）、`SidebandCommit` 受控写回、成对合成工具记录与只读 `probe` |
| `0.11.1` | `context-compaction` | `0.2.0` | 闭合 ContextUnit 寻址、聚焦 `compact({ focus?, model? })` 抢占、紧凑 `maxOutputTokens <= 4096`、`replaced_history_only` 作用域锚点与无锁尾部拼接 |
| `0.11.1` | `human-interaction` | `0.1.0` | 持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级 |
| `0.11.1` | `session-service` | `0.11.0` | 会话生命周期、100% 自包含声明式 `storage` 布局与双粒度排他锁、`SESSION_SCHEMA_VERSION=6`、O(working_set) 惰性前缀冷开与可重算派生索引、`Session.updateMetadata` 原子合并更新、完整只读轨迹闭环（`branches()`/`turns()`/`toolFacts(branchId)`/`readArtifact()`）、非阻塞异步冷开/分叉、容错 `listSessionSummaries`、100% 无锁只读 `inspectSession`、结构化 `implementation_hash` v6、三层覆盖栈、`forkSession`、显式 `recover` 与 15 事件有界 `watch` |
| `0.11.1` | `session-configuration` | `0.7.0` | 独立 `agentskills.io` 磁盘发现解析器、统一内存 `SkillLoader`、纯声明式 `Profile.knowledge` 权限选择器、单一原子热更新 `updateSurface(patch)` 与三层配置覆盖栈 |
| `0.11.1` | `tool-conversations` | `0.10.0` | 本机与 MCP 工具、按引用批量读取 `toolFactsByRefs`、保 KV Cache 的 `load_skill({ id })`、非静默两阶段技能披露、统一终态自封顶 `read_artifact`、Layer 7 `<tool_changes>`、3 点执行前复检、可选 `TaskBoard`、多模态 `image` 块与历史召回 |
| `0.11.1` | `timeline-branches` | `0.5.0` | 同文件多分支时间线、安全截点、三语言统一 `rewind` `forkNode`、分支拓扑枚举 `branches()`、冻结分支索引化分页/摘要/轮次/工具事实/产物归属与时间线区间会计请求可见性、`404 branch-not-found` 统一语义、CompactionView 分支继承与附件归属 |
| `0.11.1` | `model-catalog` | `0.4.0` | providerId/modelId 身份、`chat-completions` / 无状态 `openai-responses`（含无损 `reasoning_text` 通道与 Layer 7/`synthetic` 线层投影） / `anthropic-messages` 三内置协议与 `DefaultProtocol` 公开装饰基元、源模型签名隔离 |
| `0.11.1` | `usage-statistics` | `0.3.0` | 逐字段确认的五维总量语义 token 与缓存用量、按 Conversation/Turn/用途只读统计与旁路/压缩计量 |
| `0.11.1` | `conversation-delegation` | `0.8.0` | 五正交跨对话工具、`toolPool` 单调求交委派衰减、基于实时内存 `HostSurfaceSnapshot` 的两阶段 `resolveSpawn` 与 `inheritSkills: 'intersect'`、`conversation_spawn` 受控 `skills` 传递、`TaskBoard` 拓扑可见性、`reparent` 与无环等待图 |

**历史映射（`0.11.0` 统一内存 `SkillLoader`、`Session.updateMetadata` 与只读轨迹闭环基线，tag `v0.11.0`）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.11.0` | `conversation-runtime` | `0.6.0` | 统一 Session / ConversationRegistry、中性 `toolPool`（默认 `locked`/可选 `dynamic`）、统一工具分类、四回调透传 `Conversation.metadata`、统一 `resolveSpawn` 与三入口对称 `skills`/`instructionPreset`、Turn-Start 锁定不可变内存 `HostSurfaceSnapshot` 与 `liveCatalog ∩ profileAllowed` 渲染省略、全模式 `onBeforeSettle`/`settlePresets` 与三维配额 |
| `0.11.0` | `async-execution-engine` | `0.3.0` | 11 相位 ReActLoop、BoundaryCommit 单一漏斗、五车道 ToolScheduler、`CompletionGate` 结算裁决/防悬空守卫/`Paused(host_pause)`、宿主 `postEvent` 与含 `settlePolicy` 槽的正交 Directive |
| `0.11.0` | `sideband-and-collaboration` | `0.2.0` | Conversation 级非侵入 `sideband`（支持 `toolsMode: 'inherit' \| 'disabled'`、确定性历史工具折叠与锁外 `onComplete`）、`SidebandCommit` 受控写回、成对合成工具记录与只读 `probe` |
| `0.11.0` | `context-compaction` | `0.2.0` | 闭合 ContextUnit 寻址、聚焦 `compact({ focus?, model? })` 抢占、紧凑 `maxOutputTokens <= 4096`、`replaced_history_only` 作用域锚点与无锁尾部拼接 |
| `0.11.0` | `human-interaction` | `0.1.0` | 持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级 |
| `0.11.0` | `session-service` | `0.11.0` | 会话生命周期、100% 自包含声明式 `storage` 布局（零 `.skill-blobs/` 与 `skills.json`）与双粒度排他锁、`SESSION_SCHEMA_VERSION=6`、O(working_set) 惰性前缀冷开与可重算派生索引（TS v4 / Py & Rust v7）、`Session.updateMetadata` 原子合并更新与 `Conversation.metadata` 隔离、完整只读轨迹闭环（`branches()`/`turns()`/`toolFacts(branchId)`/`readArtifact()`）、非阻塞异步冷开/分叉、容错 `listSessionSummaries`、100% 无锁只读 `inspectSession`、结构化 `implementation_hash` v6、三层覆盖栈、`forkSession`、显式 `recover` 与 15 事件有界 `watch`（新增 `skills_changed`） |
| `0.11.0` | `session-configuration` | `0.7.0` | 独立 `agentskills.io` 磁盘发现解析器、统一内存 `SkillLoader`（多根加载、`staticSkills`、`transform`、只读枚举、零依赖防抖目录与资源监控、合并单飞 `reload()`、1-to-1 后置绑定、`409 skill-loader-managed` 与 `503 loader-closed`）、纯声明式 `Profile.knowledge` 权限选择器、单一原子热更新 `updateSurface(patch)`（移除 `refreshOpenSessionSkills` 与 `409 skill-in-use`）与三层配置覆盖栈 |
| `0.11.0` | `tool-conversations` | `0.10.0` | 本机与 MCP 工具、按引用批量读取 `toolFactsByRefs`、保 KV Cache 的 `load_skill({ id })`、非静默两阶段技能披露（默认 2048 tokens / `search_skills`）、统一终态自封顶 `read_artifact`、Layer 7 `<tool_changes>`、3 点执行前复检、可选 `TaskBoard`、多模态 `image` 块与历史召回 |
| `0.11.0` | `timeline-branches` | `0.5.0` | 同文件多分支时间线、安全截点、三语言统一 `rewind` `forkNode`、分支拓扑枚举 `branches()`、冻结分支索引化分页/摘要/轮次/工具事实/产物归属与时间线区间会计请求可见性、`404 branch-not-found` 统一语义、CompactionView 分支继承与附件归属 |
| `0.11.0` | `model-catalog` | `0.4.0` | providerId/modelId 身份、`chat-completions` / 无状态 `openai-responses` / `anthropic-messages` 三内置协议与 `DefaultProtocol` 公开装饰基元、源模型签名隔离 |
| `0.11.0` | `usage-statistics` | `0.3.0` | 逐字段确认的五维总量语义 token 与缓存用量、按 Conversation/Turn/用途只读统计与旁路/压缩计量 |
| `0.11.0` | `conversation-delegation` | `0.8.0` | 五正交跨对话工具、`toolPool` 单调求交委派衰减、基于实时内存 `HostSurfaceSnapshot` 的两阶段 `resolveSpawn` 与 `inheritSkills: 'intersect'`、`conversation_spawn` 受控 `skills` 传递、`TaskBoard` 拓扑可见性、`reparent` 与无环等待图 |

**历史映射（`0.10.1` Rust `serde_json/preserve_order` 规范 JSON 补丁基线，与 `0.10.0` Schema 相同）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.10.1` | `conversation-runtime` | `0.5.0` | 统一 Session / ConversationRegistry、中性 `toolPool`（默认 `locked`/可选 `dynamic`）、统一工具分类、四回调透传 `Conversation.metadata`、统一 `resolveSpawn`（移除 `resolveSpawnMetadata`）与三入口对称 `skills`/`instructionPreset`、全模式 `onBeforeSettle`/`settlePresets` 与三维配额 |
| `0.10.1` | `async-execution-engine` | `0.3.0` | 11 相位 ReActLoop、BoundaryCommit 单一漏斗、五车道 ToolScheduler、`CompletionGate` 结算裁决/防悬空守卫/`Paused(host_pause)`、宿主 `postEvent` 与含 `settlePolicy` 槽的正交 Directive |
| `0.10.1` | `sideband-and-collaboration` | `0.2.0` | Conversation 级非侵入 `sideband`（支持 `toolsMode: 'inherit' \| 'disabled'`、确定性历史工具折叠与锁外 `onComplete`）、`SidebandCommit` 受控写回、成对合成工具记录与只读 `probe` |
| `0.10.1` | `context-compaction` | `0.2.0` | 闭合 ContextUnit 寻址、聚焦 `compact({ focus?, model? })` 抢占、紧凑 `maxOutputTokens <= 4096`、`replaced_history_only` 作用域锚点与无锁尾部拼接 |
| `0.10.1` | `human-interaction` | `0.1.0` | 持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级 |
| `0.10.1` | `session-service` | `0.10.0` | 会话生命周期、声明式 `storage` 布局与双粒度排他锁、`SESSION_SCHEMA_VERSION=6`、O(working_set) 惰性前缀冷开与可重算 v6 派生索引、非阻塞异步冷开/分叉与取消安全、容错 `listSessionSummaries`、100% 无锁只读 `inspectSession`、索引化分页 `messagesPage` / `messageSummaries`、结构化 `implementation_hash` v6、三层覆盖栈、`forkSession`、显式 `recover` 与 14 事件有界 `watch` |
| `0.10.1` | `session-configuration` | `0.6.0` | 独立 `agentskills.io` 磁盘发现解析器（`discoverSkills`/`parseSkillDir`/`parseSkillMarkdown`）、服务器级 `HostSurface.skills` 与 `server.listSkills`、声明式 `Profile.knowledge` 与卷级 CAS `.skill-blobs/` + `skills.json` v2、单一原子热更新 `updateSurface(patch)`（含 `409 skill-in-use` 全分支校验）与三层配置覆盖栈 |
| `0.10.1` | `tool-conversations` | `0.9.0` | 本机与 MCP 工具、按引用批量读取与元数据补齐 `toolFactsByRefs`（含 `includeValues` `503 artifact-unavailable` 严检）、保 KV Cache 的 `load_skill({ id })`（32 KiB 内联 + `> 32 KiB` `p1.` 溢出，永不改写 Layer 3）、非静默两阶段技能披露（默认 2048 tokens / `search_skills`）、统一终态自封顶 `read_artifact({ artifactRef, offset?, limit? })`（严格 `<= 8192` UTF-8 JSON 字节）、Layer 7 `<tool_changes>`、3 点执行前复检、可选 `TaskBoard`、多模态 `image` 块与历史召回 |
| `0.10.1` | `timeline-branches` | `0.4.0` | 同文件多分支时间线、安全截点、空闲 rewind、冻结分支索引化分页/摘要/工具事实查询与 `404 branch-not-found` 统一语义、CompactionView 分支继承与附件归属 |
| `0.10.1` | `model-catalog` | `0.4.0` | providerId/modelId 身份、`chat-completions` / 无状态 `openai-responses` / `anthropic-messages` 三内置协议与 `DefaultProtocol` 公开装饰基元、源模型签名隔离 |
| `0.10.1` | `usage-statistics` | `0.3.0` | 逐字段确认的五维总量语义 token 与缓存用量、按 Conversation/Turn/用途只读统计与旁路/压缩计量 |
| `0.10.1` | `conversation-delegation` | `0.7.0` | 五正交跨对话工具、`toolPool` 单调求交委派衰减、统一两阶段 `resolveSpawn`（支持 `metadata`/`skills`/`instructionPreset`/`initialTasks`）与 `inheritSkills`、`conversation_spawn` 受控 `skills` 传递、`TaskBoard` 拓扑可见性、`reparent` 与无环等待图 |

**历史映射（`0.10.0` O(working_set) 惰性前缀冷开、索引化读原语与无锁只读检视本地发布基线）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.10.0` | `conversation-runtime` | `0.5.0` | 统一 Session / ConversationRegistry、中性 `toolPool`（默认 `locked`/可选 `dynamic`）、统一工具分类、四回调透传 `Conversation.metadata`、统一 `resolveSpawn` 与三入口对称 `skills`/`instructionPreset`、全模式 `onBeforeSettle`/`settlePresets` 与三维配额 |
| `0.10.0` | `async-execution-engine` | `0.3.0` | 11 相位 ReActLoop、BoundaryCommit 单一漏斗、五车道 ToolScheduler、`CompletionGate` 结算裁决/防悬空守卫/`Paused(host_pause)`、宿主 `postEvent` 与含 `settlePolicy` 槽的正交 Directive |
| `0.10.0` | `sideband-and-collaboration` | `0.2.0` | Conversation 级非侵入 `sideband`（支持 `toolsMode: 'inherit' \| 'disabled'`、确定性历史工具折叠与锁外 `onComplete`）、`SidebandCommit` 受控写回、成对合成工具记录与只读 `probe` |
| `0.10.0` | `context-compaction` | `0.2.0` | 闭合 ContextUnit 寻址、聚焦 `compact({ focus?, model? })` 抢占、紧凑 `maxOutputTokens <= 4096`、`replaced_history_only` 作用域锚点与无锁尾部拼接 |
| `0.10.0` | `human-interaction` | `0.1.0` | 持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级 |
| `0.10.0` | `session-service` | `0.10.0` | 会话生命周期、声明式 `storage` 布局与双粒度排他锁、`SESSION_SCHEMA_VERSION=6`、O(working_set) 惰性前缀冷开与可重算 v6 派生索引、非阻塞异步冷开/分叉与取消安全、容错 `listSessionSummaries`、100% 无锁只读 `inspectSession`、索引化分页 `messagesPage` / `messageSummaries`、结构化 `implementation_hash` v6、三层覆盖栈、`forkSession`、显式 `recover` 与 14 事件有界 `watch` |
| `0.10.0` | `session-configuration` | `0.6.0` | 独立 `agentskills.io` 磁盘发现解析器、服务器级 `HostSurface.skills` 与 `server.listSkills`、声明式 `Profile.knowledge` 与卷级 CAS `.skill-blobs/` + `skills.json` v2、单一原子热更新 `updateSurface(patch)` 与三层配置覆盖栈 |
| `0.10.0` | `tool-conversations` | `0.9.0` | 本机与 MCP 工具、按引用批量读取与元数据补齐 `toolFactsByRefs`（含 `includeValues` `503 artifact-unavailable` 严检）、保 KV Cache 的 `load_skill({ id })`、非静默两阶段技能披露、统一终态自封顶 `read_artifact`、Layer 7 `<tool_changes>`、3 点执行前复检、可选 `TaskBoard`、多模态 `image` 块与历史召回 |
| `0.10.0` | `timeline-branches` | `0.4.0` | 同文件多分支时间线、安全截点、空闲 rewind、冻结分支索引化分页/摘要/工具事实查询与 `404 branch-not-found` 统一语义、CompactionView 分支继承与附件归属 |
| `0.10.0` | `model-catalog` | `0.4.0` | providerId/modelId 身份、`chat-completions` / 无状态 `openai-responses` / `anthropic-messages` 三内置协议与 `DefaultProtocol` 公开装饰基元、源模型签名隔离 |
| `0.10.0` | `usage-statistics` | `0.3.0` | 逐字段确认的五维总量语义 token 与缓存用量、按 Conversation/Turn/用途只读统计与旁路/压缩计量 |
| `0.10.0` | `conversation-delegation` | `0.7.0` | 五正交跨对话工具、`toolPool` 单调求交委派衰减、统一两阶段 `resolveSpawn` 与 `inheritSkills`、`conversation_spawn` 受控 `skills` 传递、`TaskBoard` 拓扑可见性、`reparent` 与无环等待图 |

**历史映射（`0.9.0` 独立 Agent Skills 解析器、卷级 CAS 技能库、统一 `resolveSpawn` 与终态 `read_artifact` 本地发布基线）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.9.0` | `conversation-runtime` | `0.5.0` | 统一 Session / ConversationRegistry、中性 `toolPool`（默认 `locked`/可选 `dynamic`）、统一工具分类、四回调透传 `Conversation.metadata`、统一 `resolveSpawn`（移除 `resolveSpawnMetadata`）与三入口对称 `skills`/`instructionPreset`、全模式 `onBeforeSettle`/`settlePresets` 与三维配额 |
| `0.9.0` | `async-execution-engine` | `0.3.0` | 11 相位 ReActLoop、BoundaryCommit 单一漏斗、五车道 ToolScheduler、`CompletionGate` 结算裁决/防悬空守卫/`Paused(host_pause)`、宿主 `postEvent` 与含 `settlePolicy` 槽的正交 Directive |
| `0.9.0` | `sideband-and-collaboration` | `0.2.0` | Conversation 级非侵入 `sideband`（支持 `toolsMode: 'inherit' \| 'disabled'`、确定性历史工具折叠与锁外 `onComplete`）、`SidebandCommit` 受控写回、成对合成工具记录与只读 `probe` |
| `0.9.0` | `context-compaction` | `0.2.0` | 闭合 ContextUnit 寻址、聚焦 `compact({ focus?, model? })` 抢占、紧凑 `maxOutputTokens <= 4096`、`replaced_history_only` 作用域锚点与无锁尾部拼接 |
| `0.9.0` | `human-interaction` | `0.1.0` | 持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级 |
| `0.9.0` | `session-service` | `0.9.0` | 会话生命周期、声明式 `storage` 布局与双粒度排他锁（含 `.skill-blobs` 隔离）、`SESSION_SCHEMA_VERSION=6`、结构化 `implementation_hash` v6（软变更零 409 + 活动分支原子对账 + 精确引用完整性守卫）、Turn-Start `pinnedSkillSnapshot`、三层覆盖栈、`forkSession`、显式 `recover` 与 14 事件有界 `watch` |
| `0.9.0` | `session-configuration` | `0.6.0` | 独立 `agentskills.io` 磁盘发现解析器（`discoverSkills`/`parseSkillDir`/`parseSkillMarkdown`）、服务器级 `HostSurface.skills` 与 `server.listSkills`、声明式 `Profile.knowledge` 与卷级 CAS `.skill-blobs/` + `skills.json` v2、单一原子热更新 `updateSurface(patch)`（含 `409 skill-in-use` 全分支校验）与三层配置覆盖栈 |
| `0.9.0` | `tool-conversations` | `0.8.0` | 本机与 MCP 工具、保 KV Cache 的 `load_skill({ id })`（32 KiB 内联 + `> 32 KiB` `p1.` 溢出，永不改写 Layer 3）、非静默两阶段技能披露（默认 2048 tokens / `search_skills`）、统一终态自封顶 `read_artifact({ artifactRef, offset?, limit? })`（严格 `<= 8192` UTF-8 JSON 字节）、Layer 7 `<tool_changes>`、3 点执行前复检、可选 `TaskBoard`、多模态 `image` 块与历史召回 |
| `0.9.0` | `timeline-branches` | `0.3.0` | 同文件多分支时间线、安全截点、空闲 rewind、CompactionView 分支继承与附件归属 |
| `0.9.0` | `model-catalog` | `0.4.0` | providerId/modelId 身份、`chat-completions` / 无状态 `openai-responses` / `anthropic-messages` 三内置协议与 `DefaultProtocol` 公开装饰基元、源模型签名隔离 |
| `0.9.0` | `usage-statistics` | `0.3.0` | 逐字段确认的五维总量语义 token 与缓存用量、按 Conversation/Turn/用途只读统计与旁路/压缩计量 |
| `0.9.0` | `conversation-delegation` | `0.7.0` | 五正交跨对话工具、`toolPool` 单调求交委派衰减、统一两阶段 `resolveSpawn`（支持 `metadata`/`skills`/`instructionPreset`/`initialTasks`）与 `inheritSkills`、`conversation_spawn` 受控 `skills` 传递、`TaskBoard` 拓扑可见性、`reparent` 与无环等待图 |

**历史映射（`0.8.0` 动态 Host Surface、中性工具池与三层会话覆盖栈本地发布基线）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.8.0` | `conversation-runtime` | `0.4.0` | 统一 Session / ConversationRegistry、中性 `toolPool`（默认 `locked`/可选 `dynamic`）、统一工具分类（`owner`/`kind`/`group`/`delivery`）、四回调透传 `Conversation.metadata`、`resolveSpawnMetadata`、全模式 `onBeforeSettle`/`settlePresets` 与三维配额 |
| `0.8.0` | `async-execution-engine` | `0.3.0` | 11 相位 ReActLoop、BoundaryCommit 单一漏斗、五车道 ToolScheduler、`CompletionGate` 结算裁决/防悬空守卫/`Paused(host_pause)`、宿主 `postEvent` 与含 `settlePolicy` 槽的正交 Directive |
| `0.8.0` | `sideband-and-collaboration` | `0.2.0` | Conversation 级非侵入 `sideband`（支持 `toolsMode: 'inherit' \| 'disabled'`、确定性历史工具折叠与锁外 `onComplete`）、`SidebandCommit` 受控写回、成对合成工具记录与只读 `probe` |
| `0.8.0` | `context-compaction` | `0.2.0` | 闭合 ContextUnit 寻址、聚焦 `compact({ focus?, model? })` 抢占、紧凑 `maxOutputTokens <= 4096`、`replaced_history_only` 作用域锚点与无锁尾部拼接 |
| `0.8.0` | `human-interaction` | `0.1.0` | 持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级 |
| `0.8.0` | `session-service` | `0.8.0` | 会话生命周期、声明式 `storage` 布局与双粒度排他锁、`SESSION_SCHEMA_VERSION=5` 与 `409 session-schema-unsupported` 预检、会话三层覆盖栈 `setOverrides`/`listTools`、跨进程只读 `forkSession`、实时 `context`/`taskBoard`、显式 `recover` 与 14 事件有界 `watch`（含 `tools_changed`） |
| `0.8.0` | `session-configuration` | `0.5.0` | 单一原子热更新 `server.updateSurface(patch)`、不可变版本化 `HostSurfaceSnapshot`、`toolGroups` 与 `Profile.toolPool`、全分支引用校验与两阶段 `refreshOpenSessionSkills`、可选收窄 `activeBinding.tools`（`403 tool-outside-pool`）与会话技能快照 |
| `0.8.0` | `tool-conversations` | `0.7.0` | 本机与 MCP 工具、统一工具分类与 4 段确定性出站序、Layer 7 保 KV Cache `<tool_changes>` 差量通知与按需 `search_tools`、3 点执行前复检（`tool-disabled`/`tool-changed`）、可选 `TaskBoard`、多模态 `image` 块、全工具 `reportProgress`、附件分页与历史召回 |
| `0.8.0` | `timeline-branches` | `0.3.0` | 同文件多分支时间线、安全截点、空闲 rewind、CompactionView 分支继承与附件归属 |
| `0.8.0` | `model-catalog` | `0.4.0` | providerId/modelId 身份、`chat-completions` / 无状态 `openai-responses` / `anthropic-messages` 三内置协议与 `DefaultProtocol` 公开装饰基元、源模型签名隔离 |
| `0.8.0` | `usage-statistics` | `0.3.0` | 逐字段确认的五维总量语义 token 与缓存用量、按 Conversation/Turn/用途只读统计与旁路/压缩计量 |
| `0.8.0` | `conversation-delegation` | `0.6.0` | 五正交跨对话工具、`toolPool` 单调求交委派衰减（禁止突破父边界）、`resolveSpawnMetadata` 动态子对话隔离、`TaskBoard` 拓扑可见性（`tree \| ancestors \| self`）、`reparent` 与无环等待图 |

**历史映射（`0.7.0` 声明式存储布局与双粒度排他锁本地发布基线）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.7.0` | `conversation-runtime` | `0.3.0` | 统一 Session / ConversationRegistry、宿主权威四回调一致透传 `Conversation.metadata`、`resolveSpawnMetadata`、声明式 Profile、全模式 `onBeforeSettle`/`settlePresets`、双层工具装配与三维配额 |
| `0.7.0` | `async-execution-engine` | `0.3.0` | 11 相位 ReActLoop、BoundaryCommit 单一漏斗、五车道 ToolScheduler、`CompletionGate` 结算裁决/防悬空守卫/`Paused(host_pause)`、宿主 `postEvent` 与含 `settlePolicy` 槽的正交 Directive |
| `0.7.0` | `sideband-and-collaboration` | `0.1.0` | Conversation 级非侵入 sideband 旁路采样（KV 前缀一致）、SidebandCommit 受控写回、成对合成工具记录与只读 probe |
| `0.7.0` | `context-compaction` | `0.2.0` | 闭合 ContextUnit 寻址、聚焦 `compact({ focus?, model? })` 抢占、紧凑 `maxOutputTokens <= 4096`、`replaced_history_only` 作用域锚点与无锁尾部拼接 |
| `0.7.0` | `human-interaction` | `0.1.0` | 持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级 |
| `0.7.0` | `session-service` | `0.7.0` | 会话生命周期、声明式 `storage` 布局（默认 `'per-session-dir'` + 中性 `.lock`）、双粒度排他锁（`volume`/`session`）、启动期 `storage-layout-mismatch` 防护、大小写别名防线、跨进程只读安全点分叉 `forkSession`、实时 `context`/`taskBoard`、显式 `recover` 与 13 事件有界 `watch` |
| `0.7.0` | `session-configuration` | `0.4.0` | 声明式 Profile 配置面、动态绑定切换、会话技能快照与可发现技能目录 |
| `0.7.0` | `tool-conversations` | `0.6.0` | 本机与 MCP 工具、可选每对话 `TaskBoard`（第 1 车道 `task_board` 工具与保 KV Cache 的第 7 层增量投影）、多模态 `image` 块、全工具 `reportProgress`、附件分页与历史召回 |
| `0.7.0` | `timeline-branches` | `0.3.0` | 同文件多分支时间线、安全截点、空闲 rewind、CompactionView 分支继承与附件归属 |
| `0.7.0` | `model-catalog` | `0.4.0` | providerId/modelId 身份、`chat-completions` / 无状态 `openai-responses` / `anthropic-messages` 三内置协议与 `DefaultProtocol` 公开装饰基元、源模型签名隔离 |
| `0.7.0` | `usage-statistics` | `0.3.0` | 逐字段确认的五维总量语义 token 与缓存用量、按 Conversation/Turn/用途只读统计与旁路/压缩计量 |
| `0.7.0` | `conversation-delegation` | `0.5.0` | 五正交跨对话工具、`resolveSpawnMetadata` 动态子对话隔离（禁止模型伪造）、`TaskBoard` 拓扑可见性（`tree \| ancestors \| self`）与 `conversation_observe` 零采样黑板摘要、`reparent` 与无环等待图 |

**历史映射（`0.6.0` CompletionGate、TaskBoard 与原生 forkSession 本地发布基线）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.6.0` | `conversation-runtime` | `0.3.0` | 统一 Session / ConversationRegistry、四回调一致透传 `Conversation.metadata`、`resolveSpawnMetadata`、声明式 Profile、全模式 `onBeforeSettle`/`settlePresets`、双层工具装配与三维配额 |
| `0.6.0` | `async-execution-engine` | `0.3.0` | 11 相位 ReActLoop、BoundaryCommit 单一漏斗、五车道 ToolScheduler、`CompletionGate` 结算裁决/防悬空守卫/`Paused(host_pause)`、宿主 `postEvent` 与含 `settlePolicy` 槽的正交 Directive |
| `0.6.0` | `sideband-and-collaboration` | `0.1.0` | Conversation 级非侵入 sideband 旁路采样（KV 前缀一致）、SidebandCommit 受控写回、成对合成工具记录与只读 probe |
| `0.6.0` | `context-compaction` | `0.2.0` | 闭合 ContextUnit 寻址、聚焦 `compact({ focus?, model? })` 抢占、紧凑 `maxOutputTokens <= 4096`、`replaced_history_only` 作用域锚点与无锁尾部拼接 |
| `0.6.0` | `human-interaction` | `0.1.0` | 持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级 |
| `0.6.0` | `session-service` | `0.6.0` | 会话生命周期、存储层原生跨会话安全点分叉 `forkSession`、持久幂等接纳、实时 `context`/`contextBudget`、`taskBoard` 读取、显式 `recover` 与 13 事件有界 `watch`（含 `task_board` 与 `activeHeadline`） |
| `0.6.0` | `session-configuration` | `0.4.0` | 声明式 Profile 配置面、动态绑定切换、会话技能快照与可发现技能目录 |
| `0.6.0` | `tool-conversations` | `0.6.0` | 本机与 MCP 工具、可选每对话 `TaskBoard`（第 1 车道 `task_board` 工具与保 KV Cache 的第 7 层增量投影）、多模态 `image` 块、全工具 `reportProgress`、附件分页与历史召回 |
| `0.6.0` | `timeline-branches` | `0.3.0` | 同文件多分支时间线、安全截点、空闲 rewind、CompactionView 分支继承与附件归属 |
| `0.6.0` | `model-catalog` | `0.4.0` | providerId/modelId 身份、`chat-completions` / 无状态 `openai-responses` / `anthropic-messages` 三内置协议与 `DefaultProtocol` 公开装饰基元、源模型签名隔离 |
| `0.6.0` | `usage-statistics` | `0.3.0` | 逐字段确认的五维总量语义 token 与缓存用量、按 Conversation/Turn/用途只读统计与旁路/压缩计量 |
| `0.6.0` | `conversation-delegation` | `0.5.0` | 五正交跨对话工具、`resolveSpawnMetadata` 动态子对话隔离（禁止模型伪造）、`TaskBoard` 拓扑可见性（`tree \| ancestors \| self`）与 `conversation_observe` 零采样黑板摘要、`reparent` 与无环等待图 |

**历史映射（`0.5.0` 多协议、多模态与有界观察流本地发布基线）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.5.0` | `conversation-runtime` | `0.2.0` | [统一 Session / ConversationRegistry、宿主权威只读 `Conversation.metadata`、声明式 Profile、三模式 CompletionPolicy、双层工具装配、树拓扑守卫与三维配额](openspec/specs/conversation-runtime/spec.md) |
| `0.5.0` | `async-execution-engine` | `0.2.0` | [11 相位 ReActLoop、BoundaryCommit 单一漏斗、五车道 ToolScheduler、宿主 `postEvent` 合成收件箱投递与含多模态 `message` / 单调 `allowAskUser` 槽的正交 Directive](openspec/specs/async-execution-engine/spec.md) |
| `0.5.0` | `sideband-and-collaboration` | `0.1.0` | [Conversation 级非侵入 sideband 旁路采样（KV 前缀一致）、SidebandCommit 受控写回、成对合成工具记录与只读 probe](openspec/specs/sideband-and-collaboration/spec.md) |
| `0.5.0` | `context-compaction` | `0.2.0` | [闭合 ContextUnit 寻址、聚焦 `compact({ focus?, model? })` 抢占、紧凑 `maxOutputTokens <= 4096`、`replaced_history_only` 作用域锚点与无锁尾部拼接](openspec/specs/context-compaction/spec.md) |
| `0.5.0` | `human-interaction` | `0.1.0` | [持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级](openspec/specs/human-interaction/spec.md) |
| `0.5.0` | `session-service` | `0.5.0` | [会话生命周期、持久幂等接纳、实时 `context`/`contextBudget`、显式 `recover` 与 12 事件有界 `watch`（`503 slow-observer(lastCommitSeq)`）](openspec/specs/session-service/spec.md) |
| `0.5.0` | `session-configuration` | `0.4.0` | [声明式 Profile 配置面、动态绑定切换、会话技能快照与可发现技能目录](openspec/specs/session-configuration/spec.md) |
| `0.5.0` | `tool-conversations` | `0.5.0` | [本机与 MCP 工具、多模态 `image` 块与有界 `toModelParts`、全工具 `reportProgress`、大参数/大结果附件分页、五车道并发配对与历史召回](openspec/specs/tool-conversations/spec.md) |
| `0.5.0` | `timeline-branches` | `0.3.0` | [同文件多分支时间线、安全截点、空闲 rewind、CompactionView 分支继承与附件归属](openspec/specs/timeline-branches/spec.md) |
| `0.5.0` | `model-catalog` | `0.4.0` | [providerId/modelId 身份、`chat-completions` / 无状态 `openai-responses` / `anthropic-messages` 三内置协议、源模型签名隔离与无签名步 thinking 安全降级](openspec/specs/model-catalog/spec.md) |
| `0.5.0` | `usage-statistics` | `0.3.0` | [逐字段确认的五维总量语义 token 与缓存用量、按 Conversation/Turn/用途只读统计与旁路/压缩计量](openspec/specs/usage-statistics/spec.md) |
| `0.5.0` | `conversation-delegation` | `0.4.0` | [五正交跨对话工具（子对话只读继承父宿主 `metadata` 并禁止模型伪造）、`reparent` 拓扑变更、sideband 问答、四态零丢弃收件箱、无环等待图与同树附件交接](openspec/specs/conversation-delegation/spec.md) |

**历史映射（`0.4.0` 统一 Conversation 运行时本地发布基线）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.4.0` | `conversation-runtime` | `0.1.0` | 统一 Session / ConversationRegistry、声明式 Profile、三模式 CompletionPolicy、双层工具装配、树拓扑守卫与三维配额 |
| `0.4.0` | `async-execution-engine` | `0.1.0` | 11 相位 ReActLoop、BoundaryCommit 单一漏斗、五车道自动重叠 ToolScheduler、CompletionGate 与正交 Directive 事务引擎 |
| `0.4.0` | `sideband-and-collaboration` | `0.1.0` | Conversation 级非侵入 sideband 旁路采样（KV 前缀一致）、SidebandCommit 受控写回、成对合成工具记录与只读 probe |
| `0.4.0` | `context-compaction` | `0.1.0` | 闭合上下文单元 ContextUnit 寻址、Schema 驱动选择性跨度压缩、双水位单飞协同与无锁尾部拼接 |
| `0.4.0` | `human-interaction` | `0.1.0` | 持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级 |
| `0.4.0` | `session-service` | `0.4.0` | 会话生命周期、持久幂等接纳、正交 Directive 取消/暂停/恢复、实现绑定与 rebind、静止删除与有界 watch |
| `0.4.0` | `session-configuration` | `0.4.0` | 声明式 Profile 配置面、动态绑定切换、会话技能快照与可发现技能目录 |
| `0.4.0` | `tool-conversations` | `0.4.0` | 本机与 MCP 工具、大参数/大结果附件分页、有界投影、五车道并发配对、选择性压缩与历史召回 |
| `0.4.0` | `timeline-branches` | `0.3.0` | 同文件多分支时间线、安全截点、空闲 rewind、CompactionView 分支继承与附件归属 |
| `0.4.0` | `model-catalog` | `0.3.0` | providerId/modelId 精确身份、wire 映射、请求冻结与自定义 Chat Completions 网关声明 |
| `0.4.0` | `usage-statistics` | `0.3.0` | 逐字段确认的 token 与缓存用量、按 Conversation/Turn/用途只读统计与旁路/压缩计量 |
| `0.4.0` | `conversation-delegation` | `0.3.0` | 五正交跨对话工具、`reparent` 拓扑变更、sideband 问答、四态零丢弃收件箱、无环等待图与同树附件交接 |

**历史映射（`0.3.0` 末代四通道本地发布基线）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.3.0` | `session-service` | `0.3.0` | 持久接纳、三态授权、投递状态（含同轮打断的 `pending`）、停止与显式恢复 |
| `0.3.0` | `session-configuration` | `0.3.0` | 配置选项、输入树预算与可发现技能目录 |
| `0.3.0` | `generation-channel` | `0.1.0` | 单次无工具生成与输出校验（`0.4.0` 已退役，见 [Layer 1 归档](openspec/changes/archive/2026-11-28-layer-1-conversation-core/proposal.md)） |
| `0.3.0` | `workflow-channel` | `0.2.0` | 阶段检查点、稳定调用 key、工具事实与期限（`0.4.0` 已退役） |
| `0.3.0` | `interactive-channel` | `0.3.0` | 多轮对话、空闲手动压缩与同轮原位打断（`0.4.0` 已退役） |
| `0.3.0` | `loop-channel` | `0.1.0` | 固定间隔、轮次独立上下文与调度停止（`0.4.0` 已退役） |
| `0.3.0` | `tool-conversations` | `0.3.0` | 工具配对、附件续读、压缩历史召回与工具技能发现 |
| `0.3.0` | `timeline-branches` | `0.2.0` | 分支历史、压缩采用范围继承与附件归属 |
| `0.3.0` | `model-catalog` | `0.2.0` | 目录身份、请求冻结与 Chat 网关声明 |
| `0.3.0` | `usage-statistics` | `0.2.0` | 逐字段用量、召回合成及手动摘要计量 |
| `0.3.0` | `conversation-delegation` | `0.2.0` | 受监督子调查与同树附件显式交接 |

**历史映射（`0.2.1` 工作树与当时的本地交付）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.2.1` | `session-service` | `0.2.0` | 会话身份、持久接纳、可信提交者、授权三态、停止优先级、显式恢复与只读观察 |
| `0.2.1` | `session-configuration` | `0.2.0` | 有限配置选项、skills 目录选择、输入配置冻结与输入树共享预算 |
| `0.2.1` | `generation-channel` | `0.1.0` | 单次无工具生成、完整输出校验与结果交付 |
| `0.2.1` | `workflow-channel` | `0.2.0` | 阶段检查点、稳定调用 key、必备 end 工具、工具事实读取与通道期限 |
| `0.2.1` | `interactive-channel` | `0.2.0` | 多轮对话、忙碌队列、steer 补充、打断发送与最终助手回复 |
| `0.2.1` | `loop-channel` | `0.1.0` | 固定间隔周期执行、轮次独立上下文与调度停止控制 |
| `0.2.1` | `tool-conversations` | `0.2.0` | 本机与 MCP 工具、提交者断言、结果持久化、有界模型投影、回执配对与阻塞压缩 |
| `0.2.1` | `timeline-branches` | `0.1.0` | 同文件分支、安全截点、rewind 分支重选、固定历史与显式续行 |
| `0.2.1` | `model-catalog` | `0.2.0` | 目录身份、请求冻结与 Chat 网关声明（此前导出的 `0.2.1` Python 归档使用 `model-catalog@0.1.0`） |
| `0.2.1` | `usage-statistics` | `0.1.0` | 逐字段确认、token 与缓存分项统计、覆盖率与多范围只读查询 |
| `0.2.1` | `conversation-delegation` | `0.1.0` | 受监督子调查、无采样等待、ask 快照问答、send 线索投递与权限边界 |

</details>

---

## 仓库目录与文档分层导航

项目文档按职责分为三层，各层维护自身边界内的事实并通过链接互相关联，避免重复抄写：

| 目录 / 层级 | 职责范围 | 核心入口 |
|---|---|---|
| **根层（共同合同与架构）** | 核心理念、分层架构、内核参考手册、跨语言共同 OpenSpec 规格、发布流程与三语言验收台账 | `README.md` · [docs/README.md](docs/README.md) · [openspec/README.md](openspec/README.md) |
| **语言包层（原生 SDK）** | 各语言公开 API、安装与构建命令、并发与资源管理约束、原生规格与源码外打包消费验证 | [typescript/README.md](typescript/README.md) · [python/README.md](python/README.md) · [rust/README.md](rust/README.md) |
| **源码模块层（叶子文档）** | 每个承载代码的目录（含最小叶子目录）维护职责边界、上下游关系与逐文件说明 | 各语言 `src/**/README.md` 与 `test(s)/README.md` |
| **示例与校验脚本** | 基于公开包入口装配的独立参考服务示例、发布基线检查与参考 HTTP 交付层跨语言对照 | [examples/](examples/) · [scripts/README.md](scripts/README.md) |

推荐阅读路径：

- **上手装配与逐层内核权威参考（首选）**：[Solaris Agent Kernel Reference Manual（v1.0.0）](docs/manual/README.md)（共 10 篇：存储与双粒度锁、服务装配与三协议、Layers 1–5、崩溃恢复与分叉、错误码权威目录与 5 套生产宿主范式）。
- **深入理解运行时架构与设计原理**：[Solaris Agent 运行时架构总纲](docs/design/README.md) 与 [跨语言共同 OpenSpec 规格](openspec/README.md)。
- **本地开发、测试、打包消费与发布**：[本地开发与验证指南](docs/development.md)、[发布流程与版本记录](docs/release.md)、[跨语言实施与验收矩阵](docs/implementation-matrix.md) 与 [变更日志](CHANGELOG.md)。
- **背景需求与历史演进参考**：[历史 PRD 基线](docs/prd/README.md) 与 [待确认领域边界](docs/prd/deferred-decisions.md)。

---

## 快速验证

在仓库根目录可一键运行三语言全量测试、四目录 OpenSpec 严格校验与发布基线检查（TypeScript 要求 Node.js >= 24）：

```sh
(cd typescript && PATH=/opt/homebrew/bin:$PATH npm run check && PATH=/opt/homebrew/bin:$PATH npm test)
(cd python && .venv/bin/python -m pytest -q tests)
(cd rust && RUSTFLAGS="-D warnings" cargo test --locked --all-targets)
for dir in . typescript python rust; do
  (cd "$dir" && openspec validate --all --strict --no-interactive)
done
python/.venv/bin/python scripts/check-release.py --tag v1.0.0
```

源码目录之外的实际分发产物（npm tarball、Python wheel、Rust `.crate`）消费验证命令见 [本地开发与验证指南](docs/development.md#sdk-包消费与发布检查)。

---

## 许可证与分发

本项目及 TypeScript、Python、Rust 三个语言包均采用 **Proprietary / All rights reserved** 许可，完整条款见 [LICENSE](LICENSE)。未经版权持有人书面许可，不得使用、复制、修改、发布或分发；三个语言包仅用于私有 registry 或书面授权交付，不发布至公共 npm、PyPI 或 crates.io。
