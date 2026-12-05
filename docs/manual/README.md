# Solaris Agent Kernel Reference Manual（v1.0.0）

本手册是 **Solaris Agent v1.0.0**（TypeScript / Python / Rust 三语言原生 SDK，Schema v7 + 1.0.0 稳定冻结公开 API）的逐层权威技术参考与使用指南。文档风格参照操作系统内核文档（Linux `Documentation/`）：**只描述当前已交付代码树的精确机制、数据结构、锁规则、不变量、配置边界、错误码与实际用法**；设计愿景归 [架构设计](../design/README.md)，规范性 SHALL/MUST 条款归根 [OpenSpec](../../openspec/README.md)。

---

## 1. 运行时分层结构

Solaris Agent 是进程内运行的**多对话异步执行内核**（矢量架构图见 [docs/diagrams/](../diagrams/README.md)）。业务宿主在进程内装配模型目录、业务工具与声明式 `Profile`，对外 HTTP/SSE 路由、身份认证（IAM）、租户鉴权与通知媒介由宿主自行掌控。内核内部严格维护 **6 层无环 DAG**（`L0 errors/util → L1 definitions/records → L2 storage/llm → L3 surface → L4 runtime → L5 observation/session/server`，0 向上依赖、0 SCC），对外以物理存储层、服务装配层与五个正交运行时层（Layers 1–5）组织：

```text
+------------------------------------------------------------------------------+
| 宿主应用层 (Host Application)                                                 |
| 业务鉴权/IAM · HTTP/SSE/CLI/IM 传输 · 业务校验与结算裁决 · 后台 MCP/配置热重载    |
+==============================================================================+
| Layer 5 · 人机交互、会话覆盖与可观察性 (07-layer5-hitl-watch-taskboard-and-surface.md)|
| session.interactions · TaskBoard · setOverrides/listTools(6态) · 18事件 Watch |
| usage-statistics@1.0.0 · 封装只读投影 · whenIdle(含sideband/probe/compactor)   |
| 只读轨迹查询 (branches/turns/messagesPage/toolFacts[+Args]/artifactSource/readArtifact)|
+------------------------------------------------------------------------------+
| Layer 4 · 上下文预算、选择性压缩与召回 (06-layer4-context-compaction-and-recall.md)|
| 7 层拼装与 4 段工具序 · L2 协议感知估算 + L4 动态校准 · 原子 event ContextUnit |
| OpenAI strict: true 压缩规划 + 前缀拟合 · 上游溢出阻塞重发 · 10% 自适应输出兜底 |
+------------------------------------------------------------------------------+
| Layer 3 · 旁路原语、跨对话协作与事件 (05-layer3-sideband-collaboration-and-events.md)|
| 双模式 sideband/probe · SidebandCommit.recordEvent(9持久+3瞬态原生 role:event) |
| 8 正交协作工具 · 监督树与委派等待解耦(delegation:*) · 无环等待图 · postToInbox |
+------------------------------------------------------------------------------+
| Layer 2 · 执行循环、五车道调度、指令与结算 (04-layer2-react-scheduler-directives-and-settle.md)|
| 11 相位 ReActLoop · BoundaryCommit(route_handoff) · 5 车道+3点复检            |
| 统一5动词 ConversationHandle · configure() · resume(id?)/resumeAll() · 委派完成门|
+------------------------------------------------------------------------------+
| Layer 1 · 统一会话、对话树拓扑与三维配额 (03-layer1-conversations-and-topology.md)|
| 四动词生命周期(close/cancel/terminate/deleteSession) · 根存活不变量 · toolPool |
| maxOpenChildren · <=512KiB 分批终结(subtree-close:*) · resolveSpawn · 3层配额 |
+------------------------------------------------------------------------------+
| 服务装配、动态 Host Surface 与三协议层 (02-server-assembly-and-models.md)       |
| createAgentServer · modelDefaults() · bindingFallback · updateSurface(活跃分支)|
| 解耦 L2 流协议(sse/usage/wire/projection/estimate) · 16码 invalid-stream · rebind|
+------------------------------------------------------------------------------+
| 物理存储、布局、锁与恢复层 (01-storage-and-locking.md / 08-recovery-timeline-and-fork.md)|
| StorageOptions · 双粒度排他锁 · 自包含会话目录 · Journal(v7预检) · 索引v7/v9 · fork|
+------------------------------------------------------------------------------+
```

### 内核职责边界矩阵

| 关注面 | 内核（SDK）负责 | 宿主应用负责 |
|---|---|---|
| 持久状态与崩溃恢复 | `SessionJournal` 单行 `fsync`（`SESSION_SCHEMA_VERSION = 7`）、不可变 SHA-256 附件、可丢弃派生索引（TS v7 / Py & Rust v9）、两阶段显式 `recover()`（含 `subtree-close:*` 与 `delegation:*` 恢复）、私有封装 `Session` 存储不外泄 | 决定何时调用 `openSession()` / `recover()` / `rebind()` / `close()` / `deleteSession()` |
| 并发与多进程隔离 | 卷级（`volume`）或会话级（`session`）OS 排他锁、`CLOEXEC`、POSIX `(dev, ino)` 校验；禁止异构语言 SDK 共用可写 `dataDir` | 保证同目录协作进程使用同一语言运行时与一致 `storage` 配置；多主机场景在网关层按 `sessionId` 路由 |
| 身份与权限（IAM） | **零内置 IAM**：仅提供只读 `Conversation.metadata`、统一两阶段 `resolveSpawn`（含实时 `parentModel`/`parentEffort` 与 `metadata`/`model`/`effort`/`maxOutputTokens`/`skills`/`instructionPreset`/`initialTasks`）与对话树拓扑守卫 | 登录态验证、租户隔离、API 鉴权、工具执行前业务级权限校验 |
| 模型调用与凭据 | 解耦式三协议编解码、同源 `(model, modelBindingHash)` 门控、协议感知 `estimateInputTokens`、`modelDefaults()` 与开放式 `bindingFallback`、五维逐字段用量确认 | 通过 `resolveCredential(ref)` 按次提供密钥，不向 SDK 日志持久化密钥 |
| 轮次收敛与业务规则 | `open`/`strict`/`collaborative` 模式、`CompletionGate`（含 Step ② 委派专属轮等待、`WUNTRACED`/`SIGTTIN`/QNX 隔离）、原生 `role: "event"` 轮内反馈与 `Paused(host_pause)` | 编写 `outputSchema`、`validate()`、`onBeforeSettle()` / `settlePresets` |
| 人工介入（HITL） | 持久化非破坏性待回复单、`ask_user`/`tool_approval` 挂起、必填 `expiresAt` 超时降级与双向 `waitGraph` 唤醒（支撑传递 `SIGTTIN` 时钟冻结） | 通过 `onInteraction` / `subscribe` / `listPending` 推送至 UI/IM/CLI 并调用 `resolve()` |

---

## 2. 章节目录与按需索引

| 章节 | 涵盖子系统与核心特性 | 典型阅读场景 |
|---|---|---|
| [01 · 物理存储、声明式布局与双粒度排他锁](01-storage-and-locking.md) | `StorageOptions`、`per-session-dir`（100% 自包含）vs `flat`、中性 `.lock`、`lockScope: 'volume' \| 'session'`、POSIX `(dev, ino)` 校验、禁止异构语言混用可写 `dataDir`、大小写别名防线、`409 storage-layout-mismatch`、**`SESSION_SCHEMA_VERSION = 7`** 预检（`v0.19.0` / `v0.20.0` v7 卷可直接打开；旧 v6 卷拒 `409`）、O(working_set) 惰性前缀冷开与可重算派生索引（**TS v7 / Py & Rust v9**，含委派轮次索引）、`Session` 内部存储私有封装、`<= 512 KiB` 分批落盘 | 配置存储目录、多终端 CLI 无守护进程并发、长会话毫秒级冷开与派生索引自愈、排查 `409`/`503` 锁与存储错误 |
| [02 · 服务装配、动态 Host Surface 与三协议模型目录](02-server-assembly-and-models.md) | 独立 `agentskills.io` 解析器、统一内存 `SkillLoader`、O(1) 缓存冻结 **`server.modelDefaults()`**（`fallbackEffort` 精确定义）、开放式 **`bindingFallback`**（`'fallback'` 三级兜底 / `'strict'` / 自定义回调）、`AgentServer` 只读目录副本隔离（含 TS `profiles()` 关服校验与 Rust `profiles()`/`is_closed()`）、活跃分支收窄 `server.updateSurface(patch)`（O(1) `surfaceShrunk` 含 `reasoningEfforts` 收窄）、32 保留名 + `conversation_*` 前缀守卫、单逻辑 `Provider` 多协议模型级覆写、**解耦式 L2 流协议**（`sse`/`usage`/`wire`/`projection`/`estimate`）、全三协议同源 `(model, modelBindingHash)` 门控、`buildProtocolToolIdMap`、`sanitizeWireToolArguments`、16 枚举 `INVALID_STREAM_REASONS`、`DefaultProtocol` 原生可选代理、`implementationHash` v7 & `rebind()` | 接入大模型与多协议聚合网关、配置模型退役平滑回落、企业内网代理出口、热加载 MCP/技能目录与排查中转 SSE 兼容问题 |
| [03 · Layer 1：统一会话、对话树拓扑与三维配额](03-layer1-conversations-and-topology.md) | **Pre-1.0 冻结四动词生命周期边界（`close` / `cancel` / `terminate` / `deleteSession`）**、根对话存活不变量（`rootConversationId`、`409 cannot-close-root`）、`<= 512 KiB` 可恢复分批子树终结与持久化 `subtree-close:<targetId>` 意图屏障 + 紧凑零正文取消墓碑、`maxOpenChildren`（`409 max-open-children { parentId, limit }`）、对称出生绑定解析（无默认出生不发 `effort`、Rust `EffortOverride::Unspecified` / `MaxOutputTokensOverride::Unspecified`）、非唤醒 **`conversations.configure()`** 结构化回执、四态生命周期与 4 类 `PauseReason`（含 `implementation-drift`）、中性 `toolPool`、`reparent` 全子树关闭屏障、统一 `resolveSpawn` 与 Tier 1/2/3 配额（`maxSessionTokens` 确认下界） | 设计锁止/动态两类角色 `Profile`、正确使用 `close`/`cancel`/`terminate`、无打断调参 `configure()`、为子对话注入隔离工作树与模型配置、治理多轮配额与总 Token 水位 |
| [04 · Layer 2：ReAct 循环、五车道调度、正交指令与结算裁决](04-layer2-react-scheduler-directives-and-settle.md) | 11 相位 `ReActLoop`、`BoundaryCommit`（原生 `role: "event"`、`route_handoff`、主采样上游溢出单次阻塞压缩重发）、五车道 `ToolScheduler`（纯配置不打断 `wait_for_round`）+ 3 点复检、`background_task` 活跃保持、**统一 5 动词 `ConversationHandle`（`submit`/`steer`/`interrupt`/`directive`/`cancel`）**、`idle` 态严格持久化 FIFO（`Joint Preflight` / `configure` / `drain`）、`1 delegation = 1 dedicated Turn` 排空、**前台缺省 `session.resume(id?)` 与单锁原子 `session.resumeAll()`**、**`CompletionGate` Step ② 委派驱动完成门**（O(本轮委派数) 索引查询、4 级优先级、`WUNTRACED`/`SIGTTIN`/QNX/OTP `DOWN`）与通用 `onBeforeSettle`/`settlePresets` | 并行工具与后台长任务、同轮热切配置与无幽灵轮调参、前台与整会话原子恢复、构建委派协作与自定义 Goal 收敛控制 |
| [05 · Layer 3：旁路原语、跨对话协作与宿主异步事件](05-layer3-sideband-collaboration-and-events.md) | 双模式 `sideband`/`probe`（先提交 `attempt(succeeded)` 后锁外 `onComplete`、`409 sideband-sealed`、内存 `bindingFallback` 解析与按 `cid` 计入 `whenIdle`）、`SidebandCommit.recordEvent` 与 **`idle => stagedEvents=[]` 全退出不变量**、**Schema v7 封闭 12 类原生 `role: "event"` 事件表**（9 持久 + 3 瞬态）、**八正交跨对话内置工具**（含 `conversation_configure`、`conversation_terminate`、`conversation_delegate`）与 3 档单调粘性挂载、**分离监督树与委派等待（`delegation:<callRef>` + 固定锁序 `commitMutex -> waitGraph` `409 deadlock-detected`）**、`p1.<sha256>` 多跳附件交接、宿主 **`postToInbox()` / `post_to_inbox()`** | KV Cache 复用旁路分析、多对话正式委派（`conversation_delegate`）与异步广播（`conversation_send`）选型、向活跃或空闲对话安全投递外部收件箱事件 |
| [06 · Layer 4：上下文装配、选择性压缩与零 LLM 召回](06-layer4-context-compaction-and-recall.md) | 上下文 7 层拼装与 **4 段确定性出站工具序**、保 KV Cache 的 `load_skill` 与非静默两阶段披露、Layer 7 原生 `role: "event"` 尾部通知（`task_board_notice`/`tool_changes_notice`）、**L2 协议感知 `estimateInputTokens`（剥离活图 `parts`）+ L4 同路由 O(1) 动态输入校准策略（`[1.0, 2.5]`、`rawEst >= 4096`、压缩屏障）**、5 类闭合 `ContextUnit`（含原子 `'event'`）、OpenAI `strict: true` `COMPACTION_PLAN_SCHEMA`、最长可容纳前缀拟合 `[u_1..u_k]`、解耦压缩预算（默认 `<= 32_768`、省略 `effort`；省略 `Profile.context.compaction` 禁用全部自动压缩）、封闭 `CompactionSettledStatus`、上游溢出单次阻塞压缩重发、`recall_context` 发前窗口预检、10% 上下文自适应工具输出与自封顶 `read_artifact`（含 `delegation:*` 交接） | 调优长对话成本与前缀缓存命中率、1M 长上下文推理模型压缩与恢复、协议精确预算评估、按需加载大型领域技能与大文件分页续读 |
| [07 · Layer 5：HITL 交互通道、TaskBoard、会话覆盖、有界 Watch 与只读表面](07-layer5-hitl-watch-taskboard-and-surface.md) | `session.interactions`（含 `waitGraph` 双向唤醒与关闭屏障守卫）、`TaskBoard`、三层会话覆盖栈 `session.setOverrides` 与 6 态 `session.listTools`、**18 事件有界 `WatchStream`**（含 `conversation_binding` + `fallbackReason`、`usage`、`attempt_retry`、`tools_changed`/`skills_changed`/`503 slow-observer`）、**统一范围零轮询 `session.whenIdle()` / `conv.whenIdle()`（含在途 `sideband`/`probe` 与 `compactor`）**、三语言齐平 **`usage-statistics@1.0.0`**（5 维逐字段确认 + 7 字段 `cache` + `incompleteAttempts` + `503 usage-overflow`）、`MessageSummary`（原生 `event?`）、完整只读轨迹查询、`listSessionSummaries()` 与无锁 `inspectSession(sessionId)`、私有存储与只读目录副本隔离 | 零直读日志导出多分支轨迹与多媒体产物、准确核算跨模型缓存命中与多用途 Token、实时观测绑定回落与重试、接入审批与 SSE 推送 |
| [08 · 崩溃恢复、时间线分支与跨会话安全点分叉](08-recovery-timeline-and-fork.md) | `SESSION_SCHEMA_VERSION = 7` 零副作用 `409` 预检、两阶段显式 `recover()` 逐态收敛表（统一 `effectUncertain`、`interrupted-by-crash`/`interrupted-unknown`/`result-unknown`、4 类遗留 `delegation:*` 与活跃 `subtree-close:*` 分批清扫、`implementation-drift` 停泊）、`pointReady()` 与 `rewind()` 统一错误码/完整性门禁/分支作用域清理 `subtree-close:*`、`rebind`/`rewind` 仅对非 `'closed'` 对话物化回落绑定、非阻塞异步 `openSession()` 与 `server.forkSession()`（区分在线 vs 冷开 `bindingFallback` 相位） | 实现进程重启恢复、构建回滚与多方案分叉（`/rewind`、`/fork`）、排查大子树中途崩溃恢复与漂移门禁 |
| [09 · 错误码权威目录、三语言 API 对照与宿主架构范式](09-error-codes-and-recipes.md) | 全量统一跨语言 `ServiceError` 错误码与 HTTP 状态矩阵（含 `499 cancelled`、`409 cannot-close-root`/`max-open-children`/`reparent-cycle`/`max-depth-exceeded`/`deadlock-detected`/`sideband-sealed`/`not-paused`/`target-paused`/`effort-in-use`、`429 session-token-quota-reached`、`503 usage-overflow` 等）与 15 码 `ModelError`（含 16 枚举 `INVALID_STREAM_REASONS`）、TS / Python / Rust `1.0.0` 公开入口与命名映射、5 套生产级宿主装配范式 | 精确处理各类 4xx/5xx 异常、跨语言移植宿主代码、选型云端服务或动态工具池 CLI 架构 |

---

## 3. 三语言公开入口与运行时前提

三种原生实现严格遵守同一套根 [OpenSpec](../../openspec/README.md) 语义与 **12 项共同 Schema**（`1.0.0` 稳定基线：`conversation-runtime@1.0.0`、`conversation-delegation@1.0.0`、`async-execution-engine@1.0.0`、`session-service@1.0.0`、`session-configuration@1.0.0`、`tool-conversations@1.0.0`、`model-catalog@1.0.0`、`sideband-and-collaboration@1.0.0`、`context-compaction@1.0.0`、`human-interaction@1.0.0`、`timeline-branches@1.0.0`、`usage-statistics@1.0.0`；沿用 `SESSION_SCHEMA_VERSION = 7` 与 `implementationHash` v7，既有 `v0.19.0` / `v0.20.0` v7 会话卷可直接打开），API 风格遵循各自语言惯例：

| 语言 | 包名 / 版本 | 运行时最低要求 | 公开入口 | 并发与 I/O 模型 |
|---|---|---|---|---|
| **TypeScript** | `solaris-agent@1.0.0` | Node.js `>= 24.0.0`（需内置 `node:sqlite`），ESM | `import { createAgentServer, createDefaultProtocol, estimateInputTokens, resolveEffectiveProvider, resolveToolOutputLimit, createSkillLoader, discoverSkills, REASONING_EFFORTS, PERSISTENT_RUNTIME_EVENT_KINDS, ... } from 'solaris-agent'` | 单事件循环 + `Promise`；`openSession`/`forkSession`/`inspectSession`/`listSessionSummaries`/`SkillLoader` 使用非阻塞 `fs/promises`；零轮询事件驱动 `whenIdle()`；`Journal` 原子提交同步 `writeSync`/`fsyncSync` |
| **Python** | `solaris-agent@1.0.0` | Python `>= 3.12`，核心 `dependencies = []`（零必选第三方依赖） | `from solaris_agent import create_agent_server, DefaultProtocol, ProxyConfig, resolve_effective_provider, resolve_tool_output_limit, create_skill_loader, SkillLoader, discover_skills, REASONING_EFFORTS, PERSISTENT_RUNTIME_EVENT_KINDS, ...` | `asyncio` 事件循环 + `asyncio.to_thread` 卸载阻塞磁盘冷开/分叉/检视/扫描/`SkillLoader` 与 `asyncio.Condition` 取消安全门控；`Session._journal` 私有封装与只读目录深拷贝隔离；可选 `[aiohttp]`、`[mcp]` extra |
| **Rust** | `solaris-agent@1.0.0` | Rust Edition 2024，MSRV `1.89`（`File::try_lock`） | `use solaris_agent::{create_agent_server, DefaultProtocol, ProxyConfig, CustomProxyConfig, ModelRetryOptions, EffortOverride, MaxOutputTokensOverride, PostToInboxOptions, resolve_tool_output_limit, SkillLoader, discover_skills, REASONING_EFFORTS, PERSISTENT_RUNTIME_EVENT_KINDS, ...};` | `tokio` 多线程异步运行时（全部公开 `async fn` 均通过编译期 `Send` 保证，`llm/` 零 `unsafe`）+ `spawn_blocking` 卸载冷开/分叉/检视/扫描/`SkillLoader` 与 Drop 安全 RAII 守卫（含在途 `sideband` 计数守卫）；短 `std::sync::Mutex` 状态转换、零持锁 I/O；可组合 Cargo features：`default = ["default-tls"]`、`rustls-no-provider`、`mcp` |

> **包消费硬约束**：业务项目只能从上述公开包入口导入符号，严禁依赖 `src/storage/*`、`src/records/*` 等内部路径或直接解析/修改内部 JSONL 文件与派生索引格式。`Session` 不再对外暴露底层可写 `journal` 或可变记录表。
