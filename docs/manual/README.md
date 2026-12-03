# Solaris Agent Kernel Reference Manual（v0.15.0）

本手册是 **Solaris Agent v0.15.0**（TypeScript / Python / Rust 三语言原生 SDK）的逐层权威技术参考与使用指南。文档风格参照操作系统内核文档（Linux `Documentation/`）：**只描述当前已交付代码树的精确机制、数据结构、锁规则、不变量、配置边界、错误码与实际用法**；设计愿景归 [架构设计](../design/README.md)，规范性 SHALL/MUST 条款归根 [OpenSpec](../../openspec/README.md)。

---

## 1. 分层内核全景

Solaris Agent 是进程内运行的**多对话异步执行内核**。业务宿主在进程内装配模型目录、业务工具与声明式 `Profile`，对外 HTTP/SSE 路由、身份认证（IAM）、租户鉴权与通知媒介由宿主自行掌控。内核自底向上分为物理存储层、服务装配层与五个正交运行时层（Layers 1–5）：

```text
+------------------------------------------------------------------------------+
| 宿主应用层 (Host Application)                                                 |
| 业务鉴权/IAM · HTTP/SSE/CLI/IM 传输 · 业务校验与结算裁决 · 后台 MCP/配置热重载    |
+==============================================================================+
| Layer 5 · 人机交互、会话覆盖与可观察性 (07-layer5-hitl-watch-taskboard-and-surface.md)|
| session.interactions · TaskBoard · setOverrides/listTools(6态) · 17事件 Watch |
| 只读轨迹闭环 (branches/turns/messagesPage/toolFacts[+Args]/artifactSource/readArtifact)|
+------------------------------------------------------------------------------+
| Layer 4 · 上下文预算、选择性压缩与召回 (06-layer4-context-compaction-and-recall.md)|
| 7 层拼装与 KV Cache 保护 (Layer 7 <tool_changes>) · 闭合 ContextUnit · 召回     |
+------------------------------------------------------------------------------+
| Layer 3 · 旁路原语、跨对话协作与事件 (05-layer3-sideband-collaboration-and-events.md)|
| 双模式 sideband/probe (inherit/disabled) · 五正交协作工具 · 等待图 · postEvent  |
+------------------------------------------------------------------------------+
| Layer 2 · 执行循环、五车道调度、指令与结算 (04-layer2-react-scheduler-directives-and-settle.md)|
| 11 相位 ReActLoop · BoundaryCommit · 5 车道+3点复检 · Directive · CompletionGate|
+------------------------------------------------------------------------------+
| Layer 1 · 统一会话、对话树拓扑与三维配额 (03-layer1-conversations-and-topology.md)|
| Session(updateMetadata) · ConversationRegistry · 中性 toolPool · 3层配额       |
+------------------------------------------------------------------------------+
| 服务装配、动态 Host Surface 与三协议层 (02-server-assembly-and-models.md)       |
| createAgentServer · SkillLoader · updateSurface · 统一工具分类 · 三协议 · rebind|
+------------------------------------------------------------------------------+
| 物理存储、布局、锁与恢复层 (01-storage-and-locking.md / 08-recovery-timeline-and-fork.md)|
| StorageOptions · 双粒度排他锁 · 100% 自包含会话目录 · Journal(v6预检) · fork    |
+------------------------------------------------------------------------------+
```

### 内核职责边界矩阵

| 关注面 | 内核（SDK）负责 | 宿主应用负责 |
|---|---|---|
| 持久状态与崩溃恢复 | `SessionJournal` 单行 `fsync`、不可变 SHA-256 附件、可丢弃派生索引（TS v4 / Py & Rust v7）、两阶段显式 `recover()` | 决定何时调用 `openSession()` / `recover()` / `rebind()` / `close()` |
| 并发与多进程隔离 | 卷级（`volume`）或会话级（`session`）OS 排他锁、`CLOEXEC`、POSIX `(dev, ino)` 校验 | 保证同目录协作进程使用一致的 `storage` 配置；多主机场景在网关层按 `sessionId` 路由 |
| 身份与权限（IAM） | **零内置 IAM**：仅提供只读 `Conversation.metadata`、统一两阶段 `resolveSpawn`（`metadata`/`skills`/`instructionPreset`/`initialTasks`）与对话树拓扑守卫 | 登录态验证、租户隔离、API 鉴权、工具执行前业务级权限校验 |
| 模型调用与凭据 | 三协议编解码、SSE 帧与语义双上限、源模型推理签名隔离、五维用量确认 | 通过 `resolveCredential(ref)` 按次提供密钥，不向 SDK 日志持久化密钥 |
| 轮次收敛与业务规则 | `open`/`strict`/`collaborative` 模式、`CompletionGate` 轮内合成反馈与 `Paused(host_pause)` | 编写 `outputSchema`、`validate()`、`onBeforeSettle()` / `settlePresets` |
| 人工介入（HITL） | 持久化非破坏性待回复单、`ask_user`/`tool_approval` 挂起与必填 `expiresAt` 超时降级 | 通过 `onInteraction` / `subscribe` / `listPending` 推送至 UI/IM/CLI 并调用 `resolve()` |

---

## 2. 章节目录与按需索引

| 章节 | 涵盖子系统与核心特性 | 典型阅读场景 |
|---|---|---|
| [01 · 物理存储、声明式布局与双粒度排他锁](01-storage-and-locking.md) | `StorageOptions`、`per-session-dir`（100% 自包含，零 `.skill-blobs/` 与 `skills.json`）vs `flat`、中性 `.lock`、`lockScope: 'volume' \| 'session'`、POSIX `(dev, ino)` 校验、大小写别名防线、`409 storage-layout-mismatch`、`SESSION_SCHEMA_VERSION = 6` 预检、O(working_set) 惰性前缀冷开与可重算派生索引（TS v4 / Py & Rust v7）、`SessionJournal` `fsync` 协议 | 配置存储目录、多终端 CLI 无守护进程并发、长会话毫秒级冷开与派生索引自愈、排查 `409`/`503` 锁与存储错误 |
| [02 · 服务装配、动态 Host Surface 与三协议模型目录](02-server-assembly-and-models.md) | 独立 `agentskills.io` 解析器、统一内存 **`SkillLoader`**（多根加载、`staticSkills`、`transform`、零依赖防抖目录与资源监控、1-to-1 后置绑定、`409 skill-loader-managed`）、`HostSurface.skills` & `server.listSkills`、单一原子热更新 `server.updateSurface(patch)`（`retired` 排空）、统一工具分类、**单逻辑 `Provider` 多协议模型级覆写（`models[].{type, auth, baseUrl, endpoint, outputLimitField}` + 幂等 `resolveEffectiveProvider`）**、`DefaultProtocol` 原生可选代理（默认直连，支持 `none`/`env`/`custom`）、结构化无散文 `details.transport` & 零默认 `stderr`、结构化 `implementationHash` v6 & `rebind()` | 接入大模型与多协议聚合网关、企业内网代理出口、监控磁盘技能目录自动热更新、异步后台热加载 MCP/工具组/配置、热换 MCP 连接与发版重绑定 |
| [03 · Layer 1：统一会话、对话树拓扑与三维配额](03-layer1-conversations-and-topology.md) | `Session`（含原子 `updateMetadata`） / `ConversationRegistry`、`Profile` 全字段参考（含纯声明式 `knowledge`、`delegation.inheritSkills` 与 **`limits.modelRetry`** 步内自动退避重试策略）、中性 `toolPool`、4 态生命周期、`foregroundConversationId`、`reparent`、`Conversation.metadata` + 统一 `resolveSpawn` 与三入口对称 `skills`/`instructionPreset`、Tier 1/2/3 三维配额 | 设计锁止/动态两类角色 `Profile`、配置可重试模型退避策略、原子更新会话元信息、为子对话动态注入领域技能/沙盒/工作树、控制步数/看门狗/总 Token 水位 |
| [04 · Layer 2：ReAct 循环、五车道调度、正交指令与结算裁决](04-layer2-react-scheduler-directives-and-settle.md) | 11 相位 `ReActLoop`、`BoundaryCommit`、Turn-Start 锁定不可变内存 `HostSurfaceSnapshot` vs 步级动态工具、五车道 `ToolScheduler`、3 点原子执行前复检（`tool-disabled`/`tool-changed`）、`background_task` 活跃保持、正交 `Directive`（含 `skills` / `instructions(preset: null)` / `tools: null` / `timeout(null)`）、`CompletionGate` | 并行工具与后台长任务、动态工具中途禁用防误执、同轮 `steer`/`interrupt`/暂停、构建自定义 Goal 收敛闭环 |
| [05 · Layer 3：旁路原语、跨对话协作与宿主异步事件](05-layer3-sideband-collaboration-and-events.md) | `conversation.sideband()` 双模式 `toolsMode: 'inherit' \| 'disabled'`（含确定性历史工具纯文本折叠与锁外 `onComplete`）、`SidebandCommit`、`probe()`、四类持久化 `synthetic: true` 成对记录、五正交协作工具（`conversation_spawn` 受控 `skills` 传递）、`p1.<sha256>` 同树附件交接、`DependencyWaitGraph`、宿主 `postEvent` | KV Cache 复用旁路分析或零工具省 Token 旁路采样、多对话委派与并发等待、向活跃或空闲对话投递告警/事件 |
| [06 · Layer 4：上下文装配、选择性压缩与零 LLM 召回](06-layer4-context-compaction-and-recall.md) | 上下文 7 层结构、4 段确定性出站工具顺序、保 KV Cache 的 `load_skill({ id })`（`pinnedSurface.skills ∩ effectiveAllowedSkillIds`，动态内联阈值 `>= 32 KiB` + 溢出 `p1.`）与非静默两阶段披露（默认 2048 tokens / `search_skills`）、Layer 7 `<tool_changes>`、`context()` / `contextBudget()`、闭合 `ContextUnit`、0.75/0.95 单飞压缩、`recall_context`、**按模型 `10%` 上下文自适应兜底的工具输出上限与终态自封顶 `read_artifact`**（缺省兜底 `64 KiB`、硬上限 `256 KiB`、并行批次 `<= 384 KiB`） | 调优长对话成本与前缀缓存命中率、大文件自动按需分页而不截断普通代码读取、按需加载大型领域技能零缓失、动态工具发现、手动聚焦压缩 |
| [07 · Layer 5：HITL 交互通道、TaskBoard、会话覆盖、有界 Watch 与只读表面](07-layer5-hitl-watch-taskboard-and-surface.md) | `session.interactions`、`TaskBoard`、**三层会话覆盖栈 `session.setOverrides`（`memory > session > HostSurface`）与 6 态 `session.listTools`**、**17 事件 `WatchStream`**（新增步内重试 **`attempt_retry`** 与步级 `usage`、对齐 `delta` 与 `turn_failed.details`、增强 `tool` 含 `callId`/`<=4096B rawArguments`/`schedule`，含 `tools_changed`/`skills_changed`/`503 slow-observer`）、完整只读轨迹闭环（`branches()`、`turns()`［三语言 15 码读时 `retryable`］、`messagesPage`、`messageSummaries`、`toolFacts` / `toolFactsByRefs`［可选 `includeArguments`］、零盘读 **`artifactSource()`** 与受控验签分片 **`readArtifact()`**［附带 `source`］）、容错 `listSessionSummaries()` 与无锁 `inspectSession(sessionId)` | 零直读日志导出多分支轨迹与图片/产物、实时观测模型退避重试/单轮多步 Token 与 Async ReAct 调度、零盘读还原 `read_artifact` 来源、单会话/全局禁用 MCP、接入审批与 SSE 推送 |
| [08 · 崩溃恢复、时间线分支与跨会话安全点分叉](08-recovery-timeline-and-fork.md) | `SESSION_SCHEMA_VERSION = 6` 零副作用 `409` 预检、两阶段显式 `recover()` 逐态收敛表、`session:overrides` 与 `session:meta.metadata` 跨恢复/回退/分叉一致性、三语言统一 `rewind()` `forkNode`、分支枚举 `branches()` 与安全点 `listSafePoints()`（含 `404 branch-not-found` 对齐与冻结分支索引化读取）、非阻塞异步 `openSession()` 与 `server.forkSession()`（隔离 `Conversation.metadata`） | 实现进程重启恢复、构建回滚与多方案分叉（`/rewind`、`/fork`）、区分旧卷 `409` 与损坏 `503` |
| [09 · 错误码权威目录、三语言 API 对照与宿主架构范式](09-error-codes-and-recipes.md) | 全量 `ServiceError`（含 `invalid-proxy`/`skill-loader-managed`/`loader-closed`/`branch-not-found`/`conversation-not-found`/`artifact-unavailable`）与 15 码 `ModelError`（含 `stream-idle-timeout` 与 `details.transport`）、TS / Python / Rust 公开入口与命名映射、5 套生产级宿主装配范式 | 精确处理各类 4xx/5xx 异常、跨语言移植宿主代码、选型云端服务或动态工具池 CLI 架构 |

---

## 3. 三语言公开入口与运行时前提

三种原生实现严格遵守同一套根 [OpenSpec](../../openspec/README.md) 语义与 12 项共同 Schema（`v0.15.0` 递增 `tool-conversations@0.12.0`、`conversation-runtime@0.8.0`、`model-catalog@0.7.0`，继续沿用 `SESSION_SCHEMA_VERSION = 6` 与既有派生 `INDEX_VERSION`），API 风格遵循各自语言惯例：

| 语言 | 包名 / 版本 | 运行时最低要求 | 公开入口 | 并发与 I/O 模型 |
|---|---|---|---|---|
| **TypeScript** | `solaris-agent@0.15.0` | Node.js `>= 24.0.0`（需内置 `node:sqlite`），ESM | `import { createAgentServer, createDefaultProtocol, resolveEffectiveProvider, resolveToolOutputLimit, createSkillLoader, discoverSkills, ... } from 'solaris-agent'` | 单事件循环 + `Promise`；`openSession`/`forkSession`/`inspectSession`/`listSessionSummaries`/`SkillLoader` 使用非阻塞 `fs/promises`；`Journal` 原子提交同步 `writeSync`/`fsyncSync` |
| **Python** | `solaris-agent@0.15.0` | Python `>= 3.12`，核心零必选第三方依赖 | `from solaris_agent import create_agent_server, DefaultProtocol, ProxyConfig, resolve_effective_provider, resolve_tool_output_limit, create_skill_loader, SkillLoader, discover_skills, ...` | `asyncio` 事件循环 + `asyncio.to_thread` 卸载阻塞磁盘冷开/分叉/检视/扫描/`SkillLoader` 与细粒度 `asyncio.Condition` 取消安全门控；可选 `[aiohttp]`、`[mcp]` extra |
| **Rust** | `solaris-agent@0.15.0` | Rust Edition 2024，MSRV `1.89`（`File::try_lock`） | `use solaris_agent::{create_agent_server, DefaultProtocol, ProxyConfig, CustomProxyConfig, ModelRetryOptions, resolve_tool_output_limit, SkillLoader, discover_skills, ...};` | `tokio` 多线程异步运行时（全部 46 个公开 `async fn` 均通过编译期 `Send` 保证，`llm/` 零 `unsafe`）+ `spawn_blocking` 卸载冷开/分叉/检视/扫描/`SkillLoader` 与 Drop 安全 RAII 守卫；短 `std::sync::Mutex` 状态转换、零持锁 I/O；可选 `mcp` feature |

> **包消费硬约束**：业务项目只能从上述公开包入口导入符号，严禁依赖 `src/storage/*`、`src/records/*` 等内部路径或直接解析/修改内部 JSONL 文件与派生索引格式。
