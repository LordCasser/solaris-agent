# Solaris Agent Kernel Reference Manual（v0.7.0）

本手册是 **Solaris Agent v0.7.0**（TypeScript / Python / Rust 三语言原生 SDK）的逐层权威技术参考与使用指南。文档风格参照操作系统内核文档（Linux `Documentation/`）：**只描述当前已交付代码树的精确机制、数据结构、锁规则、不变量、配置边界、错误码与实际用法**；设计愿景归 [架构设计](../design/README.md)，规范性 SHALL/MUST 条款归根 [OpenSpec](../../openspec/README.md)。

---

## 1. 分层内核全景

Solaris Agent 是进程内运行的**多对话异步执行内核**。业务宿主在进程内装配模型目录、业务工具与声明式 `Profile`，对外 HTTP/SSE 路由、身份认证（IAM）、租户鉴权与通知媒介由宿主自行掌控。内核自底向上分为物理存储层、服务装配层与五个正交运行时层（Layers 1–5）：

```text
+------------------------------------------------------------------------------+
| 宿主应用层 (Host Application)                                                 |
| 业务鉴权/IAM · HTTP/SSE/CLI/IM 传输 · 业务校验与结算裁决 · 周期/事件触发器       |
+==============================================================================+
| Layer 5 · 人机交互与可观察性 (07-layer5-hitl-watch-taskboard-and-surface.md)   |
| session.interactions (ask_user / tool_approval) · TaskBoard · 13事件 Watch   |
| 纯同步零副作用只读视图 (view / messages / turns / activity / usage / facts)     |
+------------------------------------------------------------------------------+
| Layer 4 · 上下文预算、选择性压缩与召回 (06-layer4-context-compaction-and-recall.md)|
| 7 层拼装与 KV Cache 保护 · 闭合 ContextUnit · 0.75/0.95 单飞压缩 · recall_context|
+------------------------------------------------------------------------------+
| Layer 3 · 旁路原语、跨对话协作与事件 (05-layer3-sideband-collaboration-and-events.md)|
| sideband/probe (100% KV 复用) · 五正交协作工具 · DependencyWaitGraph · postEvent|
+------------------------------------------------------------------------------+
| Layer 2 · 执行循环、五车道调度、指令与结算 (04-layer2-react-scheduler-directives-and-settle.md)|
| 11 相位 ReActLoop · BoundaryCommit · 5 车道 ToolScheduler · Directive · CompletionGate|
+------------------------------------------------------------------------------+
| Layer 1 · 统一会话、对话树拓扑与三维配额 (03-layer1-conversations-and-topology.md)|
| Session · ConversationRegistry · birthTools/深度守卫 · metadata隔离 · 3层配额  |
+------------------------------------------------------------------------------+
| 服务装配与模型/工具适配层 (02-server-assembly-and-models.md)                    |
| createAgentServer · 三内置协议 · DefaultProtocol · 多模态图片 · MCP · hash/rebind|
+------------------------------------------------------------------------------+
| 物理存储、布局、锁与恢复层 (01-storage-and-locking.md / 08-recovery-timeline-and-fork.md)|
| StorageOptions · 双粒度排他锁(volume/session) · SessionJournal(fsync) · forkSession|
+------------------------------------------------------------------------------+
```

### 内核职责边界矩阵

| 关注面 | 内核（SDK）负责 | 宿主应用负责 |
|---|---|---|
| 持久状态与崩溃恢复 | `SessionJournal` 单行 `fsync`、不可变 SHA-256 附件、派生索引、两阶段显式 `recover()` | 决定何时调用 `openSession()` / `recover()` / `rebind()` / `close()` |
| 并发与多进程隔离 | 卷级（`volume`）或会话级（`session`）OS 排他锁、`CLOEXEC`、POSIX `(dev, ino)` 校验 | 保证同目录协作进程使用一致的 `storage` 配置；多主机场景在网关层按 `sessionId` 路由 |
| 身份与权限（IAM） | **零内置 IAM**：仅提供只读 `Conversation.metadata`、`resolveSpawnMetadata` 隔离与对话树拓扑守卫 | 登录态验证、租户隔离、API 鉴权、工具执行前业务级权限校验 |
| 模型调用与凭据 | 三协议编解码、SSE 帧与语义双上限、源模型推理签名隔离、五维用量确认 | 通过 `resolveCredential(ref)` 按次提供密钥，不向 SDK 日志持久化密钥 |
| 轮次收敛与业务规则 | `open`/`strict`/`collaborative` 模式、`CompletionGate` 轮内合成反馈与 `Paused(host_pause)` | 编写 `outputSchema`、`validate()`、`onBeforeSettle()` / `settlePresets` |
| 人工介入（HITL） | 持久化非破坏性待回复单、`ask_user`/`tool_approval` 挂起与必填 `expiresAt` 超时降级 | 通过 `onInteraction` / `subscribe` / `listPending` 推送至 UI/IM/CLI 并调用 `resolve()` |

---

## 2. 章节目录与按需索引

| 章节 | 涵盖子系统与核心特性 | 典型阅读场景 |
|---|---|---|
| [01 · 物理存储、声明式布局与双粒度排他锁](01-storage-and-locking.md) | `StorageOptions`、`per-session-dir` vs `flat`、中性 `.lock`、`lockScope: 'volume' \| 'session'`、POSIX `(dev, ino)` 校验、大小写别名防线、`409 storage-layout-mismatch`、`SessionJournal` `fsync` 协议 | 配置存储目录、多终端 CLI 无守护进程并发、从 `0.6.0` 升级至 `0.7.0`、排查 `409`/`503` 锁与存储错误 |
| [02 · 服务装配、工具体系与三协议模型目录](02-server-assembly-and-models.md) | `createAgentServer` 装配顺序、`Provider`（`chat-completions` / `openai-responses` / `anthropic-messages`）、`DefaultProtocol` 装饰器、多模态 `image` 块、`defineTool` / `defineMcpTools`、19 个保留工具名、`implementationHash` & `rebind()` | 接入大模型与自定义网关、注册本机与 MCP 工具、处理图片输入与视觉工具、发版升级代码重绑定 |
| [03 · Layer 1：统一会话、对话树拓扑与三维配额](03-layer1-conversations-and-topology.md) | `Session` / `ConversationRegistry`、`Profile` 全字段参考、4 态生命周期、`foregroundConversationId`、`reparent`、`birthTools` 交集、`Conversation.metadata` + `resolveSpawnMetadata`、Tier 1/2/3 三维配额 | 设计多智能体角色 `Profile`、给子对话分配独立沙盒/工作树、控制步数/看门狗/总 Token 水位 |
| [04 · Layer 2：ReAct 循环、五车道调度、正交指令与结算裁决](04-layer2-react-scheduler-directives-and-settle.md) | 11 相位 `ReActLoop`、`BoundaryCommit`、五车道 `ToolScheduler`、`serialTools`、`background_task`、正交 `Directive = Control × BehaviorSet`、取消三参数、`CompletionGate`（`onBeforeSettle` / `settlePresets` / `ctx.probe()` / `host_pause`） | 并行工具与后台长任务、同轮 `steer`/`interrupt`/暂停、构建自定义 Goal 或审查收敛闭环 |
| [05 · Layer 3：旁路原语、跨对话协作与宿主异步事件](05-layer3-sideband-collaboration-and-events.md) | `conversation.sideband()` 三阶段与 `SidebandCommit`、`probe()`、四类 `synthetic: true` 成对记录、五正交协作工具、`DependencyWaitGraph` 死锁检测、同树附件交接、宿主 `postEvent`（`coalesceKey` + 三态 `wake`） | 零污染旁路分析、多对话委派与并发等待、向活跃或空闲对话投递监控告警/定时事件 |
| [06 · Layer 4：上下文装配、选择性压缩与零 LLM 召回](06-layer4-context-compaction-and-recall.md) | 上下文 7 层结构与 KV Cache 保护、`context()` / `contextBudget()`、闭合 `ContextUnit`、`CompactionPlan`、0.75/0.95 双水位单飞压缩、`compact({ focus, model })`、`recall_context`、`search_tools`、技能披露、`read_artifact` | 调优长对话成本与前缀缓存命中率、手动聚焦压缩、分页读取超大工具附件与压缩历史 |
| [07 · Layer 5：HITL 交互通道、TaskBoard、有界 Watch 与只读表面](07-layer5-hitl-watch-taskboard-and-surface.md) | `session.interactions`（`ask_user` / `tool_approval` / 超时降级 / 幂等结算）、`TaskBoard`（三档配置 / `visibility` / `activeHeadline` / 第 7 层投影）、13 事件 `WatchStream`（`128` 条 / `1 MiB` / `503 slow-observer`）、全量只读查询 API | 接入审批与用户提问 UI、展示“某对话正在做某事”实时进度、对接 SSE 推送与慢消费者重连、统计五维 Token 用量 |
| [08 · 崩溃恢复、时间线分支与跨会话安全点分叉](08-recovery-timeline-and-fork.md) | 两阶段显式 `recover()` 逐态收敛表、同文件分支与安全点 `listSafePoints()` / `rewind()` CAS、`server.forkSession()`（头部静态分叉 vs 跨进程无锁历史安全点分叉）、附件硬链接与失败回滚 | 实现进程重启恢复、构建回滚与多方案分叉（`/rewind`、`/fork`）、排查 `corrupt-session` |
| [09 · 错误码权威目录、三语言 API 对照与宿主架构范式](09-error-codes-and-recipes.md) | 全量 `ServiceError` 与 `ModelError`（含 `retryable` 确定性表）、TS / Python / Rust 公开入口与命名映射、4 套生产级宿主装配范式 | 精确处理各类 4xx/5xx 异常、跨语言移植宿主代码、选型云端服务或本地多终端 CLI 架构 |

---

## 3. 三语言公开入口与运行时前提

三种原生实现严格遵守同一套根 [OpenSpec](../../openspec/README.md) 语义与 12 项共同 Schema（`v0.7.0` 仅 `session-service@0.7.0` 递增），API 风格遵循各自语言惯例：

| 语言 | 包名 / 版本 | 运行时最低要求 | 公开入口 | 并发与 I/O 模型 |
|---|---|---|---|---|
| **TypeScript** | `solaris-agent@0.7.0` | Node.js `>= 24.0.0`（需内置 `node:sqlite`），ESM | `import { createAgentServer, ... } from 'solaris-agent'` | 单事件循环 + `Promise`；`Journal` 同步 `writeSync`/`fsyncSync` |
| **Python** | `solaris-agent@0.7.0` | Python `>= 3.12`，核心零必选第三方依赖 | `from solaris_agent import create_agent_server, ...` | `asyncio` 事件循环；可选 `[aiohttp]`、`[mcp]` extra |
| **Rust** | `solaris-agent@0.7.0` | Rust Edition 2024，MSRV `1.89`（`File::try_lock`） | `use solaris_agent::{create_agent_server, ...};` | `tokio` 多线程异步运行时；短 `std::sync::Mutex` 状态转换 + 锁外异步 I/O；可选 `mcp` feature |

> **包消费硬约束**：业务项目只能从上述公开包入口导入符号，严禁依赖 `src/storage/*`、`src/records/*` 等内部路径或直接解析/修改内部 JSONL 文件与派生索引格式。
