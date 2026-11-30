# Solaris Agent

Solaris Agent 是面向云端 AI 服务的进程内 Agent SDK。业务应用负责定义各场景的提示词、数据源、业务校验规则和对外 HTTP/SSE 路由；SDK 作为应用与大模型之间的执行基座，负责接纳请求、组织模型上下文、调度工具与子调查、维护持久状态，并处理停止与进程恢复。

仓库包含 TypeScript、Rust、Python 三套原生实现。三种语言遵循根 [OpenSpec](openspec/README.md) 定义的共同公开接口与可观察执行语义，内部并发模型、模块划分与存储编码按各自语言惯例独立实现。

| 目录 | 职责 |
|---|---|
| [typescript/](typescript/) | TypeScript 原生 SDK（Node.js >= 24）、模块说明与测试套件 |
| [rust/](rust/) | Rust 原生 crate、异步运行时与集成测试 |
| [python/](python/) | Python 原生包、asyncio 运行时与 pytest 套件 |
| [openspec/](openspec/) | 三语言共同的功能规格、数据契约与可观察执行语义 |
| [docs/](docs/) | 产品需求（PRD）、共同架构设计、开发验证指南与跨语言验收记录 |
| [examples/](examples/) | 基于公开包入口装配的独立业务服务示例 |
| [scripts/](scripts/) | 发布基线核对脚本与参考 HTTP 交付层对照检查 |

## 版本与兼容性

当前整体版本为 **`0.7.0`**，TypeScript、Python、Rust 三个语言包版本均为 `0.7.0`。本版面向无守护进程多终端本地 CLI（如 Grow v3）与长期驻留云端服务两类宿主形态，交付声明式 `storage` 存储布局与双粒度排他锁（默认中性无品牌锁文件 `.lock`、默认高度内聚 `'per-session-dir'` 布局 `<sessionsRoot>/<sid>/{journal.jsonl, artifacts/, index/, skills.json?, <lockFile>?}`、可选 `'flat'` 兼容布局与自定义 `sessionsDir`/`journalFile`/`lockFile`、可选 `lockScope: 'session'` 多进程并发锁与跨进程活跃源历史安全点零副作用只读 `forkSession(pointId)`），并按 Claude Opus 5.5 跨语言独立架构审计补齐三语言 POSIX 加锁后 `(dev, ino)` 核对防脑裂、未打开会话 `deleteSession` 只读静止判定（`409 session-busy`）、大小写不敏感文件系统文件身份别名防线与启动期 `409 storage-layout-mismatch` 升级防护。[变更与升级说明](CHANGELOG.md) · [发布记录](docs/release.md#发布记录)

| 整体版本 | TypeScript 包 | Python 包 | Rust crate | 状态 |
|---|---|---|---|---|
| `0.7.0` | `0.7.0` | `0.7.0` | `0.7.0` | 本地发布基线，声明式 `storage` 布局（默认 `'per-session-dir'` + 中性 `.lock`）、`lockScope: 'session'` 多进程并发锁、跨进程只读安全点分叉与 `409 storage-layout-mismatch` 防护归档 |
| `0.6.0` | `0.6.0` | `0.6.0` | `0.6.0` | 历史基线，通用 `CompletionGate` 结算裁决器、可选 `TaskBoard`、`resolveSpawnMetadata`、公开 `DefaultProtocol` 与存储层 `forkSession` 归档 |
| `0.5.0` | `0.5.0` | `0.5.0` | `0.5.0` | 历史基线，内置三协议、多模态视觉块、统一有界 `WatchStream`、宿主 `postEvent` 与运行时加固归档 |
| `0.4.0` | `0.4.0` | `0.4.0` | `0.4.0` | 历史基线，Layers 1–5 统一 Conversation 运行时与三语言独立 Carbon 审查归档 |
| `0.3.0` | `0.3.0` | `0.3.0` | `0.3.0` | 历史基线，七项按需能力与核心交互归档（末代四通道版本） |
| `0.2.1` | `0.2.1` | `0.2.1` | `0.2.1` | 历史本地版本，Python 独立分发包 |
| `0.2.0` | `0.2.0` | `0.2.0` | `0.2.0` | 已冻结的发布基线：workflow 直接请求同 key 在途唯一、workflow 期限声明；`workflow-channel` 与 `session-configuration` schema 升至 `0.2.0` |
| `0.1.0` | `0.1.0` | `0.1.0` | `0.1.0` | 首个正式发布基线（tag `v0.1.0`） |

版本演进遵循以下规则：

- **`0.x.x` 阶段**：允许明确声明破坏性更新，不预设向后兼容层。兼容修复或内部重构递增 patch，新增公开能力或破坏性变更递增 minor，并在 [CHANGELOG](CHANGELOG.md) 中说明受影响的公开 API、共同 schema、执行语义及升级动作。
- **`1.0.0` 及之后**：同一大版本内默认保持兼容，常规破坏性变更延期至下一个大版本边界。无法延期的例外必须记录原因、影响范围、升级路径与验证证据。
- **统一发包与独立 schema**：正式发布时整体版本与三语言包版本同步递增，已发布版本及 tag 不得原地修改。跨语言共同数据契约使用独立的 schema 版本，仅在共同结构或语义变化时递增。

下表列出 `0.7.0` 的全部 12 项共同 schema（历史四通道 `generation-channel`、`workflow-channel`、`interactive-channel`、`loop-channel` 已由 Layer 1 退役并归档）。此前各版的映射见下方历史表及[发布记录](docs/release.md)。

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.7.0` | `conversation-runtime` | `0.3.0` | [统一 Session / ConversationRegistry、宿主权威四回调一致透传 `Conversation.metadata`、`resolveSpawnMetadata`、声明式 Profile、全模式 `onBeforeSettle`/`settlePresets`、双层工具装配与三维配额](openspec/specs/conversation-runtime/spec.md) |
| `0.7.0` | `async-execution-engine` | `0.3.0` | [11 相位 ReActLoop、BoundaryCommit 单一漏斗、五车道 ToolScheduler、`CompletionGate` 结算裁决/防悬空守卫/`Paused(host_pause)`、宿主 `postEvent` 与含 `settlePolicy` 槽的正交 Directive](openspec/specs/async-execution-engine/spec.md) |
| `0.7.0` | `sideband-and-collaboration` | `0.1.0` | [Conversation 级非侵入 sideband 旁路采样（KV 前缀一致）、SidebandCommit 受控写回、成对合成工具记录与只读 probe](openspec/specs/sideband-and-collaboration/spec.md) |
| `0.7.0` | `context-compaction` | `0.2.0` | [闭合 ContextUnit 寻址、聚焦 `compact({ focus?, model? })` 抢占、紧凑 `maxOutputTokens <= 4096`、`replaced_history_only` 作用域锚点与无锁尾部拼接](openspec/specs/context-compaction/spec.md) |
| `0.7.0` | `human-interaction` | `0.1.0` | [持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级](openspec/specs/human-interaction/spec.md) |
| `0.7.0` | `session-service` | `0.7.0` | [会话生命周期、声明式 `storage` 布局（默认 `'per-session-dir'` + 中性 `.lock`）、双粒度排他锁（`volume`/`session`）、启动期 `storage-layout-mismatch` 防护、大小写别名防线、跨进程只读安全点分叉 `forkSession`、实时 `context`/`taskBoard`、显式 `recover` 与 13 事件有界 `watch`](openspec/specs/session-service/spec.md) |
| `0.7.0` | `session-configuration` | `0.4.0` | [声明式 Profile 配置面、动态绑定切换、会话技能快照与可发现技能目录](openspec/specs/session-configuration/spec.md) |
| `0.7.0` | `tool-conversations` | `0.6.0` | [本机与 MCP 工具、可选每对话 `TaskBoard`（第 1 车道 `task_board` 工具与保 KV Cache 的第 7 层增量投影）、多模态 `image` 块、全工具 `reportProgress`、附件分页与历史召回](openspec/specs/tool-conversations/spec.md) |
| `0.7.0` | `timeline-branches` | `0.3.0` | [同文件多分支时间线、安全截点、空闲 rewind、CompactionView 分支继承与附件归属](openspec/specs/timeline-branches/spec.md) |
| `0.7.0` | `model-catalog` | `0.4.0` | [providerId/modelId 身份、`chat-completions` / 无状态 `openai-responses` / `anthropic-messages` 三内置协议与 `DefaultProtocol` 公开装饰基元、源模型签名隔离](openspec/specs/model-catalog/spec.md) |
| `0.7.0` | `usage-statistics` | `0.3.0` | [逐字段确认的五维总量语义 token 与缓存用量、按 Conversation/Turn/用途只读统计与旁路/压缩计量](openspec/specs/usage-statistics/spec.md) |
| `0.7.0` | `conversation-delegation` | `0.5.0` | [五正交跨对话工具、`resolveSpawnMetadata` 动态子对话隔离（禁止模型伪造）、`TaskBoard` 拓扑可见性（`tree \| ancestors \| self`）与 `conversation_observe` 零采样黑板摘要、`reparent` 与无环等待图](openspec/specs/conversation-delegation/spec.md) |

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

Schema 版本只标识跨语言共同数据结构与可观察语义，不要求三种语言使用相同的内部类结构或 JSONL 物理记录格式。`implementationHash` 表示宿主执行实现指纹，内部日志 `version` 表示单语言存储格式版本，均不替代共同 schema 版本。

## 核心能力与执行边界

Solaris Agent 以**统一的 `Session` 与树形 `Conversation` 实体**替代早期四类独立 channel，宿主通过声明式 `Profile`（`completionPolicy: 'open' | 'strict' | 'collaborative'`、`retention: 'persistent' | 'ephemeral'`、`toolScheduling`、`delegation`、`context.compaction` 与 `humanInteraction`）按需组合单轮结构化输出、多轮对话与多智能体树协作：

1. **统一 `Conversation` 底座与树拓扑守卫（Layer 1）**：单个 `Session` 通过 `ConversationRegistry` 管理根对话与多层级子对话（`idle | active | paused | closed`），提供单焦点 `foregroundConversationId`、原子 `reparent`、`birthTools` 出生交集冻结、`maxActiveChildren` / `maxDepth` / `remainingDepth` 守卫、`strict` 模式下 `submit_turn_output` 完成门控与三维解耦配额（单轮软预算、单步流/工具看门狗与 `heartbeat()`、会话总 Token `paused(quota_paused)` 水位）。身份鉴权统一由宿主业务网关承担，SDK 不内置 IAM/Principal。
2. **11 相位异步 `ReActLoop`、五车道 `ToolScheduler` 与正交 `Directive`（Layer 2）**：工具批次经 `BatchAdmit` 自动分流至五条正交车道（`ImmediateControl`、`SuspendWait`、`ConcurrentPool`、`ExclusiveSerial`、`ExclusiveTerminal`），由自适应合并窗口（`quietWin` / `maxWin` / `errorWin`）与 `CompletionGate` 驱动并行重叠与原序配对，并在长驻工具超期时按需挂载 `background_task`；宿主通过正交 `directive(control, behaviors, options)`（`followUp | steer | interrupt | cancel` × 无序属性槽 + 交换指纹幂等）控制任意对话（含空行为 `interrupt([])` 暂停与 `resume`）。
3. **非侵入 `sideband` 原语与成对合成跨对话协作（Layer 3）**：`conversation.sideband()` 在闭合快照边界复用 `lockedTools` 与 `toolChoice: "none"` 实现 100% KV Prefix 缓存一致旁路采样，经 `SidebandCommit` 受控写回与 `stagedBackfills` 排空，并衍生零污染 `probe()`；跨对话协作收敛为五正交工具（`conversation_spawn`、`conversation_observe`、`conversation_ask`、`conversation_send`、`conversation_cancel`），投递内容封装为成对 `synthetic: true` 合成工具交换，严禁冒充 `role: "user"`，支持无环等待图与同树附件引用交接。
4. **闭合单元选择性压缩与零 LLM 原文召回（Layer 4）**：按不可分割的闭合 `ContextUnit`（`u_1..u_N`）寻址，以 `sideband` 驱动 `CompactionPlanSchema` 选择性保留/折叠跨度，经后台 0.75 与阻塞 0.95 双水位单飞协同、4-part CAS 提交与无锁尾部拼接维持预算安全；支持 `timeline.rewind` 分支视图继承及 `recall_context` 按单元范围精确回读原文。
5. **持久化非破坏性 HITL `InteractionChannel`（Layer 5）**：`session.interactions` 将 `ask_user`（零槽位 `SuspendWait` 挂起）与 `tool_approval`（等待期间立即释放 `ConcurrentPool` 槽位）持久化落盘，支持非破坏性拉取、`subscribe(replayPending)` 推送、幂等/409 冲突结算、必填有界 `expiresAt` 默认降级（`ask_user` 返回超时提示，`tool_approval` 安全默认拒绝）以及 `SIGKILL` 进程重启后的显式 `recover()` 续跑。
6. **内置三模型线协议、多模态视觉块、声明式存储布局与双粒度排他锁**：宿主通过 Provider 目录声明 `chat-completions`、无状态 `openai-responses`（固定 `store: false`）或 `anthropic-messages`（四断点 `cache_control` 与源模型绑定签名隔离），支持多模态 `image` 块（`> 8 KiB` 内容寻址 `.bin` 落盘与纯文本模型占位降级）；三语言支持声明式 `storage` 配置（默认中性无品牌 `.lock` 与高度内聚 `'per-session-dir'` 布局 `<sessionsRoot>/<sid>/{journal.jsonl, artifacts/, index/, skills.json?, <lockFile>?}`，可选 `'flat'` 布局与 `lockScope: 'volume' | 'session'` 双粒度 `CLOEXEC` 排他锁，内置 POSIX `(dev, ino)` 核对、启动期 `409 storage-layout-mismatch` 防护、大小写不敏感 FS 文件身份别名防线与跨进程活跃源只读 `forkSession(pointId)`）、单文件 `fsync` JSONL 日志、大响应去重附件、13 事件有界 `WatchStream`（含 `task_board` 与 `503 slow-observer`）及宿主 `postEvent` 非人类事件收件箱投递。 [模型接入](docs/design/runtime/07-models.md#72-provider-目录网关配置与推理强度effort) · [上下文预算](docs/design/runtime/08-context-budget.md)

当前 SDK 仅提供进程内编程接口。HTTP/SSE 路由适配（各语言 `examples/http_server` 仅作参考示例）、身份认证、跨会话反馈闭环（Feedback）与内容发布流程不属于核心包已交付范围；目标架构与演进说明见 [架构设计](docs/design/README.md) 与 [待确认清单](docs/prd/deferred-decisions.md)。

## 文档分层与阅读入口

项目文档按职责分为三层，通过链接互相引用：

| 层级 | 位置 | 内容 |
|---|---|---|
| 根层 | `README.md`、[docs/](docs/README.md)、[openspec/](openspec/README.md) | 产品需求、共同架构设计、跨语言共同规格、发布流程与跨语言验收记录 |
| 语言包层 | [typescript/README.md](typescript/README.md)、[rust/README.md](rust/README.md)、[python/README.md](python/README.md) | 各语言公开 API、安装与构建命令、并发与资源管理、打包消费验证 |
| 源码模块层 | 各语言 `src/**/README.md` 与 `test(s)/README.md` | 模块职责边界、上下游关系、当前能力与逐文件说明 |

常用入口：

- **逐层使用与内核参考手册（推荐首选）**：阅读 [Solaris Agent Kernel Reference Manual（v0.7.0）](docs/manual/README.md)（按存储/锁、服务装配/三协议、Layers 1–5、恢复/分叉、错误码与宿主范式逐层展开）。
- **理解场景与范围**：阅读 [产品需求 PRD](docs/prd/README.md) 与 [交付记录](docs/prd/delivery-plan.md)。
- **理解系统架构与共同合同**：阅读 [Solaris Agent 架构设计](docs/design/README.md) 与 [共同 OpenSpec 规格](openspec/README.md)。
- **本地开发、测试与打包验证**：阅读 [开发与验收入口](docs/development.md)、[发布流程](docs/release.md) 与 [跨语言实施矩阵](docs/implementation-matrix.md)。

## 快速验证

在仓库根目录可执行三语言测试与规格检查（TypeScript 需 Node.js >= 24）：

```sh
(cd typescript && PATH=/opt/homebrew/bin:$PATH npm test)
(cd python && .venv/bin/python -m pytest -q tests)
(cd rust && cargo test)
openspec validate --all --strict --no-interactive
python/.venv/bin/python scripts/check-release.py
```

源码目录之外的实际分发产物（npm tarball、Python wheel、Rust `.crate`）消费验证命令见 [开发与验收入口](docs/development.md#sdk-包消费与发布检查)。

## 许可证与分发

本项目及 TypeScript、Python、Rust 三个语言包均采用 **Proprietary / All rights reserved** 许可，完整条款见 [LICENSE](LICENSE)。未经版权持有人书面许可，不得使用、复制、修改、发布或分发；三个语言包仅用于私有 registry 或书面授权交付，不发布至公共 npm、PyPI 或 crates.io。
