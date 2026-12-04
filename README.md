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

当前整体版本为 **`0.17.0`**，TypeScript、Python、Rust 三个语言包版本均为 `0.17.0`（沿用 `SESSION_SCHEMA_VERSION = 6`、`MAX_RECORD_BYTES = 1 MiB` 与三语言当前派生 `INDEX_VERSION` 不变，零 `implementationHash` v6 漂移，零新增第三方依赖，Rust `llm/` 零 `unsafe`，100% 兼容既有 `0.9.0`–`0.16.0` 会话卷）。`0.17.0` 完成全三协议合成消息与 Layer 7 共享线层投影、第 6 个内置委派工具 `conversation_close`、3 档单调粘性挂载、根会话存活不变量、收敛式子树关闭与 Rust `reqwest` TLS 可组合特性门控：（1）在三语言 L2 抽出共享 `llm/projection` 模块，消除 ~250 行重复逻辑，全三协议无条件先剥离 Layer 7 尾部通知再将全部 `synthetic: true` 合成工具对（含压缩锚点与 `postEvent`）统一投影为 `role: "user"`（防残留 ID 劫持、统一 `pushChatAssistant` 合并相邻无工具调用助手、Anthropic `lastPureUserIdx` + `[Conversation context]` 垫片偏移同步、Responses 双分支孤立 `encrypted_content` 守卫与相邻 `user` 合并、统一有效图片 `liveImagePart` 与 `estimateInputTokens`）；（2）新增内置委派工具 `conversation_close`（纳入 `RESERVED_TOOL_NAMES`/`COLLABORATION_TOOL_NAMES`，严检 `additionalProperties: false` 与不 `.trim()` 返回 `400 invalid-arguments`），落实 `delegation != None && (canSpawn || hasAnyDescendants)` 单调粘性挂载与 3 档精确同源 Layer 4a 提示词（纯叶节点零泄露），`conversation_observe` 暴露 `acceptsSend`/`closedAt`，`target-closed` 保持纯结构化 `details`（`{ conversationId, retention, canAsk: true, closedAt? }`）与能力感知优先保留 `details` 的有界回执；（3）建立 Session 根对话存活不变量（三语言 `createSession` 持久化 `session:meta.rootConversationId = "main"` 并兼容旧盘面 `?? "main"`、拒收 `ephemeral` 根 Profile 返 `400 invalid-input`、全路径关闭根对话返 `409 cannot-close-root`、全关闭路径前台统一回退至 `rootConversationId`）与收敛式子树关闭（三语言统一公开 `conversations.close()`/`handle.close()`、引用计数 `closingConversations` 屏障覆盖全写/协调/交互/侧带/时间线路径、全子树驱动与压缩静默、仅结算 `turn|compaction|recall` 孤儿 `pending` `attempt:*`、取消排队指令与 `inbox:*`、清空 `stagedBackfills`、取消安全停止 detached 后台任务、同步补齐 `ephemeral` 自动关闭终态与 TS `conversation_cancel`/`cancel()` 语义）；（4）Rust `Cargo.toml` 将 `rustls-no-provider` 独立为 opt-in feature，保障 `--no-default-features` 零 panic 同时继续支持下游以 `default-features = false` 自行注入 `ring`。 [变更与升级说明](CHANGELOG.md) · [发布记录](docs/release.md#发布记录)

| 整体版本 | TypeScript 包 | Python 包 | Rust crate | 状态 |
|---|---|---|---|---|
| `0.17.0` | `0.17.0` | `0.17.0` | `0.17.0` | 本地发布基线（tag `v0.17.0`）：共享 L2 `llm/projection` 全三协议合成工具对与 Layer 7 线层 `user` 投影（防 ID 劫持、Chat 连续助手合并、Anthropic `lastPureUserIdx` 与垫片同步、Responses 双分支孤立推理守卫与 `pushUserParts`）、第 6 个内置委派工具 `conversation_close` 与 3 档单调粘性挂载、根存活不变量（持久化 `rootConversationId`、拒收 `ephemeral` 根、`409 cannot-close-root`、全路径前台回退）、收敛式子树关闭与引用计数 `closingConversations` 屏障（含 `ephemeral` 自动关闭清队列/detached 后台任务齐平与 TS `conversations.close()`）、`acceptsSend`/`closedAt` 与纯结构化 `target-closed` 有界回执，以及 Rust `reqwest` `default-tls`/`rustls-no-provider` 独立特性门控，沿用 `SESSION_SCHEMA_VERSION=6`，升版 5 项共同 Schema（`model-catalog@0.9.0`、`sideband-and-collaboration@0.3.0`、`conversation-delegation@0.9.0`、`conversation-runtime@0.9.0`、`tool-conversations@0.13.0`） |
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

版本演进遵循以下规则：

- **`0.x.x` 阶段**：允许明确声明破坏性更新，不预设向后兼容层。兼容修复或内部重构递增 patch，新增公开能力或破坏性变更递增 minor，并在 [CHANGELOG](CHANGELOG.md) 中说明受影响的公开 API、共同 schema、执行语义及升级动作。
- **`1.0.0` 及之后**：同一大版本内默认保持兼容，常规破坏性变更延期至下一个大版本边界。无法延期的例外必须记录原因、影响范围、升级路径与验证证据。
- **统一发包与独立 schema**：正式发布时整体版本与三语言包版本同步递增，已发布版本及 tag 不得原地修改。跨语言共同数据契约使用独立的 schema 版本，仅在共同结构或语义变化时递增。

下表列出 `0.17.0` 的全部 12 项共同 schema（升版 5 项：`model-catalog@0.9.0`、`sideband-and-collaboration@0.3.0`、`conversation-delegation@0.9.0`、`conversation-runtime@0.9.0`、`tool-conversations@0.13.0`，其余 7 项维持原版；历史四通道 `generation-channel`、`workflow-channel`、`interactive-channel`、`loop-channel` 已由 Layer 1 退役并归档）。此前各版的映射见下方历史表及[发布记录](docs/release.md)。

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.17.0` | `conversation-runtime` | `0.9.0` | [统一 Session / ConversationRegistry、**根对话存活不变量（持久化 `session:meta.rootConversationId` + 兼容旧盘面 `?? 'main'`、拒收 `ephemeral` 根 `400 invalid-input`、全路径关闭根返 `409 cannot-close-root`、全关闭路径前台回归 `rootConversationId`）与收敛式子树关闭（三语言统一 `conversations.close()`/`handle.close()`、引用计数 `closingConversations` 屏障、全子树驱动/压缩静默、孤儿 `turn\|compaction\|recall` `attempt:*` 与排队指令/`inbox:*` 结算、清空 `stagedBackfills`、停止 detached 后台任务、`ephemeral` 自动关闭清理齐平及 TS `cancel()` 对齐）**、中性 `toolPool`、统一工具分类、四回调透传 `Conversation.metadata`、统一 `resolveSpawn`、Turn-Start 锁定不可变内存 `HostSurfaceSnapshot`、全模式 `onBeforeSettle`/`settlePresets`、三维配额、`Profile.limits.modelRetry` 与动态工具输出上限软配置](openspec/specs/conversation-runtime/spec.md) |
| `0.17.0` | `async-execution-engine` | `0.5.0` | [11 相位 ReActLoop、BoundaryCommit 单一漏斗、五车道 ToolScheduler、步内可重试模型错误自动退避重试（覆盖 `turn`/`sideband`/`probe`/`compaction`/`recall`、封闭 4 码集、多尝试递增编号与部分 `usage` 保真、`cancel > interrupt > turnDurationMs > stream-idle-timeout` 抢占优先级与 0ms 退避睡眠抢占、孤儿 `pending` 尝试崩溃恢复）、`CompletionGate` 结算裁决/防悬空守卫/`Paused(host_pause)`、宿主 `postEvent`、正交 Directive 与多线程异步句柄 `Send` 约束](openspec/specs/async-execution-engine/spec.md) |
| `0.17.0` | `sideband-and-collaboration` | `0.3.0` | [Conversation 级非侵入 `sideband`（支持 `toolsMode: 'inherit' \| 'disabled'`、确定性历史工具折叠与锁外 `onComplete`）、`SidebandCommit` 受控写回（含关闭屏障/已关闭跳过守卫）、成对合成工具记录（**持久层保持 `synthetic: true` 成对存储，全三内置协议线层无条件剥离 Layer 7 并将全部合成工具对投影为 `role: "user"`**）与只读 `probe`](openspec/specs/sideband-and-collaboration/spec.md) |
| `0.17.0` | `context-compaction` | `0.2.0` | [闭合 ContextUnit 寻址、聚焦 `compact({ focus?, model? })` 抢占、紧凑 `maxOutputTokens <= 4096`、`replaced_history_only` 作用域锚点与无锁尾部拼接](openspec/specs/context-compaction/spec.md) |
| `0.17.0` | `human-interaction` | `0.1.0` | [持久化非破坏性 InteractionChannel、`ask_user`、`tool_approval` 释放槽位审批门控与有界超时默认降级](openspec/specs/human-interaction/spec.md) |
| `0.17.0` | `session-service` | `0.14.0` | [会话生命周期、100% 自包含声明式 `storage` 布局与双粒度排他锁、`SESSION_SCHEMA_VERSION=6`、O(working_set) 惰性前缀冷开与可重算派生索引、`Session.updateMetadata` 原子合并更新、完整只读轨迹闭环（`branches()`/`turns()`［三语言统一 15 码读时派生 `retryable` 与顶层净化 `details`］/`toolFacts(branchId)`/零盘读 `artifactSource()`/`readArtifact().source` 与 8 级确定性 CAS 决胜序）、按码白名单 `publicDiagnostics`（`invalid-stream` 互斥支持 2xx 非 SSE `{ status, code? }` 或封闭 16 枚举 SSE/L2 `{ reason }`）、非阻塞异步冷开/分叉、容错 `listSessionSummaries`、100% 无锁只读 `inspectSession`、结构化 `implementation_hash` v6、三层覆盖栈、`forkSession`、显式 `recover` 与 17 事件有界 `watch`](openspec/specs/session-service/spec.md) |
| `0.17.0` | `session-configuration` | `0.7.0` | [独立 `agentskills.io` 磁盘发现解析器、统一内存 `SkillLoader`、纯声明式 `Profile.knowledge` 权限选择器、单一原子热更新 `updateSurface(patch)` 与三层配置覆盖栈](openspec/specs/session-configuration/spec.md) |
| `0.17.0` | `tool-conversations` | `0.13.0` | [本机与 MCP 工具、**`RESERVED_TOOL_NAMES` / `COLLABORATION_TOOL_NAMES` 纳入第 6 个内置委派工具 `conversation_close`（Segment 2 紧跟 `conversation_cancel`）**、历史 `toolCalls[].arguments` 完整性（单调用 `<= 256 KiB` 完整保真、超限 `<= 8 KiB` 合法自描述 JSON 摘要、三语言统一 `> 64 KiB` 外置）、按当前模型 `contextTokens` 10% 占比自适应的工具输出/`read_artifact`/`load_skill`/`recall_context` 兜底、顶层 `callId` 与 5 态持久状态、`toolFacts`/`toolFactsByRefs`、Layer 7 `<tool_changes>`、3 点执行前复检、可选 `TaskBoard`、多模态 `image` 块与历史召回](openspec/specs/tool-conversations/spec.md) |
| `0.17.0` | `timeline-branches` | `0.5.0` | [同文件多分支时间线、安全截点、三语言统一 `rewind` `forkNode`、分支拓扑枚举 `branches()`、冻结分支索引化分页/摘要/轮次/工具事实/产物归属与时间线区间会计请求可见性、`404 branch-not-found` 统一语义、CompactionView 分支继承与附件归属](openspec/specs/timeline-branches/spec.md) |
| `0.17.0` | `model-catalog` | `0.9.0` | [providerId/modelId 身份、单逻辑 Provider 多协议模型级可选接入覆写、`chat-completions` / 无状态 `openai-responses` / `anthropic-messages` 三内置协议（**共享 L2 `llm/projection` 无条件 Layer 7 剥离与全量 `synthetic: true` 合成工具对 `role: "user"` 投影、防残留 ID 劫持、`pushChatAssistant` 相邻无工具助手合并、Anthropic `lastPureUserIdx` 与 `[Conversation context]` 垫片偏移同步、Responses 双分支孤立 `encrypted_content` 守卫与 `pushUserParts` 合并、统一 `liveImagePart` 与 `estimateInputTokens`**、解耦纯增量 HTML SSE §9.2.6 分帧、宽容五维用量归一、中转兼容流式解码与封闭 16 枚举 `invalid-stream` `details.reason`；纯 BYOK、零 Gemini 特例、无非流式回退）、封闭 7 枚举无散文 `details.transport`/默认零 `stderr`、`DefaultProtocol` 原生可选代理配置与源模型签名隔离](openspec/specs/model-catalog/spec.md) |
| `0.17.0` | `usage-statistics` | `0.3.0` | [逐字段确认的五维总量语义 token 与缓存用量、按 Conversation/Turn/用途只读统计与旁路/压缩计量](openspec/specs/usage-statistics/spec.md) |
| `0.17.0` | `conversation-delegation` | `0.9.0` | [**六正交内置跨对话工具（新增 `conversation_close`，严检 `additionalProperties: false` 与不 `.trim()` 返 `400 invalid-arguments`）、`delegation != None && (canSpawn \|\| hasAnyDescendants)` 单调粘性挂载与 3 档精确同源 Layer 4a 提示词（纯叶节点零暴露）、`conversation_observe` 暴露 `acceptsSend`/`closedAt`、纯结构化 `target-closed` `details`（`{ conversationId, retention, canAsk: true, closedAt? }`，无 `details.hint`）与能力感知有界回执（`code <= 256 B`、优先保留 `details` 截断 `message`）**、`toolPool` 单调求交委派衰减、两阶段 `resolveSpawn` 与 `inheritSkills: 'intersect'`、`conversation_spawn` 受控 `skills` 传递、`TaskBoard` 拓扑可见性、`reparent` 与无环等待图](openspec/specs/conversation-delegation/spec.md) |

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

Schema 版本只标识跨语言共同数据结构与可观察语义，不要求三种语言使用相同的内部类结构或 JSONL 物理记录格式。`implementationHash` 表示宿主执行实现指纹，内部日志 `version` 表示单语言存储格式版本，均不替代共同 schema 版本。

## 核心能力与执行边界

Solaris Agent 以**统一的 `Session` 与树形 `Conversation` 实体**替代早期四类独立 channel，宿主通过声明式 `Profile`（`completionPolicy: 'open' | 'strict' | 'collaborative'`、`retention: 'persistent' | 'ephemeral'`、`toolScheduling`、`delegation`、`context.compaction` 与 `humanInteraction`）按需组合单轮结构化输出、多轮对话与多智能体树协作：

1. **统一 `Conversation` 底座、中性工具池与树拓扑守卫（Layer 1）**：单个 `Session` 通过 `ConversationRegistry` 管理根对话与多层级子对话（`idle | active | paused | closed`），提供单焦点 `foregroundConversationId`、原子 `reparent`、中性 `toolPool`（默认 `'locked'` 出生锁止，按需启用 `'dynamic'` 动态工具组跟随，子对话单调求交衰减）、`maxActiveChildren` / `maxDepth` / `remainingDepth` 守卫、`strict` 模式下 `submit_turn_output` 完成门控与三维解耦配额（单轮软预算、单步流/工具看门狗与 `heartbeat()`、会话总 Token `paused(quota_paused)` 水位）。身份鉴权统一由宿主业务网关承担，SDK 不内置 IAM/Principal。
2. **11 相位异步 `ReActLoop`、五车道 `ToolScheduler` 与动态 Host Surface 热更新（Layer 2）**：`server.updateSurface(patch)` 单一原子入口与统一内存 **`SkillLoader`** 协同支持运行时热更新 `providers`、`profiles`、`registeredTools`、`toolGroups`、`skills`（零磁盘快照写入、绑定 `skillLoader` 时 `409 skill-loader-managed` 保持单一写入源）与 `workspaceInstructions`，配合三层会话覆盖栈 `session.setOverrides`（`memory` / `session` / `HostSurface`）、保 KV Cache 的 Layer 7 `<tool_changes>` 差量通知、按需 `search_tools` 发现与 3 点原子执行前复检（`tool-disabled`/`tool-changed`）；工具批次经 `BatchAdmit` 自动分流至五条正交车道，由自适应合并窗口与 `CompletionGate` 驱动并行重叠与原序配对，长驻工具超期时按需挂载 `background_task`；宿主通过正交 `directive(control, behaviors, options)` 控制任意对话。
3. **非侵入双模式 `sideband` 原语与成对合成跨对话协作（Layer 3）**：`conversation.sideband()` 在闭合快照边界支持 `toolsMode: 'inherit'`（默认，复用有效 `tools` 与 `tool_choice: 'none'` 实现 100% KV Prefix 缓存一致）与 `toolsMode: 'disabled'`（省略工具并确定性折叠历史工具调用/回执为纯文本，省 Token 且防 Anthropic/OpenAI 400），在 `commitMutex` 外执行 `onComplete` 后经 `SidebandCommit` 受控写回与 `stagedBackfills` 排空，并衍生零污染 `probe()`；跨对话协作收敛为五正交工具（`conversation_spawn`、`conversation_observe`、`conversation_ask`、`conversation_send`、`conversation_cancel`），投递内容封装为成对 `synthetic: true` 合成工具交换，严禁冒充 `role: "user"`，支持无环等待图与同树附件引用交接。
4. **闭合单元选择性压缩与零 LLM 原文召回（Layer 4）**：按不可分割的闭合 `ContextUnit`（`u_1..u_N`）寻址，以 `sideband` 驱动 `CompactionPlanSchema` 选择性保留/折叠跨度，经后台 0.75 与阻塞 0.95 双水位单飞协同、4-part CAS 提交与无锁尾部拼接维持预算安全；支持 `timeline.rewind` 分支视图继承及 `recall_context` 按单元范围精确回读原文。
5. **持久化非破坏性 HITL `InteractionChannel`（Layer 5）**：`session.interactions` 将 `ask_user`（零槽位 `SuspendWait` 挂起）与 `tool_approval`（等待期间立即释放 `ConcurrentPool` 槽位）持久化落盘，支持非破坏性拉取、`subscribe(replayPending)` 推送、幂等/409 冲突结算、必填有界 `expiresAt` 默认降级（`ask_user` 返回超时提示，`tool_approval` 安全默认拒绝）以及 `SIGKILL` 进程重启后的显式 `recover()` 续跑。
6. **单逻辑 Provider 多协议模型路由、步内自动退避重试、原生可选代理、多模态视觉块、统一内存 `SkillLoader`、100% 自包含存储与完整只读轨迹闭环**：宿主通过 Provider 目录声明默认 `chat-completions`、无状态 `openai-responses`（固定 `store: false`）或 `anthropic-messages`（四断点 `cache_control` 与源模型绑定签名隔离），并可在同一逻辑 Provider 的 `models[]` 中按模型覆写 `type`/`auth`/`baseUrl`/`endpoint`/`outputLimitField`（`resolveEffectiveProvider` 幂等物化、保持逻辑 `provider.id` 与单协议 `modelBindingHash` 零漂移），内置 `DefaultProtocol` 默认直连并原生支持可选代理配置（`none` / `env` / `custom`，零新增依赖、凭据脱敏）；`Profile.limits.modelRetry` 默认开启可重试模型错误步内等幅抖动退避重试（封闭 4 码、尊重 `Retry-After`、0ms 抢占睡眠、多尝试部分用量保真），三协议输出按码白名单净化的无散文 `Error.details`（含 `details.transport`）且默认零 `stderr` 写入；支持多模态 `image` 块（`> 8 KiB` 内容寻址 `.bin` 落盘与纯文本模型占位降级）；独立 `agentskills.io` 解析器与统一内存 **`SkillLoader`** 彻底消除 `<dataDir>/.skill-blobs/` 与 `<session>/skills.json`；三语言支持 100% 自包含声明式 `storage` 配置（`SESSION_SCHEMA_VERSION = 6`、结构化 `implementation_hash` v6、`Session.updateMetadata` 与跨进程活跃源只读 `forkSession(pointId)`）、可丢弃自愈派生索引与 `SecondaryMetaIndex`（TS v4 / Py & Rust v7）、全分支只读轨迹原语（`branches()`、`turns()`［含 15 码读时派生 `retryable`］、`messagesPage`、`messageSummaries`、`toolFacts`、`toolFactsByRefs`、零盘读 `artifactSource()`、`readArtifact()`）、非阻塞异步冷开/分叉与取消安全、容错 `listSessionSummaries()`、100% 无锁只读 `inspectSession(sessionId)`、**17 事件有界 `WatchStream`**（含 `usage`、`attempt_retry`、`tools_changed`、`skills_changed`）及宿主 `postEvent` 非人类事件收件箱投递。 [模型接入](docs/design/runtime/07-models.md#72-provider-目录网关配置与推理强度effort) · [上下文预算](docs/design/runtime/08-context-budget.md)

当前 SDK 仅提供进程内编程接口。HTTP/SSE 路由适配（各语言 `examples/http_server` 仅作参考示例）、身份认证、跨会话反馈闭环（Feedback）与内容发布流程不属于核心包已交付范围；目标架构与演进说明见 [架构设计](docs/design/README.md) 与 [待确认清单](docs/prd/deferred-decisions.md)。

## 文档分层与阅读入口

项目文档按职责分为三层，通过链接互相引用：

| 层级 | 位置 | 内容 |
|---|---|---|
| 根层 | `README.md`、[docs/](docs/README.md)、[openspec/](openspec/README.md) | 共同架构设计、内核参考手册、跨语言共同规格、发布流程与跨语言验收记录 |
| 语言包层 | [typescript/README.md](typescript/README.md)、[rust/README.md](rust/README.md)、[python/README.md](python/README.md) | 各语言公开 API、安装与构建命令、并发与资源管理、打包消费验证 |
| 源码模块层 | 各语言 `src/**/README.md` 与 `test(s)/README.md` | 模块职责边界、上下游关系、当前能力与逐文件说明 |

常用入口：

- **逐层使用与内核参考手册（推荐首选）**：阅读 [Solaris Agent Kernel Reference Manual（v0.15.0）](docs/manual/README.md)（按存储/锁与惰性索引、服务装配/热更新/`SkillLoader`/单逻辑多协议路由与代理、Layers 1–5、上下文自适应输出兜底、恢复/分叉、错误码与宿主范式逐层展开）。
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
