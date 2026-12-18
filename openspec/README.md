# OpenSpec：跨语言共同规格与原生实现约束

OpenSpec 分为两层：根目录 `openspec/specs/` 定义 TypeScript、Rust、Python、Go 四套 SDK 共同遵守的功能合同、数据结构与可观察执行语义；各语言目录下的 `openspec/specs/native-runtime/spec.md` 定义该语言的公开 API 形态、并发与资源管理约束。语言层通过链接引用根规格，不复制共同场景，也不得削弱根规格的约束。

| 层级 | 定义内容 | 不在此层决定的内容 |
|---|---|---|
| 根 `openspec/` | 会话生命周期、统一 `Conversation` 树、声明式 `Profile`、11 相位 `ReActLoop`、五车道工具调度、正交 `Directive`、非侵入 `sideband`、闭合单元选择性压缩与纯本地 `recall_context`、持久化 HITL 通道、分支与用量统计 | 各语言函数命名风格、类或 trait 结构、异步原语、源码目录组织、内部 JSONL 物理编码 |
| [typescript/openspec/](../typescript/openspec/README.md) | TypeScript / Node.js (>= 24) 的导出边界、Promise 与 AbortSignal 生命周期、SQLite 卷锁与缓冲约束 | 独立于根合同的公开业务语义 |
| [rust/openspec/](../rust/openspec/README.md) | Rust 的所有权、Tokio 任务生命周期、同步提交守卫与 crate 导出边界 | 照搬其他语言的类层次或回调包装 |
| [python/openspec/](../python/openspec/README.md) | Python 的 `asyncio` 生命周期、跨平台存储与包导出边界 | 照搬其他语言的类型或内部模块树 |
| [go/openspec/](../go/openspec/README.md) | Go (>= 1.24.0, `/v2` SIV) 的根包不透明句柄边界、`go/internal/` 封装、`go/mcp/v2` 独立子模块与跨平台文件锁约束 | 照搬其他语言的类层次或泛型封装 |

## 当前共同规格与 Schema 版本（v2.0.0）

除治理规格 `multilanguage-sdk` 外，其余 12 份根规格各自声明独立的共同 Schema 标识与版本，当前在 **`2.0.0`** 基线下有 9 项升至 **`2.0.0`**、3 项维持 **`1.0.0`**，由 [scripts/check-release.py](../scripts/check-release.py) 与 [根 README（中文）](../README.zh-CN.md#版本与兼容性) 自动核对一致性：

| 共同规格 / Schema 标识 | 当前 Schema 版本 | 核心约束范围 |
|---|---|---|
| [conversation-runtime](specs/conversation-runtime/spec.md) | `2.0.0` | 统一 `Session`/`ConversationRegistry`、四动词生命周期（`close`/`cancel`/`terminate`/`deleteSession`）、`maxOpenChildren`/`409 max-open-children`、Schema v8 原生 `role: "event"` 与 `stagedEvents`、`<= 512 KiB` 分批 `subtree-close:<targetId>`、宿主 `configure()` 结构化回执与零轮询 `whenIdle()` |
| [async-execution-engine](specs/async-execution-engine/spec.md) | `2.0.0` | 11 相位 `ReActLoop`、`BoundaryCommit` 单一漏斗、五车道 `ToolScheduler`、`CompletionGate` Step ②、宿主 `postToInbox()`、`resume(id?)` + `resumeAll()`、`TurnRecord.partialOutput` 受限回放与 4 用途可覆盖 `modelErrorPolicy`（`turn`/`sideband`/`probe`/`compaction`） |
| [sideband-and-collaboration](specs/sideband-and-collaboration/spec.md) | `1.0.0` | 非侵入 `sideband`（KV Prefix 一致、先提交 `attempt` 后锁外 `onComplete`）、`SidebandCommit.recordEvent`（9 类持久化事件白名单）与 `stagedEvents`、只读 `probe` 及按 `cid` 纳入 `whenIdle()` |
| [context-compaction](specs/context-compaction/spec.md) | `2.0.0` | 闭合 `ContextUnit`、OpenAI `strict: true` `COMPACTION_PLAN_SCHEMA`、最长可容纳前缀拟合 `[u_1..u_k]`、严格 O(1) 单调确认输入校准、统一 Schema v8 `CompactionViewRecord`（叶级 `unitRanges` + 多代 `summaryRanges`）与全 XML 转义 `<compacted_context>` + 30% 净节省封顶投影期 `<unit_spine>` |
| [human-interaction](specs/human-interaction/spec.md) | `1.0.0` | 持久化非破坏性 `InteractionChannel`、`ask_user` 零槽位挂起与委派链传递 `SIGTTIN` 冻表、`tool_approval` 释放槽位审批与有界超时默认降级 |
| [session-service](specs/session-service/spec.md) | `2.0.0` | 会话生命周期、`SESSION_SCHEMA_VERSION=8` 与 `implementationHash` v8（`maxOpenChildren`）、侧车派生索引（TS `8` / Py, Rust, Go `10`）、`server.modelDefaults()`、`AgentServerOptions.{watch, modelErrorPolicy}`、19 事件过滤与因果屏障 `delta` 合并 `watch`、`TurnRecord.partialOutput`、`inspectSession` 与显式 `recover` |
| [session-configuration](specs/session-configuration/spec.md) | `2.0.0` | 声明式 `Profile`（含 `maxOpenChildren` 与 `context.recall.{ maxPageBytes?, spineMaxBytes? }`）、统一内存 `SkillLoader`、`Profile.knowledge`、开放式 `bindingFallback` 与活跃分支收窄 `updateSurface(patch)` |
| [tool-conversations](specs/tool-conversations/spec.md) | `2.0.0` | 本机与 MCP 工具、延迟工具渐进披露 `<deferred_tools>` 与 `search_tools` 发现/准入分离、历史参数完整保真、10% 上下文占比自适应工具输出兜底、`read_artifact`/`load_skill` 与纯本地零 LLM 终态三模式 `recall_context`（纯码点分词、64 位整数 BM25F、5 段 `rc1.` 水位游标、Range 4 级保底阀与统一 UTF-8 `MessageSlice`） |
| [timeline-branches](specs/timeline-branches/spec.md) | `2.0.0` | 安全截点、四语言统一 `rewind` `409 implementation-incompatible` 门禁、分支拓扑 `branches()`、冻结分支黑盒等价查询、CompactionView 分支继承与 5 段 `rc1.` 水位指纹游标防跨分支重放 |
| [model-catalog](specs/model-catalog/spec.md) | `2.0.0` | `providerId/modelId` 精确身份、单逻辑 Provider 多协议模型覆写、三内置协议解耦式 L2 流式解码（`openai-responses` 函数工具显式 `"strict": false`、SSE `provider_protocol_error` 识别与正交 `ModelError.raw`）、L2 `llm/projection`、L2 `llm/estimate` 与 `DefaultProtocol` 原生可选代理 |
| [usage-statistics](specs/usage-statistics/spec.md) | `2.0.0` | 四语言齐平逐字段确认五维 token 与 7 字段 `cache`、`scope`/`purpose`（4 封闭用途 `turn|sideband|probe|compaction`）过滤、`incompleteAttempts`、`503 usage-overflow` 与真 Unicode 标量码点排序 |
| [conversation-delegation](specs/conversation-delegation/spec.md) | `1.0.0` | 八正交内置跨对话工具（`conversation_spawn`/`configure`/`cancel`/`terminate`/`observe`/`ask`/`delegate`/`send`）、分离监督树（`maxOpenChildren`）与委派等待（`delegation:<callRef>`、`1 delegation = 1 dedicated Turn`、`activeDelegation` 无环等待图）及两阶段 `resolveSpawn` |
| [multilanguage-sdk](specs/multilanguage-sdk/spec.md) | 治理合同 | 四语言原生实现边界、公开包消费要求、原生三段式 SemVer（含 Go `/v2` SIV）与共同 Schema 升版规则、跨语言验收门禁 |

## 变更管理（Changes）与分层规则

1. **共同变更在根目录立项**：凡涉及公开 API 语义、共同数据结构、错误码、持久恢复或跨语言可观察行为的变化，均在 `openspec/changes/` 下创建变更提案（包含 `proposal.md`、`design.md`、`specs/` delta 与 `tasks.md`）。必须在 TypeScript、Rust、Python 三套实现全部落地并通过对抗性测试与包消费验证后，才可归档并合入 `openspec/specs/`。
2. **语言内部变更在对应语言目录立项**：仅改变单一语言的内部模块拆分、并发锁粒度或 I/O 调度且不改变共同可观察行为时，在对应语言的 `openspec/changes/` 下维护。
3. **版本与 Schema 联动**：自 `0.1.0` 正式基线起，若根 change 改变了共同数据结构或公开可观察语义，需同步评估并递增受影响的共同 Schema 版本。

## 0.3.0 按需能力与核心交互

以下七项共同 change 于 2026-11-22 归档。合并后的合同见上方规格表，各项设计与三语言恢复验收见归档记录。

| 用户路径 | 设计 | 三语言验收 |
|---|---|---|
| 大结果沿同一引用分页读完展示文本 | [附件分页](changes/archive/2026-11-22-make-artifact-references-readable/design.md) | [验收记录](changes/archive/2026-11-22-make-artifact-references-readable/tasks.md) |
| 摘要遗漏回执时按问题查找、按引用精读，可选带来源的合成 | [历史召回](changes/archive/2026-11-22-recall-compacted-history/design.md) | [验收记录](changes/archive/2026-11-22-recall-compacted-history/tasks.md) |
| 搜索宿主开放的长尾工具，下一轮按真实 schema 调用 | [工具发现](changes/archive/2026-11-22-discover-deferred-tools/design.md) | [验收记录](changes/archive/2026-11-22-discover-deferred-tools/tasks.md) |
| 短目录按 ID 加载，长目录先检索，正文来自会话快照 | [技能发现与加载](changes/archive/2026-11-22-discover-and-load-skills/design.md) | [验收记录](changes/archive/2026-11-22-discover-and-load-skills/tasks.md) |
| 同树子对话把大结果交给父轮续读 | [附件交接](changes/archive/2026-11-22-hand-off-artifacts-within-tree/design.md) | [验收记录](changes/archive/2026-11-22-hand-off-artifacts-within-tree/tasks.md) |
| 在 interactive 空闲时显式压缩上下文 | [手动压缩](changes/archive/2026-11-22-manual-idle-compaction/design.md) | [验收记录](changes/archive/2026-11-22-manual-idle-compaction/tasks.md) |
| 在同一主轮纠正正在采样的回答，保留取证与子调查 | [同轮原位打断](changes/archive/2026-11-22-interrupt-in-turn/design.md) | [验收记录](changes/archive/2026-11-22-interrupt-in-turn/tasks.md) |

同一对话可按需发现并调用工具，在压缩后召回该次回执，再沿原引用读完结果。附件分页和同树交接都复核原生产者的当前读权。空闲手动压缩采用的区间也能由后续主轮召回。各阶段的请求冻结、预算和恢复条件见上表设计与验收记录。

## 历史演进与归档记录

`openspec/changes/archive/` 按时间顺序保存设计提案与验收记录，涵盖以下演进阶段：

1. **核心能力建立（2026-10-23 至 2026-10-27）**：完成持久 `generation`、工具 `workflow`、`interactive` 对话、固定间隔 `loop`、阻塞压缩、必备 `end` 工具与漏调纠正、已提交工具事实、同文件 `timeline` 分支与 `rewind`、`providerId/modelId` 身份、token/缓存用量统计、受监督父子对话委派，以及首次多语言 SDK 扩展与候选校验优化。
2. **SDK 完备化与边界加固（2026-10-29 至 2026-10-30）**：完成会话配置与共享预算、结构化错误、数据卷进程独占锁、显式 `rebind`、活动与工具事件观察、`reasoning` 内容通道、冻结请求上下文预算、会话元数据与静止删除、同树对话依赖等待，以及读取生命周期、模型响应存储消重、恢复快照身份与工具大参数单次持久化修复。
3. **三语言原生 SDK 从头重写与契约收敛（2026-11-02 至 2026-11-16）**：通过 [rewrite-native-sdks](changes/archive/2026-11-10-rewrite-native-sdks/proposal.md)（F1–F12 及 S0–S7 阶段）与 [close-contract-gaps](changes/archive/2026-11-11-close-contract-gaps/proposal.md)，在三种语言按各自原生架构完整实现全部共同规格，冻结发布 `0.1.0`。
4. **0.2.0 – 0.5.0 统一 Conversation 底座演进（2026-11-18 至 2026-11-30）**：交付 `0.2.0` 与 `0.3.0` 七项按需能力后，于 `0.4.0` 合并归档 [Layer 1](changes/archive/2026-11-28-layer-1-conversation-core/proposal.md) 至 [Layer 5](changes/archive/2026-11-28-layer-5-hitl-interaction-channel/proposal.md) 彻底退役旧四通道；于 `0.5.0` 归档 [多协议、多模态与有界 WatchStream](changes/archive/2026-11-30-v0-5-0-multimodal-protocols-and-watch/proposal.md)。
5. **0.6.0 – 0.12.0 生产级运行时、声明式存储、动态 Surface、内存 SkillLoader 与只读轨迹查询（2026-11-30 至 2026-12-03）**：依次归档 `CompletionGate`/`TaskBoard`/`forkSession`（`0.6.0`）、声明式 `per-session-dir` 布局与双粒度排他锁（`0.7.0`）、动态 `HostSurface`/`toolPool`（`0.8.0`）、`agentskills.io` 解析器与结构化 `implementationHash`（`0.9.0`）、O(working_set) 惰性冷开与无锁 `inspectSession`（`0.10.0`）、统一内存 `SkillLoader` 与完整只读轨迹查询（`0.11.0`）、`openai-responses` 无损思考通道补丁（`0.11.1`）以及 16 事件 `WatchStream` 与 Rust 全 `Send` 保证（`0.12.0`）。
6. **0.13.0 – 0.18.0 协议解耦、中转兼容、1M 压缩恢复与模型全生命周期（2026-12-03 至 2026-12-04）**：依次归档步内模型退避重试 `modelRetry` 与 `DefaultProtocol` 原生代理（`0.13.0`）、单逻辑 Provider 多协议模型覆写（`0.14.0`）、历史工具入参完整保真与 10% 上下文自适应输出兜底（`0.15.0`）、解耦式 L2 流式线协议与封闭 16 枚举 `invalid-stream`（`0.16.0`）、三协议共享 `llm/projection` 与根对话存活不变量（`0.17.0`）以及子对话模型/`effort` 全生命周期、跨协议热切加固与 1M 压缩恢复机制（`0.18.0`）。
7. **0.19.0 – 1.0.0 Schema v7 收口、Pre-1.0 API 冻结与 1.0.0 稳定主版本发布（2026-12-05）**：于 [0.19.0](changes/archive/2026-12-05-v0-19-0-schema-v7-native-events-and-delegated-turns/proposal.md) 落地 `SESSION_SCHEMA_VERSION = 7` 原生 `role: "event"`、解耦委派专属轮（`conversation_delegate`）、`server.modelDefaults()` 与开放式 `bindingFallback`；于 [0.20.0](changes/archive/2026-12-05-v0-20-0-pre-1-0-api-freeze-and-structural-refactor/proposal.md) 完成 Pre-1.0 五项公开 API 冻结（零遗留别名）、跨语言边界收口与 6 层严格无环重构；随后将整体版本、三语言包与全部 12 项共同 Schema 同步晋升至 **`1.0.0`** 正式稳定承诺基线。
8. **1.1.0 – 2.0.0 原生 Go SDK、1.x 生产能力演进与 `2.0.0` 纯本地召回 / Schema v8 架构升级（2026-12-07 至 2026-12-19）**：依次交付原生 Go SDK 与上游错误诊断透传（[1.1.0](changes/archive/2026-12-07-v1-1-0-upstream-error-diagnostics-and-overflow-parity/proposal.md)）、Apache-2.0 公开生态发布（`1.1.1`）、WatchStream 过滤与无损 `delta` 合并（[1.2.0](changes/archive/2026-12-09-v1-2-0-watch-stream-decoupling-and-configuration/proposal.md)）、延迟工具发现与准入分离（[1.3.0](changes/archive/2026-12-12-separate-discovery-and-admission/proposal.md)）、统一模型错误处理与 Responses `strict: false`（[1.4.0](changes/archive/2026-12-15-v1-4-0-unified-model-error-handling/proposal.md)）、已取消流式轮次受限部分输出持久化回放（[1.5.0](changes/archive/2026-12-17-clarify-cancelled-turn-partial-output-replay/proposal.md)），并于 [2.0.0](changes/archive/2026-12-19-optimize-recall-context-and-pagination/proposal.md) 完成 `SESSION_SCHEMA_VERSION = 8`、`implementationHash` v8、Go `/v2` SIV、投影期 `<unit_spine>` 与纯本地零 LLM 三模式确定性 `recall_context` 重构（9 项共同 Schema 升至 `2.0.0`）。

详细的逐阶段测试计数、独立审查结论与验证范围见 [跨语言实施与验收矩阵](../docs/implementation-matrix.md)。

## 规格校验命令

在仓库根目录及四个语言目录下分别运行 OpenSpec 严格校验：

```sh
for directory in . typescript python rust go; do
  (cd "$directory" && openspec validate --all --strict --no-interactive)
done
```
