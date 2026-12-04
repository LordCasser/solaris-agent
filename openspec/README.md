# OpenSpec：跨语言共同规格与原生实现约束

OpenSpec 分为两层：根目录 `openspec/specs/` 定义 TypeScript、Rust、Python 三套 SDK 共同遵守的功能合同、数据结构与可观察执行语义；各语言目录下的 `openspec/specs/native-runtime/spec.md` 定义该语言的公开 API 形态、并发与资源管理约束。语言层通过链接引用根规格，不复制共同场景，也不得削弱根规格的约束。

| 层级 | 定义内容 | 不在此层决定的内容 |
|---|---|---|
| 根 `openspec/` | 会话生命周期、统一 `Conversation` 树、声明式 `Profile`、11 相位 `ReActLoop`、五车道工具调度、正交 `Directive`、非侵入 `sideband`、闭合单元选择性压缩、持久化 HITL 通道、分支与用量统计 | 各语言函数命名风格、类或 trait 结构、异步原语、源码目录组织、内部 JSONL 物理编码 |
| [typescript/openspec/](../typescript/openspec/README.md) | TypeScript / Node.js (>= 24) 的导出边界、Promise 与 AbortSignal 生命周期、SQLite 卷锁与缓冲约束 | 独立于根合同的公开业务语义 |
| [rust/openspec/](../rust/openspec/README.md) | Rust 的所有权、Tokio 任务生命周期、同步提交守卫与 crate 导出边界 | 照搬其他语言的类层次或回调包装 |
| [python/openspec/](../python/openspec/README.md) | Python 的 `asyncio` 生命周期、跨平台存储与包导出边界 | 照搬其他语言的类型或内部模块树 |

## 当前共同规格与 Schema 版本（v0.20.0）

除治理规格 `multilanguage-sdk` 外，其余 12 份根规格各自声明独立的共同 Schema 标识与版本，并由 [scripts/check-release.py](../scripts/check-release.py) 与 [根 README](../README.md#版本与兼容性) 自动核对一致性：

| 共同规格 / Schema 标识 | 当前 Schema 版本 | 核心约束范围 |
|---|---|---|
| [conversation-runtime](specs/conversation-runtime/spec.md) | `0.12.0` | 统一 `Session`/`ConversationRegistry`、四动词生命周期（`close`/`cancel`/`terminate`/`deleteSession`）、`maxOpenChildren`/`409 max-open-children`、Schema v7 原生 `role: "event"` 与 `stagedEvents`、`<= 512 KiB` 分批 `subtree-close:<targetId>`、宿主 `configure()` 结构化回执与零轮询 `whenIdle()` |
| [async-execution-engine](specs/async-execution-engine/spec.md) | `0.8.0` | 11 相位 `ReActLoop`、`BoundaryCommit` 单一漏斗、五车道 `ToolScheduler`、`CompletionGate` Step ②（O(本轮委派) 索引查询）、宿主 `postToInbox()`、`resume(id?)` 前台缺省 + 单锁原子 `resumeAll()`、`idle` 严格持久化 FIFO 与统一 5 动词 `ConversationHandle` |
| [sideband-and-collaboration](specs/sideband-and-collaboration/spec.md) | `0.6.0` | 非侵入 `sideband`（KV Prefix 一致、先提交 `attempt` 后锁外 `onComplete`）、`SidebandCommit.recordEvent`（9 类持久化事件白名单）与 `stagedEvents`、只读 `probe` 及按 `cid` 纳入 `whenIdle()` |
| [context-compaction](specs/context-compaction/spec.md) | `0.4.0` | 闭合 `ContextUnit`（含原子 `"event"`）、OpenAI `strict: true` `COMPACTION_PLAN_SCHEMA`、最长可容纳前缀拟合 `[u_1..u_k]`、严格 O(1) 单调确认输入校准（策略归位 L4 `runtime/context/selection`）、省略 `Profile.context.compaction` 禁用自动压缩与独立压缩预算/强度 |
| [human-interaction](specs/human-interaction/spec.md) | `0.1.0` | 持久化非破坏性 `InteractionChannel`、`ask_user` 零槽位挂起与委派链传递 `SIGTTIN` 冻表、`tool_approval` 释放槽位审批与有界超时默认降级 |
| [session-service](specs/session-service/spec.md) | `0.17.0` | 会话生命周期、`SESSION_SCHEMA_VERSION=7` 与按位稳定 `implementationHash` v7、派生索引（TS v7 / Py & Rust v9）、O(1) 缓存冻结 `server.modelDefaults()`（`fallbackEffort`）、不可变/深拷贝只读目录、私有存储封装、18 事件有界 `watch`、无锁 `inspectSession` 与显式 `recover` |
| [session-configuration](specs/session-configuration/spec.md) | `0.10.0` | 声明式 `Profile`（含 `maxOpenChildren`）、统一内存 `SkillLoader`、`Profile.knowledge`、开放式 `bindingFallback`（`'fallback'` / `'strict'` / 自定义同步回调）与活跃分支收窄 `updateSurface(patch)` |
| [tool-conversations](specs/tool-conversations/spec.md) | `0.16.0` | 本机与 MCP 工具、`RESERVED_TOOL_NAMES`（含 `conversation_terminate` 与 `conversation_*` 历史保留）、历史参数完整保真、10% 上下文占比自适应工具输出兜底、`delegation:<callRef>` 产物交接与 `read_artifact`/`recall_context`/`load_skill` |
| [timeline-branches](specs/timeline-branches/spec.md) | `0.7.0` | 安全截点（含 `stagedEvents`/活跃委派/`subtree-close:*`）、三语言统一 `rewind` `409 implementation-incompatible` 门禁、分支拓扑 `branches()`、冻结分支黑盒等价查询与 CompactionView 分支继承 |
| [model-catalog](specs/model-catalog/spec.md) | `0.12.0` | `providerId/modelId` 精确身份、单逻辑 Provider 多协议模型覆写、三内置协议解耦式 L2 流式解码与封闭 16 枚举 `invalid-stream`、L2 `llm/projection` 原生 `role: "event"` 投影、L2 `llm/estimate` 协议感知输入估算（活图统一先剥离）与 `DefaultProtocol` 原生可选代理 |
| [usage-statistics](specs/usage-statistics/spec.md) | `0.4.0` | 全三语言齐平逐字段确认五维 token 与 7 字段 `cache`、`scope`/`purpose` 过滤、`incompleteAttempts`、`503 usage-overflow` 与真 Unicode 标量码点排序 |
| [conversation-delegation](specs/conversation-delegation/spec.md) | `0.12.0` | 八正交内置跨对话工具（`conversation_spawn`/`configure`/`cancel`/`terminate`/`observe`/`ask`/`delegate`/`send`）、分离监督树（`maxOpenChildren`）与委派等待（`delegation:<callRef>`、`1 delegation = 1 dedicated Turn`、`activeDelegation` 无环等待图）及两阶段 `resolveSpawn` |
| [multilanguage-sdk](specs/multilanguage-sdk/spec.md) | 治理合同 | 三语言原生实现边界、公开包消费要求、SemVer 与共同 Schema 升版规则、跨语言验收门禁 |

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

`openspec/changes/archive/` 按时间顺序保存设计提案与验收记录，涵盖以下五个阶段。

1. **核心能力建立（2026-10-23 至 2026-10-27）**：完成持久 `generation`、工具 `workflow`、`interactive` 对话、固定间隔 `loop`、阻塞压缩、必备 `end` 工具与漏调纠正、已提交工具事实、同文件 `timeline` 分支与 `rewind`、`providerId/modelId` 身份、token/缓存用量统计、受监督父子对话委派，以及首次多语言 SDK 扩展与候选校验优化。
2. **SDK 完备化与边界加固（2026-10-29 至 2026-10-30）**：完成会话配置与共享预算、结构化错误、数据卷进程独占锁、显式 `rebind`、活动与工具事件观察、`reasoning` 内容通道、冻结请求上下文预算、会话元数据与静止删除、同树对话依赖等待，以及读取生命周期、模型响应存储消重、恢复快照身份与工具大参数单次持久化修复。
3. **三语言原生 SDK 从头重写与契约闭环（2026-11-02 至 2026-11-16）**：通过 [rewrite-native-sdks](changes/archive/2026-11-10-rewrite-native-sdks/proposal.md)（F1–F12 及 S0–S7 阶段）与 [close-contract-gaps](changes/archive/2026-11-11-close-contract-gaps/proposal.md)，在三种语言按各自原生架构完整实现全部共同规格，补齐 `steer`、普通工具批次并发、同阶段并行调查、全动作面三态授权及冷开按需物化（hydrate）优化，冻结发布 `0.1.0`。
4. **0.2.0 增量演进（2026-11-18 至 2026-11-19）**：完成 [unique-direct-request-key](changes/archive/2026-11-18-unique-direct-request-key/proposal.md)（workflow 同一次 `advance` 内直接请求同 key 在途唯一）与 [workflow-deadline-declaration](changes/archive/2026-11-19-workflow-deadline-declaration/proposal.md)（workflow 通道期限声明与配置面上限接入），发布 `0.2.0`。
5. **0.3.0 按需能力与核心交互（2026-11-22）**：归档上表七项共同变更。工具结果支持分页和同树交接，模型可召回压缩证据、发现工具并加载技能，interactive 支持空闲手动压缩与同轮原位打断。
6. **0.4.0 统一 Conversation 运行时与 Layers 1–5 归档（2026-11-29）**：合并归档 [Layer 1](changes/archive/2026-11-28-layer-1-conversation-core/proposal.md)、[Layer 2](changes/archive/2026-11-28-layer-2-scheduler-and-directives/proposal.md)、[Layer 3](changes/archive/2026-11-28-layer-3-sideband-and-collaboration/proposal.md)、[Layer 4](changes/archive/2026-11-28-layer-4-selective-unit-compaction/proposal.md) 与 [Layer 5](changes/archive/2026-11-28-layer-5-hitl-interaction-channel/proposal.md)，退役旧四通道独立规格并清理三个旧实验提案目录，TypeScript、Python、Rust 三套原生 SDK 全部通过多轮独立 Carbon 审查 `PASS / GO`。
7. **0.5.0 多协议原生适配、多模态图片、统一有界 WatchStream 与宿主事件投递（2026-11-30）**：归档 [v0-5-0-multimodal-protocols-and-watch](changes/archive/2026-11-30-v0-5-0-multimodal-protocols-and-watch/proposal.md)，交付内置无状态 `openai-responses` 与 `anthropic-messages` 线协议、源模型绑定推理签名隔离、受检 `image` 多模态块与 `.bin` 内容寻址附件、12 事件有界 `WatchStream`（`503 slow-observer`）、只读 `Conversation.metadata`、宿主 `postEvent` 合成收件箱事件投递、实时 `context`/`contextBudget`、聚焦压缩抢占以及 `VolumeLock` `CLOEXEC` 排空加固。

详细的逐阶段测试计数、独立审查结论与验证范围见 [跨语言实施与验收矩阵](../docs/implementation-matrix.md)。

## 规格校验命令

在仓库根目录及三个语言目录下分别运行 OpenSpec 严格校验：

```sh
for directory in . typescript python rust; do
  (cd "$directory" && openspec validate --all --strict --no-interactive)
done
```
