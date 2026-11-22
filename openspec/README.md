# OpenSpec：跨语言共同规格与原生实现约束

OpenSpec 分为两层：根目录 `openspec/specs/` 定义 TypeScript、Rust、Python 三套 SDK 共同遵守的功能合同、数据结构与可观察执行语义；各语言目录下的 `openspec/specs/native-runtime/spec.md` 定义该语言的公开 API 形态、并发与资源管理约束。语言层通过链接引用根规格，不复制共同场景，也不得削弱根规格的约束。

| 层级 | 定义内容 | 不在此层决定的内容 |
|---|---|---|
| 根 `openspec/` | 会话生命周期、幂等接纳、三态授权、停止与恢复、四类 channel 语义、工具与委派、分支与压缩、模型目录与用量统计 | 各语言函数命名风格、类或 trait 结构、异步原语、源码目录组织、内部 JSONL 物理编码 |
| [typescript/openspec/](../typescript/openspec/README.md) | TypeScript / Node.js (>= 24) 的导出边界、Promise 与 AbortSignal 生命周期、SQLite 卷锁与缓冲约束 | 独立于根合同的公开业务语义 |
| [rust/openspec/](../rust/openspec/README.md) | Rust 的所有权、Tokio 任务生命周期、同步提交守卫与 crate 导出边界 | 照搬其他语言的类层次或回调包装 |
| [python/openspec/](../python/openspec/README.md) | Python 的 `asyncio` 生命周期、线程卸载存储、上下文管理器与包导出边界 | 照搬其他语言的类型或内部模块树 |

## 当前共同规格与 Schema 版本（v0.2.1）

除治理规格 `multilanguage-sdk` 外，其余 11 份根规格各自声明独立的共同 Schema 标识与版本，并由 [scripts/check-release.py](../scripts/check-release.py) 与 [根 README](../README.md#版本与兼容性) 自动核对一致性：

| 共同规格 / Schema 标识 | 当前 Schema 版本 | 核心约束范围 |
|---|---|---|
| [session-service](specs/session-service/spec.md) | `0.2.0` | 会话创建与打开、可信提交者、按 `requestId` 持久幂等接纳、三态授权、停止优先、显式 `recover`、元数据与静止删除、只读 `watch` 观察流 |
| [session-configuration](specs/session-configuration/spec.md) | `0.2.0` | 有限配置选项暴露与更新、`skills` 目录扫描与冻结、输入树共享执行预算；`0.2.0` 起包含声明期限的 workflow `limits.timeoutMs` |
| [generation-channel](specs/generation-channel/spec.md) | `0.1.0` | 单会话单输入、无工具单次生成、输出结构校验与结果交付 |
| [workflow-channel](specs/workflow-channel/spec.md) | `0.2.0` | `initial`/`advance` 阶段检查点、稳定调用 key、必备 `end` 工具与漏调纠正、已提交工具事实读取；`0.2.0` 起包含直接请求同 key 在途唯一与通道级 `timeoutMs` |
| [interactive-channel](specs/interactive-channel/spec.md) | `0.2.0` | 多轮主对话、忙碌时排队、同轮补充、打断发送、最终助手回复与正文观察 |
| [loop-channel](specs/loop-channel/spec.md) | `0.1.0` | 首次输入触发长期固定间隔调度、轮次不重叠、错过时间点不补跑、各轮独立上下文、停止单轮或停止整个调度 |
| [tool-conversations](specs/tool-conversations/spec.md) | `0.2.0` | 本机与 MCP 工具定义、提交者断言、附件持久化、有界模型投影、回执配对、并发与压缩 |
| [timeline-branches](specs/timeline-branches/spec.md) | `0.1.0` | 同文件多分支时间线、安全截点（safe points）、空闲 `rewind`、固定分支历史与游标分页、workflow 显式续行与分支级控制 |
| [model-catalog](specs/model-catalog/spec.md) | `0.2.0` | `providerId/modelId` 精确身份、wire 模型名映射、请求冻结、Chat 网关声明与恢复绑定。网关增量待下一版本发包 |
| [usage-statistics](specs/usage-statistics/spec.md) | `0.1.0` | 逐字段确认的 token 与缓存用量、累计覆盖更新、未知值不补零、按会话/输入/对话/轮次的多范围只读聚合 |
| [conversation-delegation](specs/conversation-delegation/spec.md) | `0.1.0` | 受监督的父子对话创建、`observe(wait=true)` 无采样依赖等待与死锁检测、`ask` 闭合快照问答、`send` 线索投递、局部取消与代数/并发上限 |
| [multilanguage-sdk](specs/multilanguage-sdk/spec.md) | 治理合同 | 三语言原生实现边界、公开包消费要求、SemVer 与共同 Schema 升版规则、跨语言验收门禁 |

## 变更管理（Changes）与分层规则

1. **共同变更在根目录立项**：凡涉及公开 API 语义、共同数据结构、错误码、持久恢复或跨语言可观察行为的变化，均在 `openspec/changes/` 下创建变更提案（包含 `proposal.md`、`design.md`、`specs/` delta 与 `tasks.md`）。必须在 TypeScript、Rust、Python 三套实现全部落地并通过对抗性测试与包消费验证后，才可归档并合入 `openspec/specs/`。
2. **语言内部变更在对应语言目录立项**：仅改变单一语言的内部模块拆分、并发锁粒度或 I/O 调度且不改变共同可观察行为时，在对应语言的 `openspec/changes/` 下维护。
3. **版本与 Schema 联动**：自 `0.1.0` 正式基线起，若根 change 改变了共同数据结构或公开可观察语义，需同步评估并递增受影响的共同 Schema 版本。

## 按需工具、技能与历史召回提案

以下六项未归档共同 change 覆盖按需工具、技能、历史召回以及双模型裁定的 E/F 波能力。每项的 `design.md` 定义所有者、请求与持久化边界，`tasks.md` 列出三语言实现及恢复验收。当前版本表仅统计已交付的合同。[机制对照与选择依据](../docs/comparisons/on-demand-tools-skills-and-recall.md) · [交付规划](../docs/prd/delivery-plan.md)

| 用户路径 | 提案与详细方案 | 验收入口 |
|---|---|---|
| 大结果沿同一引用续读，直到完整还原模型展示文本 | [附件分页提案](changes/make-artifact-references-readable/proposal.md) · [设计](changes/make-artifact-references-readable/design.md) | [三语言任务](changes/make-artifact-references-readable/tasks.md) |
| 摘要遗漏原回执时按问题查找、按引用精读，宿主可开启带来源的合成 | [历史召回提案](changes/recall-compacted-history/proposal.md) · [设计](changes/recall-compacted-history/design.md) | [三语言任务](changes/recall-compacted-history/tasks.md) |
| 搜索宿主开放的长尾工具，下一轮按真实 schema 调用 | [工具发现提案](changes/discover-deferred-tools/proposal.md) · [设计](changes/discover-deferred-tools/design.md) | [三语言任务](changes/discover-deferred-tools/tasks.md) |
| 短目录按 ID 加载，长目录先检索，技能正文来自同一会话快照 | [技能发现提案](changes/discover-and-load-skills/proposal.md) · [设计](changes/discover-and-load-skills/design.md) | [三语言任务](changes/discover-and-load-skills/tasks.md) |
| 同树子对话把大结果交给父轮续读 | [附件交接提案](changes/hand-off-artifacts-within-tree/proposal.md) · [设计](changes/hand-off-artifacts-within-tree/design.md) | [三语言任务](changes/hand-off-artifacts-within-tree/tasks.md) |
| 空闲时主动整理上下文 | [空闲手动压缩提案](changes/manual-idle-compaction/proposal.md) · [设计](changes/manual-idle-compaction/design.md) | [三语言任务](changes/manual-idle-compaction/tasks.md) |
| 在同一主轮纠正正在采样的回答，保留取证与子调查（G 波，待实施） | [同轮原位打断提案](changes/interrupt-in-turn/proposal.md) · [设计](changes/interrupt-in-turn/design.md) | [三语言任务](changes/interrupt-in-turn/tasks.md) |

附件分页可先独立交付。历史精读与问题检索共用同一条分支来源链，辅助合成在它们之后接入模型计量。工具和技能发现均可独立实施。四项共享一次冻结时，先装入必需内容和适用的系统声明、再对可选普通工具逐项试放；若基线过大，按一次 W-05 及严格预算准入处理。W-05 的 replacement 继承源请求的普通工具与技能披露模式，只因首次生效的召回范围增加必要读工具和说明，按最终实际 payload 验算。联合验收以一个真实 conversation 为入口：先按需发现并调用业务工具，压缩采用后找回该调用的回执，再按原引用读完长结果。整个过程中真实业务调用仅发生一次，已冻结的请求按各自版本还原；撤销任一必需原资源的读取权后，既有回执及它的衍生回答都不能成为继续交付该材料的旁路。在此基础上，同树附件交接（E 波）依赖附件分页并先补齐 `send` 的原生产者谱系，空闲手动压缩（F 波）排在历史召回（B 波）之后，使手动采用范围可被后续主轮 `recall` 检索与精读。

## 历史演进与归档记录

`openspec/changes/archive/` 按时间顺序保存了从初始原型到三语言原生重写的完整设计提案与验收记录，主要分为四个阶段：

1. **核心能力建立（2026-10-23 至 2026-10-27）**：完成持久 `generation`、工具 `workflow`、`interactive` 对话、固定间隔 `loop`、阻塞压缩、必备 `end` 工具与漏调纠正、已提交工具事实、同文件 `timeline` 分支与 `rewind`、`providerId/modelId` 身份、token/缓存用量统计、受监督父子对话委派，以及首次多语言 SDK 扩展与候选校验优化。
2. **SDK 完备化与边界加固（2026-10-29 至 2026-10-30）**：完成会话配置与共享预算、结构化错误、数据卷进程独占锁、显式 `rebind`、活动与工具事件观察、`reasoning` 内容通道、冻结请求上下文预算、会话元数据与静止删除、同树对话依赖等待，以及读取生命周期、模型响应存储消重、恢复快照身份与工具大参数单次持久化修复。
3. **三语言原生 SDK 从头重写与契约闭环（2026-11-02 至 2026-11-16）**：通过 [rewrite-native-sdks](changes/archive/2026-11-10-rewrite-native-sdks/proposal.md)（F1–F12 及 S0–S7 阶段）与 [close-contract-gaps](changes/archive/2026-11-11-close-contract-gaps/proposal.md)，在三种语言按各自原生架构完整实现全部共同规格，补齐 `steer`、普通工具批次并发、同阶段并行调查、全动作面三态授权及冷开按需物化（hydrate）优化，冻结发布 `0.1.0`。
4. **0.2.0 增量演进（2026-11-18 至 2026-11-19）**：完成 [unique-direct-request-key](changes/archive/2026-11-18-unique-direct-request-key/proposal.md)（workflow 同一次 `advance` 内直接请求同 key 在途唯一）与 [workflow-deadline-declaration](changes/archive/2026-11-19-workflow-deadline-declaration/proposal.md)（workflow 通道期限声明与配置面上限接入），发布 `0.2.0`。

详细的逐阶段测试计数、独立审查结论与验证范围见 [跨语言实施与验收矩阵](../docs/implementation-matrix.md)。

## 规格校验命令

在仓库根目录及三个语言目录下分别运行 OpenSpec 严格校验：

```sh
for directory in . typescript python rust; do
  (cd "$directory" && openspec validate --all --strict --no-interactive)
done
```
