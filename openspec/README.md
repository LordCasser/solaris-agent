# OpenSpec：共同合同与原生实现

OpenSpec 分两层。根 `specs/` 规定三种语言都必须满足的功能、公开 HTTP 资源与字段、可观察执行语义；语言目录下的 `openspec/` 规定怎样在本语言实现这些合同。语言层通过链接引用根规格，不复制整套场景，也不能削弱共同约束。

| 层次 | 保存什么 | 不在此层决定什么 |
|---|---|---|
| 根 `openspec/` | 接纳、幂等、授权、停止、恢复、channel 行为及 HTTP/SSE 合同 | SDK 方法拼写、类/trait、异步原语、源码目录、依赖和内部日志编码 |
| [TypeScript](../typescript/openspec/README.md) | TypeScript/Node 的实现约束 | 另定义一套公开行为 |
| [Rust](../rust/openspec/README.md) | Rust 的所有权、并发、资源与 crate 边界 | 照译 TypeScript 模块或 Promise |
| [Python](../python/openspec/README.md) | Python 的配置、协程、生命周期与 package 边界 | 照译其他语言的类型和模块树 |

- 产品范围与优先级见 [PRD](../docs/prd/README.md)，共同架构理由见 [docs/design](../docs/design/README.md)，具体 API、目录和开发流程见各语言 docs。
- `SHALL`/`MUST` 约束各自层次；语言实现与根合同冲突时，以根行为为准并修正语言层，不能借本地规格改变外部语义。

整体版本与各共同 schema 的对应关系见[根 README](../README.md#版本与兼容性)。

- `0.x.x` 可明确声明破坏性更新，不要求后向兼容。
- 从 `1.0.0` 起必须考虑兼容性，同一大版本内默认兼容，常规破坏性更新延期到下一大版本边界。
- 共同 schema 在根 spec 标注独立版本，当前首次登记的基线如下。
- 版本号不代表新增 HTTP 字段、独立 JSON Schema 文件或跨语言数据卷格式。

## 规格入口

| 共同能力 / Schema 标识 | Schema 版本 | 合同 |
|---|---|---|
| [session-service](specs/session-service/spec.md) | `0.1.0` | 身份、接纳、查询、停止、持久恢复与用量 |
| [session-configuration](specs/session-configuration/spec.md) | `0.1.0` | 显式配置选项、skills 目录、输入冻结和输入树共享预算 |
| [generation-channel](specs/generation-channel/spec.md) | `0.1.0` | 单次无工具生成和完整输出 |
| [workflow-channel](specs/workflow-channel/spec.md) | `0.1.0` | 程序检查点、稳定调用、工具事实读取、end 候选与阶段采用 |
| [interactive-channel](specs/interactive-channel/spec.md) | `0.1.0` | 队列、turn、历史和正文事件 |
| [loop-channel](specs/loop-channel/spec.md) | `0.1.0` | 固定节拍、轮次隔离和整体停止 |
| [tool-conversations](specs/tool-conversations/spec.md) | `0.1.0` | 本机/MCP 工具、结构化事实、证据、冻结上下文和阻塞压缩 |
| [timeline-branches](specs/timeline-branches/spec.md) | `0.1.0` | 同文件分支、安全点、rewind、固定历史、授权与显式续行 |
| [model-catalog](specs/model-catalog/spec.md) | `0.1.0` | 精确 provider/model 身份、唯一 provider 目录、wire 映射与请求冻结 |
| [usage-statistics](specs/usage-statistics/spec.md) | `0.1.0` | 逐字段确认、token/cache 统计、覆盖率与只读 scope |
| [conversation-delegation](specs/conversation-delegation/spec.md) | `0.1.0` | 受监督父子并行、无采样等待、ask/send、局部取消及权限/代数边界 |
| [multilanguage-sdk](specs/multilanguage-sdk/spec.md) | — | 原生 SDK、接口一致性、版本治理与共同验收；不另定义数据 schema |

## Change 放在哪一层

共同功能或公开语义变化在根创建 change。

- proposal 写明需求及范围，specs 写可观察行为与失败场景，design 解释共同决策并链接各语言实现设计，tasks 逐语言列出实现和失败/恢复验证。
- 三种语言全部完成后才可归档，进展汇总到[实现矩阵](../docs/implementation-matrix.md)。

版本归入规则：

- 首次正式打包发布前的修改均归入 `0.1.0` 初始版本，不递增整体、包或 schema 版本，本地打包验证不是正式发布。
- 正式发布后，共同结构或语义变化同时评估 schema 升版及发布映射；仅内部实现修复且合同不变时，schema 保持原版本。
- 从整体 `1.0.0` 起，兼容性评估还须覆盖已有公开 API、数据读写及恢复路径，不得通过仅改变 schema 编号绕过整体版本承诺。具体规则以 [multilanguage-sdk](specs/multilanguage-sdk/spec.md) 为准。

语言层 change：

- 只改变一种语言的内部结构、类型或依赖，而不改变共同合同的 change，放该语言的 `openspec/changes/`。
- 只需验证该实现仍满足根合同；不要求其他语言复制同一重构。
- 如果涉及公开字段、恢复或停止语义，先提升为根 change。
- 多语言 change 使用同一 change 标识关联语言设计，不建立另一套行为规格或重复验收账本。

- 文档整理不代表实现或验收完成。
- `tasks.md` 不能因 artifact 齐备或格式通过而勾选；CLI 的 artifact complete 不检查业务或跨 change 依赖。
- 尚未进入交付范围的目标架构只保留在 docs，不先发布成当前 spec。

- 已完成 [add-supervised-delegation](changes/archive/2026-10-27-add-supervised-delegation/proposal.md)：三语言共享父子执行、create/observe/cancel、ask/send、权限与代数边界、显式恢复及实际包消费已验收归档；等待阶段不新增模型采样。
- 已完成 [integrate-delegation-usage](changes/archive/2026-10-27-integrate-delegation-usage/proposal.md)：main 合并双方已交付能力，统一 ask、输入与根调查监督树统计，三语言 67 项共同对照及实际包消费通过。
- 已完成 [harden-conversation-delegation](changes/archive/2026-10-27-harden-conversation-delegation/proposal.md)：三语言统一来源授权、冻结 ask、IDLE 收尾与取消恢复，69 组共同对照和实际包消费通过。

## SDK 更新实施顺序（2026-10-29）

以下为已明确的 SDK_REQUIREMENTS 及本轮设计更新。

- 公共变化均在根维护；先完成一项的三语言实现、对抗验收和实际分发消费，再推进下一项。
- 文档完成不代表实现完成，未交付能力不登记到上面的 schema 映射。

| 顺序 | Change | 当前状态 |
|---|---|---|
| 1 | [simplify-conversation-tool-authority](changes/archive/2026-10-29-simplify-conversation-tool-authority/proposal.md) | 已验收归档：72 组共同对照及三语言分发消费 |
| 2 | [add-structured-service-errors](changes/archive/2026-10-29-add-structured-service-errors/proposal.md) | 已验收归档：结构化详情、72 组共同对照及分发消费 |
| 3 | [enforce-storage-ownership](changes/archive/2026-10-29-enforce-storage-ownership/proposal.md) | 已验收归档：跨进程独占、7 项共同进程验收及分发消费 |
| 4 | [add-session-rebind](changes/archive/2026-10-29-add-session-rebind/proposal.md) | 已验收归档：按 channel 绑定、显式 rebind、89 组共同对照及分发消费 |
| 5 | [expose-session-activity](changes/archive/2026-10-29-expose-session-activity/proposal.md) | 已验收归档：活动/工具 SSE、97 组共同对照及分发消费 |
| 6 | [stream-reasoning-content](changes/archive/2026-10-29-stream-reasoning-content/proposal.md) | 已验收归档：typed reasoning/响应持久化、107 组共同对照及分发消费 |
| 7 | [expose-context-budget](changes/archive/2026-10-29-expose-context-budget/proposal.md) | 已验收归档：冻结请求预算、累计 116 组共同对照及分发消费 |
| 8 | [manage-session-metadata-and-deletion](changes/archive/2026-10-29-manage-session-metadata-and-deletion/proposal.md) | 已验收归档：元数据、静止删除、127 组共同对照及分发消费 |

- 首项包含已确认的权限/交互模型；其余 change 的实际依赖和退出条件在各 proposal/tasks 中记录。
- 会话打开和进度等既有能力先明确合同与接入，不以新入口重复保存状态。

本轮新增 [extend-conversation-wait](changes/archive/2026-10-29-extend-conversation-wait/proposal.md)：扩展同树 conversation 互等，串行检查显式等待与隐式父子收尾环；三语言已验收归档，新增 9 情景及 30 项相关共同回归、实际分发消费通过。

## 补充审查修复（2026-10-30）

- 当前已确认8项缺陷的逐项闭环、正常反例断言和本轮文档复核范围见[矩阵顶部](../docs/implementation-matrix.md)。
- 归档tasks记录当时验收；后续发现的专项断言缺口以补充测试及当前状态更正，不重写当时结果。

- [repair-sdk-read-lifecycle](changes/archive/2026-10-30-repair-sdk-read-lifecycle/proposal.md) 已修复 R01/R03/R04/R05/R06，三语言原生、分发消费和62项相关共同对照通过。
- R02 的 [deduplicate-model-response-storage](changes/archive/2026-10-30-deduplicate-model-response-storage/proposal.md) 已完成响应存储消重、三语言原生及实际包消费，最终143项共同对照通过；审查反例与当前闭环状态见[补充审查记录](../docs/reviews/sdk-updates/README.md)。

修复后[第二轮追审](../docs/reviews/sdk-repair-followup/README.md)确认的2项P1也已独立验收归档：

- [bind-recovery-snapshot-identity](changes/archive/2026-10-30-bind-recovery-snapshot-identity/proposal.md)固定恢复扫描原对象身份。
- [persist-tool-arguments-once](changes/archive/2026-10-30-persist-tool-arguments-once/proposal.md)消去工具参数重复持久化并固定parsed快照。
- 三语言原生、实际分发消费和最终152项共同对照通过；旧归档和审查保留当时证据，不把新反例追认为此前已经覆盖。

## 历史基线

- 已完成：[use-provider-model-identity](changes/archive/2026-10-27-use-provider-model-identity/proposal.md) 与 [add-token-cache-statistics](changes/archive/2026-10-27-add-token-cache-statistics/proposal.md)。后者依赖前者；三语言按身份→统计顺序实现，通过原生回归、65 项共同对照、对抗审查与实际包消费后归档。
- 两项根能力及三语言各两项原生 change 均已合入当前规格，当时登记九项共同 schema；与 delegation 合并后，当前表合计十项。

已完成 [add-timeline-branch-rewind](changes/archive/2026-10-27-add-timeline-branch-rewind/proposal.md)：三语言实现、交叉审查、共同 HTTP/SSE、恢复及实际包消费通过后归档；根合同与三个原生实现规格均已合并。

- 独立架构债务 [D-J01：optimize-journal-candidate-validation](changes/archive/2026-10-27-optimize-journal-candidate-validation/proposal.md) 已完成三语言测量、必要优化、对抗审查和共同验收后归档。候选、热校验与冷重建的成本分别记录，不把局部消息索引等同于整个提交。
- [D-J02](../python/openspec/changes/archive/2026-10-27-preserve-frozen-node-versions/proposal.md) 已修复 Python 旧节点版本重绑和 Rust 同类资源重采样。
- [D-J03](../rust/openspec/changes/archive/2026-10-27-freeze-adopted-compaction-records/proposal.md) 与 [D-J04](../python/openspec/changes/archive/2026-10-27-freeze-head-local-source-lookups/proposal.md) 随后分别修复摘要采用和来源身份：两语言各有原生 change，TypeScript 已有约束经独立核对通过，四份 change 均已验收归档。
- 当前 SDK 更新的活动 change 见下表；模型身份与用量统计的交付证据见实现矩阵。

| 顺序 | Change | 状态 |
|---|---|---|
| P0 / MVP-0 | [build-durable-generation](changes/archive/2026-10-23-build-durable-generation/proposal.md) | 已验收并归档，规格已合并 |
| P1 / MVP-1 | [add-tool-workflows](changes/archive/2026-10-23-add-tool-workflows/proposal.md) | 已验收并归档，规格已合并 |
| P2 / MVP-2 | [add-interactive-channel](changes/archive/2026-10-23-add-interactive-channel/proposal.md) | 已验收并归档，规格已合并 |
| P2 / 独立特性 | [add-loop-channel](changes/archive/2026-10-24-add-loop-channel/proposal.md) | 已验收并归档，规格已合并 |
| P2 / 核心机制 | [add-blocking-compaction](changes/archive/2026-10-26-add-blocking-compaction/proposal.md) | 已验收并归档，规格已合并；不含手动和提前压缩 |
| SDK / 多语言 | [add-multilanguage-sdks](changes/archive/2026-10-26-add-multilanguage-sdks/proposal.md) | 三种语言已实现并回归；共享规格与验收规则已合并 |
| P1 / 应用接入 | [add-committed-tool-facts](changes/archive/2026-10-26-add-committed-tool-facts/proposal.md) | 三语言工具事实与有界只读已验收归档，规格已合并 |
| P1 / 应用接入 | [add-workflow-end-tool](changes/archive/2026-10-26-add-workflow-end-tool/proposal.md) | 三语言必备 end、提示、候选与恢复已验收归档，规格已合并 |
| P1 / 完成协议 | [correct-missing-workflow-end](changes/archive/2026-10-27-correct-missing-workflow-end/proposal.md) | 三语言在原预算内纠正遗漏 end，恢复与停止对抗验证通过，已归档合并 |
| P2 / 历史分支 | [add-timeline-branch-rewind](changes/archive/2026-10-27-add-timeline-branch-rewind/proposal.md) | 三语言分支、rewind、显式续行和上下文索引已验收归档；D-J01 单独保留 |
| SDK / 独立债务 | [optimize-journal-candidate-validation](changes/archive/2026-10-27-optimize-journal-candidate-validation/proposal.md) | 三语言候选与校验优化、完整 oracle、共同恢复和实际包消费已验收归档 |
| SDK / 模型身份 | [use-provider-model-identity](changes/archive/2026-10-27-use-provider-model-identity/proposal.md) | 三语言唯一 provider/model、wire 映射和冻结身份已验收归档 |
| SDK / 用量统计 | [add-token-cache-statistics](changes/archive/2026-10-27-add-token-cache-statistics/proposal.md) | 三语言 token/cache、覆盖率、session usage 与故障边界已验收归档 |
| SDK / 独立债务 | [preserve-frozen-node-versions](../python/openspec/changes/archive/2026-10-27-preserve-frozen-node-versions/proposal.md) | Python/Rust 旧节点冻结身份已修复，三语言核对及对抗验证通过，两个原生 change 已归档 |
| SDK / 独立债务 | [freeze-adopted-compaction-records](../rust/openspec/changes/archive/2026-10-27-freeze-adopted-compaction-records/proposal.md) | Python/Rust 两阶段采用与摘要身份冻结已实现，三语言验证通过，两个原生 change 已归档 |
| SDK / 独立债务 | [freeze-head-local-source-lookups](../python/openspec/changes/archive/2026-10-27-freeze-head-local-source-lookups/proposal.md) | Python/Rust 来源身份与版本内查找已实现，三语言验证通过，两个原生 change 已归档 |

- `changes/archive/` 保留当时的提案、实现设计和验收证据，其中早期内容使用 TypeScript API。它们是历史记录，不是现在的语言实现模板；本次不改写验收结论。
- 当前规范以 `specs/` 和各语言 `openspec/specs/` 为准。
- 跨语言补齐和后续修复见实现矩阵，不能把早期 TypeScript 勾选外推到其他语言。
- [可独立消费的核心 SDK](changes/archive/2026-10-26-prepare-consumable-core-sdk/proposal.md) 已完成三语言验收并归档，公共包边界已合入当前规格。
- 语言层五项独立架构债务已完成评估、必要实现及验收后归档，范围与限制见[实现矩阵](../docs/implementation-matrix.md#五项架构债务处理2026-10-26)及各语言 OpenSpec 入口。

## 校验

根目录和三个语言目录分别运行：

```sh
openspec list --specs
openspec validate --all --strict --no-interactive
```

每层独立使用 `spec-driven` schema；语言层不导入一份复制的根规格。校验只检查文档结构，运行时验证仍由各语言开发指南规定。
