# 交付记录与未交付项

三个 MVP 是当时的实施顺序，不是现在的产品边界。MVP-0、MVP-1、MVP-2 以及后来单独立项的 loop、阻塞压缩、委派、rewind、用量、steer、有界工具并行和同阶段多 key 调查，都已经有三种语言的验收记录。当前行为以 [PRD 入口](README.md) 和 [实施矩阵](../implementation-matrix.md) 为准。

下面的优先级只说明当初为什么按这个顺序做，以及还没做的东西有没有依赖。它不是日历。

| 优先级 | 当时的范围 | 状态 |
|---|---|---|
| P0 | 可持久执行的单次生成 | 已验收并归档 |
| P1 | 工具调查与固定程序 workflow | 已验收并归档。后来补了工具事实、必备 `end`、漏 `end` 的有限纠正 |
| P2 | 交互、loop、阻塞压缩、受监督委派 | 已交付。动态计划组合仍未做 |
| P3 | 效率和非默认的交互增强 | 其中 steer、事务化打断、有界工具并行已经提前做成当前行为。其余仍未做 |
| P4 | 未确认的业务合同、feedback | 仍暂缓。骨架完成不会自动开工 |

## 三个 MVP 当时各自证明什么

| 交付 | 当时要证明的结果 | 需求 | 不要把它读成现在的上限 |
|---|---|---|---|
| MVP-0 | 一次无工具生成，断连可查，重启后可恢复或明确结束 | C-01 至 C-08、G-01 至 G-03 | 现在的恢复入口是 `recover`。generation 崩溃后记 `result-unknown`，不重发未保存请求 |
| MVP-1 | 无人中途输入的固定调查，用获准工具取证，逐阶段留下结论 | W-01 至 W-04 | 工具批不再只能串行。委派和 `end` 是后来补上的，不改写这次验收当时没包含它们 |
| MVP-2 | 同一 session 连续对话，忙时排队，刷新后能补上已提交历史 | I-01、I-02 | 当时不含 steer 和打断。这两项后来已经交付，见 [交互](interactive.md) |

## 已归档的 change

| Change | 内容 |
|---|---|
| [build-durable-generation](../../openspec/changes/archive/2026-10-23-build-durable-generation/proposal.md) | 基础服务与一条生成路径 |
| [add-tool-workflows](../../openspec/changes/archive/2026-10-23-add-tool-workflows/proposal.md) | 工具、单 turn 调查和固定流程 |
| [add-interactive-channel](../../openspec/changes/archive/2026-10-23-add-interactive-channel/proposal.md) | 多 turn、followUp、正文与历史 |
| [add-loop-channel](../../openspec/changes/archive/2026-10-24-add-loop-channel/proposal.md) | L-01 至 L-05。不依赖 interactive，也不构成第四个 MVP |
| [add-blocking-compaction](../../openspec/changes/archive/2026-10-26-add-blocking-compaction/proposal.md) | W-05。不含手动或提前压缩 |
| [add-committed-tool-facts](../../openspec/changes/archive/2026-10-26-add-committed-tool-facts/proposal.md) | 已提交的工具事实和有界只读 |
| [add-workflow-end-tool](../../openspec/changes/archive/2026-10-26-add-workflow-end-tool/proposal.md) | 必备本机 `end` |
| [correct-missing-workflow-end](../../openspec/changes/archive/2026-10-27-correct-missing-workflow-end/proposal.md) | 漏 `end` 时沿原预算纠正 |
| [add-supervised-delegation](../../openspec/changes/archive/2026-10-27-add-supervised-delegation/proposal.md) | 有界委派、observe、ask/send |
| [use-provider-model-identity](../../openspec/changes/archive/2026-10-27-use-provider-model-identity/proposal.md) | M-01 至 M-03 |
| [add-token-cache-statistics](../../openspec/changes/archive/2026-10-27-add-token-cache-statistics/proposal.md) | U-01 至 U-05。不含 C-10 |
| [add-timeline-branch-rewind](../../openspec/changes/archive/2026-10-27-add-timeline-branch-rewind/proposal.md) | R-01 至 R-06。不含 loop |
| [rewrite-native-sdks](../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/proposal.md) | 三语言重写。S5 steer、S6 工具并行、S7 同阶段多 key 调查、F12 授权面都在这里验收 |

原生重写之后的会话观察、进度、上下文预算、响应读取、元数据、删除和 interactive rebind，证据在实施矩阵，不另开一套 MVP。

`reduce-duplicate-persistence-history` 已实现：消息按序保存，冻结请求引用原历史前缀。它不改变单批上限，也不等于 W-05。

## 还没做的

这些条目不再和第三个 MVP 绑在一起。没有依赖的，不必按表的顺序做。候选 change 名只用于排期，还没有空的规格目录。

| 需求 | 优先级 | 候选 change | 最小范围 |
|---|---|---|---|
| W-06 动态调查计划 | P2 | add-dynamic-investigation-plans | 用 fixture 验证规划、稳定阶段 ID、有限修订、进度和恢复。不依赖委派、压缩或 interactive。告警规则仍待 D-02 |
| C-09 其他 endpoint 协议 | P2 | extend-byok-protocols | 在 Chat Completions 之外补协议验收。不加 OAuth |
| C-10 跨 session report | P2 | add-usage-reports | 用已保存的 usage 和时间做 token 总量、按 channel 的平均耗时。查询重新鉴权。不新做计量账本 |
| C-11 skill 装载 | P2 | add-explicit-skills | 固定快照、preloadSkills 和 `load_skill`、来源检查。不执行脚本 |
| I-04 手动压缩 | P3 | add-manual-compaction | 依赖 W-05。与新输入互斥，同 ID 可查询 |
| I-04 提前压缩 | P3 | add-background-compaction | 依赖 W-05。候选、等待者变化、原子采用、child 清理 |
| 权限自动分类 | P3 | add-permission-classification | 只在已有上限内辅助判断，不建授权系统 |
| C-12 缓存与估算校正 | P3 | tune-context-cache | 先测收益。缓存不影响权限和恢复 |
| D-01 feedback | P4 | 确认后再命名 | 先定上报对象、数据和 API。现在不建接口 |
| D-02 至 D-07 | P4 | 确认后再命名 | 只做已经确认的业务项。测试 schema 不是真实需求 |

原先表里的“I-03 插入与打断”和“W-08 工具批次并行”已经交付，不能再当成待办。I-04 和权限分类仍是独立项，做完一项只关掉那一项。

[close-contract-gaps](../../openspec/changes/close-contract-gaps/proposal.md) 还没归档。当前工作区里已经有会话 metadata、open、list、delete 和 interactive rebind 的源码，验收记录仍以实施矩阵为准，不要提前写成三种语言已验收。同一份矩阵还记着这些没做的合同缺口：MCP 服务器装配、blocked 检查点在授权恢复后继续原请求、session 视图上 steer 等 capability 声明位。根 spec 里 MCP 和 blocked 续行的句子，在这个 change 收口前不能当成现在的 SDK 行为。

旁路问答、回顾、自动标题、原生结构化输出、工具发现、命令转后台和费用对账继续待排期，见 [deferred-features](../design/validation/deferred-features.md)。插件化明确不做。

规格和代码还有两处恢复语义没对齐：授权恢复后继续 blocked 请求，以及 generation 重启后重发未保存请求。当前 SDK 都不这样做。见 [基础服务](core-service.md)。在规格改写或实现补齐之前，不要按规格那两句排实现。

## 实施纪律

一次只选一个有依赖、有退出条件的 change。用标准库、现有 runtime 和官方 SDK。不为后面的阶段预建空模块、HTTP 路由或万能配置。新的持久记录要有读取和恢复用途，不能再引入通用 task/step。

需求写清楚了，仍可能没有实现证据。技术验证随对应能力做完。业务细节等用户确认后再做，记在 [待确认清单](deferred-decisions.md)。

验收要覆盖这次改到的旧路径。例如给 interactive 加能力，不能让 generation 开始接受工具或排队输入。

OpenSpec 用官方 `spec-driven` 制品。项目里用 PRD 划定范围。格式依据是 [官方入门](https://github.com/Fission-AI/OpenSpec/blob/main/docs/getting-started.md) 和 [官方 schema](https://github.com/Fission-AI/OpenSpec/blob/main/schemas/spec-driven/schema.yaml)。文档格式通过，不代表运行实现通过。
