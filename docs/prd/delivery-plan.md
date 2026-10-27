# MVP 与特性优先级

## 排期依据

先实现一条可独立使用的路径，再扩展路径中的能力。权限、持久接纳、取消和恢复随功能一起交付；新功能可以不开启，已开启的功能不能只实现成功路径。以下优先级决定实施顺序，不代表日历承诺。

| 优先级 | 范围 | 本轮状态 |
|---|---|---|
| P0 | 可持久执行的单次生成服务，MVP-0 | 已验收并归档，规格已合并 |
| P1 | 工具调查与固定程序 workflow，MVP-1 | 已完成技术验收并归档，规格已合并 |
| P2 | 交互 MVP，以及 loop、动态计划、委派和覆盖面扩展 | 交互 MVP 已验收归档；loop 已实现，技术验证见[开发记录](../development.md)；其余按特性选取 |
| P3 | 效率和交互增强 | 有目标合同，按需要选取；不阻塞前三个 MVP |
| P4 | 未确认的业务合同、feedback 与业务改进闭环 | 暂缓，须用户确认细节；优先级最低，不自动开工 |

## 三个 MVP

| 交付 | 最小可用结果 | 包含的需求 | 依赖与退出条件 |
|---|---|---|---|
| MVP-0 | 调用方提交一次无工具生成，断连后可查询，重启后可恢复或明确结束 | C-01 至 C-08、G-01 至 G-03 | 无前置实现；两个身份隔离、幂等、取消、写入失败、进程恢复及一个真实 BYOK 协议验证通过 |
| MVP-1 | 无人中途输入的固定调查流程，通过允许的 MCP/native 工具取证，逐阶段反馈并输出报告 | W-01 至 W-04 | MVP-0；工具检查点、串行批次、调查 child、预算失败及流程恢复通过；公开进度不透传内部正文流，fixture 报告不代表业务定型 |
| MVP-2 | 同一 session 连续对话，忙时排队，流式显示并在刷新后补齐历史 | I-01、I-02 | MVP-1 的对话与工具；后续请求沿用获准历史、队列、取消、SSE/历史合并与账号隔离通过；无输入不续轮，不以压缩或共享回答为前提 |

MVP-1 的调查 child 是程序创建的普通 conversation；模型委派由后续 add-supervised-delegation 单独交付，不追认到 MVP-1。MVP-2 不含 steer/interrupt，仍可显式取消当前 turn；其能力声明必须反映实际实现。

## OpenSpec 拆分

| Change | 优先级 | Capability | 内容与依赖 |
|---|---|---|---|
| [build-durable-generation](../../openspec/changes/archive/2026-10-23-build-durable-generation/proposal.md) | P0 | session-service、generation-channel | 基础服务与一条生成路径；已验收归档 |
| [add-tool-workflows](../../openspec/changes/archive/2026-10-23-add-tool-workflows/proposal.md) | P1 | tool-conversations、workflow-channel | 工具、单 turn 调查和固定流程；已验收归档，依赖已验收的 P0 |
| [add-interactive-channel](../../openspec/changes/archive/2026-10-23-add-interactive-channel/proposal.md) | P2 | interactive-channel | 已验收归档；多 turn、followUp 队列、正文流与历史 |
| [add-loop-channel](../../openspec/changes/archive/2026-10-24-add-loop-channel/proposal.md) | P2 独立特性 | loop-channel、session-service | L-01 至 L-05；依赖 P1，固定间隔与独立上下文，已实现，技术验证见[开发记录](../development.md) |
| [add-blocking-compaction](../../openspec/changes/archive/2026-10-26-add-blocking-compaction/proposal.md) | P2 独立核心机制 | tool-conversations | W-05；预算触发、原文保留、工具配对、原子采用与恢复已验收归档；不包含手动或提前压缩 |
| [add-committed-tool-facts](../../openspec/changes/archive/2026-10-26-add-committed-tool-facts/proposal.md) | P1 应用接入补齐 | tool-conversations、workflow-channel | 本机/MCP 工具的已提交事实、结构化状态及有界只读；三语言验收归档 |
| [add-workflow-end-tool](../../openspec/changes/archive/2026-10-26-add-workflow-end-tool/proposal.md) | P1 应用接入补齐 | workflow-channel | 必备本机 end、自动提示、结构化候选与恢复；依赖工具事实，三语言验收归档 |
| [correct-missing-workflow-end](../../openspec/changes/archive/2026-10-27-correct-missing-workflow-end/proposal.md) | P1 完成协议补齐 | workflow-channel | 遗漏 end 时沿原预算有限纠正、原子历史与恢复；依赖 end 与工具事实，三语言验收归档 |
| [add-supervised-delegation](../../openspec/changes/archive/2026-10-27-add-supervised-delegation/proposal.md) | P2 独立特性 | conversation-delegation | 有界递归的 conversation 生命周期、IDLE 观测、ask/send 协调；三语言验收并归档 |

每个 change 包含 proposal、delta specs、design、tasks。P0 实现、故障测试及限定 endpoint 的真实联调已记录并归档；P1 实现和受控场景测试已完成并归档，规格已合并至 `openspec/specs/`；P2 interactive 也已完成技术验收并归档。下游文档齐全不代表依赖已完成，OpenSpec 的制品状态也不执行跨 change 的依赖调度；实施者按本表检查。

前三个 change 按表中顺序实施，interactive 实际复用 P1 的对话、工具和收尾，不要求每个交互 channel 先运行 workflow。loop 是随后选中的独立特性，依赖 P1，不依赖 interactive、压缩、动态计划或委派；它不新增第四个 MVP，也不扩大 P0。W-05 阻塞压缩已作为独立核心增量完成，依赖 P1，不要求 interactive；无合法历史前缀或压缩仍超限时继续明确失败并保留历史。其他特性按下表前置条件选取，不必等待同优先级其他特性全部完成。

P0、P1 和 P2 交互 MVP 已完成审查修复和场景验收，三个 change 均已归档且规格已合并至 `openspec/specs/`。若前置实现改变合同，下游开工前须重新核对，不能把草案当成已经发布的 API。

## 后续按特性选择

模型身份与用量按 [M-01 至 U-05](model-usage.md) 拆成 [use-provider-model-identity](../../openspec/changes/archive/2026-10-27-use-provider-model-identity/proposal.md)、[add-token-cache-statistics](../../openspec/changes/archive/2026-10-27-add-token-cache-statistics/proposal.md)。本轮只完成设计/spec；统计先覆盖 session/输入/调查，C-10 的跨 session 时间窗及平均耗时仍延期，不能将旧 report 全章当成本增量范围。

2026-10-27 [R-01 至 R-06：timeline rewind](timeline-rewind.md) 已完成三语言实现、失败恢复验证及归档，见 [add-timeline-branch-rewind](../../openspec/changes/archive/2026-10-27-add-timeline-branch-rewind/proposal.md)。交付范围为 interactive/workflow，不扩大本表的其他特性。D-J01 的 Journal 候选与校验成本仍单独处理。

这些条目不是新的 MVP，也不与第三个 MVP 捆绑。相同优先级按实际需要选择；没有依赖关系的不强制按表序实施。候选 change 名仅用于排期，尚不创建空的规格目录。

| 需求 | 优先级 | 候选 change | 前置条件与最小范围 |
|---|---|---|---|
| W-06 动态调查计划 | P2 | add-dynamic-investigation-plans | P1；用 fixture 验证规划、阶段 ID、有限修订、进度与恢复；不依赖委派、压缩或 interactive；真实告警规则仍待 D-02 |
| W-07 受监督委派 | P2 | add-supervised-delegation | P1；锁定 targets、出生权限、maxGeneration/maxChildren、父级收尾；有界递归。IDLE 观测挂起原 ToolCall，不自动启动模型轮次 |
| C-09 endpoint 覆盖 | P2 | extend-byok-protocols | P0；补齐另两种协议及自定义第四种协议验收，不增加 OAuth |
| C-10 基础 report | P2 | add-usage-reports | P0 已保存的 usage/时间/归属；token 总量和按 channel 平均耗时，查询重新鉴权 |
| C-11 skill | P2 | add-explicit-skills | P1；固定快照、preloadSkills 与 load_skill、来源检查；不执行脚本 |
| I-03 插入与明确打断 | P3 | add-steering-and-interruption | P2 交互；输入归属、同 turn 继续、候选竞争与工具/child 收尾 |
| I-04 手动压缩 | P3 | add-manual-compaction | P2 交互及 W-05；空闲互斥、同 ID 查询，不增加通用操作调度 |
| I-04/W-08 提前压缩 | P3 | add-background-compaction | W-05；候选、等待者变化、原子采用和 child 清理；交互 channel 启用还依赖 MVP-2 |
| W-08 ask/send | P3 | add-supervised-delegation | 复用既有通信语义；ask 使用模型额度，send 在安全边界投递；问答不替代 IDLE 生命周期观测 |
| W-08 权限自动分类 | P3 | add-permission-classification | P1 确定性权限与来源；只在上限内辅助判断，不创建授权系统 |
| W-08 工具批次并行 | P3 | add-parallel-tool-batches | P1 串行结果检查点及有限收尾；可信 parallel 声明，全局许可及失败隔离 |
| C-12 缓存与估算校正 | P3 | tune-context-cache | P0/P1 稳定上下文与 usage；收益实测，缓存不影响权限和恢复 |
| D-01 feedback 全流程 | P4 | 确认后命名 | 先确认上报对象、数据和 API，再拆接收、分析、审批发布；现在不建接口 |
| D-02 至 D-06 业务接入 | P4 | 按实际业务确认后命名 | 只展开已确认项目；不以测试 schema 替代真实需求 |

旁路问答、回顾、标题、原生结构化输出、工具发现和后台命令继续待排期，不因已有 sideband 或工具入口而自动加入开发。插件化明确不做。

I-04、W-08 各包含几个独立增强项，完成其中一项只关闭该行的验收，不代表整个需求组完成。后续 change 引用编号时须同时写明具体特性，不合并成一次“大增强”。

`reduce-duplicate-persistence-history` 已独立实现：消息按序不可变保存，conversation 保留数量，冻结请求引用原历史前缀。回归使用通用多轮长消息累积，验证大历史不再随检查点和 payload 反复写入，并覆盖原子提交、恢复及取消。该项不改变 1 MiB 批次上限，也不实现 W-05 压缩；手动压缩和提前压缩仍另行排期。

## 实施纪律

每次只选择一个有依赖依据和退出条件的 change。实现采用标准库、现有 Runtime 和官方 SDK；不为后续阶段预建空模块、HTTP 路由、状态表或万能配置。阶段增加的持久记录应有明确读取和恢复用途，不能用新通用实体替代已取消的 task/step。

需求状态与验证状态分开：已明确需求仍可能没有实现证据；技术待验证项必须随对应阶段完成；业务待确认项须由用户补充细节后再推进。新增业务疑问记入[待确认清单](deferred-decisions.md)，不扩展当前 change。

验收同时覆盖本增量场景和它改动影响到的既有路径。例如新增工具或对话不能让 generation 开始接受工具或交互输入。只复测相关边界，不把完整目标架构的故障清单变成每个 change 的全量工作。

OpenSpec 采用官方 `spec-driven` 制品结构，项目内以 PRD 划定范围，不自定义工作流 schema。格式依据：[官方入门](https://github.com/Fission-AI/OpenSpec/blob/main/docs/getting-started.md)、[官方 schema](https://github.com/Fission-AI/OpenSpec/blob/main/schemas/spec-driven/schema.yaml)。本轮使用本机 OpenSpec 1.11.0 验证文档格式；这不验证运行实现。
