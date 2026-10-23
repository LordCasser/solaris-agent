# Channel 的反馈、经验与 harness 改进

状态：来源分析，2026-10-20。当前设计见[Feedback 与改进发布](../design/service/09-feedback.md)，本文保留来源事实与采用理由，不另定义一套执行合同。尚未编写实现或复现实验效果。

## 1. 原始问题与当前方向

讨论关心两个问题：决策相关事实相同时，判断应稳定；人工反馈进入后续任务时，不能把个体例外错误推广为一般规则。两者互相约束，始终给出相同答案并不等于正确，一次改动修好原案例也不证明能够迁移。

当前方向是由统一服务收集带 channel/session/requestId 的负面反馈，从原 transcript 准备材料，在独立内部 session 中事后分析，提出提示词或领域经验修改。管理员核实并发布不可变内容，新业务 session 使用新版本。

## 2. 原文中的结构化约束如何采用

| 原文建议 | 采用方式与限制 |
|---|---|
| 推理可开放，输出有结构 | 事件报告区分行为、判断、建议、证据和缺失材料；不强制共享事实图；SQL 保留自己的结构 |
| 运行反馈与学习反馈分开 | 工具结果推进当前输入；人工反馈只记录问题，事后分析不注入活动对话 |
| 一条反馈可能包含多种纠正 | 分开记录实体事实、证据解释、结论或过程问题，不用一次分类覆盖整句含义 |
| 经验有条件，且条件必须有证据 | 保存适用范围、条件、所需证据、例外、来源与时效；未知不等于成立 |
| 默认局部，扩大范围需要依据 | 不把某 IP 的反馈变成永久白名单；一般方法需核实、反例验证和审批 |
| 决策一致性包括不变性与敏感性 | 同时检查等价变换、关键事实变化、证据减少和历史回归，不只比较文本 |
| 经验被使用也可能用错 | 验证应适用/不应适用的案例，记录样本和未知项；加载记录不能代替语义检查 |
| 事实、案例、方法分开管理 | 在记录和处理上区分；事实回到业务来源核实，不据此建立三个记忆服务 |

原文的 `Consistency Guard`、`Feedback Generalizer`、通用 `Scope Predicate`、在线案例检索和多层递归改进均不作为新组件引入。已有 channel 函数、结构校验与业务评估足以承载当前约束。原文 98%/95%/1% 等数字是建议阈值，未经本项目数据校准，不写成验收保证。

## 3. Harness² 与文章提供的依据

Harness² 的任务内改进比较实际执行，再组合外围配置；经验提取要求说明条件、改动和依据，允许不形成经验。值得参考的是证据约束，而非每个生产请求都执行多份候选。

其最终候选池不含基线，单候选时直接交付，所以“被采用”不证明优于原方案。我们保留无动议、拒绝候选及保持旧内容的路径，并将发布交给管理员。详细固定源码见附录 A.2。

《黑板之外》提醒应把存储、可观测性和推理方式分开。它没有验证跨次决策稳定性或反馈泛化准确性，不能据其有限消融实验删除审计与结构校验。Solaris 使用原 session 的 JSONL 记录，不增加强制黑板。

## 4. 对现有架构的影响

事后分析可以作为一个内部 channel 的普通 session，使用相同 core、预算和恢复能力，生命周期独立于被评价业务。可选 feedback 模块处理材料、反馈、动议与管理入口；业务含义及已发布内容的读取、装配由 channel 服务负责。管理员一次批准并发布，不保留独立的待发布状态；业务创建不读取反馈日志。

新增的关键边界是文本内容与执行代码分开：提示词、经验可经审批独立发布，创建 session 时固定实际版本；任务、工具、协议和权限不能被这种发布修改。旧 session 恢复或创建子对话时沿用初始化快照，缺失代码实现时仍 blocked。

## 附录 A. 来源与核实范围

### A.1 原始讨论

引用会话：[递归改进机制分析](chatgpt-conversation://6ad7062a-3dd8-83ee-acd6-a4c6301af996)。读取日期 2026-10-20。

会话读取接口仍只返回助手内容引用；用户随后提供了两份完整答复，已原样保存在[一致性与反馈学习原文](../sources/discussions/feedback-consistency-original.md)和[结合黑板文章的原文](../sources/discussions/feedback-blackboard-original.md)。本轮已逐项阅读这两份原文。它们是设计讨论材料，文中的建议指标和架构名称不作为外部实验事实；未提供的其他助手答复仍不补造。

### A.2 Harness² 的实际机制

核对版本：`google-research/harness2`，commit `1cfe254e8d25b15f37048c3730134686abe60335`。本轮读取固定源码和测试，没有运行该项目或复现实验效果。

| 事实 | 源码依据 | 对本文的影响 |
|---|---|---|
| 模型权重不变；改进对象是模型外围指令、记忆、skill、脚本等 | [README](https://github.com/google-research/harness2/blob/1cfe254e8d25b15f37048c3730134686abe60335/README.md) | 借鉴外围配置与代码改进，不将其称为模型训练 |
| 并行路径分别提出一般性与领域候选，执行后组合；顺序路径把新 harness 和执行记录带入下一轮 | [recursion.py：run_parallel / run_sequential](https://github.com/google-research/harness2/blob/1cfe254e8d25b15f37048c3730134686abe60335/harness2/core/recursion.py#L343-L566) | 借鉴带执行证据的对照，默认不把多次完整执行放进生产请求 |
| 最终选择池只有改进候选，排除基线；`k=1` 不进行额外选择，直接交付唯一有效候选 | [selection_pool](https://github.com/google-research/harness2/blob/1cfe254e8d25b15f37048c3730134686abe60335/harness2/core/selection.py#L93-L111)、[trivial_selection](https://github.com/google-research/harness2/blob/1cfe254e8d25b15f37048c3730134686abe60335/harness2/core/selection.py#L360-L398) | 被采用不能证明优于原方案；本文保留不发布候选的路径 |
| 改进与经验上下文检查并拒绝已知 grader 路径与字段；独立 judge 在选择之后评分 | [context.py](https://github.com/google-research/harness2/blob/1cfe254e8d25b15f37048c3730134686abe60335/harness2/core/context.py#L105-L189)、[judge.py](https://github.com/google-research/harness2/blob/1cfe254e8d25b15f37048c3730134686abe60335/harness2/core/judge.py) | 其任务内递归不以独立评分结果为反馈；这些内容检查也不能保证模型无法从外部获得答案 |
| 反思比较各候选改动与轨迹，输出 cue、lesson、evidence、可选 confidence；可拒绝形成经验 | [reflect_adoption / _distil](https://github.com/google-research/harness2/blob/1cfe254e8d25b15f37048c3730134686abe60335/harness2/core/selection.py#L402-L508)、[experience 提示](https://github.com/google-research/harness2/blob/1cfe254e8d25b15f37048c3730134686abe60335/harness2/core/prompts.py#L1105-L1176) | 借鉴条件、方法、证据及不产出候选的边界；模型归因仍需核实 |
| 经验库按领域分目录保存完整 adopted harness 与经验 Markdown；领域中的任务只读先前条目 | [library.py](https://github.com/google-research/harness2/blob/1cfe254e8d25b15f37048c3730134686abe60335/harness2/core/library.py)、[实验指南](https://github.com/google-research/harness2/blob/1cfe254e8d25b15f37048c3730134686abe60335/docs/EXPERIMENTS.md) | 借鉴范围隔离与来源保留；Solaris 还需访问范围、时效和发布检查，不复制完整 harness 到在线上下文 |

源码中的经验提示明确区分多个改动混杂、单次执行与可归因效果；但是 `_distil` 和 `Library.add` 主要检查字段存在及内容边界，不能验证自然语言因果论断。因此，严格的提示不等于严格的发布保证。

`tests/test_workflow.py` 包含恢复、领域内经验前缀、无经验不入库、无效提案重试及选择失败不评分等测试。这里仅核对测试内容，不将它们视为 Solaris 的验收结果，也不推断它已经解决生产反馈授权与实体事实时效。

### A.3 文章附件

[《黑板之外-走向更开放的AI渗透架构设计》](https://mp.weixin.qq.com/s/bmQmIMtiPANCC8hEwmO0ew)，M09ic / ChainReactor，页面发布时间 2026-10-20。本轮网页读取失败，正文来自引用会话提供的同页 HTML 附件，仅解析静态内容。

文章回顾 Fact/Goal/Step 黑板和 Reason/Feedback/Action 循环，报告改变黑板表示、移除固定黑板的消融观察，并主张将可观测界面与 agent 推理方式分开。作者明确指出部分结果还需要更多数据；文中对 CYBER 后续版本的安排属于规划。

本文借鉴的是“不把显式共享图预设为反馈机制的前提”，所以采用现有 session 记录和离线文件交接。文章没有提供长期经验发布、反馈授权或递归修改代码的完整实现，不能据此声称这些机制已经验证。本文关于反馈范围、不可变知识和离线发布的规则是 Solaris 的建议设计。

### A.4 与现有架构的对应

本分析依据[系统边界](../design/runtime/01-system.md)、[接口与输入处理](../design/service/02-api.md)、[Channel 与场景](../design/service/03-channels.md)、[Session 存储](../design/runtime/04-storage.md)、[Subagent 调度](../design/runtime/05-conversations.md)及[缓存与上下文预算](../design/runtime/08-context-budget.md)。

当前采用范围以[第 9 章](../design/service/09-feedback.md)为准：统一负面反馈 API，内部 channel 的独立分析 session，提示词/领域经验动议及管理员审批发布。纯文本内容可独立发布；业务 session 锁定实际内容，代码依赖仍按恢复合同检查。早期分析中的线上修正、独立批处理程序和代码候选执行不是这次采用范围。
