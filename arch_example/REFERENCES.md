# 参考依据、适用条件与取舍

阅读顺序取决于问题。“某个 HTTP 请求现在应怎样返回”查根 OpenSpec；“某个锁实际由谁持有”查语言实现；“为什么建议在这里切一刀”读本示例和下面的对照。文档中的架构示意、外部实验和测试用例承担不同的举证责任。本页将重要结论及其来源放在一起，离线阅读本仓库亦可沿相对链接追到现行合同和原生实现。[整体说明](README.md) · [合同目录](../openspec/README.md) · [已有实施与验证记录](../docs/implementation-matrix.md)

## 1. DeepSeek Harness：驱动、收件与工具批次

对话《异步 ReAct 架构分析》提供了阅读线索。对应核对版本为公开仓库提交 `ce7073d51254c26cd63b22a60835b8f948deb447`。仓库已有一组固定在较早版本的研究笔记，可用于理解演进。下表的源码链接固定到本次核对版本；官方 reference 是随项目更新的导航。[引用的对话](chatgpt-conversation://6ae800a2-531c-83ee-be5e-de325056cb4f) · [官方参考](https://deepseek-harness.github.io/deepseek-harness/reference/) · [固定源码树](https://github.com/deepseek-ai/deepseek-harness/tree/ce7073d51254c26cd63b22a60835b8f948deb447) · [仓库内早期研究](../docs/research/deepseek-harness/README.md)

| 所读源码 | 在源项目观察到的机制 | 本树采用的边界及适用条件 |
|---|---|---|
| [agent.ts](https://github.com/deepseek-ai/deepseek-harness/blob/ce7073d51254c26cd63b22a60835b8f948deb447/packages/core/agent-loop/src/agent.ts) | 一个活动 driver 组装输入、运行模型、等待本批工具结算，再进入下一次准备。工具产生的部分流片段不能驱动下一次调用 | 分出 session/driver 和 conversation/react_loop。前者安排已接纳输入，后者只推进具体 turn。generation 和 workflow 的直接请求各有更短路径 |
| [agent.ts 的 send/followup/steer/inject](https://github.com/deepseek-ai/deepseek-harness/blob/ce7073d51254c26cd63b22a60835b8f948deb447/packages/core/agent-loop/src/agent.ts#L169-L189) 与 [inbox.ts](https://github.com/deepseek-ai/deepseek-harness/blob/ce7073d51254c26cd63b22a60835b8f948deb447/packages/core/agent-loop/src/inbox.ts) | next-turn 或 next-step 是目标，wakeup 是另一个维度。新 turn 的首步可领全部 next-step 再领一条 next-turn；inject 可以在空闲时只入队 | Solaris 的外部 followUp 保留自己的 requestId、turn 和结果。同一个目标 turn 内的投递与消费可复用；需要唤醒、是否记外部 submission、终态竞争如何回答，分别由对应入口裁决。不能照搬上游的空闲 steer 或取消后改投 next-turn |
| [assistant-stream.ts](https://github.com/deepseek-ai/deepseek-harness/blob/ce7073d51254c26cd63b22a60835b8f948deb447/packages/core/agent-loop/src/assistant-stream.ts) | 在一次尝试内组装片段及临时可观察帧，最终 settlement 关联已提交事件 | 一次在途组装归 sampler/stream_attempt，临时展示归 trajectory/preview。Solaris 的正式 response 和业务终态沿原合同分别提交；没有把上游中断前缀记入正式历史的行为移入合同 |
| [executor.ts](https://github.com/deepseek-ai/deepseek-harness/blob/ce7073d51254c26cd63b22a60835b8f948deb447/packages/core/tools/src/executor.ts)、[batch.ts](https://github.com/deepseek-ai/deepseek-harness/blob/ce7073d51254c26cd63b22a60835b8f948deb447/packages/core/tools/src/batch.ts)、[pipeline.ts](https://github.com/deepseek-ai/deepseek-harness/blob/ce7073d51254c26cd63b22a60835b8f948deb447/packages/core/tools/src/pipeline.ts) | 可并行调用能乱序完成，提交游标只跨过已就绪的连续前缀；独占调用挡住后续派发 | 学习整批规则与单次派发分属两个文件。Solaris 当前串行批次仍有 end 必须独占、每次 call 要配对、闭合后才继续模型的规则。并发池、并发安全分类和副作用顺序若要引入，需另外定义 |
| [session/repair.ts](https://github.com/deepseek-ai/deepseek-harness/blob/ce7073d51254c26cd63b22a60835b8f948deb447/packages/core/session/src/repair.ts) | 中断后可根据已记录事件为开放的 turn 和待收尾工具构造闭合事实 | Solaris 沿原冻结请求、证据、重放声明和显式 resume 决定下一步。共同点是按已落盘事实处理，中断本身不足以证明远端动作成功或失败 |
| [skill 服务](https://github.com/deepseek-ai/deepseek-harness/blob/ce7073d51254c26cd63b22a60835b8f948deb447/packages/skill/skill/src/index.ts)、[文件系统 provider](https://github.com/deepseek-ai/deepseek-harness/blob/ce7073d51254c26cd63b22a60835b8f948deb447/packages/skill/skill-filesystem/src/index.ts) | 技能目录的解析与文件系统发现可从两个独立位置阅读 | 本例根目录由宿主配置，skill/catalog 与 loader 处理固定形式 SKILL.md，调用方通过一个系统 ToolCall 发现和加载。只有一个既定文件来源，暂不需要多 provider 的覆盖优先级、热更新或运行时插件注册 |

评审问题：如果工具 B 比 A 先在远端产生副作用，即使按 A、B 排列模型回执，世界状态是否也按 A、B 发生？不能据此推断。这个反例解释了为什么本树可以采用上游的文件拆法，却保留 Solaris 的串行工具合同。[本地工具合同](../openspec/specs/tool-conversations/spec.md) · [上游代码组织比较](../docs/comparisons/software-engineering/deepseek-harness.md)

## 2. 《Super-agent 设计探索：迈向更自主的 Agent 系统》

作者讨论的是持续承接 IM、GitHub、CI 等信号的团队或个人 Agent。任务首次出现时需要判断其归属；持续在线的 Router 维护跨任务连续性，相互隔离的 Worker 处理各自工作。Solaris 的输入通常已经有确定的 channel、session 和 requestId。理解这个前提差异，才能决定文章中哪些机制应由宿主实现，哪些能直接用于 core。[用户提供的文章原文](https://mp.weixin.qq.com/s/zoS7GlReWPhfCjENGxXCdg)

### 第 2 节和第 3.1–3.2 节：控制所需信息与执行细节

一个 PR 后续的 CI 信号已知属于哪个 Worker，文章直接按订阅投递，省去 Router 再判断一次的成本。Solaris 的对应例子是 workflow 按稳定 key 找回原调查，或者 send 已经携带目标 conversation/turn。把明确身份交给程序校验并定位即可。原始事件的去噪、多信道身份对应和跨 session 的任务发现属于宿主产品。父 workflow 保存足以决定下一阶段的进度、候选和引用；子调查拥有自己的工具往返与历史。本文没有把一个常驻 Router 模型加入每个 workflow。[程序控制的工作流](core/execution/workflow/README.md) · [受监督委派](core/conversation/delegation/README.md)

### 第 3.3 节：Inline、Spill 与链式召回

如果一条工具回执只有“找到 800 条”，模型还要再问一次才知道该查哪台主机；如果塞入全部 800 条，模型也可能忽略末尾真正决定时间范围的记录。作者建议把很快会用的相邻信息直接带上，将长内容留在外部，以可继续读取的引用连接两者。我们将这三个决策分给不同所有者。

1. 证据保存原始结果与附件引用，保证重开后仍能解释当时取到了什么。
2. 宿主工具的 to_model 可以选出查询窗口、命中数、代表性记录、是否完整等业务字段。核心只施加有界表示与输出限制。模型见到的文本有用与否，需要按实际任务评估，简单截取前 N 字节只能控制大小。
3. 有效引用从 workflow 候选追到 end 的 callRef，再定位原证据。获得某个标识只解决定位问题；每次交付还要按固定 head、调用归属和当前来源权限裁决。自由文本里出现另一个工具的 ID 不会自动交付该工具证据。

这个组织方式与历史压缩有不同的写入时点。Spill 在此次工具结果交付时决定“内联什么”；压缩在未来请求遇到完整预算压力时，对一段已有且闭合的历史产生替代表示。采用摘要不能改变旧请求、原始工具证据或公共历史。两点均可在已有读取与压缩合同中检查。[工具结果](core/tool/README.md) · [上下文压缩](core/context/compaction/README.md) · [固定时间线](../openspec/specs/timeline-branches/spec.md)

### 第 3.4–6 节：后台行动、全双工与 Watchdog 的范围

作者让长任务先返回 Started，再于将来投递完成事件。Solaris 已有一个适用位置：创建 child 的成功回执只表示 child 已持久接纳；真正的完成要看目标状态，父级成功前还须收尾后代。普通工具有原始 ToolCall、配对关系和外部结果未知的恢复语义，改为后台完成会引入新的生命周期合同。自动跨主机接管、代替宿主审批、由模型看门狗重新执行副作用，同样需要独立的授权和设计。当前宿主可以观察已有状态，并以显式 recover/resume 进入检查点。[恢复合同](../openspec/specs/session-service/spec.md) · [未排期能力](../docs/design/validation/deferred-features.md)

### 第 7 节：实验可以说明什么

文章以合成的群聊和 CI 事件驱动调度，以消耗时间的工具模拟实际编码工作。作者报告去掉直通后总体任务完成时间相近，Router 决策数量增加约 30%，读缓存 token 增加约 37%。这支持对已知归属采用直接投递；没有隔离比较 Inline & Spill 对告警研判准确率的影响。若评估 Solaris 的投影，宜保持查询和原始证据相同，比较回执格式对关键证据漏读、结论正确率、额外读取次数及总 token 的影响，而非从上游吞吐数字推导本系统指标。

## 3. 回到本仓库核对事实

| 想查的决定 | 行为依据 | 实现或验证材料 |
|---|---|---|
| 接纳、取消、恢复、只读观察、结构化错误 | [session-service](../openspec/specs/session-service/spec.md) | [Python 原生架构](../python/docs/architecture.md)、[共同 HTTP 用例](../scripts/check-http-contract.py) |
| 入口能力与四类工作如何结束 | [channel 设计](../docs/design/service/03-channels.md)；根 README 列出四份 channel spec | [当前 Python driver](../python/src/solaris_agent/core/execution/_driver.py)、[工作流合同用例](../scripts/check-workflow-contract.py) |
| 历史、权限、工具回执和冻结预算 | [上下文设计](../docs/design/runtime/15-context.md)、[工具及压缩合同](../openspec/specs/tool-conversations/spec.md) | [工具执行](../python/src/solaris_agent/core/execution/_tools.py)、[冻结预算合同用例](../scripts/check-context-contract.py) |
| 时间线版本、旧请求与新分支 | [timeline-branches](../openspec/specs/timeline-branches/spec.md) | [根验收场景](../scripts/timeline-contract-fixture.md)、[冻结节点用例](../python/tests/test_frozen_node_versions.py) |
| 委派、等待和材料传递 | [conversation-delegation](../openspec/specs/conversation-delegation/spec.md) | [同树等待场景](../scripts/conversation-wait-fixture.md)、[委派用量用例](../python/tests/test_delegation_usage.py) |
| 模型身份、尝试及用量 | [model-catalog](../openspec/specs/model-catalog/spec.md)、[usage-statistics](../openspec/specs/usage-statistics/spec.md) | [固定计量案例](../scripts/model-usage-contract-fixture.md) |
| 语言公开入口、可选 MCP、分发验证 | [multilanguage-sdk](../openspec/specs/multilanguage-sdk/spec.md) | [TypeScript](../typescript/docs/development.md)、[Rust](../rust/docs/development.md)、[Python](../python/docs/development.md) |

实现文件解释现在怎样满足合同，测试文件给出可复查的场景。示例中的空文件不能替代实现与包消费验证。外部文献在此只作为设计对照；其产品接口、部署形式、容量与实验结果均不登记为 Solaris 交付能力。

## 4. 已有评审与独立复核

前一轮评审调整了 records、execution、model/llm 与 projection。临时路径不作为唯一依据，本次发现和处置见 [AUDIT.md](AUDIT.md)。历史 HTTP 材料用于核对现行合同与迁移差异，目标 HTTP 服务由使用方包装。
