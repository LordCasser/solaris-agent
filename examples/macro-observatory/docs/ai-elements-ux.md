# AI Elements 在金融工作台中的适用范围

核对日期：2026-10-31。目标保持“约500字简报 → 本篇聚焦图 → 持续更新整体趋势”的阅读顺序。本轮完成组件评估，不把工作台改成聊天产品，也没有安装整套AI界面依赖。

[官方介绍](https://ui.shadcn.com/docs/ai-elements)现将 AI Elements 定义为可复制的 shadcn 组件组合；无需另装一个AI Elements运行时，也不要求把Solaris替换成Vercel AI SDK。我们的数据来自自己的只读API，组件直接消费这些已校验数据。

| 优先级 | 组件模式 | 在当前页面的用途 | 数据与交互约束 |
|---|---|---|---|
| P1 | [Sources](https://ui.shadcn.com/docs/ai-elements/base/sources) / TraceCollapsible | 将政策证据列表收为“本篇引用N条来源”，展开看标题、机构域名、原发布时间、采集时间、待核实标记 | 默认仅统计正文实际引用的sourceIds；全部检索材料另列，不能混称引用证据。保留旧简报快照，缺发布时间显示缺失。 |
| P1 | [Inline Citation](https://ui.shadcn.com/docs/ai-elements/base/inline-citation) / Hover Card | 在政策动态、传导判断旁原位预览引用，减少跳到页面底部再返回的负担 | 当前developments/transmission已有sourceIds，可直接绑定；summary只有纯文本，不能根据相似词猜句子引用。卡片支持键盘焦点、手机点击，外链仍可直接访问。 |
| P1 | [Task](https://ui.shadcn.com/docs/ai-elements/base/task) / Trace | 将“本轮研究中”细化为采集、生成、归档校验、纠偏，完成后折叠 | 先把SDK公开progress/activity和宿主归档状态投影给页面；只显示实际发生的步骤及纠偏次数，不虚构百分比，不把provider重试叫归档纠偏。主界面只保留一行状态，展开才看详情。 |
| P2 | Message 的正文排版模式 | 统一长段落、标题与引用间距，改善归档详情阅读 | 仍是报告文档，不出现聊天气泡、用户头像、发送框。当前纯文本足够，无须为它引入流式Markdown解析器。 |
| P2 | Context | 运维详情显示上下文或用量缺口 | 仅在SDK有真实usage/context数据时提供，放管理详情；不占简报和图表空间。 |

Sources 与 Inline Citation 可共用同一份已解析来源数据：行内预览回答“这句话依据什么”，折叠来源回答“整篇用了哪些证据”。金融判断、新闻核实状态、预测命中状态是不同维度，不能用一个绿色图标表示它们都已证实。来源链接数量也不能当作可信度评分。

Task适合展示实际执行过程；Plan只在执行前已明确全部步骤时有价值。当前每轮有条件跳过、休市留档及纠偏，优先Task而非伪装为固定进度条。传输中的草稿不进入主简报区域，只有通过归档校验的最终结果才替换上一份有效简报。

Reasoning / Chain of Thought 不展示模型内部推理。若需要解释，展示已经发布的“证据 → 传导机制 → 反证条件”以及实际任务步骤。Tool、Terminal、Stack Trace、Subagent只适合运维诊断；Chat、Prompt Input、Suggestion、Model Selector、Confirmation、Checkpoint不符合当前自动运行、只读阅读的主要流程，暂不引入。不得通过Checkpoint回退已发布预测或每日校准。

图表继续使用现有shadcn/Recharts与受限图表计划。AI Elements解决引用可追溯、执行状态可见性和阅读负担；跨资产同基日比较、真实时间戳、缺值和快照隔离仍由现有金融图表逻辑负责。

建议落地顺序：先Sources与有明确sourceIds的Inline Citation，再增加真实任务状态的Task展开区。验收覆盖键盘、触屏、375/1440像素、明暗主题、引用缺失、未知发布时间、休市、quiet跳过、纠偏中和最终失败；未通过归档的正文始终不可替换有效简报。
