# 跨项目对照

| 文档 | 一句话定位 |
|---|---|
| [按需工具、技能和历史召回](on-demand-tools-skills-and-recall.md) | 对照 Grow、Pi 和 DeepSeek Harness，评估 Solaris 的引用分页、按需发现和带来源的历史问答。 |
| [Grow 压缩摘要与权限 Sideband](grow-compaction-and-permission-sideband.md) | 实际选区、摘要结构与自动权限分类；区分源码事实和 Solaris 接入建议。 |
| [从输入到完成的执行路径](input-to-completion.md) | 按实际用户/宿主入口连续追踪各层调用与回流，作为系统阅读的第一入口。 |
| [Prompt cache 与上下文 token 预估](cache-and-token-estimation.md) | 区分远端缓存、本地上下文缓存、usage 锚点与请求预算，对照四种 agent 运行时。 |
| [Channel 的反馈、经验与 harness 改进](channel-improvement.md) | 原讨论中的结构化约束、Harness² 源码与黑板文章的采用边界；第9章保留未实现候选设计，当前实现以根OpenSpec为准。 |
| [运行机制对照](runtime-mechanisms.md) | 从请求接纳到状态提交，重点比较 Behavior/Role、Sideband、异步压缩一致性、授权与 Agent/ACP 通道。 |
| [软件工程与代码组织](software-engineering/README.md) | 按Agent必备环节比较包结构、接口、插件、依赖与生命周期，附真实模块树和代码片段。 |
| [机制对照与未决问题](mechanisms-and-open-questions.md) | 早期概念层对照，保留问题而不形成Solaris方案。 |

项目内部的历史问题链回到[各项目研究](../research/README.md)。这里不设“最佳架构”排名，亮点与代价必须一起记录。
