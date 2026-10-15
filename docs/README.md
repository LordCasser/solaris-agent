# 文档导航

## 需求与初步架构

- [前期需求梳理](requirements-discovery.md)：用户明确要求、候选能力、尚缺产品定义。
- [原始架构分析](architecture-initial.md)：基于讨论重建的概念与边界草图，非已批准设计。

## Pi Durable 原始材料

- [讨论摘录与演进](pi-durable/discussion-record.md)：可访问原话、用户纠正与读取缺口。
- [2026-10-12 Pi Durable / Grow 原分析报告](pi-durable/2026-10-12-pi-durable-grow-report.md)：保留54 KB原始交付版本；结论属于当时固定提交。

## 带代码来源的补充研究（2026-10-15）

- [Pi Durable 提示词与可插拔扩展](research/pi-durable-prompts-extensions.md)
- [Grow 提示词与插件机制](research/grow-prompts-plugins.md)
- [Cordis 插件生命周期与 DSH 提示词接线](research/cordis-plugin-architecture.md)
- [Pi 技术博客的议题到实现地图](research/pi-blog-implementation-map.md)
- [跨项目对照与未决问题](research/comparison-and-open-questions.md)
- [固定来源清单](research/source-manifest.json)

## 提交历史与软件工程专题

- [DeepSeek Harness：问题演进与架构取舍](research/deepseek-harness/README.md)：Cordis 生命周期、上下文计量/压缩、权限/Subagent、核心运行时与持久化，逐案关联提交、现态代码和测试。

## 如何阅读

1. **用户要求**仅表示实际提出过的需求。
2. **源码事实**对应固定commit、文件与尽可能精确的行段。
3. **历史分析**保留原版本边界；后续研究不覆盖历史记录。
4. **推论/候选**是讨论材料，不意味着已经采用或完成。
5. **验证入口**是后续可执行的示例/测试；本轮未运行测试。

原始私有会话链接只有有权访问该会话的人才能打开；仓库内已经保存可读取的相关摘录，不依赖读者必须打开会话。原会话中无法读取的助手长回复明确留缺，不补造全文。
