# Python 文档

这里记录 Python 原生实现及其使用方式。三语言宏观架构见[根文档](../../docs/README.md)，可观察行为以[根共享规格](../../openspec/specs/)为准。

| 文档 | 内容 |
|---|---|
| [架构](architecture.md) | dataclass、部署回调、事件循环、异步文件存储、HTTP 与协议适配边界 |
| [开发与验证](development.md) | 安装、SDK 接线、宿主生命周期、故障测试与验收范围 |
| [实现验证记录](validation.md) | 本语言内部 change 的受控故障、真实强杀与实施边界 |
| [Python OpenSpec](../openspec/README.md) | 实现约束及与共享规格的对应关系 |
| [Journal 候选与校验](journal-candidate-validation.md) | 持久候选、受影响约束、内存依赖与 full/cold 差分测量 |
| [Timeline 分支与索引](timeline-branches.md) | rewind、asyncio/文件线程提交、固定历史投影与原生验证 |
| [模型身份与用量](model-identity-and-usage.md) | providers、精确 model key、finalFields、只读 session usage 与单次 request 上下文预算 |
| [Session 配置](session-configuration.md) | channel 声明、会话默认选择、权限和输入接纳边界 |

文档描述当前源码。设计取舍与待处理事项单独标明，不把建议架构记成已实现能力。
