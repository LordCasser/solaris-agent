# sideband.py · 辅助采样的未来设计位置

ask 的输入是目标 conversation 的闭合快照；阻塞摘要的输入是明确选中的闭合历史区间。两者都能调用 sampler，却在发送方归属、预算、输出验证和采用位置上有不同规则。此文件预留给未来确有共同调用合同时的装配边界。现有 SDK 分别沿 ask 和压缩路径恢复，通用 sideband 的输入模式、统一生命周期及用户 API 尚待定义。[Sideband 设计状态](../../../docs/design/runtime/11-execution-boundaries.md)

## 边界示例

比较 ask 与摘要，前者沿目标闭合上下文把回答记到发送方，后者让原请求在固定区间获得压缩候选。只有这些用途的恢复与归属仍能表达时，未来才有理由共享更高层入口。

[所属模块](README.md) · [示例文件](sideband.py) · [相关现行合同](../../../openspec/specs/conversation-delegation/spec.md)
