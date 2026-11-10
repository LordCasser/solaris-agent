# TypeScript 文档

本目录维护 Node.js 原生实现的细节。功能与 HTTP 合同见[根共同规格](../../openspec/README.md)，三语言的职责和依赖方向见[根设计文档](../../docs/design/README.md)。

- [架构细节](architecture.md)：真实模块、结构类型与回调、Promise/AbortSignal、Node 存储、卷锁与当前依赖债务。
- [开发与验证](development.md)：SDK 装配、BYOK、HTTP、Docker、对抗性验证入口及原有历史证据。
- [TypeScript 实现规格](../openspec/README.md)：本语言原生运行时的约束与变更归属。
- [Timeline 分支与索引](timeline-branches.md)：rewind、Promise 提交边界、固定历史投影与原生验证。
- [模型身份与用量](model-identity-and-usage.md)：已实现的 provider/model、逐字段确认和统计投影。
- [会话配置](session-configuration.md)：有限选项声明、skills 目录、输入冻结与配置 API。

构建与包入口见 [TypeScript README](../README.md)。本目录不把根目标设计中的未来能力记为当前交付，也不把历史 TypeScript 验收当作跨语言完成。
