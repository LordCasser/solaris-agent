# TypeScript 实现规格

根目录 [OpenSpec](../../openspec/) 是功能、接口及可观察行为的共同合同。本目录只规定 TypeScript/Node.js 如何承接这些合同，不能用语言实现细节扩大或收窄共同语义。

- [native-runtime](specs/native-runtime/spec.md)：ESM 与结构类型、Promise/AbortSignal、Node 文件提交、协议与工具边界。
- [架构细节](../docs/architecture.md)：真实模块、当前采用机制和待办债务。
- [开发与验证](../docs/development.md)：装配、执行命令及已有验证证据。

改变共同功能或可观察语义时先修改根共同 change/spec，再补本目录受到影响的实现约束与语言文档；三语言任务和验收记录仍在根 change 及[实现矩阵](../../docs/implementation-matrix.md)维护。只涉及 TypeScript 内部结构、SDK 拼写或日志编码的 change 可在本层独立维护，不要求其他语言采用相同模块或编码；本层不得改变共同语义。这里不复制根 change 的 tasks，也不改写历史验收勾选。

在 `typescript/` 中运行 `openspec validate --specs --strict` 校验本层规格。格式校验不代表运行时测试或跨语言验收通过。

本语言的独立变更：

- [可选 MCP 子路径](changes/archive/2026-10-26-make-mcp-optional/proposal.md)已实现并归档，[验证证据](changes/archive/2026-10-26-make-mcp-optional/design.md#2026-10-26-执行证据)包含真实打包消费与运行时回归。
- [官方模型 SDK 评估](changes/archive/2026-10-26-evaluate-official-model-sdk/proposal.md)已完成并归档，结论是保留当前 fetch/SSE；33 组受控对照和独立交叉审查通过，替换前的单次发送保真约束已进入当前规格。
- [core 职责拆分](changes/archive/2026-10-26-separate-core-runtime-concerns/proposal.md)已实现并归档，唯一持久记录校验与活动执行状态分离；本地回归、打包消费者、独立源码审查与共同 HTTP/SSE、SIGKILL 验证通过，共同验收见[根实现矩阵](../../docs/implementation-matrix.md)。

- [Timeline 原生实现](changes/archive/2026-10-27-implement-timeline-branches/proposal.md)已实现、共同验收并归档，约束已合入 native-runtime；受控回归和实际 tarball 消费见语言开发记录。
- [D-J01 候选与校验优化](changes/archive/2026-10-27-optimize-journal-candidate-validation/proposal.md)已实现、对抗审查并完成共同验收后归档；原生成本与计划生命周期见语言 Journal 文档。
