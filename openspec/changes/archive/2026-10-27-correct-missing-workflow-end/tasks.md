## 1. Shared Contract

- [x] 1.1 明确遗漏 end 的有限纠正、原子推进与恢复合同，不扩展通用 resume。
- [x] 1.2 更新共同模型脚本，检查原文/反馈、候选、调用次数和既有公开行为。

## 2. TypeScript

- [x] 2.1 在原 Promise 调度与提交边界实现纠正，更新语言 spec 和 [架构说明](../../../../typescript/docs/architecture.md)。
- [x] 2.2 验证成功、持续遗漏、恢复、停止、权限与压缩，更新 [开发记录](../../../../typescript/docs/development.md)。
- [x] 2.3 全量回归、类型检查及实际 tarball 源码外消费通过。

## 3. Python

- [x] 3.1 在原 asyncio 执行与提交边界实现纠正，更新语言 spec 和 [架构说明](../../../../python/docs/architecture.md)。
- [x] 3.2 验证成功、持续遗漏、恢复、停止、权限与压缩，更新 [验收记录](../../../../python/docs/validation.md)。
- [x] 3.3 全量回归及实际 sdist 构建 wheel 的源码外消费通过。

## 4. Rust

- [x] 4.1 在原 Tokio 执行与提交边界实现纠正，更新语言 spec 和 [架构说明](../../../../rust/docs/architecture.md)。
- [x] 4.2 验证成功、持续遗漏、恢复、停止、权限与压缩，更新 [开发记录](../../../../rust/docs/development.md)。
- [x] 4.3 默认/MCP 回归、实际 crate 源码外消费与示例构建通过；共同检查后清理本项目 target。

## 5. Acceptance

- [x] 5.1 独立对抗复核并修复必要问题，三语言共同 workflow 与 HTTP 检查通过。
- [x] 5.2 更新 [实现矩阵](../../../../docs/implementation-matrix.md) 与审查证据，保持初始 0.1.0 映射；全部完成后合并规格并归档。

## Acceptance — 2026-10-27

- TypeScript 全量 227/227、类型检查及实际 tarball 消费 1/1 通过；Python 全量 189 项、默认及 MCP 的 sdist→wheel 源码外消费通过；Rust 默认 102 项、MCP 107 项、实际 crate 默认 2 项/MCP 3 项消费、示例构建及 fmt 通过。
- 最终代码同轮共同 workflow 15 项及 HTTP 13 项通过；前者比较实际 payload 的原文/反馈、调用次数、候选及工具事实，后者包含 SSE、取消与 SIGKILL 恢复。
- 独立审查验证并修复反馈来源、授权等待期间子期限优先级及已成功 child 恢复顺序。三语言覆盖原结果、纠正提交与下一冻结请求边界，Python 另验证真实 SIGKILL。详见 [审查记录](../../../../docs/native-sdk-audit.md)。
- 本地四个分发归档内 71 个运行时/构建文件与最终源码逐字节一致；保持初始 0.1.0，未发布。共同检查完成后清理 Rust target 5.0 GiB，保留 Cargo.lock、分发包及全局缓存。
- 以上为受控模型、本机/MCP fixture、文件与进程恢复验证，不增加真实 provider、IAM、容器或主机断电验收声明。
