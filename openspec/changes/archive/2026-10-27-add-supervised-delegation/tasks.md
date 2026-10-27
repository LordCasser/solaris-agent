## 1. Shared contract
- [x] 1.1 先更新根 spec，明确三个生命周期原语、ask/send、IDLE、代数、权限与停止/恢复。
- [x] 1.2 核对 Grow 源码等待/通信机制并修订共同设计及旧目标设计冲突。

## 2. TypeScript
- [x] 2.1 配置、系统工具、并行 conversation、权限/代数双检查、局部停止与恢复。
- [x] 2.2 ask/send、IDLE 观测、公开流隔离、冻结请求与结果竞争。
- [x] 2.3 对抗测试、原回归及源码外分发产物消费；记录语言证据。

## 3. Python
- [x] 3.1 同步原生实现及本语言 spec/docs。
- [x] 3.2 并发、IDLE、权限、边界代数、取消、消息及恢复验证。
- [x] 3.3 原回归及源码外 wheel 消费。

## 4. Rust
- [x] 4.1 同步原生实现及本语言 spec/docs。
- [x] 4.2 并发、IDLE、权限、边界代数、取消、消息及恢复验证。
- [x] 4.3 原回归、可选 MCP、源码外 crate 消费；清理本项目 target。

## 5. Acceptance
- [x] 5.1 共享 runner 比较双模式并行创建、观测、ask 与代数；原生对抗测试覆盖取消/send、错误、调用次数、权限与恢复。
- [x] 5.2 对抗复核，更新实现矩阵和 README schema 映射；全部完成才归档。

验收证据：[根实现矩阵](../../../../docs/implementation-matrix.md)，[TypeScript](../../../../typescript/test/delegation.test.ts)、[Python](../../../../python/tests/test_delegation.py)、[Rust](../../../../rust/tests/delegation.rs)；[共享 runner](../../../../scripts/check-delegation-contract.py)。实际包消费见三语言开发/验证记录。
