## Implementation
- [x] 先定义[根共同合同](../../../specs/session-configuration/spec.md)、配置边界和失败/恢复语义。
- [x] TypeScript [实现](../../../../typescript/src/configuration.ts)、[权限/队列/冻结恢复测试](../../../../typescript/test/configuration.test.ts)、[语言文档](../../../../typescript/docs/session-configuration.md)及公开 tarball 消费。
- [x] Python [声明与输入投影](../../../../python/src/solaris_agent/config.py)、[失败/恢复测试](../../../../python/tests/test_runtime.py)、[委派测试](../../../../python/tests/test_delegation.py)、[语言文档](../../../../python/docs/session-configuration.md)及 wheel 消费。
- [x] Rust [实现](../../../../rust/src/session_configuration.rs)、[配置恢复测试](../../../../rust/tests/session_configuration.rs)、[委派测试](../../../../rust/tests/delegation.rs)、[语言约束](../../../../rust/openspec/specs/native-runtime/spec.md)及 crate 消费。
- [x] [三语言共同配置检查](../../../../scripts/check-configuration-contract.py)及旧 HTTP、workflow、timeline、Journal、model/usage、delegation 合同；权限隔离、IDLE/停止、冻结请求、共享额度及显式恢复对抗验证。
- [x] 实际分发产物源码外消费、更新[版本映射](../../../../README.md)与[实现矩阵](../../../../docs/implementation-matrix.md)，清理本项目 Rust target 后归档并提交。
