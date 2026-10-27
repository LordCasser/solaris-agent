## 审查与验证
- [x] 更新[根合同](../../../specs/session-configuration/spec.md)的配置竞争及共享额度/重试边界。
- [x] TypeScript [配置与原子提交](../../../../typescript/src/core.ts)、[接纳竞争](../../../../typescript/test/configuration.test.ts)、[安全重放/取消/模型授权](../../../../typescript/test/configuration-audit.test.ts)和 tarball 消费。
- [x] Python [输入接纳与授权](../../../../python/src/solaris_agent/core.py)、[冻结配置投影](../../../../python/src/solaris_agent/config.py)、[配置竞争/权限/恢复回归](../../../../python/tests/test_runtime.py)及默认/MCP wheel 消费。
- [x] Rust [接纳](../../../../rust/src/core.rs)、[ask 冻结](../../../../rust/src/delegation.rs)、[配置与恢复回归](../../../../rust/tests/session_configuration.rs)、[委派预算](../../../../rust/tests/delegation.rs)及 crate 消费。
- [x] [三语言共同配置对照](../../../../scripts/check-configuration-contract.py)、原共同合同、[审查记录](../../../../docs/native-sdk-audit.md)、[实现矩阵](../../../../docs/implementation-matrix.md)与归档。
- [x] 清理本项目 Rust target 后提交。
