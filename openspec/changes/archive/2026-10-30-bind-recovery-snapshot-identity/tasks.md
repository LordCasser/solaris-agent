## TypeScript
- [x] 修复存储扫描对象资格与结构性生命周期顺序，更新原生设计。
- [x] A授权门闩下删除/同ID重建/close回归及明确新resume通过。
- [x] 全量、类型检查、实际tarball源码外消费通过。

## Python
- [x] 修复扫描对象资格与创建/删除/close协作，更新原生设计。
- [x] 公开A/B门闩、受控I/O关闭及明确新resume回归通过。
- [x] 全量及实际sdist→wheel默认/MCP源码外消费通过。

## Rust
- [x] 核对现有Arc快照与storage gate，补相同公开门闩及明确新resume回归。
- [x] 默认/MCP、examples/fmt及实际crate源码外消费通过。

## Acceptance
- [x] 三语言相同对象替换时序、相关共同回归、版本/strict/diff检查通过。
- [x] 更新追审状态和实现矩阵，合入共同合同后归档；target留给随后参数修复的共同验收后统一清理。

验收（2026-10-30）：TS383/383、check、实际tarball消费；Python482/482、实际sdist→wheel默认/MCP串行消费；Rust默认/MCP全量、examples/fmt、实际crate解包默认/MCP消费者（含公开恢复身份回归）通过。根HTTP15、storage-ownership7、session-management11、rebind10共43项三语言一致。新增恢复授权门闩、同ID新对象close/明确新resume、结构I/O关闭及授权不持全局门回归通过。target留给后续参数修复最终统一清理。
