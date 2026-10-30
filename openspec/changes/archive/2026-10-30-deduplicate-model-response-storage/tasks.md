## TypeScript
- [x] 实现唯一响应正文与历史/终态引用，更新[原生设计](../../../../typescript/docs/architecture.md)。
- [x] 大正文、转义、顺序 blocks、边界及失败/恢复回归通过。
- [x] 原生全量、类型检查、实际 tarball 源码外消费通过。

## Python
- [x] 原生响应表示消重，更新[原生设计](../../../../python/docs/architecture.md)。
- [x] 同一容量/转义/恢复合同及原生回归通过。
- [x] 实际 sdist→wheel 默认/MCP 源码外消费通过。

## Rust
- [x] 原生响应表示消重，更新[原生设计](../../../../rust/docs/architecture.md)。
- [x] 默认/MCP 回归、失败恢复、examples/fmt 通过。
- [x] 实际 crate 源码外消费通过；共同验证后清理 target。

## Acceptance
- [x] 真实本机 HTTP/SSE 三语言容量、reasoning、冷读及后续上下文对照通过。
- [x] Journal 上限不变，公开合同不变，原生边界验证覆盖 near-limit 与转义。
- [x] 相关共同回归、strict、版本/schema、diff 检查通过；更新 R02 闭环证据及实现矩阵。
- [x] 三语言实现、消费与共同验收后合入根合同并归档。

验收记录（2026-10-30）：TypeScript 380/380、类型检查、实际tarball消费；Python 480/480、默认/MCP sdist→wheel；Rust默认217、MCP222、examples/fmt、实际crate源码外消费均通过。根原136项及新增large-response 7项共143项三语言对照通过；最后的TypeScript turn快照直接定位调整后，另复验HTTP/workflow/timeline/Journal与完整原生、包消费和large-response。四个分发归档的105个运行时/类型源码文件与最终源码逐字节相同。cargo clean清理6.8GiB，保留Cargo.lock、分发包及全局缓存。验证为本地受控provider、故障与进程恢复，不增加真实provider/IAM/远端业务MCP或断电证据。
