## TypeScript
- [x] 扩展响应/消息/call参数编码与原身份验证，保留prepared快照，更新原生设计。
- [x] 200k/490k/520k、转义/多调用、冷恢复、parse一次、事实分片及文件故障回归通过。
- [x] 原生全量、类型检查和实际tarball源码外消费通过。

## Python
- [x] 扩展canonical响应与call引用，复用preparedArtifact并校验原身份，更新原生设计。
- [x] 同容量、恢复、分片、停止及真实IO错误回归通过。
- [x] 原生全量及实际sdist→wheel默认/MCP源码外消费通过。

## Rust
- [x] 原生响应/消息/call参数消重和prepared快照落地，更新原生设计。
- [x] 默认/MCP、容量/恢复/失败回归、examples/fmt通过。
- [x] 实际crate默认/MCP源码外消费通过。

## Acceptance
- [x] 真实本机HTTP/SSE大工具参数共同对照及相关共同回归通过，三语言可观察结果一致。
- [x] 正文失败/恢复探针与同ID重建反例转换成正常断言，审查状态/实现矩阵更新。
- [x] 版本/schema/strict/diff与实际分发源文件核对通过，共同验收后清理target，合入合同并归档。

验收（2026-10-30）：TS387/387、check及实际tarball消费者；Python487/487、实际sdist→wheel默认/MCP串行消费者；Rust默认/MCP全量、fmt、全examples、实际crate解包默认/MCP消费者通过。16组152项共同对照最终复验一致，含新增9项真实HTTP/SSE工具参数对照；四个正文故障探针通过。105个分发源码文件逐字节匹配，整体/包/11项schema仍0.1.0；完成共同验收后cargo clean清理target 8.3GiB，保留锁文件、dist/sdk和全局缓存。
