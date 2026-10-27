## 1. 测量与实现

- [x] 1.1 分离 dict 条目复制、旧值共享/新值 JSON clone、持久 map/sequence 分配、full/hot/cold 校验计数和 CPU 时间。
- [x] 1.2 复用持久结构保存候选与插入顺序，实现明确受影响约束及有界内存反向依赖。
- [x] 1.3 保留原完整 validator/cold oracle，按线程确认后统一发布验证派生状态。

## 2. 验证

- [x] 2.1 真实分支、workflow 工具、压缩日志逐批合法/损坏写集与独立完整 Journal 对照；旧快照及独立 cold 结果相同。
- [x] 2.2 mutable 旧引用反查、消息归属、坏中间行、partial 与 complete-write 丢回执不发布候选。
- [x] 2.3 全量 pytest、原重复 CancelledError/close/授权竞争回归、实际 sdist→wheel 源码外默认及 MCP consumer。
- [x] 2.4 Rust peer 只读对抗审查及父级跨语言验收，完成后再决定归档。
