## 1. 实现

- [x] 1.1 单 JSONL 原子 node/branch/point/current/receipt，版本重建及安全点冷校验。
- [x] 1.2 SDK/HTTP 显式分支接纳、取消、固定历史页、SSE 与 workflow 新 submission 续行。
- [x] 1.3 保留原事实身份、固定 payload/摘要采用、滚动原始范围与稀疏来源。
- [x] 1.4 持久 treap、不可变分块序列及线程确认后发布；不扩大 D-J01。

## 2. 验证

- [x] 2.1 原生 A3/A4/B4、workflow 父子边界/继承事实、取消授权竞态与原 owner。
- [x] 2.2 线程写入等待者取消、半行失败/重开、伪造 point 与缺失原记录冷拒绝。
- [x] 2.3 稀疏正文访问计数、索引分配计数、80 次空分叉和共享末块隔离。
- [x] 2.4 全量 pytest、实际 sdist→wheel 源码外消费，证据见 [validation](../../../../docs/validation.md)。
- [x] 2.5 父级完成跨语言独立复核并决定共同及本语言归档。
