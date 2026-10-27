## Implementation

- [ ] 1.1 固化既有同值旧 node 与摘要来源修改的最小回归，确认公开调用入口范围。
- [ ] 1.2 选择重复 node 的一致规则，保证 prepare、publish、cold 解释同一 head。

## Validation

- [ ] 2.1 对照 full/hot/独立 cold、旧请求与旧快照、半行和失败不发布。
- [ ] 2.2 复跑 Python 原生及实际 wheel 消费；核对其他语言共同冻结语义后再归档。
