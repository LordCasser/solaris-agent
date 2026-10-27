# Python 实现规格

本目录回答共享行为在 Python 中如何实现。跨语言功能、公开 HTTP 资源与字段、幂等、授权、停止、冻结请求及恢复语义由[根 OpenSpec](../../openspec/specs/)规定；不在这里复制一套行为合同。

当前只有一个实现能力：[native-runtime](specs/native-runtime/spec.md)。它规定 Python 数据与回调边界、事件循环所有权、日志提交、异步观察和适配器装配。设计原因见[架构](../docs/architecture.md)，运行与验证见[开发指南](../docs/development.md)。

日志进程持久性、模型 HTTP 客户端复用和[存储移出事件循环](changes/archive/2026-10-26-move-storage-off-event-loop/proposal.md)均已完成并归档，证据见[验证记录](../docs/validation.md)。当前文件操作在线程执行，session 存储锁串行检查、写入与事件循环发布；共同 HTTP/SSE/SIGKILL 检查的 13 组结果保持一致，范围见[根实施矩阵](../../docs/implementation-matrix.md)。

修改公开行为时先修改根 change，并逐语言安排实现与失败/恢复验收；Python 特有实现约束在此维护。语言局部规格校验通过不表示三语言完成，也不改变历史归档验收记录。

[Timeline 原生实现](changes/archive/2026-10-27-implement-timeline-branches/proposal.md)已完成实现、共同验收并归档，约束合入 native-runtime；协程/线程发布、持久 treap 与分块索引的验证见[验收记录](../docs/validation.md)。

[D-J01 候选与校验优化](changes/archive/2026-10-27-optimize-journal-candidate-validation/proposal.md)已完成共同验收并归档。[D-J02 同值旧节点版本绑定](changes/archive/2026-10-27-preserve-frozen-node-versions/proposal.md)已修复、完成三语言核对与对抗验证后归档；原生约束已合入 native-runtime。[D-J03 摘要采用冻结](changes/archive/2026-10-27-freeze-adopted-compaction-records/proposal.md)和 [D-J04 固定 head 来源查找](changes/archive/2026-10-27-freeze-head-local-source-lookups/proposal.md)也已分别实现，通过 full/hot/cold、源码外包消费及三语言核对后归档。当前没有 Python 活动 change。

从 `python/` 运行：

```sh
openspec validate --all --strict --no-interactive
```
