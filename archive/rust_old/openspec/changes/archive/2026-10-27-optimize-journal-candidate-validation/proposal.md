# Rust Journal 写集校验

## Why

承接根 [D-J01](../../../../../openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/proposal.md)。2048 条消息、16 个冻结请求的状态提交原先完整扫描 2067 项并复制投影 34816 条消息；共享正文已经消除了候选深复制，重复完整校验仍占主要成本。

## What Changes

- 保留标准库 Arc/BTreeMap 记录表和原提交所有权，热提交复用同一逐记录规则校验写集。
- 按实际读取依赖决定旧引用是否可能失效；有影响时使用完整校验，而非只信任新 key。
- state/attempt/request 等不属于 timeline 索引的记录不复制 timeline 索引容器。
- 冷重放逐批完整校验并最终完整校验，保留独立文件重建 oracle。

## Impact

仅 Rust 内部实现；不改变公开 API、HTTP、JSONL、schema 或 0.1.0 版本，不增加依赖、产品开关、磁盘索引或启动快照。整 BTreeMap 候选复制和相关索引容器复制仍为 O(N)，本轮不引入另一套持久 map。证据与边界见 [原生设计](../../../../docs/journal-candidate-validation.md)。共同 change 由根统一验收及归档。
