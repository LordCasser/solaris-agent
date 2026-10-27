# D-J03：已采用 compaction 的记录不可变约束

## Why

[D-J02](../2026-10-27-preserve-frozen-node-versions/proposal.md) 审查另发现独立问题：内部 Journal 可以把旧 compaction 的 summary 引用改为另一个已存在合法 summary。full/hot/各自 cold 都接受，但原 request 的 payload 通过该 compaction ID 渲染出新摘要；旧 Arc 快照仍输出旧摘要。它不依赖重复 node，不能把本次 node root 修复描述为消除所有冻结违规。

公开 runtime 的 `Stored::compact` 以 source requestRef 创建 span，同 ID 存在时按原状态复用，首次采用只补写 replacement；当前未发现公开入口改写已采用 span。复现需要内部 Journal 批次。

## What Changes

- compaction 保存后固定整条原记录，只允许尚未采用时原样补入首次 replacement。
- 已采用 compaction 只允许同值重复，不能更换或删除 source、summary、historyId、范围、previous、replacement 或其他原字段。
- 在共同 validator 应用一致的 full/hot/cold 约束，验证旧请求、分叉、滚动摘要和两阶段恢复。

## Capabilities

### Modified Capabilities

- `native-runtime`：Rust 已采用 compaction 的冻结记录约束，遵循已有根 [timeline 冻结请求合同](../../../../../openspec/specs/timeline-branches/spec.md)。

## Impact

独立于已完成 D-J02，不改变公开 API、HTTP、JSONL、schema、依赖或初始 0.1.0 版本；不增加 typed compaction 实体、采用索引或第二账本。
