# D-J02：固定旧节点出生时的版本

## Why

D-J01 对抗审查发现 `Indexes.prepare()` 遇到已存在 node 的同值写入时仍重建版本 root。完整和优化 validator 都接受原 node JSON，但准备时读取旧 root，发布后却替换成新 root，导致旧冻结 payload 改变或无法读取，独立冷重建又拒绝该日志。

该问题存在于 D-J01 之前的基线。公开 `_Stored._commit()` 总是生成新 UUID head，复现需要内部 Journal 批次。红测和完整验证见 [记录](../../../../docs/journal-candidate-validation.md)。

## What Changes

- Python 对已提交 node ID 的再次写入统一返回 `corrupt-session`，包括相同 JSON。
- 检查位于 full、hot 和 cold 共用的 `Indexes.prepare()`，在追加和索引发布前拒绝整批；保留原 head 的版本、摘要来源和旧快照。
- 验证正常新 head、同批其他事实、独立冷重建、半行/完整行丢回执及显式恢复与 rewind。

## Capabilities

### Modified Capabilities

- `native-runtime`：Python 冻结节点版本的重复写入约束。

## Impact

本 change 处理 Python 原生实现。Rust 同行也复现同值旧节点重建授权资源 root，按其 Arc/path 结构保留已有绑定；两语言内部重复编码策略不同，共同语义均为旧 head 内容固定。TypeScript 已有 head 唯一性检查，并补充独立验证。跨语言证据与归档由父级维护。

不增加公开 API、持久文件、开关、兼容层或 schema/包版本；保持 `0.1.0`。含重复 node 的内部 JSONL 现在在冷重建时明确拒绝，不迁移这类损坏日志。其他不含 node 改写的冻结来源问题另列债务，不借本 change 扩大实现。
