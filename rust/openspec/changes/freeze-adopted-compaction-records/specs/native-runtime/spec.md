## ADDED Requirements

### Requirement: Rust 已采用 compaction 固定摘要身份

Rust SHALL 保持已采用 compaction 的源范围和摘要身份，使旧 request 按同一冻结引用恢复原 payload；内部重复写入不得把旧 compaction 重绑定到另一个合法 summary。完整校验、写集校验和逐批冷重建 SHALL 采用同一约束。

#### Scenario: 旧 compaction 更换合法 summary
- **WHEN** 内部批次把既有已采用 compaction 的 summary 引用从 S1 改为另一合法 S2
- **THEN** 拒绝该重绑定，旧请求、旧 Arc 快照和独立冷重建仍得到 S1 的原 payload
