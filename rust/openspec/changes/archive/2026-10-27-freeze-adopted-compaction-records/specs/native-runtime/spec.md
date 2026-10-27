## ADDED Requirements

### Requirement: Rust 已采用 compaction 固定摘要身份

Rust SHALL 固定 compaction 首次保存的完整 JSON。未采用记录只 SHALL 允许原样补入首次 string replacement；已采用记录只 SHALL 允许同值重复。首次采用不得夹带 source、summary、historyId、范围、previous 或其他字段变化，采用后不得改变或删除字段。完整校验、写集校验和逐批冷重建 SHALL 采用同一约束，使旧 request 保持原 payload。

#### Scenario: 旧 compaction 更换合法 summary
- **WHEN** 内部批次把既有已采用 compaction 的 summary 引用从 S1 改为另一合法 S2
- **THEN** 拒绝该重绑定，旧请求、旧 Arc 快照和独立冷重建仍得到 S1 的原 payload

#### Scenario: 保存候选后恢复首次采用
- **WHEN** 原 span 已保存且 replacement 缺省，summary.result 保存后进程重开，再提交原 span 补首次 replacement
- **THEN** 正常采用原候选并保持所有保存字段不变；同值重试允许，夹带字段变动或采用后回退拒绝

#### Scenario: 非法中间提交后恢复原值
- **WHEN** 日志中间完整批次更换已采用 span 的字段，后续批次写回原值
- **THEN** open 与 repair 按中间批次拒绝损坏，不只验证最终值
