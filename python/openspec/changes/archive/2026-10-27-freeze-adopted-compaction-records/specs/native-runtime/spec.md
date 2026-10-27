## ADDED Requirements

### Requirement: Python 摘要候选基础与采用结果保持原记录

Python SHALL 在原 compaction 记录上保存候选和一次采用结果。旧记录的基础字段 SHALL 不变；除整条 JSON 同值重复外，仅允许为 replacement 缺省或 null 的 object 补入字符串 replacement，其他字段必须完全相同。采用后 SHALL 拒绝任何字段改写、删除或类型改变。full、hot 及逐批独立 cold SHALL 执行同一约束，不增加第二个摘要账本。

#### Scenario: 合法首次采用
- **WHEN** 原摘要候选与结果已保存，运行时首次同批保存 replacement request 及采用引用
- **THEN** 仅补 replacement 的变化被接纳，旧候选基础不变；采用后的整值重复不改变原来源

#### Scenario: 已采用来源被另一个有效摘要替换
- **WHEN** 内部批次将已采用 compaction 的 summary 改为另一个有效 request，或改变范围、前驱、扩展字段或字段类型
- **THEN** 准备或冷重建返回 corrupt-session，未确认候选不发布，原请求和旧快照保留原摘要
