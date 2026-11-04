## ADDED Requirements

### Requirement: Python 节点身份固定出生时记录版本

Python 的已提交 timeline head SHALL 始终绑定出生时的记录版本。Journal SHALL 在 full/hot 准备及每个完整冷重建批次内统一拒绝已提交 node ID 的再次写入，包括相同 JSON；该拒绝 SHALL 发生在文件追加及候选索引发布之前。正常新 node SHALL 保留原线程确认后发布规则，旧请求、摘要来源和旧快照不得跟随其后续记录漂移。

#### Scenario: 同值旧节点夹带后续记录
- **WHEN** 内部批次再次写入旧 node 的相同 JSON，同时写入后续摘要或其他记录
- **THEN** 整批返回 corrupt-session，原文件/序号/记录及 head 版本不变，不将校验拒绝当成追加不明故障

#### Scenario: 同 ID 不同内容
- **WHEN** node ID 已存在，新批次为其提供不同内容
- **THEN** 同样在准备时拒绝，不能用重建候选替换原版本

#### Scenario: 正常新节点追加失去回执
- **WHEN** 新 node 的追加只完成部分行，或完整行保存后返回失败
- **THEN** 原实例不发布候选版本；独立冷重建分别保留旧完整批次或恢复完整新批次，原 head 内容保持不变
