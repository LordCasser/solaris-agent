## ADDED Requirements

### Requirement: Python 节点身份固定出生时记录版本

Python 的已提交 timeline head SHALL 始终绑定出生时的记录版本。重复同值 node 不得让该 head 的原请求、摘要来源或旧快照改用后续 root；准备、发布和独立冷重建 SHALL 对重复 node 采用一致规则。

#### Scenario: 同值旧节点夹带后续记录
- **WHEN** 内部批次再次写入旧 node 的相同 JSON，同时写入后续摘要或其他记录
- **THEN** 原 head 的已绑定版本保持不变，或整个批次被一致拒绝；不得在校验成功后重绑定旧 head
