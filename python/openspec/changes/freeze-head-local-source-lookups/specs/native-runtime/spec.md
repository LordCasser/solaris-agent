## ADDED Requirements

### Requirement: Python 冻结版本的来源定位局限于原 head

Python 的冻结 payload 来源查找 SHALL 使用其固定 head 可达的原输入与完整记录引用，不得因共享全局 turn 索引后来指向新 key 而访问该版本之外的来源。热准备、发布后读取、旧 snapshot 及独立冷重建 SHALL 对同一来源关系作一致判断。本要求仅作为未实施 change 的目标，不声明当前已满足。

#### Scenario: 新输入复用旧 turn 身份
- **WHEN** 内部批次新增 input key 并复用已有冻结 payload 的 turnId，原 head 不含新增 key
- **THEN** 原 payload 的来源保持固定，或该批次被一致拒绝，不在确认后让旧 snapshot 抛出缺失新 key 的异常
