## ADDED Requirements

### Requirement: Python timeline 版本与原子分叉

Python SHALL 在原 asyncio 状态所有权和单 JSONL 提交路径内实现根 [timeline-branches](../../../../../../../openspec/changes/archive/2026-10-27-add-timeline-branch-rewind/specs/timeline-branches/spec.md) 合同。safe_points、rewind、submit、abort 与 messages SHALL 使用关键字参数，interactive/workflow 新接纳和取消显式绑定 branch_id；workflow 续行 SHALL 使用 continuation=True 并省略 content/mode。

#### Scenario: 已确认分叉的等待者被取消
- **WHEN** rewind 的文件线程已取得追加所有权，调用方在确认前收到 CancelledError
- **THEN** 原所有者完成追加和 loop 发布或进入 faulted，锁不能提前释放；完整提交按原 operation_id 返回同一回执

#### Scenario: 重放包含伪造安全点
- **WHEN** 完整 JSONL 的 point 指向活动 turn 或 child end 后父 active 尚未清除的节点
- **THEN** 冷打开按 corrupt-session 拒绝，不公布为可分叉位置

#### Scenario: HTTP 原输入不因后续来源失权而改绑
- **WHEN** 原输入已经终结，后续 turn 使用的工具来源读取权被撤销
- **THEN** 句柄打开检查 owner 和基础 read，原输入、SSE、固定历史页与旧 ID 重试按各自固定范围继续授权；当前完整 view 仍拒绝失权正文，基础 read 或 owner 不成立也不得读取原输入

### Requirement: Python 可重建结构共享索引

Python SHALL 以不可变分块平衡序列保存原消息引用，以持久映射保存完整节点的记录版本，并由日志完整批次增量重建。冻结请求 SHALL 直接定位原版本，稀疏输入及具体调用归属不得以全历史正文扫描代替。共享末块 SHALL 为不可变 tuple；候选索引仅在完整追加后发布。该局部索引约束不消除原 Journal 全 dict 候选复制与完整校验成本。

#### Scenario: 相同截点连续空分叉
- **WHEN** 多个新分支沿同一旧安全点建立且未追加模型消息
- **THEN** 复用该截点原版本及消息 root，不复制完整消息列表，也不形成逐父分支展开的热态读取链

#### Scenario: 大摘要覆盖区间与固定尾部
- **WHEN** 已采用摘要覆盖大量 assistant/tool 原文，区间中只有少量必须保留的输入
- **THEN** 上下文读取跳过被覆盖正文，从稀疏引用保留输入；全部所需资源仍用原 prepared 参数重新授权
