## ADDED Requirements

### Requirement: Python Journal 候选按写集验证受影响约束

Python Journal SHALL 在已完整验证的前缀上复用不可变记录 root 和插入顺序，仅复制新写集的 JSON 值。热校验 SHALL 检查写集及其受影响的旧引用、消息归属、冻结请求和 timeline 安全边界；明确可变的关联 SHALL 有可重建的内存反查，不能将每个冻结 request 的所有消息复制为依赖边。原完整校验 SHALL 保留用于逐批冷重建与独立差分验证。此要求实现根 [D-J01](../../../../../../../openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/specs/multilanguage-sdk/spec.md)，不另行定义公开行为。

#### Scenario: 旧记录改变导致旧读取者失效
- **WHEN** 写集改写 conversation、branch、摘要来源或原接受正文，从而使未重写的旧 request/call/receipt 不合法
- **THEN** 热路径重查相关旧读取者，或明确回退完整校验，按原 corrupt-session 拒绝

#### Scenario: 线程追加失去回执
- **WHEN** 追加部分字节后失败，或完整行保存后返回失败，原等待者同时被多次取消并发生 close
- **THEN** 原所有者保持追加完成/故障边界，未经确认的候选和验证派生状态不发布，旧快照不变；close 等待线程及锁退出，重开由完整日志恢复

#### Scenario: 冷日志尾部掩盖中间改写
- **WHEN** 中间完整行修改了原不可变消息而最后一行恢复原值
- **THEN** 冷重建逐批完整验证并拒绝中间损坏，不能只验证最终表

## MODIFIED Requirements

### Requirement: Python 可重建结构共享索引

Python SHALL 以不可变分块平衡序列保存原消息引用，以持久映射保存完整节点的记录版本，并由日志完整批次增量重建。冻结请求 SHALL 直接定位原版本，稀疏输入及具体调用归属不得以全历史正文扫描代替。共享末块 SHALL 为不可变 tuple；候选索引仅在完整追加后发布。该局部索引约束不等同于整次提交的成本承诺；Journal 候选与受影响校验另见下述要求。

#### Scenario: 相同截点连续空分叉
- **WHEN** 多个新分支沿同一旧安全点建立且未追加模型消息
- **THEN** 复用该截点原版本及消息 root，不复制完整消息列表，也不形成逐父分支展开的热态读取链

#### Scenario: 大摘要覆盖区间与固定尾部
- **WHEN** 已采用摘要覆盖大量 assistant/tool 原文，区间中只有少量必须保留的输入
- **THEN** 上下文读取跳过被覆盖正文，从稀疏引用保留输入；全部所需资源仍用原 prepared 参数重新授权
