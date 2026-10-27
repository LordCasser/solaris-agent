## ADDED Requirements

### Requirement: TypeScript Journal 写集候选与反向完整性

TypeScript Journal SHALL 在原 Promise 队列内从已验证不可变前缀派生候选，使用现有 RecordTree 共享记录及 timeline 索引。热校验 SHALL 覆盖写集与其影响的既有约束，包括缺失引用的新建、分组成员和值变化、冻结请求、调用配对、输入/turn 边界与 compaction 来源。原完整校验 SHALL 保留用于逐行冷重建和独立物化差分。共同语义见[根存储等价性增量](../../../../../../../openspec/changes/archive/2026-10-27-optimize-journal-candidate-validation/specs/multilanguage-sdk/spec.md)。

#### Scenario: 新成员影响旧请求或旧工具历史
- **WHEN** 批次增加旧 requestRef 的 attempt、增加已终结 conversation 的调用，或改变旧请求依赖的 conversation/compaction/input
- **THEN** 原请求、工具配对及摘要来源的相关约束重新检查，与完整校验返回相同错误，不能因原记录不在写集中而通过

#### Scenario: 私有候选没有完成发布
- **WHEN** 候选校验失败、追加半行失败或完整行写完后丢失回执
- **THEN** 记录、timeline 索引、校验依赖与原提交序号保持原版本；新进程从原完整日志逐行重建决定已持久事实

#### Scenario: 成本证据分开记录
- **WHEN** 验证 attempt、request result 和 input terminal 等常规更新
- **THEN** 分别记录候选与索引的访问/分配、校验闭包与正文访问、完整重建及真实文件耗时，不以消息索引计数代替整次提交成本

## MODIFIED Requirements

### Requirement: 持久记录解释与活动执行分离

TypeScript 运行时 SHALL 在内部记录模块集中定义持久记录类型、只读投影与同一套完整性规则。重放批次 SHALL 执行完整 validator；热候选 SHALL 从已验证前缀按写集及其反向依赖执行等价规则，保留完整 validator 作为独立物化差分与冷重建 oracle。记录解释 SHALL 只依赖记录及锁定配置，不依赖 core 活动状态。Journal 继续拥有串行提交和发布边界；StoredSession 继续拥有 epoch、invocation、恢复 Promise、观察与计时器，不复制执行事实或另建调度器。

#### Scenario: 重放与运行时提交检查同一记录
- **WHEN** 冻结请求、不可变消息或工具调用配对不满足完整性规则
- **THEN** 重放和候选提交依照同一完整性规则拒绝该状态，不通过活动执行恢复、修补或忽略完整批次

#### Scenario: 关闭后的旧执行回调返回
- **WHEN** core 关闭或显式恢复后，原异步回调迟到
- **THEN** 原 StoredSession 沿既有 epoch、invocation 与 Journal 提交边界检查采用资格，记录模块不保存第二份资格或重新派发任务

### Requirement: Node timeline 版本与提交边界

TypeScript SHALL 以同一 JSONL 批次身份表示业务 head，保存独立 UUID、原 branch 与不可变前驱。Journal SHALL 在原 Promise 提交队列中构造候选，并在完整写入后一起发布记录版本、消息索引与 current。旧可变记录 SHALL 通过共享不可变 AVL root 保留版本，不给每个 head 保存一份完整 Map；热候选和 timeline 索引 SHALL 复用该不可变结构，按写集与受影响约束校验；逐行冷重建、首次热计划建立与必要历史/摘要闭包仍执行完整范围检查，成本由独立 D-J01 证据记录，不宣称所有提交或冷重建均为 O(log N)。共同行为见根 [timeline 增量](../../../../../../../openspec/specs/timeline-branches/spec.md)。

#### Scenario: 完整行伪造安全点
- **WHEN** 冷重放发现 point 元数据把活动 turn 或尚未由父级保存的 child 终态标成安全边界
- **THEN** 以与正常追加相同的记录解释拒绝损坏批次，不向公开安全点列表发布该位置
