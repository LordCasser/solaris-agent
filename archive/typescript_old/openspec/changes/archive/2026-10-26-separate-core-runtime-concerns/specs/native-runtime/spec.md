## ADDED Requirements

### Requirement: 持久记录解释与活动执行分离

TypeScript 运行时 SHALL 在内部记录模块集中定义持久记录类型、只读投影与唯一完整性校验，使用同一校验检查重放批次和候选提交。记录解释 SHALL 只依赖记录及锁定配置，不依赖 core 活动状态。Journal 继续拥有串行提交和发布边界；StoredSession 继续拥有 epoch、invocation、恢复 Promise、观察与计时器，不复制执行事实或另建调度器。

#### Scenario: 重放与运行时提交检查同一记录
- **WHEN** 冻结请求、不可变消息或工具调用配对不满足完整性规则
- **THEN** 重放和候选提交使用同一记录校验拒绝该状态，不通过活动执行恢复、修补或忽略完整批次

#### Scenario: 关闭后的旧执行回调返回
- **WHEN** core 关闭或显式恢复后，原异步回调迟到
- **THEN** 原 StoredSession 沿既有 epoch、invocation 与 Journal 提交边界检查采用资格，记录模块不保存第二份资格或重新派发任务
