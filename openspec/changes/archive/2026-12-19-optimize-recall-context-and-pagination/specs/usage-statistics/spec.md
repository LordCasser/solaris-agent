## MODIFIED Requirements

### Requirement: 冻结请求携带执行归属
每次模型采样尝试（`attempt`）在冻结落盘时 SHALL 精确记录所属 `sessionId`、`conversationId`、`parentConversationId`、`turnId`、模型身份与用途类别（封闭 4 类：`turn`、`sideband`、`probe`、`compaction`），作为会话与对话两级 Token 计量的唯一权威事实源。

#### Scenario: 子对话与根对话的模型消耗各自独立归属且可汇总
- **WHEN** 根对话与两个子对话各自执行模型请求
- **THEN** 每条 `attempt` 均携带对应 `conversationId` 与 4 类封闭用途分类之一，既支持单对话维度明细查询，也支持整会话精确汇总

### Requirement: 父子与轮次归属
会话范围用量统计 SHALL 汇总当前 `Session` 内全部已登记 `attempt`（覆盖根对话、各层子对话、`sideband`、`probe` 与 `compaction`），并支持按单个 `conversationId`、指定子树范围或单次 `turnId` 精确筛选；父级或整会话范围直接对唯一 `attempt` 集合去重聚合，SHALL NOT 发生重复累加。未被消费即被回收的排队输入返回零执行消耗。

#### Scenario: 按父对话子树聚合与按单对话聚合互不重复计数
- **WHEN** 根对话消耗 1000 Token、子对话消耗 500 Token
- **THEN** 单查根对话返回 1000 Token，单查子对话返回 500 Token，整会话聚合精确返回 1500 Token
