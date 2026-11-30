## MODIFIED Requirements

### Requirement: 冻结请求携带执行归属
每次模型采样尝试（`attempt`）在冻结落盘时 SHALL 精确记录所属 `sessionId`、`conversationId`、`parentConversationId`、`turnId`、模型身份与用途类别（如主循环推理、旁路采样、上下文压缩或召回合成），作为会话与对话两级 Token 计量的唯一权威事实源。

#### Scenario: 子对话与根对话的模型消耗各自独立归属且可汇总
- **WHEN** 根对话与两个子对话各自执行模型请求
- **THEN** 每条 `attempt` 均携带对应 `conversationId` 与用途分类，既支持单对话维度明细查询，也支持整会话精确汇总

### Requirement: 父子与轮次归属
会话范围用量统计 SHALL 汇总当前 `Session` 内全部已登记 `attempt`（覆盖根对话、各层子对话、`sideband`、压缩与召回合成），并支持按单个 `conversationId`、指定子树范围或单次 `turnId` 精确筛选；父级或整会话范围直接对唯一 `attempt` 集合去重聚合，SHALL NOT 发生重复累加。未被消费即被回收的排队输入返回零执行消耗。

#### Scenario: 按父对话子树聚合与按单对话聚合互不重复计数
- **WHEN** 根对话消耗 1000 Token、子对话消耗 500 Token
- **THEN** 单查根对话返回 1000 Token，单查子对话返回 500 Token，整会话聚合精确返回 1500 Token

### Requirement: 共同 session usage 读取接口
三语言原生 SDK SHALL 提供统一的编程级用量读取接口（不再绑定特定 HTTP 路由路径），支持整 `Session` 范围或按 `conversationId` / `turnId` 过滤，返回 `{ scope, snapshot: { commitSeq }, totals, byModel, byConversation, byPurpose }`，分组按字典序稳定升序排列，未知指标显式表示为 `null`。

#### Scenario: 空会话或新建未采样对话返回确定性零值结构
- **WHEN** 宿主对刚创建尚未发起模型请求的 `Session` 调用用量查询接口
- **THEN** 返回最新 `commitSeq` 快照、零值 `totals` 及空的分组数组

### Requirement: 统计读取的快照与当前授权
调用 `Session` 用量统计读取接口 SHALL 基于同一持久物理快照原子汇总全会话或指定对话范围的 Token 消耗与缓存命中率，直接向宿主返回精确统计结果，SHALL NOT 按业务主体或数据血缘对统计数字执行动态遮罩或拦截。

#### Scenario: 原子读取整会话与指定对话的缓存命中统计
- **WHEN** 宿主调用用量查询接口读取整会话或某子对话的累计用量
- **THEN** 无需传入鉴权回调即可获得与底层 `attempt` 持久记录严格一致的输入、输出与缓存命中 Token 统计

### Requirement: 同轮失效采样与续采的计量
当流式采样因同轮打断（`interrupt`）或重试而中止并启动新采样时，运行时 SHALL 保留旧 `attempt` 实际已确认消耗的计量记录并与新 `attempt` 独立并列登记在同一 `conversationId` 与 `turnId` 名下，SHALL NOT 因采样取消而抹除实际已发生的模型调用成本，也 SHALL NOT 按输出字符数臆测推算未确认的最终 Token 值。

#### Scenario: 打断半截流式输出后重采时两次 attempt 均如实入账
- **WHEN** 第 1 次模型尝试已确认消耗输入 Token 后被打断，随即发起第 2 次采样完成本轮
- **THEN** 该轮统计如实包含两次 `attempt` 的实际消耗记录
