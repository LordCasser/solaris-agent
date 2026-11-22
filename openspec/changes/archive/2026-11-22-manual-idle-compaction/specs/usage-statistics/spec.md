## MODIFIED Requirements

### Requirement: 冻结请求携带执行归属

冻结的模型请求记录 SHALL 携带两个正交归属字段及所有权字段。`origin` 取 `interactive-turn`、`investigation`、`generation`、`loop-round`、`child-<kind>` 或 `manual-compaction`，表明采样的执行类别。`purpose` 取 `answer`（主回答）、`summary`（阻塞或空闲手动压缩）、`ask`（委派问答）或 `recall`（宿主启用的历史证据合成）。业务请求的 `owner` 关联发起请求的输入 requestId，委派后代沿 child 创建输入链取最近的业务输入。空闲手动摘要的 owner 关联当前会话的 operationId 与主 conversation，无所属业务输入。`origin` 与 `purpose` 不得合并。统计与活动视图 SHALL 按这三个字段和所选范围关联。

历史合成 SHALL 使用独立 requestRef，关联原 ToolCall、发起它的 answer、conversation、turn/调查及输入 owner，继承调用方冻结的完整 provider/model。session 与父子、输入、调查、loop 轮次的既有归属规则均包含该真实 attempt。各维度只计原 attempt 一次。`byPurpose` 仅在实际登记过该类 attempt 时产生 `recall` 行。模型额度按首次冻结逻辑请求在同一提交中扣除，额度查询、精读、确定性搜索、恢复再读配对结果均不得伪造模型调用。已知失败、格式拒绝、取消和结果未知仍按原逐字段统计，不能将未知消耗计为零。

手动摘要 SHALL 冻结 `origin=manual-compaction` 和 `purpose=summary`。其真实 attempt 计入 session 的 totals、byModel、byOrigin 的 `manual-compaction` 行及 byPurpose 的 `summary` 行，独立于输入树的模型额度；单输入用量不得包含该操作。

#### Scenario: 按 input 范围聚合用量
- **WHEN** 读取方以某 requestId 为范围查询用量，该输入发起过多次采样且其委派 child 也发起过采样
- **THEN** 结果只包含 owner 为该输入的记录；child 自身份发起的采样按 child 的 owner 链归属，不并入父输入除非归属链如此声明

#### Scenario: 同一输入查找两次只合成一次
- **WHEN** 一次确定性召回与另一次有辅助 attempt 的召回属于同一调查；后者发生格式错误，随后冷开再次读取已提交回执
- **THEN** 两次各占一次工具调用，逻辑模型额度只扣该次辅助请求一次；`byPurpose.recall` 只含一个 attempt，正常加入相同输入、调查和 session，保留供应商已报字段；重开不增加消耗或业务 step

#### Scenario: 操作与业务输入同名
- **WHEN** 已完成输入的 requestId 与之后空闲手动压缩的 operationId 相同，摘要产生一次 attempt
- **THEN** session 的 `manual-compaction` 和 `summary` 分组各计该 attempt 一次，查询同名输入仍返回其原用量且其剩余模型额度不变
