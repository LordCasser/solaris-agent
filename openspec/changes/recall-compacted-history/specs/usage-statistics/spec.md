## MODIFIED Requirements

### Requirement: 冻结请求携带执行归属

冻结的模型请求记录 SHALL 携带两个正交的归属字段与一个所有权字段。`origin` 取 `interactive-turn`、`investigation`、`generation`、`loop-round` 或 `child-<kind>`，表明发起采样的执行类别。`purpose` 取 `answer`（主回答）、`summary`（阻塞压缩）、`ask`（委派问答）或 `recall`（已获宿主启用的历史证据合成）。`owner` 是发起该请求的输入 requestId，委派后代请求沿 child 创建输入链取最近的业务输入。`origin` 与 `purpose` 不得合并。统计按范围聚合与活动视图的执行关联 SHALL 以这三个字段为依据，不得以会话全量代替范围。

历史合成 SHALL 使用独立 requestRef，关联原 ToolCall、发起它的 answer、conversation、turn/调查及输入 owner，继承调用方冻结的完整 provider/model。session 与父子、输入、调查、loop 轮次的既有归属规则均包含该真实 attempt。各维度只计原 attempt 一次。`byPurpose` 仅在实际登记过该类 attempt 时产生 `recall` 行。模型额度按首次冻结逻辑请求在同一提交中扣除，额度查询、精读、确定性搜索、恢复再读配对结果均不得伪造模型调用。已知失败、格式拒绝、取消和结果未知仍按原逐字段统计，不能将未知消耗计为零。

#### Scenario: 按 input 范围聚合用量
- **WHEN** 读取方以某 requestId 为范围查询用量，该输入发起过多次采样且其委派 child 也发起过采样
- **THEN** 结果只包含 owner 为该输入的记录；child 自身份发起的采样按 child 的 owner 链归属，不并入父输入除非归属链如此声明

#### Scenario: 同一输入查找两次只合成一次
- **WHEN** 一次确定性召回与另一次有辅助 attempt 的召回属于同一调查；后者发生格式错误，随后冷开再次读取已提交回执
- **THEN** 两次各占一次工具调用，逻辑模型额度只扣该次辅助请求一次；`byPurpose.recall` 只含一个 attempt，正常加入相同输入、调查和 session，保留供应商已报字段；重开不增加消耗或业务 step
