## ADDED Requirements

### Requirement: 同轮失效采样与续采的计量

服务 SHALL 按原 `requestRef/attempt` 身份独立计入已经登记的旧采样和新采样，保留冻结的模型身份、`origin=interactive-turn`、`purpose=answer` 及同一业务根输入、conversation、turn 所有权。打断操作本身不登记模型调用。旧 attempt 的 `cancelled` 结算不得撤销已消耗的模型次数或抹去已观测 usage/finalFields。有界排空期间合法到达的计量仅可更新对应旧 attempt，按原字段累计快照规则结算；本地结算封口后丢弃残留回调。不得按取消、出字数或缺失最终块补零或推算最终值。`incompleteAttempts` 仅在 input 或 output 缺少最终确认时为该 attempt 增一，两项都最终确认则不因取消而增一。

服务 SHALL 从 session 实际 attempt 集合派生 `totals/byModel/byOrigin/byPurpose`。按 `requestId` 查打断输入，`pending` 或未纳入即 `discarded` 的执行范围为空；`included` 后沿既有共享 turn 归属规则可与原输入看到重叠的旧、新 answer 用量。子调查和辅助请求各按原归属链计量，不因输入认领复制 owner。冻结、重开、重复认领检查、重投或跨分支继承均不增加计数。

#### Scenario: 旧输出只有临时值

- **WHEN** T 的旧 attempt 已最终确认 input=10、仅临时报告 output=2，局部取消后新 attempt 最终确认 input=15、output=3
- **THEN** 仅考虑这两个 attempt 的 session 范围得到 attempts=2、incompleteAttempts=1、input.observed=25、output.observed=5、tokens.total=null，两次均归 answer。认领前按打断输入查为 0 次，认领后可见这两个 attempt；不将两份输入查询小计再相加

#### Scenario: 取消与最终计量分别判断

- **WHEN** 旧 attempt 的 input 和 output 均有协议最终确认后被打断，且输入树只剩零次模型额度
- **THEN** 旧 attempt 仍为 cancelled，原计数与最终字段保留，对 incompleteAttempts 贡献 0；不能以打断返还的额度派发，触发输入树共享限制时原轮按 `model-call-limit` 收尾
