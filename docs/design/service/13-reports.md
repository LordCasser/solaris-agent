# 13. Report API

report 从已提交记录统计 token 用量与业务请求平均耗时，不承担轨迹、诊断日志或实时进度。执行轨迹与运行日志单独见[第 14 章](14-observability.md)。

## 13.1 首版统计范围

首版只提供 token 用量及业务请求平均耗时，支持按 channel 查看。工具次数、委派活动、压缩结果从 transcript 和现有状态 API 查看；不在 report 中再建一套状态计数。

submission 保存 acceptedAt；处理终态和时间保存在 turn 或 generation/workflow 检查点，discarded 时间保存在输入投递记录。统计时由这份关联取得 terminalAt，不给同一 turn 的每个输入重复写结果。attempt 保存 recordedAt、usage、usageFinal，均随对应事实同批提交，幂等重试和恢复不重置。UTC 时间用于筛选，不以 HTTP/SSE 时长计量。

| 返回项 | 定义 |
|---|---|
| tokens.attempts | 已登记的模型 attempt 数，包括主/子对话、摘要、ask、权限分类和重试；不等于供应商确定收到的请求数 |
| tokens.input / output | 各返回 `{ observed, reportedAttempts }`：已提交值之和及报告该字段的 attempt 数 |
| tokens.incompleteAttempts | usageFinal 不为 true，或 input/output 任一未知的 attempt 数 |
| tokens.total | 仅当全部 attempt 的 input/output 均为最终已知值时返回两者之和，否则 null |
| requests.finished | 筛选范围内已经终结的业务输入数，包含成功、失败、取消及未使用便 discarded；loop 实施后包括定时接纳输入，不含 child 内部输入 |
| requests.timed | finished 中具备有效耗时的样本数 |
| requests.averageDurationMs | 有效样本的 `(terminalAt - acceptedAt)` 总和除以 timed；没有样本时为 null |

这里统计每条业务输入从接纳到取得结果或 discarded 的等待时间，不是 turn 吞吐量。同一 turn 纳入三条输入，形成三个不同 acceptedAt、同一结果 terminalAt 的样本；不把它们算成三次模型执行。耗时包含排队、工具、子工作等待及离线恢复时间，不代表模型延迟或仅成功请求的平均耗时。尚未终结的输入不参与平均值；时钟倒退或时间缺失的记录不作为有效样本，不能填零。并行子调用的耗时不相加到业务耗时里；输入结束后继续的提前摘要会增加 token，但不改变输入终态时间。

loop 的每个已接纳轮形成一个业务输入样本；首次外部输入就是第一轮，不能重复计数。时间仍从 acceptedAt 起算，不计接纳前的周期等待；跳过的时间点没有输入或样本。各轮及调查的 usage 沿原 attempt 只计一次，不统计整个长期 session 的“完成耗时”。report 本身仍是独立待实现能力，loop 不以它为前置依赖。

usage 的归一、缓存/reasoning 分项及缺失值以第 8.3 节为准。report 首版只汇总 input/output，不返回 cache、reasoning 或按模型/purpose 分组；原始字段仍保留在 transcript 中。某字段完全没有观测时 observed=null；整个范围没有 attempt 时 observed=0、reportedAttempts=0、incompleteAttempts=0、total=0。已知局部值可以展示，但不能用估值补齐，不重复加上缓存或 reasoning。统计是已观测消耗，不是账单、金额或费用硬限额。

## 13.2 一个统计入口

```text
GET /report?from=<UTC时间>&to=<UTC时间>&channel=<可选channel名>
```

from/to 必填，使用 UTC ISO 8601 时间，范围为 `[from,to)`，须满足 from < to，最长 31 天。channel 省略时统计当前主体获准访问的业务 channel；明确指定不存在或无权访问的 channel 分别返回 404/403。channel 可由当前注册表或已保存 session 的归属识别，缺少旧执行模块不意味着历史统计不存在。未知参数及非法范围返回 400。内部反馈分析 channel 只有相应授权主体才能纳入，不因共享 core 混入业务统计。

入口使用一个普通服务函数 `readReport({ principal, from, to, channel? })`。不提供任意 groupBy、SQL、session/requestId 筛选或独立报表任务。首版不提供 session report 路由；单项工作排查使用现有 session 查询与获授权的 transcript。

响应形状示意：

| 响应部分 | 内容 |
|---|---|
| scope | from、to 及可选 channel |
| snapshot | 读取开始与结束时间 |
| totals | 总用量及业务输入耗时统计 |
| channels | 各 channel 的同口径统计 |

这是待实现接口的语义分组，具体字段在相应共同 change 中冻结。

tokens/requests 按第 13.1 节返回。channels 每个纳入的 channel 一项，即使该时间范围没有记录也返回空统计。totals 从同一批记录计算，token 按已知值合并、覆盖次数和缺失计数累加；全范围有 attempt 但某字段全部未知时，该字段仍为 null，不能因某个空 channel 的零值把它变成已知零。任一 attempt 不完整时 totals.tokens.total 为 null；平均耗时按样本总和/样本数计算，不平均各 channel 的平均值。指定单个 channel 时 totals 与该行相同。

时间筛选有两个明确口径：token 按 attempt.recordedAt，业务耗时按输入 acceptedAt。返回这些记录在读取边界的最新已提交值。跨月输入的调用可能分布在多个时间窗；迟到 usage 更新原 attempt 所在时间窗，已接纳输入后来终结也会更新原窗口的耗时。因此本接口不是封账报表，两个统计不声称代表完全相同的一批工作。

## 13.3 聚合、恢复与权限

session 内按 `(requestRef, attempt)` 折叠最新已知 usage，再求和；跨目录索引键包含 channel/sessionId。重发另记 attempt，已保存结果的读取不增加消耗；旧调用缺失的结果保留未知。不能累加流中的每个累计快照，也不能将 child 总量重复加到已包含 child 的 session 总量。

所有模型调用按请求记录所在的 channel/session 归集，包括手动压缩。generation 和 workflow 的直接请求、调查/委派 turn、压缩及通信均按各自 requestRef/attempt 计一次，无需主 conversation 汇总。ask 使用目标模型但归发送方工具；send 本身不采样，其可选 permission 分类仍归发送方，目标后续生成归目标 turn。独立反馈分析归自己的 channel/session。原始归属仍保留，report 不增加第二套可写归属账本。

读取先固定当前授权范围内的 session 列表，再逐 session 固定一个已提交边界；各 session 已固定边界之后的提交留给下一次查询。readStartedAt/readFinishedAt 表示读取区间，不宣称跨 session 原子快照。report 沿用第 4.3 节的只读边界，只依赖通用持久记录及当前统计范围的读取授权，不要求旧业务实现或 BYOK 凭证可执行。它直接投影时间、归属及 usage，不先导出 transcript、不加载正文附件，也不调用模型。

JSONL 是事实来源，首版可直接聚合。SQLite 仅在查询成本需要时作为可重建索引：记录投影与 commitSeq 同事务更新，按原键覆盖，不累加计费；索引快照不等于选定提交边界时回读原日志，不增加索引版本体系。扫描限制缺省 100000 条持久记录、5 秒；超限返回 503 `report-query-limit`，不返回部分结果冒充总量。

基础统计沿用 session 读取权限，允许汇总该 session 的主/子工作用量；这不赋予内部材料的诊断/分析读取权限。反过来，有权读取某项内部材料也不意味着可统计其他用户的全部 session，不增加一套报表角色或授权框架。

统计前过滤 session 读取权限；跨用户统计需另有管理授权，channel 使用权不等于全部用户的统计权限。响应前复核请求主体、选中的 channel 和纳入的 session，空统计也不能跳过 channel 授权检查：明确撤权返回 403，授权服务暂不可用而无法确认时返回 503，中途删除返回 409，不返回旧聚合。已过滤的其他用户记录不参与统计或错误详情。所读持久记录无法解析，或统计所需的时间、归属和 attempt 引用损坏时查询失败，不跳过后宣称完整；usage 缺失按未知处理。与统计无关的附件未读取不影响数值，但报表成功不证明整份 transcript 可用。删除 session 后清除索引，后续汇总随之减少；不建立独立永久账单。

## 13.4 验收与后续范围

| 条件 | 预期 |
|---|---|
| blocked 的 session 已有历史成功输入 | 授权读取原结果，不将它重新标为未完成或触发执行 |
| 冷查询遇到未完成尾行或结构损坏 | 只读完整提交；损坏报错，不修复、不派发执行 |
| 接纳/终态提交前后崩溃，输入重复提交 | 时间与状态同时存在或同时不存在；原时间不重置 |
| 一个 channel 无调用，另一个调用 usage 全未知 | 整体仍未知，不被空行的零值污染 |
| usage 重复上报、恢复重发、索引重建 | 原 attempt 折叠一次；重发新增，未知不补零 |
| 两个 channel 使用相同局部 ID | 索引不覆盖，按 channel 分开汇总 |
| 主/子对话、ask、分类、压缩并行 | 每个 attempt 只计一次，不重复加入父汇总 |
| 请求失败但 usage 完整，或成功却无 usage | 前者计量，后者标不完整；估值不混入 |
| 两个 channel 的有效耗时样本数不同 | 总平均按样本加权，不平均两行均值 |
| 断连、重启、跨月、输入终结后摘要完成 | 时间与用量仍按上述归档规则统计 |
| 能读 session 但不能读内部正文，或正文附件不可用 | 可按授权返回基础统计，不输出或校验无关正文 |
| 授权服务暂不可用 | 查询失败，不使用旧授权或返回空统计 |
| 查询中撤权、删除、索引不符或扫描超限 | 拒绝、回读或明确失败，不泄露或返回部分总量 |

模型/purpose 明细、session/requestId 报表、首字和排队耗时、工具/压缩聚合、百分位、费用与账单对账均暂不实现，后续按实际需求增加。不要为这些项目预建路由、计时记录或聚合框架。运行时验收待实现，本章只规定合同。
