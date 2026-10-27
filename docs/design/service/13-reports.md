# 13. 用量读取与后续 Report

状态：session 内用量统计已实现，跨 session report 继续保留设计。当前增量为 [add-token-cache-statistics](../../../openspec/changes/archive/2026-10-27-add-token-cache-statistics/proposal.md)，依赖已实现的 [use-provider-model-identity](../../../openspec/changes/archive/2026-10-27-use-provider-model-identity/proposal.md)。

本章原来的“首版全局 `/report`、只汇总 input/output、不提供 session/requestId/model 明细”安排已被重新拆分。先完成下述 session 统计，跨 session 时间窗和业务耗时延期；旧字段表与 usageFinal 不能作为新实现依据。当前 session usage 只读投影原 attempt 事实，未引入跨 session 报表接口。

## 13.1 本次确定的读取范围

```text
GET /channels/{channel}/sessions/{sessionId}/usage
GET /channels/{channel}/sessions/{sessionId}/usage?requestId=<外部输入ID>
GET /channels/{channel}/sessions/{sessionId}/usage?requestId=<外部输入ID>&investigationRef=<调查引用>
```

SDK 使用同一只读投影，具体方法名由语言层决定。四种 channel 共用统计值与错误语义。响应包含 scope、snapshot、totals、byModel、byPurpose；不公开工具参数、消息正文、证据或凭证。

input/output 是完整用量，cacheRead/cacheWrite、reasoning 是分项；缺失值和明确零值不同。每个字段显示已观测总和、报告覆盖和最终确认覆盖。缓存命中率只在最终 input/cacheRead 共同样本中计算，同时返回覆盖率，不能拿未知样本的 input 稀释比率。

数值、逐字段 finalFields、边界示例和 Grow 依据统一见 [17. 模型身份与用量](../runtime/17-model-identity-and-usage.md)，公开字段以[共同增量 spec](../../../openspec/changes/archive/2026-10-27-add-token-cache-statistics/specs/usage-statistics/spec.md)为准，本章不再复制另一套 schema。

## 13.2 原事实上的只读投影

统计按固定 session 快照遍历实际 requestRef/attempt，不累加流事件、不重复加入父子小计。loop 包括全部历史轮，调查使用实际返回的 investigationRef 并通过 requestId 核对原轮次归属。模型身份取原请求的 provider/model key，不看响应别名或当前目录。

查询不写日志、修复尾部、调用模型或隐式 resume。它使用当前 session 基础读取权和原归属，不为数字汇总加载正文附件；旧业务模块、凭证或当前模型目录不可执行，不妨碍获准读取完整的历史计量。授权等待期间产生的新提交留给下一次查询，快照序号与数值始终对应。

观测用量不是账单。进程在远端调用后、本地计量提交前退出可能留下缺失值；不能补零或重新调用来填满统计。费用、显存 KV 占用、缓存驻留时间及“为什么没命中”没有观测事实，不从 token 反推。

## 13.3 延期的跨 session Report

C-10 的剩余范围继续保留为独立候选，未创建运行接口或存储：按 UTC 时间窗、channel 汇总多个 session，以及业务输入从 acceptedAt 到 terminalAt 的平均耗时。原目标路由 `/report` 尚未实现，必须另立 change 后才能冻结字段和限制，不能因本次提供 session usage 就自动交付。

后续设计须保留这些区别：

- token 按原 attempt 计量时间归窗，业务耗时按输入接纳时间归窗；迟到最终计量更新原窗口，不是封账。
- 多个 session 不天然提供原子快照，应说明各自提交边界和读取范围，重新检查当前授权。
- 总命中率由原分子/分母计算，总平均耗时按样本加权，不能平均各 channel 的平均值。
- 模型和用途分组复用本次统计值，不重新定义 cacheRead、unknown 或 final；没有独立永久费用账本。

跨 session 索引、扫描策略、时间窗上限、请求耗时指标、费用和价格换算均未进入本次合同。只有查询成本得到验证后，才评估可重建索引；不预建后台报表任务或数据库。
