# 从原 attempt 投影 token 与缓存统计

## Why

现有三语言保存 usage，却没有公开统计接口；单个 usageFinal 无法区分“input/output 已确认、cacheRead 仍是之前的临时观测”。缓存命中率若把未报告值当成零，或按响应 model 合并不同接入，会产生错误结论。

对应 [U-01 至 U-05](../../../../docs/prd/model-usage.md)，扩展 C-08，选取 C-10 的已有事实用量投影。前置为 [use-provider-model-identity](../2026-10-27-use-provider-model-identity/proposal.md)及已归档的持久生成、工具事实和阻塞压缩能力；不依赖 rewind。本轮完成三语言实现与验收。

## What Changes

- 保留 input/output/cacheRead/cacheWrite/reasoning 五个可选计数，逐字段记录观测及最终确认，复用原 requestRef/attempt 事实。
- 将 Chat Completions 明确报告的 cache_write_tokens 纳入 cacheWrite；缺失保持未知，不增加协议或缓存配置开关。
- 提供 session、外部输入、所属调查范围的总量及 provider/model、purpose 分组。
- 返回缓存命中率所用分子/分母与覆盖率，区分缓存读写未知、零值、临时值和最终值。
- 明确重试、恢复、取消、摘要、子调查与 loop 多轮归属；固定快照只读，不持久维护另一套累计 ledger。

## Capabilities

### New Capabilities

- `usage-statistics`：逐字段确认、聚合口径、缓存覆盖和统一 session 读取接口。

### Modified Capabilities

- `session-service`：将既有 usage 持久记录与当前统计合同连接，明确最终确认和原事实归属。

## Impact

协议事件/attempt 的 usageFinal 调整为逐字段 finalFields，新增只读 SDK/HTTP 接口；三语言必须同步更新适配器、恢复校验与消费者。保持首次正式发布前整体、包及 schema 的 0.1.0；验收后登记 `usage-statistics@0.1.0`。旧日志不凭空补 finalFields，实施时保留原卷并明确格式切换，不增加兼容推断层。

首期是 session 内统计。旧第 13 章的跨 session `/report`、时间窗和平均耗时另立 change；本次不实现费用、价格换算、账单补拉、显存 KV 占用、cache key 命中原因、任意 groupBy、报表数据库、新模型协议或后台委派。未实现的功能不产生占位用量。
