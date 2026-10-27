# PRD：模型身份与用量统计

状态：2026-10-27 已落实三语言实现，按两项独立 change 验收。以 Grow 为参考，拆成 [use-provider-model-identity](../../openspec/changes/archive/2026-10-27-use-provider-model-identity/proposal.md) 和 [add-token-cache-statistics](../../openspec/changes/archive/2026-10-27-add-token-cache-statistics/proposal.md)。统计依赖模型身份，二者均不依赖 rewind。

同一个模型可能通过不同 provider 调用，不同目录项也可能发送同一个 wire model。统计必须解释实际选中了哪项配置，不能把这些调用按响应中的模型字符串合并。另一方面，缓存字段缺失和命中为零是两种事实：只展示一个总百分比会掩盖数据覆盖不足。

| 编号 | 要求 |
|---|---|
| M-01 | 模型选择、授权、请求冻结和统计统一使用唯一 `providerId/modelId` 目录身份；provider 承接现有 endpoint 配置职责，不建立两份注册表 |
| M-02 | 目录身份与实际 wireModelId 区分；完整 key 精确查找，不按裸模型名、显示名、响应别名或默认 provider 回退 |
| M-03 | 请求准备时固定所选 key 与原配置，重试和恢复不随部署目录漂移；调用实例继续由 requestRef/attempt 区分 |
| U-01 | input/output 为完整 token 用量，cacheRead/cacheWrite 和 reasoning 为分项；缺失不填零，估算不进入已观测统计 |
| U-02 | 同一 attempt 的累计快照按字段覆盖、逐字段记录最终确认，重试另计；失败、取消、重启与重复上报不抹掉已提交用量 |
| U-03 | 缓存命中率使用同时具备最终 input/cacheRead 的样本，返回 token 与 attempt 覆盖率；write 未知不影响 read 的已知统计 |
| U-04 | 提供 session、外部输入和所属调查范围的只读统计，含总量、模型和用途分组；主流程、子调查和摘要按实际 attempt 各计一次 |
| U-05 | 三语言数值、缺失值、归属、授权和 HTTP 行为一致；使用实际持久快照，查询不执行、修复或补采样 |

M-01 至 M-03 承接 G-02/C-03 的配置与固定身份；U-01 至 U-05 扩展 C-08，并选取 C-10 中“已有调用事实的用量投影”。本增量首先完成 session 内统计，跨 session 时间窗 `/report` 和业务耗时仍另立 change，不把此前的目标文档标成已实现。

KV cache 在这里指供应商报告的缓存读写 token。缓存显存占用、驻留时间、命中原因、缓存控制策略、费用和账单不属于本次指标；没有对应测量就不推算。四种现有 channel 使用同一统计机制，不增加新的模型协议、后台 agent 或报表任务。
