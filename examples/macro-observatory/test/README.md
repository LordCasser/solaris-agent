# 金融示例的测试

## 范围

- 这些测试只覆盖示例自身：业务规则、数据采集、归档、HTTP 投影与 SDK 集成。
- 它们不测试 `solaris-agent` 包本身。
- SDK 的验收在仓库三语言测试树中。

## 文件

| 文件 | 覆盖范围 |
|---|---|
| `macro-service.test.ts` | 服务装配、调度轮次、报告发布、恢复与证据复用。失败轮只断言 stderr 上的公开 `retryable`，并断言重启后仍只有原输入。 |
| `macro-dashboard.test.ts` | HTTP 投影：鉴权、GET/POST 规则、错误码、静态资源与缓存头。 |
| `macro-sdk.test.ts` | 示例对 SDK 公开入口的消费（频道声明、会话提交、恢复）。 |
| `macro-changes.test.ts` | 与上一份简报的变化比较。 |
| `macro-charts.test.ts` | 图表计划 schema 与生成。 |
| `macro-data.test.ts` | 行情与指标数据的解析/规范化。 |
| `macro-deduplication.test.ts` | 来源去重与哈希。 |
| `macro-held-information.test.ts` | 待核实信息的保留与复核。 |
| `macro-held-review.test.ts` | 闭市/重开市复核流程。 |
| `macro-indicators.test.ts` | 宏观指标解析。 |
| `macro-knowledge.test.ts` | MCP 知识库服务与检索。 |
| `macro-market-session.test.ts` | 交易日历与闭市判定。 |
| `macro-market-sources.test.ts` | 行情来源与回退。 |
| `macro-trends.test.ts` | 趋势指标。 |

## 运行

- 测试通过 `npm test` 运行。
- `npm run test:package` 在临时目录用实际打包产物再跑一遍金融测试，验证包外消费。
