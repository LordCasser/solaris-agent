# 金融示例测试套件（`test/`）

本目录包含 `macro-observatory` 示例应用的单元与集成测试，覆盖金融业务规则、数据采集与规范化、SQLite 归档、只读 HTTP API 以及对 `solaris-agent` SDK 公开入口的集成消费。SDK 核心运行时自身的契约测试位于仓库根目录的 `typescript/test/`、`rust/tests/` 与 `python/tests/`。

## 测试文件清单

| 文件 | 覆盖范围 |
| --- | --- |
| `macro-service.test.ts` | 服务装配、周期调度、报告发布、自动纠偏、中断恢复、证据快照复用与失败轮次 `stderr` 告警验证。 |
| `macro-real-smoke.test.ts` | 真实模型在 `macro-hourly` 上执行一个调查轮，用生产工具读取超限合成快照，验证每页字节、终页标志、报告格式与证据引用。[运行方式](../README.md#真实模型单轮冒烟) |
| `macro-dashboard.test.ts` | HTTP API 投影：Bearer 鉴权、`GET`/`POST` 方法与参数校验、结构化错误码、静态资源服务与缓存安全头。 |
| `macro-sdk.test.ts` | 示例对 `solaris-agent` 公开包入口的消费验证（频道声明、会话提交、历史会话分页导入与退役）。 |
| `macro-changes.test.ts` | 与上一份有效简报的增量变化比较及安静时段（Quiet Round）判定。 |
| `macro-charts.test.ts` | 图表计划 Schema 校验、跨量级同基日归一化与散点图相关性计算边界。 |
| `macro-data.test.ts` | 行情报价、历史指标与检索摘录的解析、规范化及上下文预算裁剪。 |
| `macro-deduplication.test.ts` | 新闻来源 URL 规范化去重与小时简报事务级去重（`report_duplicates`）。 |
| `macro-held-information.test.ts` | 休市期间待核实信息（`held_information`）的入档、去重与展示投影。 |
| `macro-held-review.test.ts` | 重新开市后的参考行情对比（`reopeningObservations`）与结构化复核消费事务。 |
| `macro-indicators.test.ts` | 宏观与市场历史指标解析。 |
| `macro-knowledge.test.ts` | 内置金融知识库 MCP 服务（鉴权、中文检索、目录边界与防路径穿越）。 |
| `macro-market-session.test.ts` | 全球周末休市窗口（含夏令时切换）与自定义 `SOLARIS_MARKET_CLOSURES` 区间合并判定。 |
| `macro-market-sources.test.ts` | 多源参考行情抓取、单位换算与失败回退。 |
| `macro-trends.test.ts` | 主页三组固定跨资产趋势序列生成与基期对齐规则。 |

## 运行方式

- `npm test`：编译示例应用并运行上述全部测试。
- `npm run test:package`：在系统临时目录中仅安装生产依赖与 `vendor/` 下的 SDK 打包产物，脱离仓库源码树运行全部金融测试，验证真实包消费行为。
