# 金融示例测试套件（`test/`）

本目录包含 `macro-observatory` 示例应用的单元与集成测试（v2 纯净契约），覆盖多领域金融业务规则、数据采集与规范化、跨轮次主线自动接力追索、SQLite v2 归档与无损备份迁移、只读 HTTP API 以及对 `solaris-agent` SDK 公开入口的集成消费。SDK 核心运行时自身的契约测试位于仓库根目录的 `typescript/test/`、`rust/tests/` 与 `python/tests/`。

## 测试文件清单

| 文件 | 覆盖范围 |
| --- | --- |
| `macro-service.test.ts` | 服务装配、周期调度、报告发布、自动纠偏、中断恢复、证据快照复用、上下文压缩与失败轮次 `stderr` 告警验证。 |
| `macro-real-smoke.test.ts` | 真实模型在 `macro-hourly` v2 上执行调查轮，用生产工具分页读取超限合成快照，验证每页字节、终页标志、v2 报告格式与证据引用。[运行方式](../README.md#真实模型单轮冒烟) |
| `macro-dashboard.test.ts` | HTTP API 投影：Bearer 鉴权、`/api/latest` 活跃主线与 `/api/threads` 主线账本、`GET`/`POST` 方法与参数校验、结构化错误码、静态资源服务与 CSP 安全头。 |
| `macro-sdk.test.ts` | 示例侧 `budgetedChatCompletions` 长推理流式预算，`solaris-agent@0.8.0` 声明式存储、`lockScope: 'session'` 多实例并发、动态 `toolPool` / `updateSurface` / 三层会话覆盖 / `listTools` / `sideband` 双模式、`TaskBoard` / `onBeforeSettle` / `forkSession` 公开包集成，以及 `macroProfiles` 的 `compaction.toolsMode: 'disabled'`、旧 v4 会话跳过与 `status()` 工具观测验证。 |
| `macro-changes.test.ts` | 与上一份有效简报的增量变化比较（含基准品种阈值与主线盯盘个股 `2%` 阈值）及安静时段（Quiet Round）判定。 |
| `macro-charts.test.ts` | v2 必填图表计划 Schema 校验、跨量级同基日归一化与散点图相关性计算边界。 |
| `macro-data.test.ts` | v2 报告结构与各国结构去重校验、`tracking_threads` 跨轮累计与旧库 `*_v1_backup` 无损迁移、十大检索通道及 FMP/Yahoo 行情解析。 |
| `macro-deduplication.test.ts` | 新闻来源 URL 规范化去重与小时简报事务级去重（`report_duplicates`）。 |
| `macro-held-information.test.ts` | 休市期间待核实信息（`held_information`）的入档、去重与开市复核门控。 |
| `macro-held-review.test.ts` | 重新开市后的参考行情对比（`reopeningObservations`）与结构化复核消费事务。 |
| `macro-indicators.test.ts` | 宏观与市场历史指标（腾讯股指日线、SPDR GLD、FRED 利率/利差/VIX）解析。 |
| `macro-knowledge.test.ts` | 内置金融知识库 MCP 服务（鉴权、中文检索、目录边界与防路径穿越）。 |
| `macro-market-session.test.ts` | 全球周末休市窗口（含夏令时切换）与自定义 `SOLARIS_MARKET_CLOSURES` 区间合并判定。 |
| `macro-market-sources.test.ts` | 多源参考行情抓取、单位换算与异常防注入回退。 |
| `macro-pursue.test.ts` | 主动跨领域与产业链追索工具（`macro_pursue`）、美股/板块日线探针、纠偏期快照锁定、模型投影统计预计算及跨轮次 `activeThreads` 自动接力盯盘验证。 |
| `macro-trends.test.ts` | 主页四组固定跨资产趋势序列（主要股市、黄金商品、美元方向汇率、科技算力与美债信用锚）生成与基期对齐规则。 |

## 运行方式

- `npm test`：编译示例应用并运行上述全部测试。
- `npm run test:package`：在系统临时目录中仅安装生产依赖与 `vendor/` 下的 SDK 打包产物，脱离仓库源码树运行全部金融测试，验证真实包消费行为。
