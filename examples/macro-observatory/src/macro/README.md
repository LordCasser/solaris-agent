# 金融示例服务端模块（`src/macro/`）

本目录包含 `macro-observatory` 示例应用的全部服务端金融业务逻辑与装配代码。本模块仅从 `solaris-agent` 包根入口导入公开 API，自行维护频道声明、外部数据采集、内置 MCP 知识库、SQLite 归档、只读 HTTP 投影与生命周期管理。

## 模块文件清单

| 文件 | 职责说明 |
| --- | --- |
| `types.ts` | 时间窗口常量与共享业务类型定义（证据快照、简报、行情报价、知识条目、图表计划、留档复核等）。 |
| `channels.ts` | 使用 `defineLoopChannel` 声明 `macro-hourly` 与 `macro-daily` 两个周期频道，绑定分析员模型、`macro_snapshot` 工具、`end` 输出 Schema 与轮次推进规则。超限快照按 `read_artifact` 回执的 `nextOffset` 续读至 `done`。 |
| `service.ts` | 应用装配核心：创建 `AgentServer`、通过 `macroSnapshotTool` 将证据采集与模型投影装配为 `macro_snapshot`、接入 MCP 知识源、提交首轮输入、按节拍同步归档、计算 `macroImplementationHash` 并提供只读 `status()`。 |
| `main.ts` | 进程入口：加载并校验环境变量、启动内置知识库 MCP 服务、初始化业务服务与 HTTP 监听、处理退出信号。 |
| `http.ts` | 只读 HTTP API 与静态资源服务：无参读取使用 `GET`，带筛选或寻址参数的读取使用 `POST`（`/api/reports/queries`、`/api/reports/lookups`、`/api/market-history/queries`），统一错误体与缓存安全头。 |
| `protocol.ts` | 示例侧流式传输预算适配封装：在 SDK 协议之上控制逐帧与累计体积上限。 |
| `store.ts` | SQLite 持久化归档（基于 `node:sqlite`）：负责报告、证据快照、预测评分、重复项标记与待核实留档信息（`held_information`）的事务读写与分页查询。 |
| `changes.ts` | 当期快照与上一份已发布简报的增量对比，生成变化候选摘要，支持安静时段（Quiet Round）判定。 |
| `report.ts` | 模型候选输出的 Ajv JSON Schema 校验、来源引用一致性核查、预测基线核对与自动纠偏反馈构造。 |
| `charts.ts` | 图表计划 Schema 校验及基于不可变快照行情/指标生成前端渲染序列的纯函数。 |
| `indicators.ts` | 宏观与辅助历史指标（如指数日 K 线、SPDR GLD 历史存档、OECD 指标）解析与规范化。 |
| `market-data.ts` | 跨资产参考行情抓取（FMP、腾讯、新浪连续 CFD 等）、单位换算与回退处理。 |
| `market-session.ts` | 全球周末休市窗口（纽约时间周五 17:00 至周日 17:05，自动处理夏令时）与自定义休市区间判定。 |
| `sources.ts` | DeepSeek Search 政策与市场新闻检索、URL 规范化去重、内容哈希与来源引用映射。 |
| `held-review.ts` | 休市期间待核实信息的留档、开市参考行情前后对比（`reopeningObservations`）与复核消费逻辑。 |
| `knowledge.ts` | 内置只读金融知识库 MCP 服务（Streamable HTTP），提供 Markdown 文档列表、检索与全文读取。 |
| `demo.ts` | 离线演示模式装配：使用内存 SQLite 数据库与内置固定样本，不访问外部模型、数据源或正式数据卷。 |

## 失败轮次处理与单输入约束

- **单次告警**：当某轮调查进入 `failed` 终态时，宿主在当次进程的归档同步中向 `stderr` 输出一行结构化告警（包含 `sessionId`、`requestId`、`code`、`scheduledAt` 与公开的 `retryable` 标记；非模型错误导致 `retryable` 缺席时记为 `absent`）。
- **不在原会话补提交**：Loop 频道每个会话仅接纳初始外部输入（再次提交不同 `requestId` 会被拒绝为 `input-limit`），且证据快照主键 `snapshotId(sessionId, scheduledAt)` 严格绑定原调度时点。因此无论是瞬态传输错误还是不可重试错误，宿主均只记录告警，等待下一固定调度周期自然推进。
