# 金融示例服务端模块（`src/macro/`）

本目录包含 `macro-observatory` 示例应用的全部服务端金融业务逻辑与装配代码（v2 纯净契约）。本模块仅从 `solaris-agent` 包根入口导入公开 API，自行维护多领域频道声明、跨市场与产业链数据采集、跨周期持续追踪主线账本、内置 MCP 知识库、SQLite 归档、只读 HTTP 投影与生命周期管理。

## 模块文件清单

| 文件 | 职责说明 |
| --- | --- |
| `types.ts` | 时间窗口常量与 v2 纯净业务类型定义（七大区域、五维事件领域、六大跨界传导通道、各国内生结构诊断 `structuralBackdrop`、持续追踪主线账本 `threads`、证据快照、图表计划、留档复核等）。 |
| `channels.ts` | 使用 `defineProfile`（`completion.mode: 'strict'` + `submit_turn_output` 原位校验闭环、显式 `toolPool: { mode: 'locked' }`、长周期上下文压缩启用 `context.compaction.toolsMode: 'disabled'` 省略工具 Schema 并折叠工具历史、180s 流与工具看门狗、有界并发工具批次 `toolScheduling.maxConcurrentTools: 4` 与可选 `taskBoard`）声明 `macro-hourly` 与 `macro-daily` 两个研究 Profile，定制四维深度研究提示词及精准纠偏反馈。 |
| `service.ts` | 应用装配核心：创建 `AgentServer`（支持可选透传 `storage?: StorageOptions` 兼容旧布局或自定义锁名）、启动期优雅跳过旧非 v5 会话（`409 session-schema-unsupported`）、维护宿主侧 `hourly`/`daily` 非重叠周期调度与崩溃恢复续跑、装配带 `heartbeat()`/`reportProgress()` 活性上报的 `macro_snapshot` 与线程安全的 `macro_pursue` 主动追索工具、接入 MCP 知识源、按节拍同步归档并提供只读 `status()`（含实时 `activeHeadline`、`session.listTools()` 工具态汇总、`toolCatalogCount` 与可选 `taskBoard` 进度摘要）。 |
| `pursue.ts` | 主动跨领域与全产业链追索工具定义与参数校验：支持在初稿调查中按需追加七大区域专题检索、探测美股/ADR/行业 ETF 实时报价与 30 日 K 线（如 `NVDA`、`TSM`、`ASML`、`AVGO`、`MSFT`、`SMH`）及检索金融知识库，并将核验后的证据幂等并入当轮快照。 |
| `main.ts` | 进程入口：加载并校验环境变量、启动内置知识库 MCP 服务、初始化业务服务与 HTTP 监听、处理退出信号。 |
| `http.ts` | 只读 HTTP API 与静态资源服务：无参读取使用 `GET`（含 `/api/latest` 活跃主线与 `/api/threads` 追踪主线全账本），带筛选或寻址参数的读取使用 `POST`（`/api/reports/queries`、`/api/reports/lookups`、`/api/market-history/queries`），统一错误体与缓存安全头。 |
| `protocol.ts` | 示例侧流式传输预算适配封装：在 SDK 协议之上控制逐帧与累计体积上限。 |
| `store.ts` | SQLite v2 持久化归档（基于 `node:sqlite`）：负责报告、证据快照、跨周期持续追踪主线表（`tracking_threads`）、预测评分、重复项标记与待核实留档信息（`held_information`）的事务读写，并在发现旧版表结构时自动无损备份至 `*_v1_backup`。 |
| `changes.ts` | 当期快照与上一份已发布简报的增量对比（涵盖基准品种、主线盯盘个股 `2%` 异动阈值及利率/信用利差基点变化），支持安静时段（Quiet Round）判定。 |
| `report.ts` | 模型候选输出的 Ajv 严格 v2 JSON Schema 校验、各国内生结构去重、追踪主线唯一性核查、来源引用边界绑定、预测基线核对与自动纠偏校验。 |
| `charts.ts` | 图表计划 Schema 校验、单篇聚焦图渲染序列纯函数，以及四组固定跨资产趋势主题（主要股市、黄金与大宗商品、美元方向汇率、科技算力与美债信用锚）生成。 |
| `indicators.ts` | 宏观与辅助历史指标（腾讯股指日 K 线、SPDR GLD 历史存档、FRED 美债名义/实际利率、通胀预期、高收益债利差与 VIX）解析与规范化。 |
| `market-data.ts` | 跨资产与核心产业链参考行情抓取（腾讯 A 股/美股个股与行业 ETF 实时及 30 日 K 线、新浪连续 CFD 等）、机构级标的中文映射、时区转换与单位换算。 |
| `market-session.ts` | 全球周末休市窗口（纽约时间周五 17:00 至周日 17:05，自动处理夏令时）与自定义休市区间判定。 |
| `sources.ts` | DeepSeek Search 十大跨区域多领域基准通道（覆盖美/中/欧/日/全球政策、财政信用、IPO/套现流动性、AI/半导体供应链、日元套息与地缘航道）、中央部委 `.gov.cn` 噪音过滤、标题镜像去重及定向追索探针。 |
| `held-review.ts` | 休市期间待核实信息的留档、开市参考行情前后对比（`reopeningObservations`）与复核消费逻辑。 |
| `knowledge.ts` | 内置只读金融知识库 MCP 服务（Streamable HTTP），提供 Markdown 文档列表、检索与全文读取。 |
| `demo.ts` | 离线演示模式装配：使用内存 SQLite 数据库与完整 v2 跨领域追踪演示样本，不访问外部模型、数据源或正式数据卷。 |

## 失败轮次处理与单输入约束

- **单次告警**：当某轮调查进入 `failed` 终态时，宿主在当次进程的归档同步中向 `stderr` 输出一行结构化告警（包含 `sessionId`、`requestId`、`code`、`scheduledAt` 与公开的 `retryable` 标记；非模型错误导致 `retryable` 缺席时记为 `absent`）。
- **失败轮次不原地重投**：每个定时轮次的证据快照主键 `snapshotId(sessionId, scheduledAt)` 严格绑定原调度时点。当轮次因外部传输超时或模型错误进入 `failed` 终态（非进程重启导致的 `recovered-interrupted`）时，宿主仅记录一次告警并保持原调度节拍，不在同一调度点追加重复输入；仅在进程崩溃中断（`recovered-interrupted`）时在启动恢复阶段显式续跑保留完整上下文的未完成轮次。
