# Solaris Macro Observatory 应用与部署指南

`examples/macro-observatory/` 是基于 `solaris-agent` SDK 构建的自包含 Node.js 宏观金融监测应用。业务频道声明、金融数据源采集、知识库服务、报告归档与前端页面均由本应用维护；周期调度、模型与工具执行以及状态恢复由已安装的 `solaris-agent` SDK 提供。服务端源码位于 `src/macro/`，编译产物位于 `dist/src/macro/`，测试位于 `test/macro-*.test.ts`。

日常构建、类型检查、测试与容器打包均以本目录为工作目录。`.env`、持久化数据目录、`node_modules` 与 `dist` 属于本地运行与构建产物，不纳入版本控制。

## 1. SDK 包消费与版本更新

本应用从包根 `solaris-agent` 导入 `createAgentServer`、`defineLoopChannel`、`defineTool` 及公开类型。生产依赖固定为 `vendor/solaris-agent-0.3.0.tgz`，由 `package-lock.json` 锁定完整性。打包基线、摘要与更新步骤见 [vendor/README.md](../vendor/README.md)。

- **历史会话交接**：服务启动时通过携带当前 `principal` 的 `listSessions` 分页扫描 `macro-hourly` 与 `macro-daily` 两个频道的历史会话，先将已完成的终端结果幂等导入 SQLite 归档，再调用 `stopSession` 停止旧计划。
- **实现摘要计算**：`macroImplementationHash` 综合计算金融应用编译产物、已安装 SDK 的运行时文件以及应用锁文件。当业务代码或 SDK 包字节发生变化时，摘要随之改变，宿主自动完成旧计划退役与新计划启动。
- **独立包消费验证**：`npm run test:package` 在编译应用后，于系统临时目录执行 `npm ci --omit=dev` 仅安装生产依赖，复制编译产物与测试文件运行完整回归，验证无仓库源码树条件下的包消费行为与实现摘要敏感性。

## 2. 启动与环境变量配置

需要 Node.js 24+。本地快速验证页面与离线流程：

```sh
npm ci
npm test
npm run demo
```

浏览器打开 `http://127.0.0.1:3000`，无需填写令牌即可连接演示环境。演示模式使用内存数据库与示例材料，不发起模型调用或外部数据请求，也不启动后台定时调查。

真实运行前请复制 `.env.example` 为 `.env`，配置模型、数据服务与访问凭证，随后执行 `npm run build && npm start`。若配置了本地 `SOLARIS_KNOWLEDGE_DIR`，启动前需确保该目录存在（如 `mkdir -p knowledge`）。

| 环境变量 | 说明 |
| --- | --- |
| `SOLARIS_API_TOKEN` | 页面 HTTP API 与内置知识库 MCP 共用的 Bearer 令牌（至少 24 字符）；浏览器仅在内存中保存 |
| `SOLARIS_ENDPOINT` / `SOLARIS_MODEL` / `SOLARIS_LLM_KEY` | 支持工具调用的 OpenAI Chat Completions 兼容端点、模型名称与 API 密钥 |
| `SOLARIS_CONTEXT_TOKENS` | 模型实际支持的上下文窗口上限（至少 `65536`，默认 `1000000`） |
| `SOLARIS_MAX_OUTPUT_TOKENS` | 单次请求最大输出 token（至少 `4096`，默认 `131072`，含推理 token） |
| `SOLARIS_OUTPUT_LIMIT_FIELD` | 输出上限字段名，默认 `max_completion_tokens`；部分兼容接口（如智谱 BigModel）使用 `max_tokens` |
| `DEEPSEEK_API_KEY` | DeepSeek Search（`POST /v1/tools/search`）政策与市场新闻检索密钥 |
| `SOLARIS_MARKET_PROVIDER` | 主行情源，默认 `fmp`；可显式配置为 `yahoo`（实验性选项） |
| `FMP_API_KEY` | Financial Modeling Prep API 密钥（默认行情模式下必填） |
| `SOLARIS_TIMEZONE` | 当天边界计算与前端展示时区，默认 `Asia/Shanghai` |
| `SOLARIS_DATA_DIR` | 持久化数据目录；本地默认 `data`，容器内固定为 `/data` |
| `HOST` / `PORT` | 本地监听地址与端口，默认 `127.0.0.1:3000`；容器内固定监听 `0.0.0.0:3000` |
| `SOLARIS_KNOWLEDGE_DIR` | Markdown 知识库目录；Compose 宿主机路径默认 `./knowledge`，容器内只读挂载至 `/knowledge` |
| `SOLARIS_MCP_PORT` | 同进程知识库 MCP 服务端口，默认 `3001` |
| `SOLARIS_BIND_ADDRESS` | Compose 宿主机端口绑定地址，默认 `127.0.0.1` |
| `SOLARIS_HTTP_PORT` / `SOLARIS_MCP_HOST_PORT` | Compose 宿主机映射的 HTTP 与 MCP 端口，默认 `3000` / `3001` |
| `SOLARIS_MARKET_CLOSURES` | 额外验证的全局休市或停发窗口 JSON 数组（含时区 ISO 时间戳），默认 `[]` |

服务启动后自动接纳小时与每日两个 Loop 频道的首轮执行，无需保持浏览器打开。容器化运行命令如下：

```sh
docker compose up -d --build
docker compose logs -f macro
docker compose down
```

> **注意**：一个持久化数据卷在同一时刻只能由单个容器实例挂载读写，请勿扩容副本数。停止服务请使用 `docker compose down`，切勿附加 `-v` 参数以免误删持久化数据卷。

## 3. 示例 Web API 约定

Web API 是本示例自身的只读 HTTP 投影，不属于 `solaris-agent` SDK 公共契约。

API 仅使用 `GET`（及 `HEAD`）与 `POST`：不携带任何参数的读取使用 `GET`；任何带筛选条件、分页游标或资源 ID 寻址的读取均通过 `POST` 请求体传递 JSON 参数。所有读取接口均不触发后台会话同步、报告发布或任务取消。

| 方法 | 路径 | 请求体 | 成功响应 |
| --- | --- | --- | --- |
| `GET` | `/healthz` | 无 | `{ status, mode }` |
| `GET` | `/api/status` | 无 | 服务运行状态与调度投影 |
| `GET` | `/api/latest` | 无 | 最新有效简报、最新非休市行情趋势与待复核信息投影 |
| `GET` | `/api/activity` | 无 | 会话活动与计数投影 |
| `GET` | `/api/reports` | 无 | 默认报告列表（`limit = 30`） |
| `POST` | `/api/reports/queries` | `{ kind?, before?, limit?, day? }` | `{ items, next }` |
| `POST` | `/api/reports/lookups` | `{ id }` | 单篇报告详情；不存在返回 `404` |
| `POST` | `/api/market-history/queries` | `{ symbol, days? }` | 指定品种历史行情序列；不存在返回 `404` |
| `GET` / `HEAD` | `/`、`/assets/*` | 无 | 前端静态资源；不存在返回 `404` |

### 请求校验与错误码

- **鉴权**：除 `/healthz` 与静态资源外，非演示模式下的 `/api/*` 均要求 `Authorization: Bearer <SOLARIS_API_TOKEN>`（采用定长 `timingSafeEqual` 校验），缺失或无效返回 `401` 并附带 `WWW-Authenticate: Bearer`。
- **方法与查询串约束**：`GET` / `HEAD` 若携带查询字符串或非空请求体返回 `400 invalid-query`；`POST` 若携带查询字符串同样返回 `400 invalid-query`。已知路径上的其他 HTTP 方法返回 `405` 及 `Allow` 响应头。
- **请求体校验**：`POST` 必须声明 `content-type: application/json`（否则返回 `415 unsupported-media-type`），正文上限为 64KiB（超出返回 `413 body-too-large`），且顶层必须为 JSON Object（语法错误或非对象类型返回 `400 invalid-body`）。
- **字段与取值校验**：包含未定义字段返回 `422 unknown-field`（`details` 列出未知字段名）；字段类型、枚举或范围不合法返回 `422 invalid-value`：
  - `kind`：仅限 `'hourly'` 或 `'daily'`；
  - `before`：大于等于 1 的安全整数；
  - `limit`：1 至 100 的整数（默认 30）；
  - `day`：真实存在的 `YYYY-MM-DD` 日期字符串，按服务配置时区过滤；
  - `symbol`：1 至 128 字符的非空字符串；`days` 为 1 至 30 的整数（默认 7）；
  - `id`：非空字符串。
- **缓存与安全头**：API 与入口 HTML 设置 `cache-control: no-store`；带内容哈希的 JS/CSS/字体资源启用不可变长缓存与按需 gzip 压缩；所有响应均携带 `X-Content-Type-Options: nosniff`、`Referrer-Policy: no-referrer` 与严格的同源 `Content-Security-Policy`（`script-src 'self'`）。

## 4. 前端工作台与图表渲染规范

前端工作台基于 React、Vite、shadcn/ui 基础组件与 Recharts 构建，保持“当期简报 → 本篇聚焦分析图 → 跨资产整体趋势 → 报价与折叠政策证据”的阅读动线。

### 简报聚焦图（Report Charts）

每份新简报输出并持久化结构化的 `charts` JSON 计划。模型根据当轮分析命题选择指标、比较方式、时间窗口与结论说明；前端通过受限组件注册表渲染（仅支持共同基日折线、同单位价格线、收益散点、日变动柱状图及网格布局，不执行任意代码或外部数据请求）。

- **不可变快照数据源**：图表数值完全取自该篇简报绑定的不可变证据快照，模型不直接输出坐标点数值。回看历史简报时严格渲染当时的快照序列，不混入后续新采集的数据。
- **跨量级比较与统计约束**：
  - 跨价格量级或不同点位体系的序列比较时，必须取所有主序列共同存在观测的日期交集，并以最早共同观测日为基期（归一化为 `100`）；
  - 不同计量单位的指标不得共用同一价格纵轴；百分比水平指标（如实际利率）不得按 `100` 基期做指数化缩放，须作为共享时间轴的独立单位子图展示；
  - 散点图基于相邻共同观测日的实际变化率绘制，有效配对样本不少于 5 对时才渲染图形，不少于 10 对时才计算并展示 Pearson 相关系数 $r$；
  - 严禁对缺失观测做线性插值、前值填充或未来价格路径外推。

### 独立整体趋势区（Live Market Trends）

主页底部的固定趋势区包含“主要股市”、“黄金与商品”、“主要汇率”三组趋势图，数据取自 `/api/latest` 的 `market` 字段（即最新一份非休市证据快照）。

- 当某轮小时检查因无重大增量信息而跳过发布，或简报正在纠偏中时，已采集的最新非休市行情仍会更新主页整体趋势；休市期间的空行情快照不会覆盖最后一份有效行情。
- 每组趋势图最多取最近 30 个自然日，以组内序列的最早共同观测日归一化为 `100`，其后保留各序列各自的真实观测日期并集，每条曲线独立延伸至其最新观测点，不做跨序列截断或尾部填充。
- 外汇序列统一按美元计价方向归一化（欧元、英镑取倒数后计算基期指数）；黄金采用 SPDR GLD 官方每股净值（NAV），WTI 原油与铜保留连续 CFD 参考标记。

## 5. 数据源与内置金融知识库 MCP

### 政策与市场检索（DeepSeek Search）

每轮采集通过 DeepSeek Search（`POST /v1/tools/search`）执行五组检索：美国官方、中国官方、欧盟官方、全球国际机构以及全球市场反应。前四组通过 `site:` 语法限制在对应政府、央行与国际组织域名（受 128 Unicode 字符查询长度限制时自动按域名分批），优先检索最近 24 小时增量；当官方站点无当期结果且处于交易时段时，自动补查最近一周背景并记录当期检索缺口。所有来源保留原始 URL 与发布时间（缺失记为 `null`，排除未来时间戳），并在归档中严格区分采集时间与原发布时间。

### 行情与辅助历史指标

- **FMP 主行情**：通过官方 `stable/quote` 接口（使用请求头 `apikey` 认证，密钥不进入归档 URL）采集主要汇率（EUR、CNY、JPY、GBP）、主要股指（标普 500、纳斯达克、沪深 300、恒生、Euro STOXX 50）及大宗商品（黄金、WTI、布伦特、铜）参考报价。
- **免费公开参考序列与回退**：
  - **沪深 300**：腾讯行情接口及公开日 K 线（上海时间 15:00 收盘）；
  - **WTI 原油与 COMEX 铜**：新浪财经连续 CFD 参考报价与公开日 K 线（铜价由美分/磅转换为美元/磅，明确标注为连续 CFD 参考而非特定交割月期货）；
  - **标普 500、纳斯达克、恒生指数历史日线**：腾讯公开日 K 线（按纽约/香港收盘时刻解析并自动处理夏令时）；
  - **SPDR Gold Shares (GLD)**：SPDR 官方历史存档 CSV，分别解析持金吨数（仅含观测日期）与纽约时间 10:30 的每股净值（USD/share）。

### 内置金融知识库 MCP

应用在同一进程内通过官方 MCP SDK 的 Streamable HTTP 协议暴露只读知识库服务（默认端口 `3001`，路径 `/mcp`，使用 `Authorization: Bearer <SOLARIS_API_TOKEN>` 鉴权）。工具名为 `finance_knowledge`，支持三种操作：

```json
{"action": "search", "query": "货币政策 汇率 传导", "limit": 6}
{"action": "list", "limit": 200}
{"action": "read", "path": "monetary-policy-transmission.md"}
```

服务仅索引 `SOLARIS_KNOWLEDGE_DIR` 下的 Markdown 文件，跳过隐藏文件与符号链接，禁止路径穿越。每轮采集检索最多返回 6 篇相关文档摘录及 16 位内容指纹；知识库材料仅允许用于传导机制分析，不得冒充当期政策新闻来源。

## 6. 轮次执行、质量门禁与业务规则

`macro-hourly`（每小时）与 `macro-daily`（每 24 小时）以首次接纳时刻为调度锚点，长任务不重叠执行，错过的调度点自动跳过。

1. **不可变证据快照**：模型在每轮调查中调用 `macro_snapshot` 工具完成新闻、行情与知识采集，生成绑定 `(sessionId, scheduledAt)` 的不可变快照；同一轮次内的重试或纠偏直接复用该快照，不重复请求外部接口。模型可见的快照正文超限时，SDK 0.3.0 在截断处给出 `read_artifact` 参数。分析员用同一 `artifactRef` 读取快照，按每页的 `nextOffset` 继续，收到 `done=true` 后调用 `end` 提交结构化结果。
2. **归档前自动纠偏**：初稿提交后，业务层使用 Ajv 校验 JSON Schema，并核对来源引用 ID、预测基线报价、图表计划与开市复核绑定。若校验未通过，任务将具体错误诊断与可用来源对照表反馈给模型修正（含初稿最多尝试 3 次），纠偏状态通过 Runtime checkpoint 持久化。三次尝试仍不合格则本轮标记失败，保留上一份有效简报。
3. **安静时段跳过（Quiet Rounds）**：在交易时段内，若本轮既无带发布时间的新增重要事件、无超过阈值的行情异动，也无待复核的休市线索，模型可提交 `skipped: true` 结果；宿主保存证据快照与审计记录，但不生成重复简报或新预测。
4. **小时简报去重（Report Deduplication）**：`report_duplicates` 表支持在单事务中将无实质增量事实的历史重复小时简报归并至保留报告。列表查询、日期过滤、最新简报与后续上下文摘要自动排除已标记重复的简报；按 ID 精确查询与预测校准结算仍可读取原始记录。
5. **全球周末休市留档与开市复核**：
   - 默认在纽约时间周五 17:00 至周日 17:05（根据 `America/New_York` 自动处理夏令时）以及 `SOLARIS_MARKET_CLOSURES` 配置的全局休市窗口内暂停发布简报与预测；
   - 休市期间轮次仅检索最近 24 小时重要事件（不请求行情与知识库），模型返回 `held: true`，通过来源校验的新增重要线索存入 `held_information` 表并在工作台展示为“待核实”；
   - 市场重新开市后的小时轮次将待复核线索（每轮最多带入 12 条）与留档前后的同品种有效报价对比（`reopeningObservations`）一并注入快照；仅当小时简报实际引用该线索、绑定有效开市行情并完成结构化复核（`consistent` / `not_observed` / `insufficient`）且成功发布时，才在同一事务中将该线索标记为已处理。
6. **失败轮告警与不补提交原则**：若某轮会话因外部传输超时或配额耗尽进入 `failed` 终态，宿主在归档同步时向 `stderr` 输出单行结构化告警（含 `sessionId`、`requestId`、`code`、`scheduledAt` 与 `retryable`），不在原 Loop 会话上追加新外部输入，由下一固定周期自然推进。

## 7. 七天预测与每日校准计分

每份正常发布的小时简报包含针对核心跟踪品种的 7 天方向判断（`up` / `down` / `range`）、变动阈值百分比（`thresholdPct`）、主观概率（`confidence`）与发布时刻基线报价。

`macro-daily` 每日校准任务逐项检查未结算的历史预测：
- 观察期未满 7 天时仅记录最新观测，不提前结算；
- 满 7 天后，使用到期后 24 小时窗口内采集到的同源、同品种有效参考报价判定命中（`outcome = 1`）或未命中（`outcome = 0`），并计算 Brier 误差项 $(\text{confidence} - \text{outcome})^2$；
- 若到期窗口内缺失有效报价或品种序列发生切换，则标记为不可评分（`unscorable`）；
- 所有校准结论一旦发布即不可篡改，后续轮次不得回写历史阈值、基线价格或已结算评分。

## 8. 容器化部署与安全升级规程

在生产服务器上升级应用或 SDK 包时，必须保持 Docker Compose 项目名与持久化数据卷不变，按以下顺序操作：

```sh
# 1. 备份完整持久化数据卷（包含 observatory.sqlite 与 runtime 目录）
ssh <user>@<host> 'mkdir -p <备份目录> && \
  docker run --rm -v <数据卷名>:/data:ro -v <备份目录>:/backup alpine \
  tar czf /backup/data-before-upgrade-$(date +%Y%m%d-%H%M).tar.gz -C /data .'

# 2. 同步更新后的应用源码与 vendor 包（保留服务器上的 .env 与 knowledge/ 目录）
rsync -rltz --delete \
  --exclude node_modules --exclude dist --exclude .env --exclude knowledge \
  examples/macro-observatory/ <user>@<host>:<项目目录>/

# 3. 使用原项目名与原数据卷重建并启动容器
ssh <user>@<host> 'cd <项目目录> && docker compose -p <项目名> up -d --build'

# 4. 验证健康检查与服务状态
ssh <user>@<host> 'curl -fsS http://127.0.0.1:3000/healthz'
```

若升级涉及 Runtime 存储格式变更，应在步骤 2 前使用备份数据卷在断网隔离容器（`--network none`）中验证旧会话扫描、结果导入与停止逻辑；如需回滚，执行 `docker compose -p <项目名> down`（不加 `-v`），恢复步骤 1 的备份归档并使用旧镜像重新启动。
