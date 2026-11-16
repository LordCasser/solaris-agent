# Solaris Macro Observatory 金融应用

本目录是基于 `solaris-agent` SDK 的自包含 Node.js example。业务 channel、金融数据源、知识库、报告归档与页面由本应用维护；调度、模型/工具执行和恢复由安装的 SDK 提供。源码位于 `src/macro/`，构建产物位于 `dist/src/macro/`，测试位于 `test/macro-*.test.ts`。

从本目录运行 `npm ci`、`npm run check`、`npm test` 和 `npm run test:package`。容器配置也以本目录为构建上下文；`.env`、数据、`node_modules` 和 `dist` 均为本地运行产物，不属于 example 源文件。

## 通过 SDK 包更新核心

本应用从包根 `solaris-agent` 导入 `createAgentServer`、`defineLoopChannel`、`defineTool`、`hashArtifacts` 和公开类型。当前生产依赖是本地 `0.1.0` tarball，来源与更新命令见 [vendor/README.md](../vendor/README.md)。正式发布后改用 registry 的明确版本并更新锁文件，业务 import 不变，不合并或复制核心源码。

启动时通过带当前 principal 的 `listSessions` 分页读取两个 channel 的旧 session，先导入完成结果，再停止旧计划。业务测试直接验证快照材料转换，不读取 SDK 的工具映射或其他内部状态。`implementationHash` 包含金融编译目录、实际安装的 SDK 运行文件和应用锁文件；即使初始包号仍是 `0.1.0`，实现字节变化也会改变摘要，并沿用既有的新计划/旧计划处理规则。升级不会自动越过未完成工作的原实现依赖检查。

`npm run test:package` 构建金融应用后，在临时目录用 `npm ci --omit=dev` 安装生产依赖，只复制金融产物和金融测试，验证实际包消费及 SDK 文件变化对摘要的影响。验证不读取 `.env`、正式数据卷或线上服务。Docker 构建阶段需要 `vendor/`，运行阶段只携带金融编译产物和生产依赖。

## 启动

需要 Node.js 24+。先检查页面与离线流程：

```sh
npm ci
npm test
npm run demo
```

打开 `http://127.0.0.1:3000`，不填令牌，点击连接。演示使用内存数据库和虚构材料，不请求模型或外部数据，不启动定时调查，也不接触正式数据卷。

真实运行先复制 `.env.example` 为 `.env`，配置模型、数据服务和页面凭证，然后运行 `npm run build`、`npm start`。本地启动时，若设置了 `SOLARIS_KNOWLEDGE_DIR`，先确保目录存在（默认路径可用 `mkdir -p knowledge` 创建）；Compose 会为缺失的默认宿主目录创建空目录。

| 配置 | 说明 |
| --- | --- |
| `SOLARIS_API_TOKEN` | 页面/API 与知识 MCP 共用的 Bearer 凭证，至少 24 字符；浏览器只在内存保存 |
| `SOLARIS_ENDPOINT` / `SOLARIS_MODEL` / `SOLARIS_LLM_KEY` | 支持工具调用的 Chat Completions 服务、模型和密钥 |
| `SOLARIS_CONTEXT_TOKENS` | 填模型实际支持的上下文，至少 65536；默认与示例 1000000 |
| `SOLARIS_MAX_OUTPUT_TOKENS` | 至少 4096；默认与示例 131072，即 128K（包含推理 token） |
| `SOLARIS_OUTPUT_LIMIT_FIELD` | 默认 `max_completion_tokens`；项目原 BigModel 接口使用 `max_tokens` |
| `DEEPSEEK_API_KEY` | DeepSeek Search 政策与市场背景检索凭证 |
| `SOLARIS_MARKET_PROVIDER` | 默认 `fmp`；可显式选 `yahoo` 实验接口 |
| `FMP_API_KEY` | 默认模式必填；账号须有相应指数、外汇、商品权限 |
| `SOLARIS_TIMEZONE` | 当天边界与页面时区，默认 `Asia/Shanghai` |
| `SOLARIS_DATA_DIR` | 数据目录；本地默认 `data`，容器固定为 `/data` |
| `HOST` / `PORT` | 本地默认 `127.0.0.1:3000`；容器内 HTTP 固定监听 `0.0.0.0:3000` |
| `SOLARIS_KNOWLEDGE_DIR` | 本地运行时为 Markdown 知识目录；Compose 中填写宿主机目录，容器内固定映射到只读 `/knowledge`；默认 `./knowledge`，可以为空 |
| `SOLARIS_MCP_PORT` | 同进程知识 MCP 容器端口，默认 `3001` |
| `SOLARIS_BIND_ADDRESS` | Compose 宿主机绑定地址，默认 `127.0.0.1` |
| `SOLARIS_HTTP_PORT` / `SOLARIS_MCP_HOST_PORT` | Compose 宿主机 HTTP / MCP 端口，默认 `3000` / `3001`；容器端口固定为 `3000` / `3001` |

服务启动后自动接纳两个 Loop 的第一轮，不需要开着浏览器。页面只读取结果，关闭页面不会停止任务。服务器上使用同一份 `.env`：

```sh
docker compose up -d --build
docker compose logs -f macro
docker compose down
```

Compose 配置了进程重启、持久化数据卷和只读知识库挂载。HTTP 与 MCP 默认只绑定宿主机回环地址；知识目录可为空，缺失时 Compose 会创建默认的 `./knowledge` 目录，MCP 返回空知识库结果，不需要单独启动服务或启用 profile。远程查看可继续用 `ssh -L 3000:127.0.0.1:3000 user@server`。若服务器通过内网网关（如 Tailscale）提供访问，在 `.env` 中把 `SOLARIS_BIND_ADDRESS` 设为该服务器的 Tailscale IP，并将 `SOLARIS_HTTP_PORT` / `SOLARIS_MCP_HOST_PORT` 设为 `3080` / `3081`；不要绑定 `0.0.0.0` 暴露到所有网络接口。页面/API 与 MCP 都用 `SOLARIS_API_TOKEN` 验证。一个数据卷只能运行一个进程；不要增加副本。停止容器保留数据，`down -v` 会删除数据卷。

## 示例 Web API

本节是本 example 自己的 HTTP 投影，不是 `solaris-agent` SDK 合同。SDK 只提供进程内 Agent，不提供 Web 包装、路由或页面。

只使用 GET 和 POST。只有不携带任何参数的读取使用 GET；查询字符串、请求体和路径里的资源 ID 都算参数，这类读取使用 POST。GET 与 HEAD 是安全方法：状态投影只读已有 session 和归档，不在请求里同步、发布或取消。发布导入由进程启动和既有的 2 秒定时器负责。

| 方法 | 路径 | 请求 | 成功响应 |
| --- | --- | --- | --- |
| GET | `/healthz` | 无 | `{status,mode}` |
| GET | `/api/status` | 无 | 状态投影 |
| GET | `/api/latest` | 无 | 最新简报、行情与待复核投影 |
| GET | `/api/activity` | 无 | 活动投影 |
| GET | `/api/reports` | 无 | 默认列表，`limit` 为 30 |
| POST | `/api/reports/queries` | `{kind?,before?,limit?,day?}` | `{items,next}` |
| POST | `/api/reports/lookups` | `{id}` | 报告；不存在为 404 |
| POST | `/api/market-history/queries` | `{symbol,days?}` | 行情序列；不存在为 404 |
| GET、HEAD | `/`、`/assets/*` | 无 | 静态资源；不存在为 404 |

`/healthz` 与静态资源不要求凭证。其余 `/api/*` 在非 demo 时要求 `Authorization: Bearer`，比较为定长 `timingSafeEqual`；失败为 401 且带 `WWW-Authenticate: Bearer`。demo 不检查该凭证，并且只能绑定 loopback。

GET 或 HEAD 带查询字符串或非空请求体时返回 400 `invalid-query`。已知资源上的其它方法返回 405，并带 `Allow`。POST 还必须是 `content-type: application/json`（否则 415 `unsupported-media-type`），正文最多 64KiB（超出为 413 `body-too-large`），且必须是 JSON object（数组、null、标量或语法错误为 400 `invalid-body`）。未知字段为 422 `unknown-field`，`details` 列出字段名。枚举、整数范围、日期或必填组合不合法为 422 `invalid-value`。错误体统一为 `{"error":{"code":"...","message":"..."}}`。未处理的读取失败仍为 503 `service-unavailable`。

`kind` 只能是 `hourly` 或 `daily`。`before` 是大于等于 1 的安全整数。`limit` 省略时为 30，允许 1 到 100。`day` 是真实存在的 `YYYY-MM-DD`，按状态投影里的时区过滤。`symbol` 为 1 到 128 个字符；`days` 省略时为 7，允许 1 到 30。`id` 为非空字符串。POST 的查询字符串同样拒绝。

API 与 HTML 使用 `cache-control: no-store`。带内容哈希的静态 JS、CSS 和字体使用不可变长缓存，文本资源按 `Accept-Encoding` 协商 gzip。所有响应保留 `nosniff`、`no-referrer` 和只允许同源脚本的 CSP。

## 前端与当前简报的图表

工作台使用 shadcn/ui 的 Card、Table、Chart 基础组件与中性主题。主页面仅保留简报、七天判断、当前简报的分析图、报价来源，以及折叠的政策证据；历史简报使用一个独立入口。旧的独立行情选择器、年度日历和多个装饰模块已移除。

每份新简报会输出并保存 `charts` JSON 方案。模型根据本轮判断选择指标、比较方法、时间窗口、分析问题和结论；前端使用 [json-render](https://json-render.dev/) 的有限组件目录与 registry 渲染。目录只包含共同基日折线、同单位价格线、收益散点、日变动条图及图表布局，没有操作、任意代码或外部数据绑定。模型不生成图表数值，所有观测取自该份报告的不可变快照；回看旧简报不会混入新数据。旧档案未保存图表方案时明确显示缺失，不追补一套假定的历史图。

跨价格量级的指标使用所有主序列共同存在的日期与同一个基日，基日设为100。不同股指不能直接共用点位轴；不同计量单位不能塞进一个价格轴；实际利率之类的百分比水平不能按100基准归一化。背景指标使用同一图卡内、共享日期区间的独立单位子图。散点图使用相邻共同观测的实际变化率（价格为收益率，持仓为数量变化率），至少五对样本才绘制，至少十对才计算 Pearson r。没有插值、前值填充或预测价格路径。利率、VIX不可用时列明缺口。

例如黄金与股市轮动可比较 `GLD_NAV`、`SP500`、`NASDAQ`，再以 `GLD_TONNES` 作背景。GLD NAV是ETF每股净值而非每盎司金价；持金吨数不是现金申赎，金价与股票相反变动不能直接证明资金从黄金转入股市。图表会写出具体判断与证据限制，而不预设这条结论成立。

前端源码在 `web/`；`npm run dev:web` 代理本机3000端口API，`npm run build` 输出到 `dist/src/macro/web/`。页面用无参 GET 读取 `/healthz`、`/api/status` 和 `/api/latest`；历史列表 POST `/api/reports/queries`（`kind`、`limit: 20`，以及可选的 `day`、`before`），打开一份简报 POST `/api/reports/lookups`。`401` / `unauthorized`、`404` / `not-found`、`422` / `unknown-field` 或 `invalid-value` 分别显示登录、未找到和条件无效提示，其余失败仍带状态码。图表按需加载，静态JS/CSS使用gzip与哈希缓存；没有放宽 `script-src 'self'` 的CSP，图表共享计算不在浏览器动态编译代码。shadcn源码许可证在 `third_party/shadcn-ui/`；旧Spectrum版本的归属记录保留在Git和其许可证目录。

比较方法参考 [TradingView的同百分比/基期比较](https://www.tradingview.com/support/solutions/43000543053-compare-see-how-symbols-perform-side-by-side/)，分析命题中的商品—美元关系参考 [BIS的商品、美元与滞胀研究](https://www.bis.org/publications/qr-202302/commodity-prices-dollar-and-stagflation-risk)。这些资料用于选择比较方法，不替代本轮实际观测。

## 免费参考行情与分析指标

新增来源无需额外Key或付费计划，已经分别从本机与部署机请求验证：

| 数据 | 来源与序列 | 单位和时间 |
| --- | --- | --- |
| 沪深300 | [腾讯行情](https://qt.gtimg.cn/q=sh000300)，另取公开日K | 指数点；原报价北京时间；日K按上海15:00收盘 |
| WTI | [新浪CL参考行情](https://finance.sina.com.cn/futures/quotes/CL.shtml)及公开日K | USD/barrel；供应商北京时间戳；明确标为连续CFD参考，合约月未知 |
| COMEX铜 | [新浪HG参考行情](https://finance.sina.com.cn/futures/quotes/HG.shtml)及公开日K | 原始美分/磅除100，保存为USD/lb；连续CFD参考，合约月未知 |
| 标普500、纳指、恒指 | 腾讯公开日K，分别使用 `us.INX`、`us.IXIC`、`hkHSI` | 独立历史指标；纽约/香港收盘时刻，处理纽约夏令时 |
| GLD持金吨数、NAV | [SPDR官方历史存档](https://api.spdrgoldshares.com/api/v1/historical-archive?exchange=NYSE&lang=en&product=gld)，[基金来源说明](https://www.spdrgoldshares.com/usa/gld/) | 吨数仅有观察日期，不补造精确时刻；NAV列为纽约10:30时的USD/share |

腾讯、新浪是公开网站接口，未提供稳定性SLA，不冒称交易所授权实时数据。其WTI和铜详情页使用CFD标签，因此本项目明确保留CFD性质，未把它们写成CME具体月份期货。CME的[公开延迟行情说明](https://www.cmegroup.com/trading/about-all-delayed-quotes.html)允许识别合约月份，但本机与部署机的直接请求均403；没有伪称找到免费交易所API。原有FMP报价仍用于其它品种；三个新增公开源失败后可回退原源，失败与历史缺口分别记录。

新增日线最多保留30个实际、已收盘观测。CFD采用独立instrument，铜价单位转换同时应用到历史点；不与旧FMP序列或不同合约拼接。原始quote和预测基线不回写。ETF持仓与NAV按官方存档原列解析，未用资产净值涨跌冒充申赎流。

FRED的 [DFII10](https://fred.stlouisfed.org/series/DFII10)、[VIXCLS](https://fred.stlouisfed.org/series/VIXCLS) 提供免费官方序列，但CSV下载从本机和部署机均连接失败，本版保留缺口，不使用网页摘要拼出历史值。Stooq返回浏览器验证页面而非CSV，Yahoo仍403，均未绕过挑战。

## 金融知识 MCP

知识库通过官方 MCP SDK 的 Streamable HTTP 协议提供访问，工具名为 `finance_knowledge`，一个入口支持三种操作：

```json
{"action":"search","query":"货币政策 汇率 传导","limit":6}
{"action":"list","limit":200}
{"action":"read","path":"monetary-policy-transmission.md"}
```

连接地址为 `http://服务器地址:MCP端口/mcp`，请求头 `Authorization: Bearer <SOLARIS_API_TOKEN>`。本次 部署机 地址为 `http://<内网地址>:3081/mcp`。页面令牌和 MCP 令牌是同一个值，模型、DeepSeek Search、FMP 的密钥都不用于此处。

只索引知识根目录中的 Markdown，跳过隐藏文件与符号链接，禁止目录穿越和写操作。检索最多返回六篇摘录；每轮 `macro_snapshot` 通过 MCP 检索并保存命中文档的标题、相对路径、内容指纹和摘录。知识引用只允许进入传导分析，不能冒充当天政策来源。检索失败会记入本轮数据缺口。

基础目录来自 `<本地知识库目录>`，本次同步 113 篇 Markdown 到 部署机 的 `服务器项目目录/knowledge/`，容器挂载为只读。它是此次部署的副本；修改本地知识库后需重新同步，并在空闲时重启容器更新内存检索索引：

```sh
rsync -rltz --exclude='.*' <本地知识库目录>/ <user>@<host>:<项目目录>/knowledge/
ssh <user>@<host> 'cd 服务器项目目录 && docker compose -p <项目名> restart macro'
```

## 部署机 试运行

应用目录为 `服务器项目目录`，Compose 项目名与数据卷沿用既有部署（名字略），数据卷 `<数据卷>`。网页位于 `http://<内网地址>:3080`，仅绑定 内网接口。接入同一内网即可访问；也可以建立 SSH 隧道后打开本机 3080 端口：

```sh
ssh -N -L 3080:<内网地址>:3080 -L 3081:<内网地址>:3081 <user>@<host>
```

访问令牌仍取本地或服务器项目 `.env` 中的 `SOLARIS_API_TOKEN`。服务器 `.env` 权限为 0600；知识文件、数据与凭证均不进入 Git 或 Docker 构建上下文。服务器已有的 3000、3030、8080 等服务保留原配置。

本机 Docker 任务已停止，旧数据卷保留。迁移前的完整数据备份在服务器 `服务器备份目录/data-before-migration.tar.gz`，包含 SQLite 与 Runtime 记录。运行管理：

```sh
ssh <user>@<host> 'cd 服务器项目目录 && docker compose -p <项目名> ps'
ssh <user>@<host> 'cd 服务器项目目录 && docker compose -p <项目名> logs --tail 50 macro'
ssh <user>@<host> 'cd 服务器项目目录 && docker compose -p <项目名> stop'
```

### 升级到新版本（保留数据）

数据卷与项目名必须保持不变（沿用既有部署，名字略）；升级只替换镜像与源码。`.env`、`knowledge/` 留在服务器上，不随源码覆盖。按下面顺序执行，任一步失败就停在该步，不要继续。

```sh
# 1. 备份整个数据卷（SQLite 与 Runtime 记录），文件名带日期
ssh <user>@<host> 'mkdir -p 服务器备份目录 && \
  docker run --rm -v <数据卷>:/data:ro \
    -v 服务器备份目录:/backup alpine \
    tar czf /backup/data-before-upgrade-$(date +%Y%m%d-%H%M).tar.gz -C /data .'

# 2. 同步新源码（保留服务器上的 .env 与 knowledge/）
rsync -rltz --delete \
  --exclude node_modules --exclude dist --exclude .env --exclude knowledge \
  examples/macro-observatory/ <user>@<host>:<项目目录>/

# 3. 重建并启动（同一项目名、同一数据卷）
ssh <user>@<host> 'cd 服务器项目目录 && docker compose -p <项目名> up -d --build'

# 4. 验证：健康检查、鉴权、数据仍在
ssh <user>@<host> 'curl -fsS http://127.0.0.1:3000/healthz'
```

第 4 步通过后再访问 `http://<内网地址>:3080` 核对报告条数与最近一轮时间。回滚只需 `docker compose -p <项目名> down`（**不要加 `-v`**），恢复上一步备份后再启动旧镜像。

## 凭证配置

本项目此前使用 BigModel `glm-5.3-flash`，Chat Completions 根地址为 `https://open.bigmodel.cn/api/coding/paas/v4`，输出参数是 `max_tokens`。完整研究的推理过程也占用输出预算。本次部署沿用 `~/.grow/config.toml` 中该模型的 1000000 上下文；该条目未设置 `output_limit`，按用户确认的模型规格将输出上限设为 131072（128K）。每次请求最多四十五分钟，一轮最多五十五分钟；这是故障截止时间，正常请求完成后立即发布，简报仍保持紧凑。模型和额度由当前部署配置决定；本地 `.env` 已配置后，不要再次复制示例文件覆盖它。密钥不写入版本库或聊天。

数据服务需要另外注册：

| 服务 | 获取位置 | 写入 `.env` |
| --- | --- | --- |
| DeepSeek Search | 在 [DeepSeek 控制台](https://platform.deepseek.com/api_keys) 获取 API Key；配置时可参考本机 `~/.grow/config.toml` 的 DeepSeek 搜索配置 | `DEEPSEEK_API_KEY="你的Key"` |
| FMP | 注册/登录 [FMP](https://site.financialmodelingprep.com)，进入 Dashboard → API Keys | `FMP_API_KEY="你的Key"` |

检索改用 [DeepSeek Search](https://api-docs.deepseek.com/zh-cn/guides/search/) 的原始 JSON 接口，不调用聊天模型生成搜索结果。官方域名与日期限制通过查询语法表达，受128个Unicode字符限制时按域名分批；实际请求数随分批及一周背景补查变化。Search按产生结果的成功请求计费，当前官方文档为每1000次5元；不在此假定免费额度或账号余额。FMP行情配置继续独立使用，数据商权限不足时仍显示对应缺口。

填好 `.env` 后运行 `docker compose up -d --build`。页面访问凭证是同一文件中的 `SOLARIS_API_TOKEN`，不要把模型或数据服务 Key 填进页面。修改凭证后用 `docker compose up -d --force-recreate` 重新加载；`docker compose restart` 不会重建环境变量。

## 一轮如何执行

`macro-hourly` 每 3600000 毫秒执行，`macro-daily` 每 86400000 毫秒执行。两者以首次接纳为锚点，首轮立即运行；每日校准不是自然日零点 cron。时区只影响“当天”解释和展示。长任务不重叠，错过的点跳过，重启不补跑离线小时。

1. 宿主创建或恢复固定 ID 的两个 session，模型调用唯一业务工具 `macro_snapshot`。
2. 工具采集政策和报价，把证据、历史上下文与校准观测保存为不可变快照。同一 session、同一轮重复调用复用快照。
3. 模型输出关键进展、政策影响链、七天判断、反证条件和累计摘要。任务在完成前校验 JSON 与证据，不通过时反馈给模型修正；Runtime 最后再校验 JSON 结构并保存结果。
4. 宿主通过公开 SDK 导入完成结果，再检查来源 ID、快照归属与预测基线。伪造引用、缺失快照、陈旧预测基线不会进入发布表；页面显示发布错误。
5. API 读取发布表。两秒一次的导入轮询只做结果投影，不承担小时调度。启动时导入已完成记录，因而 Runtime 完成后、发布前崩溃也能补齐。

### 归档前自动纠偏

初稿的 JSON 结构、来源引用、预测基线、图表或开市复核校验失败时，任务把上一版完整输出、具体错误和本轮来源ID与标题对应表反馈给原模型，最多修正两次（含初稿最多三版）。引用错误指出所在字段及无效ID；格式错误附带JSON Schema的字段诊断。修正必须依据原始证据，不能通过替换成不相关引用、编造行情或删掉必要分析来过关。

所有修正复用本轮已保存的 `macro_snapshot`，不会重新请求新闻、行情或知识库。仅保留最近一版及反馈；纠偏次数与材料通过Runtime checkpoint持久化，同一代码和配置重启继续当前阶段，不重新生成已完成版本。正常休市留档和无重要更新的跳过结果直接完成。

最后一版仍不合格时保留失败与审计记录，继续显示最近有效简报；不会降低发布校验、写入无依据的预测或更改历史预测及每日校准。网络请求重试、总轮次截止时间与归档纠偏分别受原有Runtime约束；断网、模型截断等生成失败不伪装为可修正的证据错误。

2026-10-26在部署机部署 `ae172cc`。本机及远端264项测试通过，覆盖第一次/第二次修正成功、格式错误、三版持续失败和纠偏期间中断恢复；已验证纠偏复用快照且不重复采集。容器健康，真实小时/每日任务已启动，模型保持glm-5.3-flash、最大输出131072及上下文1000000。升级前备份为 `服务器备份目录/data-before-correction-20261026.tar.gz`；原记录哈希与核对结果为同目录 `correction-before.json`、`correction-verification.json`，均0600。升级前19份报告、58份快照、44项预测、8份每日校准和9条留档原文的哈希保持一致，原有评分与去重记录未改变。

### 无重要更新时跳过小时归档

小时任务仍按时采集和检查，但不再为休市、旧闻重排或同一收盘行情重复生成简报。快照的 `changes` 以最后一份有效小时简报为基线，记录新增新闻候选与显著行情变化。新闻必须晚于基线采集时刻；首次发现但发布时间不明的材料单列为待核实候选，检索时间不冒充事件时间。候选是否影响宏观判断由模型结合原文摘录和历史判断，只有实际进入本轮引用的新证据才支持新闻触发归档。

行情比较使用相同 instrument、币种和单位的新观测，相对最后有效简报的变动阈值为：外汇0.35%、股指1%、商品1.5%；辅助指标中的GLD持金量0.5%、GLD净值1.5%、股指1%。这些是减少重复发布的产品阈值，不是统计显著性或交易信号。不能用供应商相对昨收的 `changePct` 重复触发。跳过不重置基线，小幅变化可以跨多个检查累计。

无重要更新时模型只返回 `snapshotId`、`skipped:true` 与 `reason`。即使模型仍输出完整报告，宿主也会在没有显著行情变化、没有新增候选证据进入分析时跳过发布。运行结果和证据保留在Runtime与快照中，跳过不会进入简报列表、更新累计记忆或建立七天预测。交易周内首次基线与每日校准不能跳过，显著行情变化也不能被模型跳过；休市时以“仅留档”规则为优先。检查失败仍按失败展示；“可用证据未发现重要更新”不代表证明市场毫无变化。

状态接口按任务分别返回 `publication`、`checkedAt`、`skipReason` 或 `publicationError`。页面显示最近检查时间和跳过原因，并区分小时简报、每日校准的归档异常。重启从持久化输入恢复跳过状态。

2026-10-25修复每日校准的 `invalid-chart-symbol-count`：原图将GLD_NAV放在主图，GLD_TONNES放在独立单位子图，两项有效数据被旧规则误判为单指标。indexed/levels现允许一条主序列加一条不同的有效context；散点图仍必须有两个主指标。模型schema、服务端和浏览器校验使用一致规则。原失败输出以原快照回放验证通过，图表含20个实际日期，未改写模型输出或数值。

部署机已部署代码提交 `f2eabbd`，本机与远端镜像均通过221项测试。真实首轮小时检查 `40e6dc14-58b7-4e99-a85e-365304b2cd95:1792895345532` 在北京时间10:29采集，三类变化候选均为空，模型返回跳过结果；Runtime已持久化 `terminal.output.skipped=true`，证据快照存在、发布表没有该ID，未新增简报或预测。原失败每日校准重新验证并归档，当前发布错误为空；375/1440像素验证其四个图形与新版跳过提示，无JavaScript异常或横向溢出。模型保持glm-5.3-flash、输出131072、上下文1000000。升级前数据备份为 `服务器备份目录/data-before-quiet-rounds.tar.gz`，权限0600。历史重复档案保留，不删除或改写。

本轮审计另记录市场检索的来源质量排序、同一事件跨网页合并仍待独立处理；本次只实现小时归档门槛，不扩展检索架构。

### 已发布小时简报的去重

`report_duplicates` 保存重复报告ID、保留报告ID、判定理由与处理时刻。只允许标记小时简报，批量操作在同一事务中执行，不允许缺失目标、循环或跨每日校准归并。列表、日期分页、最新简报、活动计数与后续简报的历史上下文排除重复项；按ID读取原报告、Runtime导入的幂等判断、行情观测和预测评分继续读取原始记录。报告正文、快照、预测方向/概率/基线/发布时间/到期时间及既有每日校准与评分不修改。

本次人工核对10份小时简报，保留北京时间00:04首份基线、01:17首次关键ECB政策背景、02:09首次完整行情与历史指标、02:24首次印度市场外溢证据，共4份；03:24、04:24、06:24、07:24、08:24、09:24的6份归并至02:24简报。印度中小盘细分跌幅、既有IMF的2028年情景和10月20日监管汇编细节属于同一背景的补述，未出现新的当期政策生效、可比行情变动或短期宏观判断改变。所有原文仍保留以支持已发预测和每日校准追溯，不以预测措辞或概率微调认定新事实。

2026-10-25已在部署机执行清理并部署 `b4a6373`。清理前后的17份原报告（含7份每日校准）逐条正文哈希、全部证据快照和评分哈希完全一致，40项已发预测与固定时点的40项评估未变；仅新增6项重复标记。离线完整备份为 `服务器备份目录/data-before-hourly-deduplication-20261025.tar.gz`，逐条理由和校验结果为同目录 `hourly-dedupe-audit.json`，权限均0600。服务重启导入历史后，列表与日期过滤均只显示4份小时简报，原重复ID仍可读；375/1440像素页面和图表无异常，容器健康。本机及远端226项测试通过，覆盖事务回滚、每日记录隔离、评分延续、分页及重启后不重新出现。

### 休市仅留档、开市后分析

默认全球周末发布窗口按纽约时间周五17:00至周日17:05暂停，Intl根据 `America/New_York` 自动处理夏令时；对应北京时间通常是夏季周六05:00至周一05:05，冬季周六06:00至周一06:05。这是全球宏观工作台的发布策略，不是各国交易所的完整交易日历。单一股票市场放假不会暂停其它仍在交易市场的全球分析。参考 [OANDA交易周说明](https://www.oanda.com/us-en/trading/hours-of-operation/)；[CME的WTI交易时段](https://www.cmegroup.com/education/courses/introduction-to-crude-oil/product-overview/wti-overview)与股票市场并不相同，不能把北京时间周末零点或某国节假日当作全球共同收市。

休市期间小时与每日任务只搜索最近24小时的重要信息，不请求行情、历史指标、知识库或一周旧背景，不生成新的七天预测，不发布小时简报或每日简讯。模型返回 `held:true` 与最多5条 `developments`，无重要事件时为空。宿主也会阻止休市时的完整报告进入发布表；采集与处理之间跨越休市窗口的迟到结果同样先留档，不能在开市后直接发布成旧基线预测。数据源全断仍是任务失败，不伪装成平静市场。

仅通过本轮来源校验且属于新候选的重要事实进入 `held_information`，正文说明影响与不确定性。相同网址与发布时间去重，忽略跟踪参数；缺少发布日期时保留null、不补造日期，再检索不重复入档。原始运行证据仍由Runtime审计保存。待复核信息通过下一份开市快照回灌，来源ID加held前缀以区分当期新证据，原日期和采集快照可追溯。只有实际引用这些材料、绑定有效新行情并完成结构化复核的小时简报成功发布，才会在同一数据库事务中标记对应材料已处理；每日校准、失败、跳过、仅提及、缺行情及重启均不清空它们。已有预测和评分记录不重写，已有日历天到期时间不顺延。

如有另外核实的**全局**休市/临时停发窗口，在部署 `.env` 中配置 `SOLARIS_MARKET_CLOSURES` 为带时区的JSON数组；默认 `[]`。例如运营上指定暂停时段可写：

```dotenv
SOLARIS_MARKET_CLOSURES='[{"start":"2026-12-25T00:00:00Z","end":"2026-12-26T00:00:00Z","reason":"已核实的特殊全局休市窗口"}]'
```

该示例仅演示配置格式，不是对具体日期全市场休市的断言。重叠和相接窗口会合并计算下次恢复时间；禁止无时区时间、不合法日期及反向区间。更新后重建容器加载环境。页面显示仅监测状态、待分析信息数量与下次交易周恢复时间；恢复后由下一轮小时任务复核，不额外增加调度器。

2026-10-25已在部署机部署 `0cc5ba1`，本机与远端252项测试通过。真实小时、每日任务均完成为held状态，没有新增发布记录或预测；两个新快照的quotes/indicators/knowledge均为空，只有新信息监测。已单独保存2条待核实线索，来源、原发布日期及核实限制随条目保留。原有18份报告、30份证据快照、40项预测、8份每日校准及既有评分/去重记录逐项哈希不变；列表仍为4份有效小时简报。375/1440像素下休市提示与原图表正常，无JS异常、横向溢出或错误提示。默认本次交易周于北京时间10月26日05:05恢复，下一轮小时检查复核留档信息；开市移交、失败不消费和重启不丢失以受控时间测试验证。

升级前完整备份为 `服务器备份目录/data-before-market-rest-20261025.tar.gz`；比对基线为同目录 `market-rest-before.json`，验证记录为 `solaris-market-rest-verification.json`，均0600。WAL数据库的只读连接仍可能需要写入目录以建立共享内存文件，因此本次从离线备份提取临时副本进行基线读取，再与运行库的原记录逐项比对；临时副本已清理，未修改原数据库。

### 留档展示与开市复核

现有认证入口 `/api/latest` 增加 `heldInformation`，返回待复核信息；不增加写接口。最新工作台上用紧凑列表展示标题、简短说明、来源链接、每个来源各自的原发布时间、留档时间与“待核实”。时间统一换算为北京时间，原始ISO值保留在time标签；来源未提供发布时间就直接显示“发布时间未提供”，不以留档时间或PDF文件名补造。查看历史简报时不混入当前待复核列表。

小时报告的 `heldReviews` 逐项绑定留档ID、对应引用、分析结论和真实报价symbol。`consistent`只表示走势与传导假设方向一致，`not_observed`表示未见对应反应或走势分化，`insufficient`表示相关行情或可比基线不足。每轮至多带入12条待复核材料，批次之外继续保留，模型优先复核最重要的四条；原文与证据仍在数据库中，不因输入压缩丢弃。

`reopeningObservations`由宿主生成：只接纳留档后、全球交易窗口内的新参考报价，并与同品种、币种、单位的留档前观测比较；优先保留已有基线，或使用相同数据序列中真实的历史观测。旧周末报价、未来时间、缺单位的跨序列拼接及非有限数值不能当作开市行情。数值变化由代码计算，模型只选择数据ID并解释变化及其它可能驱动，不生成价格序列。

报告中的“休市线索的开市行情反应”显示原来源、发布时间、分析说明、前后参考价、变动百分比、报价时间与行情来源。新闻事实仍标为“待核实”，不能因为价格方向一致就升级为已证实或因果成立。缺行情时继续留在待复核队列；只引用或只重述待核实判断不会消费记录。没有新市场覆盖或重要变化时，也不因同一待行情状态重复发布。

2026-10-25已在部署机部署 `9cc3040`，本机及远端260项测试通过。两条真实待复核信息现已在Web显示，原来源的一条发布时间缺失、一条为2026-10-24T21:25:40Z（北京时间10月25日05:25），均按原值展示。实际页面在375/768/1024/1440像素与明暗主题下无溢出、JS错误或发布异常；历史报告不会混入当前留档列表。开市面板用明确标记的受控界面样本验证三种反应、来源引用、100→102/+2.00%的数据映射及缺行情状态，四种尺寸下axe的WCAG A/AA检查无违规；这不是实际开市行情或已发生的市场影响。

升级前备份为 `服务器备份目录/data-before-held-web-20261025.tar.gz`，原记录哈希为同目录 `held-web-before.json`，核对结果为 `solaris-held-web-verification.json`，均0600。原有18份报告、34份快照、40项预测、8份每日校准和两条留档原文及处理状态未变，原评分与去重记录也未改动。当前仍处于休市期，没有为界面验证发布虚构简报或写入测试行情。

`data/runtime/` 保存 Runtime JSONL；`data/observatory.sqlite` 保存证据快照、发布索引与不可变评分。两者都要备份。SQLite 使用 Node 标准库，没有额外数据库服务或产品 SDK。

同一代码和配置重启恢复原 session。代码、模型、时区、行情源等变化生成新 session ID；宿主先导入旧结果并停止旧 Loop，再启动新一对任务。旧报告仍可查询。升级可能中断未完成的旧轮次，需要在空闲时部署。

## 证据与历史

每轮执行五组检索：美国、中国、欧盟、全球政策、全球市场反应。前四组限制在相应政府、央行和国际机构域名，第五组补充市场报道。优先搜索最近 24 小时，查询包含本地日期；官方来源没有可用结果时，补查最近一周的政策背景，并保留当天检索缺口。发布时间可能缺失，旧页面也可能被重新索引；报告必须区分检索时间、发布时间与生效时间，不能把全部结果当成当天新政策。

默认行情使用 FMP 官方 `stable/quote`，通过 `apikey` 请求头认证，密钥不进入保存的 URL。跟踪欧元、人民币、日元、英镑，标普、纳斯达克、沪深 300、恒生、Euro STOXX 50，以及黄金、WTI、布伦特、铜期货参考序列。具体品种可用性取决于提供方目录和账号权限。缺失按品种列出，不用模型补数值。FMP 图表由实际采集的报价积累，第一次启动没有历史曲线。

`yahoo` 使用公开 chart 接口，不需要行情密钥，但不是受支持的官方开发 API。本次开发连通性检查返回 HTTP 403，因此只作为显式选择的实验选项。所有行情标为参考报价，显示原始时间；超过四天标为陈旧，闭市不会伪造新时间。连续期货可能换月，序列变动不等于可交易合约收益；提供方或品种标识变化时不跨序列评分。

原始简报不覆盖。每轮读取前轮累计摘要、最近七天最多 168 份小时简报摘要与展望、最近一次校准；每日任务额外读取历史预测与程序计算的观测。较早历史通过累计摘要传递，完整报告仍在归档。这是有损压缩，并非每小时把所有原文无限塞进模型。累计摘要是否漏掉重要线索需要真实业务评估。

模型材料会根据上下文额度缩短检索摘录、近期摘要和评分示例，保留全部近期报告 ID、累计摘要和评分计数；完整证据与逐项评分仍在快照中。若最小材料仍超预算则明确失败，不依赖 Runtime 静默截断后继续分析。

## 校准怎么计分

每个预测固定方向、阈值、概率和原始报价。观察期从报告首次发布开始，持续七天。`up` / `down` 代表价格涨 / 跌至少 `thresholdPct`，`range` 代表绝对变动小于阈值。

每日任务逐项检查未结算预测。未到期只观察；到期后使用 24 小时窗口内取得的有效报价判断命中或未命中，记录 `(confidence - outcome)²`。没有到期报价、品种变化或错过窗口则标为不可评分。评分发布后固定，后续任务不能改写旧阈值、基线或结果。

这是每日离散观测，不是精确到期时刻的交易回测。不同小时预测的七天窗口大量重叠，样本不独立。模型校准后续假设与置信度，不修改代码、提示词或旧报告。

## 验证与边界

新前端在 375、768、1024、1440 像素下验证了登录、行情筛选、归档回看、日期筛选、每日校准、明暗主题及退出清理，无横向页面溢出或 JavaScript 异常。明暗主题的已登录总览额外执行 axe 无障碍检查。生产构建登录页 Lighthouse（本地移动设备模拟）性能 96、无障碍 100、最佳实践 100；这是登录页测量，不代表所有已登录图表的评分。

211 项测试通过，覆盖启动、恢复、升级替换、发布幂等、错误引用、来源全断、API 认证、分页、行情时间、上下文预算与七天评分边界。Node 24 容器镜像在本机与 部署机 ARM64 环境构建通过。新增覆盖知识 MCP 认证、中文检索、目录边界、实际 Vite 静态资源、gzip/HEAD/缓存、日历日期过滤及行情序列。页面已用离线演示检查桌面/手机、明暗主题、历史浏览及退出时的响应竞争；真实报告也已检查桌面/手机展示、认证与退出清理。

2026-10-25 已在本机 Docker 完成真实联调：小时简报和每日校准均成功发布，小时简报保留 19 条来源、10 项行情与 4 个七天预测。新一轮每日评估已读取前一份报告；当前尚无到期预测，未生成虚假评分。重启后报告 ID 与下一次调度时间保持一致。Tavily 已返回中、美、欧及全球材料，但当天官方检索有缺口，使用近一周背景并在报告中标注。该轮 FMP 对沪深300、WTI和铜返回HTTP402；本次已增加前述免费参考源，保留FMP作为失败后备，其余10项报价继续使用原配置。长期分析质量与七天后的真实评分仍需运行观察。本次复用已有 部署机 服务器部署，未购买订阅或配置公网域名。正常小时约五次检索和十三次行情请求，每日校准另执行一组；模型每轮最多四次调用，单请求最多两次尝试，失败重试会增加用量。

2026-10-25 部署机 首轮每日校准已真实发布，正文 503 字，关联 6 篇知识材料、10 项市场报价和 4 项未到期观测。首轮小时输出因模型拼错一条长知识文档 ID 被严格校验拒绝，未写入发布表；新知识引用改为带前缀的 16 位内容指纹，完整原始输出与失败证据保留在 Runtime。修复后的小时简报已成功发布，正文 543 字，保留 17 条来源、10 项行情、6 篇知识材料和 4 个七天预测。最终同版本重启验证通过：六份已发布简报仍可访问，最新报告 ID 与小时/每日下一次运行时间均未变化；当前发布错误为空，容器健康且使用 `unless-stopped` 重启策略。运行状态只显示当前任务最近一轮的发布异常，历史无效输出仍保留在 Runtime 记录中。

架构债务单独处理：Runtime 长期 JSONL 分段、历史投影增量读取、未结算预测索引与证据保留策略尚未实施，扫描成本和磁盘占用随时间增长。来源去重、政策生效日核对、全文抓取、交易日历和期货换月识别需要独立迭代，本次不扩展 Runtime。

当前检索接口依据：[DeepSeek Search](https://api-docs.deepseek.com/zh-cn/guides/search/)、[FMP API 与认证](https://site.financialmodelingprep.com/developer/docs)、[FMP 商品目录](https://site.financialmodelingprep.com/developer/docs/stable/commodities-list)。

## 本次数据与图表验收（2026-10-25）

部署机已成功生成新版小时报告和每日校准报告。小时报告保留13项报价、5个辅助指标、6篇知识材料，并自主选择三张图：GLD净值/标普/纳指同基日走势与GLD持金量子图（20个共同日期）、WTI/铜同基日比较（22个共同日期）、跨资产日变动条图。每日校准选择油铜与美中港股指比较及GLD净值/持金量变化散点图。它们均使用各自快照，未回填或改写旧报告；新版UI发布后两份报告ID和图表方案保持完整，当前没有发布错误。

211项测试通过。本机与部署机实取沪深300、WTI、铜以及SPDR/Tencent历史指标成功，各有30个实际历史观测。页面已在375/768/1024/1440像素验证，真实小时/每日图表无空图、JavaScript异常或页面横向溢出，明暗主题axe检查无WCAG A/AA违规；图表共享计算遵循原CSP。私网HTTP登录页Lighthouse性能97、无障碍100；HTTPS相关项目不适用于此次Tailscale私网HTTP部署，未宣称公网HTTPS验收。WTI/铜的CFD语义以及实际利率/VIX缺口仍明确保留。

## 2026-10-26：SDK 包消费验证

本轮在金融 worktree 完成 `solaris-agent@0.1.0` 接入，未修改核心公共 API 或金融调查规则。三处应用装配及测试类型改为包导入；旧计划枚举改用当前授权下的公开分页查询；快照材料转换保留为业务函数；实现摘要覆盖金融目录、实际安装 SDK 目录与锁文件。

- 修改前全量基线：264 项通过。修改后 `npm test`：**265 项通过**；包含原分支核心基线和 **104 项直接消费已安装 SDK 的金融测试**。
- `npm run check`：Node 与 Web 类型检查通过。
- `node scripts/check-sdk-package.mjs`：在临时目录只安装生产依赖、只复制金融产物和测试，**104 项全部通过**。临时目录没有 `src` 或 `dist/src/core.js`，SDK 解析到本次安装的 `node_modules/solaris-agent`；修改该临时 SDK 文件后摘要变化，验证结束删除临时目录。
- 新增退役边界：201 个额外历史 session 跨越公开列表单页限制，重开后全部停止；既有关闭重开、完成结果导入、纠偏、闭市及开市复核、MCP、HTTP 认证和静态资源回归保留。

本轮没有重新构建 Docker 镜像、执行真实 provider 调查或部署 部署机。容器配置已同步包输入与运行产物路径，生产依赖验证在上述临时消费者完成。既有线上数据、凭证和服务保持原状；更早的容器、浏览器与真实联调记录仍是其对应版本的历史证据。

最终对抗性审查复核了分页过程中排序键稳定、包导入路径、SDK 字节摘要及容器依赖边界，没有待修复发现。OpenSpec strict 7 项、113 篇 Markdown 的 436 个本地文件链接与代码围栏检查通过，`git diff --check` 无错误。

## 2026-10-26：简报聚焦与独立行情趋势

主页先显示最近有效简报及其 `charts`，明确标注简报证据的采集时间；这些图仍读取该报告保存的快照，不重写旧标题、判断、预测或每日校准。后续报告的图表提示要求直接解释本轮摘要中的新判断、事件传导或反证，避免重复整体行情概览。

认证 `/api/latest` 增加 `market`，从已保存的非休市行情快照中按 `collectedAt` 取最新一份，仅返回行情、指标、缺口及采集时间。无新增重要信息而跳过发布、或报告尚在纠偏时，已经取得的行情仍可更新主页。该投影不调用模型、不增加采集任务、不修改归档；休市空快照不会覆盖最后可用行情。

固定趋势区包含主要股市、黄金与商品、主要汇率三组图，沿用 shadcn 风格、既有图表和来源组件。最多取30个自然日，显示实际覆盖区间；同组使用最早共同观测日归一为100，再保留各序列其后的真实日期并集。每条曲线独立止于最后观测，不用最慢序列截断全部行情，不填补缺值或延长尾部。只有基日的成员显示单点并说明不足，其它曲线仍可更新；没有共同基日则明确显示数据不足。外汇统一美元方向，欧元/英镑取倒数后归一；黄金使用GLD净值，WTI/铜保留CFD连续参考含义。腾讯指数日线、SPDR净值依照各自发布频率更新，不拼接别的提供方即时价冒充同一序列；当前参考报价另列来源和报价时间。

整体趋势与报价随现有60秒页面刷新更新，与是否发布新简报无关。历史详情只显示该篇留存图表与报价，不混入当前趋势。

### SDK 部署交接与数据保留

部署机 已构建并部署金融提交 `6bf0898`，包含此前 `65ad9df` 的 SDK 包接入。274项全量测试、113项独立生产依赖金融测试及远端镜像测试通过。真实数据页面在375/768/1024/1440像素检查无横向溢出或脚本异常，线上375/1440及明暗主题的axe WCAG A/AA检查无违规。用相邻两份实际快照验证：同一份简报不变，整体趋势和报价可以从14:45更新至15:45快照；线上升级后已显示16:20新采集。

首次隔离副本恢复发现旧Runtime日志被新SDK以 `corrupt-session` 拒绝，切换前已恢复原服务。没有修改SDK或重写日志以绕过校验。停机确认旧任务全部完成、业务投影已同步后，将旧 `/data/runtime` 原样移至 `/data/runtime-before-sdk-20261026`，新SDK在 `/data/runtime` 建立新的一对调度。该切换先在断网副本验证，仅影响运行日志目录；新任务继续读取同一个 `observatory.sqlite` 的原始简报、历史记忆、待复核信息及七天预测。旧日志逐文件与交接备份比对相同；后续同版本重启沿用新SDK的原session。日志格式兼容问题属于核心SDK交接边界，本轮未混入核心修改。

升级前完整备份位于 `服务器备份目录/data-before-live-trends-sdk-handoff-20261026.tar.gz`（0600）。`live-trends-before.json` 与 `live-trends-verification.json` 核对升级前22份报告、65份快照、52项预测、9份每日校准、9条留档正文及评分、去重标记，均保持原值；新增采集不会改写它们。此前首次切换尝试的完整备份也保留。

### SDK 流式响应预算回归

接入SDK后的第一轮小时任务正确跳过；每日校准在归档前以 `model-output-too-large` 失败。根因是包内协议仍以512KiB限制整个SSE响应，金融分支此前区分推理/协议开销与正文预算的修复没有进入该包。新增直接消费已安装SDK的回归测试，用超过512KiB的推理帧和很短的最终正文复现失败，并核对发送的 `max_tokens=131072` 未改变。

通用修复在独立 `codex/sdk-stream-budget` 分支提交 `48b1e9e`，未改动main：保留单帧和累计正文/工具参数限制，传输预算随输出token配置变化。标准源码构建的SDK包只有 `dist/src/protocol.js` 与前包不同；SDK186项测试通过。金融侧更新原始tarball与锁文件，保留模型GLM-5.3-Flash、100万上下文和131072最大输出。旧日志交接与该协议修复分开处理，失败轮的原始记录也保留。

此次升级还直接复核了北京时间10:45小时轮的原始日志：首稿引用ID未匹配，`checkpoint.attempt=1` 保存了 `unknown-citation` 反馈；同轮最终状态completed，对应报告已在SQLite中归档。这是实际模型的一次纠偏成功，不是provider传输重试，也不是仅靠测试断言。新部署没有为了验证而强制发布无重要变化的小时简报。

另记待独立核查项：FMP布伦特条目的单位字段在页面显示为 `USD/oz`，需要核对其品种元数据。本轮固定商品比较使用已有正确单位的WTI、铜与GLD净值，未混入其它行情采集改动。

最终在部署机部署 `f6b84e8`：北京时间16:42的新每日校准完成并成功归档，摘要537字、三张专属图均可由真实观测绘制。16:31小时轮正常完成并跳过：没有新发布时间候选或达阈值行情，三条未注明发布时间的来源是程序性参考页面；没有为验证制造重复简报。该轮未触发provider重试或归档纠偏，`publicationErrors=[]`。新市场快照包含13项报价和5项辅助指标，整体趋势已更新至当轮观测，最近有效小时简报仍是14:55发布的一篇。

金融全量275项、独立安装包114项及远端镜像测试通过，OpenSpec strict验证通过。第二次SDK更新用数据副本确认原两条SDK计划可读并停止，再启动新的一对任务。最终原22份报告、65份快照、52项预测、9份每日校准、留档原文及既有评分/去重标记逐条哈希不变；当前仅新增一份有效每日校准和4份采集快照，总计23份报告、69份快照。最终验证写入 `live-trends-verification.json`；SDK交接结果与离线备份分别为 `sdk-stream-migration.json`、`data-before-sdk-stream-fix-20261026.tar.gz`。金融工作留在金融分支，通用SDK修复留在独立修复分支，未修改main。

## 2026-10-31：切换 DeepSeek Search

新闻检索完全替换为DeepSeek官方 `POST /v1/tools/search`，凭证使用 `DEEPSEEK_API_KEY`，与分析模型的 `SOLARIS_LLM_KEY` 独立。配置参考本机 `~/.grow/config.toml` 的DeepSeek搜索设置；凭证只写入本地和部署机应用.env，不写入源码、归档URL或日志。分析模型仍为GLM-5.3-Flash，输出额度和行情提供方不变。历史Tavily归档保留原始来源，不做改写。

保留中、美、欧、全球官方站点及全球市场检索覆盖。按128字符限制将官方域名分批，使用site/after/before语法；本地复核滚动24小时日期，官方无结果且非休市时补查一周背景。缺发布时间仍为null、未来时间排除，摘要优先读取summary再取snippet；不为此增加网页Fetch调用。分批请求部分失败时保留成功结果并注明缺口，全源不可用仍失败，不生成虚构简报。

本地117项金融测试、类型检查和独立生产依赖消费者通过。使用真实凭证的最小请求返回HTTP200，整组监测检索也返回200并取得当期来源；周末官方来源缺少24小时新增时正常报告检索缺口。

部署机已部署 `c530ffa`。服务器端Search最小请求HTTP200，运行配置含检索服务凭证、旧检索凭证已移除；GLM模型、131072输出上限和113篇知识库不变。首次真实小时/每日监测均completed且publication=held，publicationErrors为空；每轮macro_snapshot和end各成功一次，没有工具失败或归档纠偏。两份快照各保存1条Global来源、4项检索缺口；全球休市期间quotes/indicators为空，本轮没有重要新增信息，因此没有增加留档、简报或预测。

升级前全量备份 `服务器备份目录/data-before-deepseek-20261031.tar.gz`（0600），在断网副本验证新业务代码可读旧SDK运行记录后更新服务，不清空Runtime。`deepseek-20261031-before.json` 与 `deepseek-20261031-verification.json` 比对原45份报告、181份快照、124项预测、14份每日校准、9条留档正文和既有评分/去重标记均不变；本轮只增加2份监测快照。服务、页面入口和原Compose数据卷沿用；main未修改。

### 2026-11-11 升级记录

- 基线：示例源码与 vendored SDK 均来自 `2fa284b`（含 MCP 双路注册、配置读写/skills/blocked 续行，以及输出正文与传输流双上限）。
- 升级前备份：`服务器备份目录/data-before-upgrade-20261111-0149.tar.gz`（68 MB）。
- 镜像留档：`<旧镜像标签>`（升级前）、`<-macro:new-20261111b`（本次）。
- 数据核对：升级前 `reports=67, snapshots=293`；升级后 `reports=67, snapshots=297`（新轮次继续写入，无丢失）。
- 路由核对：`GET /api/status`、`GET /api/latest` → 200；`GET /api/reports?limit=1` → 400（GET 不接受参数）；`POST /api/reports/queries` → 200；未知字段 → 422；`POST /api/market-history/queries`（真实品种）→ 200。
- 凭证：服务器 `.env` 原先缺少 `DEEPSEEK_API_KEY`（仍是 Tavily 版本），本次补入并以 0600 保存；该缺失在升级前就已导致旧镜像无法启动。

### 2026-11-12 升级记录

- 基线：工作区 `22d9f6f` 的 `typescript/` 重新打包。公开入口仍是 11 个值导出；应用调用点没有改。包 SHA-256 `4d8148496c5e64aa01cc2e49c3ebecb011627abb3d017d8413405dc0d02d672a`。
- 升级前备份：`服务器备份目录/data-before-upgrade-20261112-0634.tar.gz`（72575472 字节）。源码快照：`服务器项目目录.bak-20261112-0635`。
- 项目名与卷未变（名字略）。服务器 `.env` 与 `knowledge/` 未覆盖。
- 数据核对：升级前 `reports=67, snapshots=305, held_information=11`；升级后 `reports=67, snapshots=307, held_information=11`。最近一份旧报告 `89a5993e-8779-43c4-adf5-e8f1d7d4ee02:1794001994714` 仍在。多出的两份快照是新轮次采集，没有删历史。
- 健康：容器 `<镜像标签>` healthy。服务绑定的是 `<内网地址>:3080`，`/healthz` 返回 `{"status":"ok","mode":"live"}`。宿主机 `127.0.0.1:3000` 是另一套 Next.js，不是本服务。启动日志只有 `Solaris macro live: http://0.0.0.0:3000`。

### 2026-11-12 修复：artifact 分页耗尽 loop 预算

11/12 的线上状态是容器 healthy、Web/API 正常，但两个 loop 的 `lastStatus` 为 `failed`，原因 `model-limit`；`/api/latest` 仍返回 11/07 05:53 的报告 `89a5993e-8779-43c4-adf5-e8f1d7d4ee02:1794001994714`。11/07–11/10 数据卷没有新快照；11/11 升级后每轮能采集快照，但模型阶段在读取快照时耗尽预算。

根因：SDK 对模型可见的单个工具结果有 8192 字节上限。`macro_snapshot` 的本轮模型材料为 92,201 字节（7 个来源、11 项报价、5 个辅助指标、6 篇知识材料、历史摘要），超过部分被保存为 artifact，模型只看到前 8KB 和 `[artifact:...]`。loop 原预算 `maxModelCalls: 6 / maxToolCalls: 6` 只够 `macro_snapshot` 加 5 页 `read_artifact`（offset 0/8192/16384/24576/32768），随后以 `model-limit` 结束；92KB 快照需要十几页，因此每轮都无法完成。

修复：

- loop 预算提高到 `maxModelCalls: 1000 / maxToolCalls: 1000`。正常一轮约 17 次模型调用，这个上限足以覆盖最坏的分页读取；55 分钟轮次期限仍是实际硬上限。
- `channels.ts` 指令要求模型在回执出现 `[artifact:...]` 时，从 offset 0 用 `read_artifact` 的 `limit: 7000` 分段读取，并按回执的 `nextOffset` 继续到 `done: true`；7000 字节让回执 JSON 保持在 8192 字节以内，`nextOffset`/`done` 不会被二次截断，也不改读回执自己的 artifact。
- 新增回归测试：50 个来源、约 75KB 的快照，模型执行 8 次 `read_artifact` 后仍以 `completed` 收束；旧的 6 次预算会在第 7 次模型调用被拒绝。

验证：

- 本机 `npm run check` 通过；`npm test` 119 项全部通过；Docker 构建中的 119 项也通过。
- 先在 部署机 部署 `maxModelCalls: 40` 的修复。首轮小时任务 `e7cce240-c073-4252-a0db-72fc3fb364c0` 完成：1 次 `macro_snapshot` + 16 页 `read_artifact`（最后一片 847 字节）后调用 `end`；小时报告 `e7cce240-c073-4252-a0db-72fc3fb364c0:1794476660278` 于 11/12 17:44（北京时间）发布，`publication=published`，发布错误为空。首轮每日校准 `843990a8-bd38-48ce-a973-25e941a667b0:1794476660307` 于 17:59 发布。`/api/latest` 已从 11/07 推进到这两份 11/12 报告。
- 随后按运行要求把预算提高到 1000，使用同一数据卷重新部署；项目名与卷 `<数据卷>` 未变。升级前备份为 `服务器备份目录/data-before-artifact-budget-20261112-0941.tar.gz`（71 MB）和 `服务器备份目录/data-before-limit-1000-20261112-0959.tar.gz`（74 MB）。
- 1000 版本容器 healthy，镜像内 `dist/src/macro/channels.js` 的 `maxModelCalls`/`maxToolCalls` 均为 1000；新 session `f16b87f3-0605-4559-ad51-7307c154ffcc` 于 10:01:33Z 开始首轮，最新已发布报告未回退。

### 2026-11-15 升级记录（修复 transport 空转故障）

- 基线：工作区 `6ec62d6` 的 `typescript/` 重新打包，包含 `22d9f6f` 之后的 62 个提交（deadline 看门狗、journal 持久化严格化、热读循环、恢复批次、tarball 只含 runtime 树等）。公开入口仍是 11 个值导出，新增 `AgentServerHandle`/`SessionHandle`/`SubmissionHandle` 类型导出并把 `WorkflowContext` 改为纯类型导出；应用调用点没有改。包 SHA-256 `01de99062e1ee35d804043bf34c59bbd25756c60dcc71aafa0bc1f6f94803b1b`（2,319,286→502,743 字节）。SDK 源码 2604 项测试通过；示例 `check`、`npm test`（119 项）、`test:package`（119 项）通过。
- 部署前线上故障取证：`22d9f6f` 部署自 11/12 13:01Z 起每轮模型尝试以 `transport` 失败，每次烧满 45 分钟请求上限且进程持续约 100% CPU（累计 74+ CPU 小时），容器 unhealthy、HTTP 无响应；约 76 个小时轮与 4 个每日轮全部失败，期间零业务写入。数据库无损坏：升级前 reports=70、snapshots=317、verdicts=176、report_duplicates=6、held_information=11，最新报告为 `0e8ef63b-65ae-4a3c-a750-2535102b13de:1794477693500`。从 部署机 对 BigModel 端点做最小请求返回 HTTP 200（约 1.1 秒），确认缺陷在已部署 SDK 而非模型服务。
- 部署前保全：数据卷完整备份 `服务器备份目录/data-before-upgrade-20261115-1552.tar.gz`（82,286,254 字节，0600，含 SQLite/WAL/SHM 与全部 runtime）；旧镜像 `<旧镜像标签>`；源码快照 `服务器项目目录的源码快照备份`；旧容器启动日志留档同目录。
- 断网副本验证：从备份恢复副本卷，用 dummy 凭证、`--network none` 运行新镜像。新 SDK 成功扫描并打开全部旧 session（含卡死会话 23.9MB journal），完成导入与旧计划停止，启动日志干净无 corrupt-session；healthz 正常；副本库计数与升级前一致。验证资源已清理。
- 切换：rsync 源码（保留服务器 `.env` 与 `knowledge/`）+ `docker compose -p <项目名> up -d --build`，项目名与数据卷未变；容器约 45 秒转 healthy；镜像内安装 SDK 的 `index.js`/新增 `session/public.js` 哈希与本地一致。
- 切换后验证：两个 loop 首轮立即 `completed`/`held`（全球周末休市，仅留档），`publicationErrors=[]`；17:02:52Z 定时小时轮约 5 秒完成，`checkedAt` 正常推进。CPU 103%→0.05%，内存 1.9GiB→约 310MiB。数据仅按休市监测新增快照（317→320），报告/评分/去重/留档计数与最新报告 ID 均未变。API 语义复核：分页 200、未知字段 422、无凭证 401；知识 MCP（3081）检索正常命中。容器日志无 error/corrupt/exception。
- 边界：休市期间轮次只做新增信息监测，不请求行情、不发简报；交易周于北京时间周一约 06:05 恢复（`nextOpenAt`），完整简报发布链路（行情、图表、预测、每日校准结算）的开市验证留待恢复后首个真实轮次。11/12 校准留有 18 笔在途预测，其中观察窗在停机期间到期的部分因当时无采集报价将按既有规则标为不可评分，未到期的继续正常结算；这是既有评分语义，不是本次升级行为。
- 服务器目录中留有旧布局的 `examples/` 死树（rsync 因其内含被排除的 node_modules 无法删除），不参与构建与运行，可自行手动清理；服务器 `.env` 中 旧检索服务的凭证条目 为切换 DeepSeek 前的遗留，应用不读取，保留未动。回滚路径：`docker compose -p <项目名> down`（不加 `-v`），恢复上述备份并以 `before-sdk-20261115` 镜像启动。

### 2026-11-16 Runtime timeline 清理

应用户要求清除 部署机 全部旧 timeline 数据后重新开始：停机删除卷内 `/data/runtime`（127.7MB，含历次部署遗留的 10 个旧 session 与卡死会话 23.9MB journal）及旧格式保留目录 `runtime-before-sdk-20261026`（60.6MB）、`runtime-before-sdk-20261031`（64.2MB），共约 252MB；业务库 `observatory.sqlite` 未动。清理前完整备份为 `服务器备份目录/data-before-timeline-cleanup-20261115-1713.tar.gz`（0600，卷内全部内容含被删 timeline 均可从中恢复）；更早的 `data-before-upgrade-20261115-1552.tar.gz` 保留。

重启后 Runtime 从零重建：session ID 由 kind 与实现指纹确定推导，仍为 `13aabb31…`/`7a7bdcbd…`，journal 全新且首轮即重新接纳（当前休市，两轮均 `completed`/`held`，仅新增 2 份监测快照，snapshots 320→322）。reports/verdicts/held_information 与最新报告 ID 不变；调度锚点重置为重启时刻（hourly 下一轮 18:14:13Z，daily 下一轮 2026-11-16 17:14:13Z）；内存从约 310MiB 降至 74MiB。已发布简报、评分与留档不受影响；旧 timeline 的运行审计仅存在于上述备份中。
