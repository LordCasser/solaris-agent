# Solaris Macro Observatory

`examples/macro-observatory/` 是基于 `solaris-agent` TypeScript SDK 0.7.0 公开包入口构建的自包含宏观金融研究与监测示例应用。

## 职责边界

- **应用层职责（本目录）**：维护宏观与市场监测 Profile 声明（`macro-hourly` / `macro-daily`）、宿主侧周期节拍调度与崩溃显式续跑、外部行情与新闻采集、MCP 金融知识库接入、SQLite 报告与证据归档、只读 HTTP API 以及 React/Vite 前端工作台。
- **SDK 职责（`solaris-agent` 包）**：提供进程内 `AgentServer`、统一 `Conversation` 会话与 `defineProfile` / `strict` 原位校验闭环、模型与有界并发工具执行、超限附件分页续读、持久化恢复以及运行时治理。
- **包消费约束**：本目录拥有独立的 `package.json`、锁文件、构建脚本与 Docker 配置，仅从安装的 `solaris-agent` 包根入口导入公开 API，不通过相对路径引用仓库 `../../typescript/src` 源码。

## 目录与构建布局

- 应用服务端源码位于 `src/macro/`，编译输出位于 `dist/src/macro/`。
- 前端工作台源码位于 `web/`，构建产物输出至 `dist/src/macro/web/`。
- 业务与集成测试位于 `test/macro-*.test.ts`。
- 本地打包消费的 SDK 产物与更新规程位于 [vendor/README.md](vendor/README.md)。
- 完整的应用架构、API 契约、数据源与运维部署说明见 [docs/macro-observatory.md](docs/macro-observatory.md)。
- 前端组件模式评估见 [docs/ai-elements-ux.md](docs/ai-elements-ux.md)。

## 安装与运行

环境要求：Node.js 24 或更高版本。请在 `examples/macro-observatory/` 目录下执行以下命令：

```sh
npm ci
npm run check
npm test
npm run test:package
npm run demo
```

- `npm run demo`：使用内存 SQLite 数据库和内置演示材料启动本地服务（默认 `http://127.0.0.1:3000`），不请求外部模型或数据源，也不读取正式数据卷。
- `npm test`：编译应用并运行全部金融业务测试。
- `npm run test:package`：在隔离临时目录中仅安装生产依赖与打包产物并运行测试套件，验证应用在脱离仓库源码树时的独立包消费行为。
- 正式运行：将 `.env.example` 复制为 `.env` 并填写模型、DeepSeek Search、FMP 行情与 API 令牌配置，随后执行 `npm run build && npm start`，或通过 `docker compose up -d --build` 启动容器服务。

## 真实模型单轮冒烟

在本目录执行以下命令，使用合成证据运行一个 `macro-hourly` 轮次。测试从真实模型请求中核对超限快照的连续分页，收到 `done=true` 后校验最终报告及其引用。

```sh
npm run build
SOLARIS_REAL_PROVIDER=1 node --test dist/test/macro-real-smoke.test.js
```

`SOLARIS_REAL_PROVIDER` 为空时，常规测试和隔离包测试都会跳过此用例。默认端点为 `http://127.0.0.1:3425/v1`，模型为 `opencode-go/glm-5.3-flash`。可通过 `SOLARIS_REAL_ENDPOINT`、`SOLARIS_REAL_MODEL` 和 `SOLARIS_REAL_KEY` 覆盖连接配置。每次请求的输出额度为 16,384 token，整轮限时 5 分钟。输出上限字段默认为 `max_tokens`，需要时可用 `SOLARIS_REAL_OUTPUT_FIELD=max_completion_tokens` 切换。

## 部署与升级注意事项

- 容器化部署时应保持既有 Docker Compose 项目名与持久化数据卷不变，避免因目录调整或镜像重建新建空卷。
- 应用层 SQLite 数据库（`observatory.sqlite`）保存已发布简报、证据快照、七天预测、每日校准评分与休市留档记录，升级前后必须完整保留。
- 跨不兼容的 SDK Runtime 日志版本升级前，应先在停机状态下备份完整数据卷，并在断网副本中验证旧会话导入与停止流程。
