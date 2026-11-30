# `examples/` — TypeScript HTTP 参考交付层

Solaris Agent 核心包只提供进程内编程接口（装配 `Profile`、管理会话与对话注册表、提交正交 `Directive`、结算 HITL 交互、恢复与观察）。对外暴露的 HTTP 路由、鉴权与进程监听由宿主服务自行包装。

本目录下的 [http-server.ts](http-server.ts) 是仅依赖 Node.js 标准库 `node:http` 与包公开入口 [src/index.ts](../src/index.ts) 的最小参考交付层，不随 npm 包分发，宿主应用可直接复制裁剪。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [http-server.ts](http-server.ts) | 导出 `createReferenceHttpServer`：装配 `defineProfile`（含 `allowAskUser: true`）并映射会话管理、正交指令、HITL 待回复通道、用量查询与 SSE `watch` 订阅 HTTP 路由 |
| `README.md` | 参考交付层的配置项与 HTTP 路由映射说明 |

## 环境变量

| 环境变量 | 含义 | 默认值 |
|---|---|---|
| `SOLARIS_LLM_KEY` | 模型服务商 API Key | `""` |
| `SOLARIS_ENDPOINT` | Chat Completions 根地址 | `https://api.openai.com/v1` |
| `SOLARIS_MODEL` | 模型标识，装配为 `gateway/<model>` | `gpt-4o-mini` |
| `SOLARIS_CONTEXT_TOKENS` | 模型上下文窗口大小 | `32768` |
| `SOLARIS_MAX_OUTPUT_TOKENS` | 单次最大输出 Token 数 | `2048` |
| `SOLARIS_DATA_DIR` | 会话数据卷目录 | `<cwd>/solaris-data` |
| `HOST` / `PORT` | 监听地址与端口 | `127.0.0.1` / `8080` |

## 路由与 SDK 原生接口映射

| HTTP 方法 | 路径 | 对应 SDK 调用 |
|---|---|---|
| `GET` | `/sessions` | `runtime.listSessions()` |
| `PUT` | `/sessions/:sessionId` | `runtime.createSession({ sessionId, profileId? })` |
| `GET` | `/sessions/:sessionId` | `session.view()` |
| `POST` | `/sessions/:sessionId/directives` | `session.directive(control, behaviors, { conversationId?, requestId? })` |
| `GET` | `/sessions/:sessionId/interactions` | `session.interactions.listPending()` |
| `POST` | `/sessions/:sessionId/interactions/:interactionId/resolve` | `session.interactions.resolve(interactionId, resolution)` |
| `GET` | `/sessions/:sessionId/usage` | `session.usage()` |
| `GET` | `/sessions/:sessionId/watch` | `session.watch({ conversationId?, signal })`（Server-Sent Events） |
