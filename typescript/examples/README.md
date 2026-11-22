# `examples/` — TypeScript HTTP/SSE 参考交付层

Solaris Agent 核心包只提供进程内编程接口（装配通道、管理会话、提交输入、观察事件、取消与恢复）。对外暴露的 HTTP 路由、SSE 流式编码、请求鉴权与端口监听由宿主服务自行包装。

本目录下的 [http-server.ts](http-server.ts) 是使用 Node.js 标准库 `node:http` 编写的**参考交付层**，用于演示如何将 `solaris-agent` 公开 API 映射为标准 HTTP/SSE 服务，并供跨语言契约脚本 `scripts/check-http-contract.py` 对拍验证。它不从包根导出，也不属于 SDK 发布包内容，接入方可直接复制并按自身业务网关需求修改。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [http-server.ts](http-server.ts) | 基于 `node:http` 将 `createAgentServer` 公开接口包装为 HTTP/SSE 服务，将 `POST .../compactions` 映射为 `session.compact`，按回执的 `created` 返回 201 或 200；示例的 generation 通道返回 400 `unsupported-capability`。包含 Bearer Token 鉴权、启动时数据卷扫描恢复以及 `SIGTERM`/`SIGINT` 优雅关闭 |
| `README.md` | 参考交付层的运行方式、环境变量、路由映射与设计取舍说明 |

## 编译与运行

`tsconfig.json` 将 `examples/` 纳入编译范围，输出至 `dist/examples/http-server.js`（需 Node.js >= 24）：

```sh
cd typescript
PATH=/opt/homebrew/bin:$PATH npm run build
PATH=/opt/homebrew/bin:$PATH node dist/examples/http-server.js
```

支持通过以下环境变量配置运行参数：

| 环境变量 | 含义 | 默认值 |
|---|---|---|
| `SOLARIS_API_TOKEN` | 调用方 Bearer Token（必填） | — |
| `SOLARIS_LLM_KEY` | 模型服务商 API Key，经 `resolveCredential` 提供给 SDK（必填） | — |
| `SOLARIS_ENDPOINT` | Chat Completions 服务根地址，如 `https://api.example.com/v1`（必填） | — |
| `SOLARIS_MODEL` | 模型标识（必填），装配为 `gateway/<model>` | — |
| `SOLARIS_CONTEXT_TOKENS` | 模型上下文窗口大小 | `8192` |
| `SOLARIS_MAX_OUTPUT_TOKENS` | 单次采样最大输出 Token 数 | `1024` |
| `SOLARIS_DATA_DIR` | 会话数据卷目录（重启恢复需指向同一目录） | `<cwd>/solaris-data` |
| `HOST` | 监听地址 | `127.0.0.1` |
| `PORT` | 监听端口 | `8080` |

使用独立数据目录并设置 `SOLARIS_INTERACTIVE=1` 可将 `text` 装配为 interactive，实测手动压缩的创建、重投与冲突回执。默认装配 generation。interactive 的 `POST .../inputs` 接受 `mode: "interrupt"`，新请求须提供目标 `turnId` 和 `branchId`，成功受理返回 202，同 ID 重读返回 200。

## 路由与 SDK 原生接口映射

参考服务装配了一个名为 `text` 的 `generation` 通道。除 SSE 流外，所有响应均为 `application/json` 且携带 `Cache-Control: no-store`：

| HTTP 方法 | 路径 | 响应状态与行为 | 对应 SDK 原生调用 |
|---|---|---|---|
| `GET` | `/channels/:channel/sessions` | `200`：返回 `{items: [view]}` | `server.listSessions({channel, principal})` |
| `PUT` | `/channels/:channel/sessions/:id` | 首次创建返回 `201` + `Location`；同 ID 幂等返回 `200` | `server.openSession` 判存后调用 `server.createSession` |
| `GET` | `/channels/:channel/sessions/:id` | `200`：返回会话视图 | `server.openSession` + `session.view()` |
| `DELETE` | `/channels/:channel/sessions/:id` | 静止删除返回 `204`；忙碌会话返回 `409 session-busy` | `server.deleteSession({channel, sessionId})` |
| `POST` | `/channels/:channel/sessions/:id/inputs` | 首次接纳返回 `202` + `Location`；同 `requestId` 重提返回 `200` | `session.findInput` 判重后调用 `session.submit` |
| `GET` | `.../inputs/:requestId` | `200`：返回输入视图（终态附 `output` 或仅含 `code` 的 `error`） | `session.findInput(requestId)` |
| `GET` | `.../inputs/:requestId/events` | `200 text/event-stream`：首帧 `snapshot`，终态 `result` 后关流 | `session.watch({requestId})` |
| `GET` | `.../usage[?requestId=]` | `200`：返回五项 Token 与缓存统计视图 | `session.usage({requestId?, investigationRef?})` |
| `POST` | `.../cancellations` | `200`：持久化停止决定并等待有限收尾 | `session.cancel(turnId?, {branchId?})` |
| `GET` / `POST` | `.../safe-points`、`.../rewinds` | `generation` 不支持时间线分叉，返回 `400 unsupported-capability` | `session.safePoints()` / `session.rewind()`（仅 `interactive`/`workflow` 支持） |

## 关键实现细节

1. **三语言一致的错误与回执投影**：错误响应统一序列化为 `{"error": {"code": "..."}}`，HTTP 状态码直接取自 `ServiceError.status`；首次接纳回执（`202`）固定返回接纳瞬间的 `{requestId, sessionId, status: "accepted", progress: {phase: "accepted"}, cancelRequested: false}` 快照，与 Python、Rust 参考实现保持逐字段一致（详见 [参考交付层规范](../../docs/design/delivery-reference.md)）。
2. **SSE 首帧校验与断连隔离**：在写出 `text/event-stream` 响应头前先获取首条事件，确保未知输入或无权请求仍以标准 JSON 错误码返回；客户端中途断开连接仅调用迭代器 `return()` 释放内存观察者，不取消后台正在执行的业务请求。
3. **启动恢复与优雅退出**：服务启动时扫描数据卷中已存在的会话，依次执行 `openSession` 与 `session.recover()`（单个损坏会话不阻塞其余会话恢复）；收到 `SIGTERM` 或 `SIGINT` 时停止接收新连接并调用 `server.close()`，等待在途任务收尾并释放数据卷独占锁后退出。
