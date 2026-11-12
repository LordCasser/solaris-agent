# `examples/` — reference HTTP delivery layer

SDK 只提供原生函数 API:装配、session 管理、提交、观察、取消、恢复。**对外的 AI 服务交付**
(HTTP 路由、SSE 编码、鉴权暴露、端口监听)不属于 SDK 合同,由使用方自己包装。

本目录是那层包装的**参考实现**,不是 SDK 的一部分:

- 不从包入口导出(`package.json` 的 `exports` 只有 `.` → `dist/src/index.js`);
- 不参与 SDK 的公开契约、兼容性承诺或版本演进,也不是验收门;
- 供复制、修改后放进使用方自己的服务,而不是被依赖。

| 文件 | 作用 |
|---|---|
| [http-server.ts](http-server.ts) | 用 `node:http` 把公开 API 包成一个小型 HTTP/SSE 服务,并在启动时恢复数据卷、在 SIGTERM/SIGINT 时收尾退出 |
| `README.md` | 本文件:参考实现的定位、运行方式、路由与原生 API 的对应关系、以及刻意不做的部分 |

## 运行

```sh
cd typescript && npm run build
node dist/examples/http-server.js
```

`tsconfig.json` 的 `include` 覆盖 `examples`,`rootDir` 为 `.`、`outDir` 为 `dist`,所以入口编译后是
`typescript/dist/examples/http-server.js`。环境变量:

| 变量 | 含义 | 缺省 |
|---|---|---|
| `SOLARIS_API_TOKEN` | 调用方 bearer token(必填) | — |
| `SOLARIS_LLM_KEY` | provider 凭证,装配时经 `resolveCredential` 交给 SDK(必填) | — |
| `SOLARIS_ENDPOINT` | Chat Completions 基址,例如 `https://api.example.com/v1`(必填) | — |
| `SOLARIS_MODEL` | 模型 id(必填),完整 key 为 `gateway/<model>` | — |
| `SOLARIS_CONTEXT_TOKENS` | 模型上下文窗口 | `8192` |
| `SOLARIS_MAX_OUTPUT_TOKENS` | 单次采样输出上限 | `1024` |
| `SOLARIS_DATA_DIR` | Journal 卷目录;重启必须指向同一目录才能恢复 | `<cwd>/solaris-data` |
| `HOST` | 监听地址 | `127.0.0.1` |
| `PORT` | 监听端口 | `8080` |

## 路由与原生 API 的对应关系

`:channel` 目前只有 `text`(一个 generation channel),`:id` 是 sessionId。除 SSE 外所有响应都是
`application/json`,全部带 `Cache-Control: no-store`。

| 方法 | 路径 | 行为 | 原生 API |
|---|---|---|---|
| GET | `/channels/:channel/sessions` | `{items:[view]}` | `AgentServer.listSessions({channel, principal})` |
| PUT | `/channels/:channel/sessions/:id` | 首次 201 + `Location`,`{metadata?}` 可选;已存在 200 | `openSession` 判存在(`session-not-found` → 未建),再 `createSession` |
| GET | `/channels/:channel/sessions/:id` | session 视图 | `openSession` + `Session.view()` |
| DELETE | `/channels/:channel/sessions/:id` | 204;忙碌 session 拒绝为 409,不隐式取消 | `AgentServer.deleteSession({channel, sessionId})` |
| POST | `/channels/:channel/sessions/:id/inputs` | 首次 202 + `Location`;同 requestId 重投 200(原回执);第二个不同输入 409;generation 带 `mode` → 400 | `Session.findInput` 判重投,否则 `Session.submit(requestId, content, {mode?, branchId?})` |
| GET | `.../inputs/:requestId` | 输入视图:`requestId`/`sessionId`/`status`/`progress`/`cancelRequested`/`commitSeq`/`contentVersion`;终态另有 `output` 或只含 `code` 的 `error` | `Session.findInput(requestId)` |
| GET | `.../inputs/:requestId/events` | SSE:首条 `event: snapshot`,终态 `event: result`,其后流结束 | `Session.watch({requestId})` |
| GET | `.../usage[?requestId=]` | 用量统计 | `Session.usage({requestId?, investigationRef?})` |
| POST | `.../cancellations` | 停止回执;已终结输入原样返回原终态 | `Session.cancel(turnId?, {branchId?})` |
| GET | `.../safe-points` | generation 无时间线 → 400 `unsupported-capability` | 无(interactive/workflow 才是 `Session.safePoints()`) |
| POST | `.../rewinds` | 同上 400 `unsupported-capability` | 无(interactive/workflow 才是 `Session.rewind()`) |

错误体只带稳定码:`{"error":{"code":"..."}}`(不带 SDK 的 `message`/`details`,三语投影逐字段一致),
HTTP 状态取 `ServiceError.status`;非 `ServiceError` 一律 500 `internal-error`,不回显内部消息。
未知路径 404 `not-found`,方法不匹配 405 `method-not-allowed` + `Allow`,缺失/错误 token 401 `unauthenticated`。

## 交付层的几处取舍

- **认证与主体**:HTTP 边缘校验一个 bearer token(常数时间比较),因此这个参考实现只有一个固定 principal;
  session 按 principal 绑定,所以该值必须跨重启稳定。真实部署应改为从自己的 token 解析主体。
- **session 视图补齐两个活事实**:SDK 的 `Session.view()` 对 interactive/workflow 已带 `active`,单输入
  kind 投影的是输入状态,因此交付层补 `active`(是否还有未收尾工作)与 `cancelRequested`(停止决定与
  cancelled 终态同批提交,故静止读按状态派生)。
- **接纳回执**:202 表示"已接纳待处理",不是"仍在等待",所以回执就是接纳瞬间的快照:`status` 与
  `progress.phase` 都是 `accepted`,不在返回前回读输入状态(否则模型快时会读到 `generating`)。回执只含
  `requestId`/`sessionId`/`status`/`progress`/`cancelRequested`;`commitSeq`/`contentVersion` 属于输入视图。
  重投同一 requestId 返回同一份回执,不重新接纳、校验或派发。
- **输入视图**:`GET .../inputs/:requestId` 投影固定字段,`output` 只在 completed 终态出现,
  `error` 只在失败出现且只含 `code`。
- **SSE 与断连**:首个事件在写响应头之前取到(未知输入因此仍是 JSON 404);终态 `result` 之后立即结束
  响应,不会再有 `delta`。客户端断开只释放观察(`watch().return()`),不取消、不停止、不恢复业务。
- **启动恢复**:先对卷内每个 journal `openSession`(只打开,不创建、不调度),再逐 session 调用
  `recover()`;一次损坏的 journal 不影响其余 session。`recover()` 只封闭崩溃遗留的未决位置,
  已提交终态的结果不会被重采样。崩溃遗留的 attempt 结果未知时,交付层在 stderr 报告,是否重试由宿主决定。
- **关闭**:SIGTERM/SIGINT 停止接受连接 → `AgentServer.close()`(取消并等待在途尝试,再关 Journal、
  释放卷锁;关闭不等于业务取消)→ 退出。

## 刻意没有做的部分

这个参考实现只覆盖一种 channel 和一个进程内主体,不包含:interactive/workflow/loop 的路由与消息分页、
工具事实与工具值、`configuration`/`rebind`/`context`/`response`、时间线分叉、按调用方的鉴权与限流、
TLS、反向代理与多副本、结构化日志与指标。这些都在公开 API 里,按上表同样的方式接线即可。
