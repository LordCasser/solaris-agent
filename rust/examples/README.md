# examples:参考交付层

**用途**:把 `solaris-agent` 的进程内函数 API 包成一个最小 HTTP/SSE 服务,供使用方
复制到自己的服务里改造。

**这不是 SDK 合同的一部分。** Rust 包只交付原生 API:装配、session、提交、观察、
取消与恢复。对外 HTTP 路由、SSE 编码、鉴权暴露和部署都由使用方自己装配;本目录的
文件不是 `solaris_agent` 的公开导出面,不参与契约、兼容性承诺或版本演进,也不随
`cargo package` 打进 crate(`Cargo.toml` 的 `include` 白名单只含 `src/**`、
`tests/**`、`README.md`、`Cargo.toml`、`Cargo.lock`)。参考映射的书面说明见
[`docs/design/delivery-reference.md`](../../docs/design/delivery-reference.md) 与
[服务接口](../../docs/design/service/02-api.md);两者冲突时以根 `openspec/` 的
原生语义为准。

## 运行

```bash
cd rust && cargo build --example http_server
SOLARIS_API_TOKEN=... SOLARIS_LLM_KEY=... SOLARIS_ENDPOINT=https://gateway.example/v1 \
SOLARIS_MODEL=chat SOLARIS_DATA_DIR=./data ./target/debug/examples/http_server
```

| 环境变量 | 必填 | 缺省 | 含义 |
| --- | --- | --- | --- |
| `SOLARIS_API_TOKEN` | 是 | — | 交付层的 bearer token |
| `SOLARIS_LLM_KEY` | 是 | — | `resolve_credential` 交出的 provider 密钥 |
| `SOLARIS_ENDPOINT` | 是 | — | provider `baseUrl`;协议层补 `chat/completions` |
| `SOLARIS_MODEL` | 是 | — | 目录里的模型 id,与 `gateway/` 拼成 `provider/model` |
| `SOLARIS_CONTEXT_TOKENS` | 否 | `8192` | 目录条目 `contextTokens` |
| `SOLARIS_MAX_OUTPUT_TOKENS` | 否 | `1024` | channel 输出上限,同时写进目录条目 |
| `SOLARIS_DATA_DIR` | 否 | `./solaris-data` | 数据卷目录(日志、artifact、卷锁) |
| `HOST` | 否 | `127.0.0.1` | 监听地址 |
| `PORT` | 否 | `8080` | 监听端口(非 `0`) |

## 路由与原生 API 的对应关系

下表路径相对 `/channels/:channel/sessions`,字段与语义按各 handler 上方的注释。

| 方法与路径 | 交付层行为 | 原生入口 |
| --- | --- | --- |
| `GET /channels/:channel/sessions` | `200` + `{items,nextCursor}`,`limit` 1–200(缺省 50)、`cursor` 为偏移量 | `AgentServer::list_sessions` |
| `PUT /channels/:channel/sessions/:id` | `{metadata?}`;首次 `201` + `Location`,同 ID `200` | `AgentServer::open_session`(存在性探针)+ `create_session` |
| `GET /channels/:channel/sessions/:id` | `200` + session 视图,另加 `active`/`cancelRequested` | `Session::view` |
| `DELETE /channels/:channel/sessions/:id` | `204`,无正文;忙碌时 `session-busy` `409` | `AgentServer::delete_session` |
| `POST /channels/:channel/sessions/:id/inputs` | `{requestId,content,mode?,branchId?}`;首次 `202` + `Location <path>/<requestId>`,同 ID `200`,同 session 第二条新输入 `409 input-limit`,generation 带 `mode` `400 unsupported-capability` | `Session::find_input` + `Session::submit` |
| `GET /channels/:channel/sessions/:id/inputs/:requestId` | `200` + 投影后的输入视图 `{requestId,sessionId,status,progress,cancelRequested,commitSeq,contentVersion,output?,error?}`;`output` 只在终态、`error` 只在失败且只含 `code`;未知 `404 input-not-found` | `Session::find_input` 经 `input_body` 投影 |
| `GET /channels/:channel/sessions/:id/inputs/:requestId/events` | `200 text/event-stream`;首帧 `event: snapshot`,终态 `event: result` 后关闭;15s 心跳注释 | `Session::watch` |
| `GET /channels/:channel/sessions/:id/usage[?requestId=&investigationRef=]` | `200` + 用量视图;未知查询键 `400 invalid-usage-scope` | `Session::usage` |
| `POST /channels/:channel/sessions/:id/cancellations` | `{turnId?,branchId?}`;`200` + 被停输入的终态视图 | `Session::cancel` / `cancel_turn` |
| `GET /channels/:channel/sessions/:id/safe-points` | generation 无分叉能力:`400 unsupported-capability` | `Session::safe_points` |
| `POST /channels/:channel/sessions/:id/rewinds` | `{operationId,pointId,expectedHead}`;首次 `201`、幂等 `200`;generation `400 unsupported-capability` | `Session::rewind` |

**通用约定**

- 每个响应(含 `204`、`401`、`405`、SSE)都带 `Cache-Control: no-store`。
- 认证是 `Authorization: Bearer <token>`;缺或错都是 `401 unauthenticated`(SDK 不
  产出该 code,401 属于交付层自己补充的约定)。token 只决定"能不能进来",所有调用
  共享同一个固定 principal;真实部署应从 token 派生出 namespace/id/scope。
- 一个请求只能映射到声明过的字段:未声明字段 `400 invalid-input`,正文不是 JSON
  object `415 invalid-json`,正文超过 128 KiB `413 body-too-large`,路径分不出资源
  `404 not-found`,方法不对 `405 method-not-allowed` + `Allow`。
- 错误体是 `{"error":{"code","details?}}`,`code` 与状态码直接取自 SDK 的
  `Error`(`Error::status` 本身就是传输中性的提示值),`details` 原样透出记录里那
  一份。**不写 `message`**:SDK 的 `message` 在三种语言里取值不同(空串或 `code`
  的文本形式),带进响应会让同一个失败在交付面长得不一样;宿主需要的是可判别的
  `code`。输入视图里的 `error` 与它同形,同样只留 `code`。
- session 视图在 SDK 视图上补两个字段:`active`(业务是否尚未终结;interactive/
  workflow 由 SDK 给出,单输入 kind 按输入状态派生)与 `cancelRequested`(停止决定
  与 `cancelled` 终态同批提交,因此可由状态派生)。
- 提交回执固定
  `{sessionId,requestId,status:"accepted",progress:{"phase":"accepted"},cancelRequested}`:
  `202` 的意思是"已接纳待处理",不是"仍在等待",所以 `status` 与 `progress.phase`
  都钉在接纳瞬间,首次接纳提交成功后不再读回输入状态(否则模型快时 `phase` 已经
  变成 `generating`)。`commitSeq`/`contentVersion` 属于输入视图,不进回执;同 ID
  重投返回原输入的同一份回执,只按原输入报 `cancelRequested`。
- SSE 事件就是 SDK 观察项本身:`event: <item.type>` + `data: <单行 JSON>`,交付层不
  新增只属于传输层的事件类型。断连只释放观察者(`WatchStream` 的 drop),不取消、
  不停止、不恢复业务。

## 启动时的冷恢复

启动时先按 `<SOLARIS_DATA_DIR>/<channel>/*.jsonl` 枚举本卷的 session,逐个
`open_session`(只登记,不创建、不调度、不恢复),再对每个 session 显式
`Session::recover()`;两者都在开始监听之前完成,所以重启的进程不用等下一个 HTTP
请求才处置崩溃留下的工作。逐个 session 恢复:一份损坏的日志会被跳过,不会让服务
起不来。恢复本身就是宿主的显式选择——`GET`、重新登录、重复提交都不会触发它。

## 刻意保持最小的部分

- 只声明一种 channel(`text`,generation)与一个 provider;`messages`、`activity`、
  `response`、`context`、`configuration`、`rebind`、session 级 `/events` 都未接线。
  interactive/workflow 的 route(分支输入、`safe-points`/`rewinds` 的成功路径、
  `turnId` 取消)只有 kind 分派与错误透传。
- 不用 axum/hyper 之类的框架:`std::net::TcpListener` + 每条连接一条标准库线程,
  只实现本文件需要的 HTTP/1.x 片段(一行请求行、若干头、`Content-Length` 正文),
  且总是答 `Connection: close`。没有 `keep-alive`、管道、TLS、gzip。
- 查询串不做百分号解码;`cursor` 是偏移量而不是绑定原快照的不透明游标。
- 没有信号处理:进程收到 `SIGTERM` 直接退出。卷锁由 OS 释放,下一次启动按日志重放。

## 启动恢复的结算语义(本层不绕过)

`docs/design/delivery-reference.md`「启动恢复(参考)」写明的语义,本层原样透传,不做任何补偿:

- 崩溃前已发出的模型请求**不会重发**。未被判定的在途 attempt 以一条 `pending`
  记录留在原冻结 request 上,输入收成 `failed` / `result-unknown`;崩溃前已判定失败
  的 attempt(写下了 `failed` + `code`)按原 `code` 重放,不重新分类、不重新采样
  ([`settle_interrupted`](../src/session/handle.rs):`resumable()` 只认 interactive
  挂起的 observe 等待,`Resume::Drive` 只给 workflow/loop)。
- usage 保留该 attempt 的未知计量:`incompleteAttempts` 计入,`tokens.input.observed`
  与 `tokens.total` 因缺项而为 `null`,不为了补全统计重新采样。
- 已提交的终态与 usage 在重启后原样可读,不重跑、不重写。
- 宿主需要重试时以新的 `requestId` 提交新输入,重复计费与重复外部动作由宿主判断。
  本层不提供"重试原输入"的入口,也不把恢复结果改写成新的业务输入。
- 恢复只在宿主显式调用时运行:`GET`、重新登录与重复提交都不触发它。本层在启动时
  调一次,这是参考实现选定的宿主策略,不是 SDK 的自动行为。

blocked 检查点、workflow/loop 检查点与挂起在 observe 等待上的 turn 属于可续行位置:
`recover()` 在 `execute` 授权放行后继续它们,拒绝或不明时收尾已完成、续行不发生。

## 文件

- [`http_server.rs`](http_server.rs) — 本目录唯一的源码:配置读取与装配(`Config`/
  `assembly`)、冷恢复(`restore`)、三语一致的公开投影(`session_body`/`receipt_of`/
  `input_body`)、HTTP 报文读写(`read_request`/`respond_*`)、路由(`Route`/`resolve`/
  `dispatch`)、各 handler、SSE 写出(`stream_events`)与进程生命周期(`main`/
  `accept_loop`)。

## 验证

```bash
cd rust && cargo build --example http_server
cd .. && python/.venv/bin/python scripts/check-http-contract.py rust
```

输出(实测,连续三次一致,退出码 `0`):

```text
rust: HTTP, SSE, cancellation and SIGKILL recovery passed
1 implementations: 15 observable results match
```

该 runner 是**参考契约检查,不是 SDK 的验收门**(其 docstring 如此声明)。场景依次为:
未认证 `401`、创建 `201`/重投 `200`、`kind` 与 `capabilities.rewind=false`、
`safe-points`/`rewinds` 的 `400 unsupported-capability`、`PATCH` 的 `405` + `Allow`、
generation 带 `mode` 的 `400`、提交 `202` + `Location` + 回执形状、同 ID 重投 `200`、
同 session 第二条输入 `409`、SSE 首帧 `snapshot` 且观察者断连不取消业务、完成输出
`{text}`、终态 SSE 无 `delta` 且 provider 只被调用一次、`usage` 的
`attempts`/`tokens`/`cacheRead` 与 `?requestId` 同值、成功后再取消只读返回原终态、
`SIGKILL` 后重开同一数据卷的终态与用量不变、在途取消 `cancelled`、
`finish_reason: length` 的 `truncated-output`、以及重启后的恢复:输入收成
`failed`/`result-unknown`、provider 不再被调用、`attempts=1` 且
`incompleteAttempts=1`、`tokens.input.observed` 与 `tokens.total` 为 `null`。
