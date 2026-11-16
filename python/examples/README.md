# examples:参考交付层

## 用途:

演示如何只用 Python 标准库把 `solaris_agent` 的原生 API 包装成 HTTP/SSE 服务。

## 架构位置与职责边界:

- 本目录不在 SDK 分发面内。
  - `solaris_agent` 只提供进程内 API(装配 server、创建 session、提交/读取/取消/关闭),对外路由、认证、SSE 与部署归使用方;`http_server.py` 是**参考实现**,不随包导出、不被 SDK 引用,使用方应复制后按自己的身份、授权与网络策略修改。
  - 跨语言的同一交付语义由 [scripts/check-http-contract.py](../../scripts/check-http-contract.py) 以各语言参考实现为被测物检查,该 runner 不是 SDK 验收门。

## 当前功能:

`http_server.py` 单文件,只依赖标准库;模型传输由 SDK 的 `ChatCompletions` 完成,因此 venv 需要装有 `aiohttp`(SDK 运行时函数内导入,不是包依赖)。

## 启动

```bash
python/.venv/bin/python python/examples/http_server.py
```

| 环境变量 | 必填 | 说明 |
|---|---|---|
| `SOLARIS_API_TOKEN` | 是 | HTTP 层比对的 Bearer token |
| `SOLARIS_LLM_KEY` | 是 | 传给 provider 的 BYOK 凭据 |
| `SOLARIS_ENDPOINT` | 是 | Chat Completions base URL,如 `http://127.0.0.1:9000/v1` |
| `SOLARIS_MODEL` | 是 | 模型条目 id;channel 声明为 `primary/<model>` |
| `SOLARIS_CONTEXT_TOKENS` | 是 | 目录模型窗口,用于派发前预算检查 |
| `SOLARIS_MAX_OUTPUT_TOKENS` | 是 | 目录模型与 channel sampling 的输出上限 |
| `SOLARIS_DATA_DIR` | 否 | 数据目录,缺省 `data` |
| `HOST` | 否 | 监听地址,缺省 `127.0.0.1` |
| `PORT` | 否 | 监听端口,缺省 `3000` |

- 启动顺序即交付语义的一部分:先列出数据目录里的 session、逐个 `open_session`,再调用一次 `AgentServer.recover()`,最后才开始监听。
  - `list_sessions` 是只读列举,不注册、不恢复;崩溃中断的工作只在这次显式恢复里结算(收为 `result-unknown` 或重放已判定的失败,不重新采样),不靠客户端请求触发。
  - `SIGINT`/`SIGTERM` 先停监听,再 `await AgentServer.close()` 收尾并释放卷锁。

## 路由与 SDK 调用

`:channel` 当前只有 `text`;其他名字由 SDK 以 `unknown-channel`/404 拒绝。

| 方法 | 路径 | SDK 原生调用 |
|---|---|---|
| GET | `/channels/:channel/sessions` | `AgentServer.list_sessions(channel, principal)` |
| PUT | `/channels/:channel/sessions/:id` | `AgentServer.open_session(...)`,缺失时 `create_session(...)`,`Session.view()` |
| GET | `/channels/:channel/sessions/:id` | `AgentServer.open_session(...)` + `Session.view()` |
| DELETE | 同上 | `AgentServer.delete_session(channel, session_id)`,204 |
| PATCH | 同上 | 不调用 SDK:405 + `Allow: GET, PUT, DELETE` |
| POST | `.../sessions/:id/inputs` | `Session.find_input(...)` 判定重投 + `Session.submit(request_id, content)`;回执按接纳事实构造,不再重读 |
| GET | `.../inputs/:requestId` | `Session.find_input(request_id)` |
| GET | `.../inputs/:requestId/events` | `Session.watch(request_id=...)` 的异步事件流 |
| GET | `.../usage[?requestId=]` | `Session.usage(request_id=..., investigation_ref=...)` |
| POST | `.../cancellations` | `Session.cancel()` |
| GET | `.../safe-points` | `Session.safe_points()` |
| POST | `.../rewinds` | `Session.rewind(operation_id, point_id, expected_head)` |

### 可观察语义

- 每个响应都带 `Cache-Control: no-store`;错误体为 `{"error":{"code":...}}`,状态码取自 `ServiceError.status`。
- 认证只认 `Authorization: Bearer <SOLARIS_API_TOKEN>`;缺失或不符一律 401 `unauthenticated`,且在解析资源之前判定。
- 创建成功 201 并带 `Location:<path>`,已存在 200。
  - 提交的首个输入 202 并带 `Location:<path>/inputs/<requestId>`;
  - 同 `requestId` 重投 200 并返回同一接纳回执;
  - 同一 session 的第二个不同输入由 SDK 以 `input-limit`/409 拒绝;
  - generation 声明不接受 `mode` 选择器,带 `mode` 一律 400 `unsupported-capability`。
- 接纳回执固定为 `{requestId, sessionId, status, progress, cancelRequested}`:`status` 恒为 `accepted`,`progress` 恒为 `{"phase":"accepted"}`。
  - 这是接纳瞬间的快照,不在返回前重读输入状态,因此模型启动快时也不会变成 `generating`;首个接纳的 `cancelRequested` 为 `false`,同 `requestId` 重投不是新接纳,只按原输入报告它是否已被停。
  - `commitSeq`/`contentVersion` 只属于输入视图。
  - 输入视图按契约字段集投影:两个版本字段始终在,`output` 只在终态出现,`error` 只在失败出现且只含 `code`。
- session 视图是 `Session.view()` 加两个交付事实:`active`(仍有未收尾输入;interactive/workflow 已自带分支级值则保留)与 `cancelRequested`(最新输入由取消决定收尾)。二者都从同一次已提交读取派生,冷 session 亦然,不另存状态。
- SSE 每个事件一帧 `event: <type>` + `data: <JSON>`;SDK 的 `snapshot`、`progress`、`message`、`delta`、`result` 原样转发。终态只由 `result` 关闭流,`result` 之后不再有 `delta`。
- 断开 SSE **不取消业务**:参考实现只 `aclose()` 自己的观察,不调用 `cancel`、不恢复、不重做;已经提交的输入照常走到终态。
- `/safe-points` 与 `/rewinds` 直接调用 SDK 的同名入口,由 channel kind 决定能力:generation 因此得到 400 `unsupported-capability`,而不是在适配层另写一份能力判断。

### 有意省略:

- 单一 generation channel、单一固定 principal、无 metadata、无跨 session 列举/报告、SSE 无心跳、无请求体以外的限流或审计。
  - 省略心跳是因为 SDK 的观察是事件驱动的:取消一个挂起的 `anext` 会注销观察,定时器必须与事件拉取分开实现;生产部署若需要穿透代理空闲超时,应在自己的实现里补,别直接取消挂起的读取。
  - 其余省略项属于使用方的产品决策,不是 SDK 合同。

## 验证

```bash
python/.venv/bin/python scripts/check-http-contract.py python
```

- runner 自起受控 provider,覆盖启动、认证、创建/查询、输入接纳与重投、SSE 断连、取消、截断、usage 累计,以及 SIGKILL 后用同一 `SOLARIS_DATA_DIR` 重启。
  - 重启那段锁定的是**恢复不重采**:被崩溃打断的请求保留一个 `pending` attempt、输入收为 `failed`/`result-unknown`、provider 调用数仍为 1,usage 计入 `incompleteAttempts` 而 `tokens.total` 为 null;已提交的终态与 usage 原样可读。
  - 需要重试的宿主以新 `requestId` 提交新输入,参考层不代它重发(见[参考交付层](../../docs/design/delivery-reference.md#启动恢复参考))。

当前输出:`python: HTTP, SSE, cancellation and SIGKILL recovery passed`(退出码 0)。
