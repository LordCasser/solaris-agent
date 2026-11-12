# 参考交付层（HTTP/SSE 契约参考）

> **本文件不构成 SDK 验收门。** SDK 只承诺原生函数 API：四类 channel 与 session 管理的创建、提交、观察、读取、取消与删除都经各语言公开入口完成。SDK 不提供 HTTP 路由、SSE 交付与鉴权暴露，这些由使用方自行包装。下文的路径、事件形状与状态码是**参考映射**，供使用方实现交付层时对齐，可整体复制并修改，不产生通过/失败判定。
>
> 根 OpenSpec 只用原生语义表述合同：观察用观察流（对应各语言的 `watch`），读取用读取入口，错误面用 `result.error`。本文件不扩大也不重新定义任何已承诺语义；与 [根 OpenSpec](../../openspec/README.md) 冲突时以 spec 为准。

## 现状与来源

- 本次把 9 个根 spec 中的 HTTP 路径、SSE 事件与状态码表述迁出，spec 只保留语义。迁出条目逐条列在下表「原出处」。
- 参考实现由各语言 `examples/` 携带（`typescript/examples/http-server.ts`、`python/examples/http_server.py`、`rust/examples/http_server.rs`），文件头标注「参考交付层，非 SDK 合同，使用方可复制修改」。三语言当前包内没有 http 模块，公开导出面不含 http 符号。Python 参考实现已按当前原生 API 恢复为 [python/examples/http_server.py](../../python/examples/http_server.py)；其余两语言在各自批次补齐前，可读的仍是重写前的存档副本 `archive/{typescript,rust}_old/examples/`。
- 逐行把映射对应到参考实现代码的「参考实现」一栏**尚未填写**，留给后续任务补；本版表格只给方法与路径。
- 更完整的路由清单（含创建、配置、messages、safe-points、rewinds、cancellations、usage）见[第 2 章 服务接口](service/02-api.md)。该章描述的是参考交付层的形状，不是 SDK 合同；其中 adapter 部分的措辞同步留给后续文档批次。

## 本次迁出的传输映射

下表路径相对 `/channels/{channel}/sessions/{sessionId}`，`{channel}` 与 `{sessionId}` 为路径参数，均取自调用方在当前授权下已持有的身份。「语义」列是 spec 保留的原生要求，参考层负责把它映射成具体报文。

| 方法 | 路径 | 语义（spec 保留的部分） | 原出处 |
|---|---|---|---|
| `POST` | `/rebind` | 请求 `{expectedHead:{branchId,head},implementationHash}`；使用当前 configure 权限，成功返回更新后的 session 视图并记录 binding 变更；分支头或目标标识不匹配时冲突，不误接纳并发更新 | `session-service`「Session 实现依赖和显式重绑定」 |
| `GET` | `/activity` | 活动快照 `{sessionId,commitSeq,conversations,requests}`；可选 `conversationId` 缩小范围；只读，不启动或恢复工作 | `session-service`「Session 活动投影与范围观察」 |
| `GET` | `/events` | session 范围活动观察：先 snapshot，再 `activity`/`tool` 增量，均带原身份与 commitSeq | `session-service`「Session 活动投影与范围观察」 |
| `GET` | `/inputs/{requestId}/events` | 既有输入范围观察（原 spec 表述为「继续使用原资源」）：snapshot、progress、message、delta、result | `session-service`「Session 活动投影与范围观察」 |
| `GET` | `/responses/{requestRef}` | 已提交模型响应 `{sessionId,requestRef,commitSeq,model,text,stop,blocks}`；未接纳完整响应时 `response-not-found` | `session-service`「已提交模型响应的受控读取」 |
| `GET` | `/context?requestRef=...` | 该原请求冻结的 `contextTokens`、`estimatedInputTokens`、`reservedOutputTokens`、`headroomTokens`、`remainingInputTokens`；未知值为 null，不猜默认值 | `tool-conversations`「单次请求预算快照」 |
| `DELETE` | `/`（session 根路径） | 仅删除静止 session：无在途调用、排队或待执行输入、活动 loop、未收尾子工作及待提交事务；忙碌时 `session-busy` 拒绝且不隐式取消、停止或修改其工作；不存在的对象 `session-not-found` | `session-service`「仅删除静止 Session」 |
| `GET` | `/inputs`、`/inputs/{requestId}` | 输入列表与单项输入；分支与 historyHead 字段按 [timeline-branches](../../openspec/specs/timeline-branches/spec.md) 的共同控制与读取字段 | `timeline-branches`「共同控制与读取字段」 |

另有几处被迁出的传输措辞没有独立路径，参考层按右列理解即可：

| 原表述 | 现表述 | 参考层对应 | 原出处 |
|---|---|---|---|
| `HTTP cancellations` | SDK loop 取消入口（`scope=session`） | `POST /cancellations` | `session-service`「loop 取消覆盖未来触发」 |
| `不新增 HTTP 恢复资源` | 不新增独立的恢复资源 | 没有对应路径：恢复只经宿主显式 resume | `session-service`「进程恢复与版本固定」 |
| `首个 SSE 事件尚未写出时返回 JSON 403` | 首个观察事件尚未写出时拒绝 | 写 SSE 头前完成初始认证/授权，拒绝时返回 JSON 错误体与拒绝状态 | `session-service`「查询与观察不改变执行」 |
| `HTTP 成功` | 传输成功 | 计量确认只看协议事件，不看 2xx | `usage-statistics`「逐字段最终确认」 |
| `HTTP 可以先通过公开 open 进行基础预检查…`（整句删除） | 无对应语义 | usage 读取在 SDK 入口一次固定快照并授权，不做预检查 | `usage-statistics`「统计读取的快照与当前授权」 |

## 启动恢复（参考）

参考层启动时先按公开入口逐个打开数据目录里的 session（列举是只读的，不注册、不恢复），再调用一次 SDK 的恢复入口（Python `AgentServer.recover()`），之后才开始监听。这次恢复只结算崩溃前未完成的工作，**不重发已经发出的模型请求**：

- 未被判定的在途请求以一个 `pending` attempt 留在原冻结 request 上，输入以 `failed`/`result-unknown` 收尾；崩溃前已判定失败的 attempt 按其原 `code` 重放，不重新分类。
- usage 保留该 attempt 的未知计量：`observed` 为 null，`incompleteAttempts` 计入，`tokens.total` 因缺项而为 null；不为了补全统计重新采样。
- 已提交的终态与 usage 在重启后原样可读，不重跑、不重写。

宿主需要重试时以新的 `requestId` 提交新输入，由宿主自己承担重复计费与重复外部动作的判断；参考层不提供「重试原输入」的入口，也不把恢复结果写成新的业务输入。恢复入口只在宿主显式调用时运行：读取、重新登录与重复提交都不触发恢复。

## SSE 事件形状（参考）

参考层用标准 `event:`/`data:` 帧承载观察事件：`event: <type>` 接 `data: <单行 JSON>`，空行结束。JSON 与 SDK 交付的观察项同源，传输层不新增只存在于这一层的事件类型。SSE 响应头另带 `Cache-Control: no-store` 与关闭代理缓冲的 `X-Accel-Buffering: no`，并按固定间隔写心跳。

两类观察 scope 的事件形状不同，不能混作一个固定视图：

| scope | 入口 | 事件 |
|---|---|---|
| 输入 | `/inputs/{requestId}/events` | `snapshot`、`progress`、`message`、`delta`、`result` |
| session / conversation | `/events`、`/activity` | `snapshot`、`activity`、`tool`、`delta` |

- 输入事件带 `type` 与原 `input`（InputView），承载原输入状态、interactive 主对话消息和内容预览。
- session 事件带 sessionId、commitSeq 及原 conversation/request 身份；`activity` 与 `tool` 携带原身份和 commitSeq，同一 session 的活动观察可缩小到一个 conversation，无 conversation 的请求以 null 表示，不合成占位会话。
- `delta` 带 requestRef、attempt、kind、blockIndex、sequence 与 conversationId/turnId；reasoning 与 text 按实际顺序分块，不伪造思维链。
- 预览（partial/delta）只反映当前进程实际持有的临时内容，retry、失败、取消与 close 后移除；它不构成已接纳业务结果。
- 观察流不重放历史：断连或 `slow-observer` 结束后按同一 scope 续订，先交付当前 snapshot 再交付后续增量。缺口用结束错误的 `details.lastCommitSeq` 与 snapshot 的 `commitSeq` 判定，再用有界读取补齐。

`result.error` 的字段（参考）：

| 字段 | 说明 |
|---|---|
| `code` | 稳定错误码，与 SDK `result.error.code` 同一取值，不因传输改变 |
| `message` | 参考层写 `code` 的文本形式，不把 details 折叠进来 |
| `details?` | 可选 JSON object，只含调用方有权获知的有限定位事实，如 `constraint`、`lastCommitSeq`、`limit`、`actual` |

同一失败经 SDK 读取、观察流 `result.error` 与历史查询呈现时，字段语义相同；`details` 不内嵌工具参数、结果正文、凭证或私有路径。

## 状态码映射建议（参考）

SDK 的错误面是 `code` 加一个与传输无关的状态提示值；把这些提示值落成 HTTP 状态是参考层的职责，参考实现直接采用错误自带的状态提示。下表是建议取值。

| 状态码 | 适用 | 代表 code |
|---|---|---|
| 400 | 报文形状、参数或能力不适用 | `invalid-*`、`invalid-metadata`、`unsupported-capability` |
| 401 | 未认证 | 参考层自设，如 `unauthenticated`（SDK 不产出该 code；宿主凭证回调失败是 `invalid-credential`，见 503） |
| 403 | 当前授权拒绝 | `forbidden`、`conversation-forbidden` |
| 404 | 目标不存在或对调用方不可见 | `session-not-found`、`response-not-found`、`rewind-point-not-found`、`unknown-channel` |
| 405 | 方法不允许，附 `Allow` | — |
| 409 | 状态、分支或忙碌冲突 | `session-busy`、`stale-branch`、`rewind-busy`、`rewind-id-conflict`、`nothing-to-cancel`、`input-limit`、`volume-already-open` |
| 413 | 单批或记录过大 | `record-too-large` |
| 415 | 报文不是 JSON | — |
| 500 | 未分类内部失败 | `internal-error` |
| 503 | 实现/授权不可用、关闭中、凭证不可解析或观察缓冲耗尽 | `authorization-unavailable`、`storage-failed`、`corrupt-session`、`session-closed`、`server-closed`、`invalid-credential`、`artifact-not-found`、`slow-observer` |

业务失败不是传输失败：已接纳请求的失败仍以成功状态返回其快照，由 `status` 与 `error` 表达。`401`、`405`、`415` 与连接层行为属于参考层自行补充的约定，SDK 不为此产出 code。

若这些映射将来要成为合同，须作为共同接口变更另行定义与验收。

## 三语参考实现必须逐字一致的投影形状

三份参考实现是**同一个交付契约的三种写法**，不是三个各自演化的示例。以下字段由 `scripts/check-http-contract.py` 逐字段比较，任一处不同即失败。

### 错误体

```json
{"error": {"code": "<稳定码>"}}
```

只含 `code`。**不写 `message`**：SDK 的 `message` 在 Python 是空的、在 TS/Rust 等于 code，把它带进响应会让三语必然不同，且宿主真正需要的是可判别的 code。参考层自设的码只有两个：`unauthenticated`（401）与 `method-not-allowed`（405）；其余一律用 SDK 的 code。

### 提交回执（`POST .../inputs` 的 202/200 响应）

```json
{"requestId": "...", "sessionId": "...", "status": "accepted",
 "progress": {"phase": "accepted"}, "cancelRequested": false}
```

- 这是**接纳瞬间**的快照。不要在返回前重新读取输入状态——否则模型快时 `phase` 已经变成 `generating`，三语会因调度快慢而不同。
- `commitSeq` / `contentVersion` 属于输入视图（`GET .../inputs/:id`），**不进**接纳回执。

### 输入视图（`GET .../inputs/:id`）

`{requestId, sessionId, status, progress, cancelRequested, commitSeq, contentVersion, output?}`。`output` 只在终态出现；`error` 只在失败出现且同样只含 `code`。

### 使用统计（`GET .../usage`）

原样投影 SDK 的 usage 视图。整数与浮点不要混用：`inputCoverage`/`attemptCoverage` 用 `0.0` 形式或同为 `0`，但三语必须相同。

### 规则

新增字段时，先改本节再改三个实现；否则下一次比较仍会因实现各自取舍而失败。
