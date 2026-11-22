# 原生 SDK 与 HTTP/SSE 参考交付层

> **职责边界说明**：Solaris Agent 核心包只交付进程内原生编程 API。四类 channel 的装配以及会话的创建、提交、观察、读取、分叉、取消与删除均通过各语言公开入口完成。HTTP 路由、SSE 传输、请求体大小限制与身份认证由宿主应用自行包装；三语言 `examples/` 目录下的 HTTP 服务实现（`typescript/examples/http-server.ts`、`python/examples/http_server.py`、`rust/examples/http_server.rs`）作为**参考交付层**提供，供接入方复制或按业务网关规范裁剪，不构成核心 SDK 包的导出符号。
>
> 根 [OpenSpec](../../openspec/README.md) 仅使用原生语义定义跨语言合同（观察流对应 `watch`，状态与历史对应只读查询入口，错误对应结构化 `ServiceError` / `result.error`）。本文件记录如何将原生 SDK 语义映射为标准 HTTP/SSE 接口。

## 1. 架构分工与来源

核心 SDK 与参考 HTTP 交付层的职责划分如下：

- **核心 SDK 包（`solaris-agent`）**：维护数据卷独占锁、会话生命周期、JSONL 提交日志、三态授权调用、模型采样、工具执行、受监督委派、分支 `rewind`、用量聚合与内存有界观察流。三个语言的公开导出面不包含任何 HTTP 框架或路由绑定代码。
- **参考 HTTP/SSE 交付层（`examples/http*`）**：从 HTTP 请求头提取调用方身份（`Principal`），将 URL 路径与 JSON 报文转换为 SDK 方法调用，把 SDK 的 `watch` 异步流编码为 `text/event-stream`（含 15 秒心跳注释与慢消费者断开处理），并将 `ServiceError` 映射为 HTTP 状态码与 JSON 错误体。
- **三语言契约对齐检查**：`scripts/check-http-contract.py` 对三语言参考 HTTP 服务执行相同的请求序列，逐字段比对响应状态码与 JSON 投影，确保三套参考实现对同一 SDK 语义给出完全一致的报文形状。更完整的接口说明见 [第 2 章 服务接口](service/02-api.md)。

## 2. 路由与原生语义映射

下表路径均相对于 `/channels/{channel}/sessions/{sessionId}`，其中 `{channel}` 与 `{sessionId}` 为路径参数：

| 方法 | 路径 | 对应的原生 SDK 语义 | 关联根规格 |
|---|---|---|---|
| `PUT` | `/`（会话根路径） | 创建会话（`createSession`）：按指定 UUID 初始化归属、配置与 `metadata`；同 ID 重复调用幂等返回已有会话视图（首次 `201`，重复 `200`） | `session-service` |
| `GET` | `/`（会话根路径） | 打开并读取会话视图（`openSession` + `view`）：返回持久状态、`implementation`、`metadata`、`capabilities`、当前分支及 `loop` 调度状态 | `session-service` |
| `DELETE` | `/`（会话根路径） | 删除静止会话（`deleteSession`）：仅在无在途调用、无排队输入、无活动 `loop` 且无未收尾子工作时执行原子移出并清理，返回 `204`；忙碌时以 `session-busy`（`409`）拒绝 | `session-service` |
| `GET` | `/configuration` | 读取当前会话的锁定配置快照与可配置项候选集 | `session-configuration` |
| `POST` | `/configuration` | 在通道声明的候选集与上限内更新后续新输入的默认配置选择（需 `configure` 权限） | `session-configuration` |
| `POST` | `/rebind` | 在 `interactive` 空闲边界校验 `{expectedHead:{branchId,head},implementationHash}` 并追加实现绑定快照（需 `configure` 权限）；分支头或目标哈希不匹配时返回 `409` | `session-service` |
| `POST` | `/inputs` | 提交业务输入（`submit` / `steer` / `interruptAndSend` / `continueWorkflow`）：按 `requestId` 幂等去重，首次接纳返回 `202`，重复提交返回 `200` | `session-service`、`interactive-channel`、`workflow-channel` |
| `GET` | `/inputs`、`GET /inputs/{requestId}` | 分页列举已接纳输入或读取单条输入视图（含 `status`、`progress`、`commitSeq`、终态 `output` 或 `error`） | `session-service` |
| `GET` | `/inputs/{requestId}/events` | 订阅输入范围观察流（`watch`）：首帧发送 `snapshot`，后续推送 `progress`、`message`（交互主对话）、`delta`（流式正文预览）与终态 `result` | `session-service`、`interactive-channel` |
| `GET` | `/activity` | 读取会话或指定 `conversationId` 的活动快照 `{sessionId,commitSeq,conversations,requests}`，严格只读 | `session-service` |
| `GET` | `/events` | 订阅会话或指定 `conversationId` 的活动观察流：首帧发送 `snapshot`，后续推送带 `commitSeq` 的 `activity`、`tool` 与模型内容 `delta` 事件 | `session-service` |
| `GET` | `/responses/{requestRef}` | 读取已提交模型响应 `{sessionId,requestRef,commitSeq,model,text,stop,blocks}`；未提交完整响应时返回 `response-not-found`（`404`） | `session-service` |
| `GET` | `/context?requestRef=...` | 读取指定冻结请求的上下文预算快照（`contextTokens`、`estimatedInputTokens`、`reservedOutputTokens`、`headroomTokens`、`remainingInputTokens`） | `tool-conversations` |
| `GET` | `/messages` | 读取当前分支或指定 `branchId` 的公开对话历史消息列表 | `interactive-channel`、`timeline-branches` |
| `GET` | `/safe-points` | 列举当前会话可用于分叉的完整提交安全点 | `timeline-branches` |
| `POST` | `/rewinds` | 空闲时从指定安全点执行原子分叉切换（`rewind`），按 `operationId` 幂等 | `timeline-branches` |
| `POST` | `/cancellations` | 持久化取消决定并等待有限收尾（`cancel` / `abort`），`loop` 支持 `scope` 区分仅停当前轮或停止整个调度 | `session-service`、`loop-channel` |
| `GET` | `/usage` | 读取会话、指定 `requestId` 或指定 `investigationRef` 范围的 Token 与缓存统计快照 | `usage-statistics` |

## 3. SSE 观察流与错误载荷约定

### 观察流生命周期与慢消费者断开

无论订阅输入范围（`/inputs/{requestId}/events`）还是会话范围（`/events`），SSE 流均遵守以下传输规则：

1. **首帧鉴权与快照**：在写出 `200 OK` 与 `text/event-stream` 响应头之前完成身份认证与初始读取授权校验；建流后首条事件固定为当前已提交状态的 `snapshot`。
2. **增量推送与权限复核**：每次写出增量事件或 15 秒注释心跳前，参考层重新核对当前主体读取权限；若权限被撤销或变为未知，立即关闭该 SSE 连接并丢弃未发出的缓冲，不影响后台业务执行。
3. **有界缓冲与慢观察者回收**：每个观察者最多缓存 32 条待发送通知或 1 MiB 待交付正文。超出上限时，SDK 以 `slow-observer` 结束该观察流（含 `details.lastCommitSeq`）；客户端重连后先获取最新 `snapshot`，可根据 `commitSeq` 判定断流期间错过的提交并按需补读。

### 错误结构与 HTTP 状态码映射

SDK 抛出的结构化错误包含稳定错误码 `code`、与传输无关的状态提示值以及可选的受限诊断字典 `details`（仅含 `constraint`、`lastCommitSeq`、`limit`、`actual` 等脱敏定位信息，严禁包含工具参数、证据正文、密钥或私有路径）。参考交付层将错误码映射为以下 HTTP 状态码：

| HTTP 状态码 | 适用情形 | 代表性错误码（`code`） |
|---|---|---|
| `400 Bad Request` | 请求报文结构非法、参数越界或当前通道不支持该能力 | `invalid-*`、`invalid-metadata`、`unsupported-capability` |
| `401 Unauthorized` | 缺少认证凭据或身份无效 | 参考层自设 `unauthenticated`（宿主模型凭证回调失败属于 `503 invalid-credential`） |
| `403 Forbidden` | 当前主体授权明确拒绝 | `forbidden`、`conversation-forbidden` |
| `404 Not Found` | 目标通道、会话、响应、安全点不存在或对调用方不可见 | `unknown-channel`、`session-not-found`、`response-not-found`、`rewind-point-not-found` |
| `405 Method Not Allowed` | 请求方法不支持（附 `Allow` 响应头） | 参考层自设 `method-not-allowed` |
| `409 Conflict` | 会话忙碌、分支过期、重复 ID 冲突或无可取消目标 | `session-busy`、`stale-branch`、`rewind-busy`、`rewind-id-conflict`、`nothing-to-cancel`、`input-limit`、`volume-already-open` |
| `413 Payload Too Large` | 单批日志记录或附件超出配置上限 | `record-too-large` |
| `415 Unsupported Media Type` | 请求体非合法 JSON | 参考层自设或 `invalid-json` |
| `500 Internal Server Error` | 未分类内部错误 | `internal-error` |
| `503 Service Unavailable` | 授权暂不可确认、存储或日志损坏、会话/服务关闭中、模型凭证不可解析或观察缓冲溢出 | `authorization-unavailable`、`storage-failed`、`corrupt-session`、`session-closed`、`server-closed`、`invalid-credential`、`artifact-not-found`、`slow-observer` |

已接纳业务输入在执行过程中发生失败（如输出校验未通过、工具报错、超出上下文预算或到期），其输入查询接口（`GET /inputs/{requestId}`）仍返回 `200 OK`，业务失败原因通过输入视图中的 `status: "failed"` 与 `error` 字段表达。

## 4. 三语言参考实现的一致性规范

为保证 `scripts/check-http-contract.py` 在 TypeScript、Python、Rust 三个参考服务之间可执行逐字段等价校验，三份参考实现统一遵守以下报文裁剪规则：

1. **错误响应体**：统一序列化为 `{"error": {"code": "<稳定错误码>"}}`。参考层只输出 `code`（以及必要的结构化 `details`），不输出自由文本 `message`，避免各语言默认异常文案差异造成跨语言比对失配。参考层仅自设 `unauthenticated`（401）与 `method-not-allowed`（405）两个传输层错误码，其余错误原样透传 SDK 的 `code`。
2. **输入接纳回执（`POST .../inputs`）**：固定返回接纳瞬间的快照 `{"requestId": "...", "sessionId": "...", "status": "accepted", "progress": {"phase": "accepted"}, "cancelRequested": false}`。不在返回前二次查询最新内存状态，防止因模型响应极快导致某一种语言返回 `generating` 而产生竞态差异；`commitSeq` 与 `contentVersion` 仅在输入视图查询中返回。
3. **输入视图（`GET .../inputs/{requestId}`）**：固定包含 `{requestId, sessionId, status, progress, cancelRequested, commitSeq, contentVersion}`；`output` 仅在 `completed` 终态出现，`error` 仅在失败终态出现且只含 `code`。
4. **用量统计视图（`GET .../usage`）**：原样投影 SDK 的统计结构，比率字段（`inputCoverage`、`attemptCoverage`、`hitRate`）在三语言中保持相同的数值类型。
