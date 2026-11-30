# 原生 SDK 与 HTTP/SSE 参考交付层

> **职责边界说明**：Solaris Agent 核心包只导出进程内原生编程接口（`Server`、`Session`、`Conversation`、`Directive`、`InteractionChannel`、`Sideband`）。HTTP 路由、SSE 传输、消息队列/IM 审批卡片对接以及用户身份认证与业务权限控制均由宿主应用自行包装；三语言 `examples/` 目录下的 HTTP 服务实现仅作为其中一种**参考交付层**示例提供，不构成核心 SDK 包的导出符号。

## 1. 架构分工与传输无关接入

- **核心 SDK 包（`solaris-agent`）**：维护数据卷独占锁、`main.jsonl` 单写事件日志、对话注册表（`ConversationRegistry`）与拓扑合理性校验、统一 HITL 交互通道（`session.interactions`）、异步推理与多轨工具调度器、`ContextManager`、`conversation.sideband` 及内存有界观察流。SDK 不绑定 HTTP，也不内置业务身份系统。
- **多样化宿主接入与非阅后即焚保障（HTTP / IM / 工单 / 外部系统）**：`session.interactions` 是持久化待回复消息队列而非阅后即焚通道——推送事件或调用 `listPending()` 读取绝不会删除待回复消息；若宿主因网络故障或业务异常未能成功调用 `resolve()` 落盘，消息在超时前始终保留在待回复队列中供重试获取。
- **三语言契约等价核验**：`scripts/check-http-contract.py` 对三套参考 HTTP 服务执行一致的请求序列并逐字段比对状态码与 JSON 载荷。完整原生接口语义见 [第 2 章 会话服务接口](service/02-api.md) 与 [第 20 章 统一 HITL 交互通道](runtime/20-human-interaction-channel.md)。

## 2. 参考 HTTP 路由与原生 SDK 语义映射

下表会话内路径均相对于 `/sessions/{sessionId}`（全局目录接口 `/profiles` 与 `/sessions` 除外）：

| 方法 | 路径 | 对应的原生 SDK 操作 | 核心语义 |
|---|---|---|---|
| `GET` | `/profiles` | `server.listProfiles()` | 列举已登记的 `Profile` 元数据与可配置候选集 |
| `GET` | `/sessions` | `server.listSessions(query)` | 按 `limit`/`cursor` 分页列举会话摘要 |
| `PUT` | `/`（会话根路径） | `server.createSession(opts)` | 初始化会话工作区与默认 `'main'` 对话；首次 `201`，同 UUID 幂等 `200` |
| `GET` | `/`（会话根路径） | `server.openSession` + `view` | 读取会话持久视图（含 `foregroundConversationId`、当前分支与对话汇总） |
| `DELETE` | `/`（会话根路径） | `server.deleteSession` | 原子移出并清理完全静止的会话（`204`）；忙碌时返回 `409 session-busy` |
| `POST` | `/recover` | `session.recover()` | 显式执行两阶段恢复并返回恢复后的会话视图 |
| `POST` | `/rebind` | `session.rebind(params)` | 在全会话静止边界更新 `implementationHash` 绑定 |
| `GET` | `/conversations` | `session.listConversations()` | 读取会话对话注册表全部记录、父子拓扑与活跃子槽位统计 |
| `POST` | `/conversations` | `session.createConversation()` | 宿主显式创建新 `Conversation`（返回 `201` 与对话记录视图） |
| `POST` | `/foreground` | `session.setForeground(cid)` | 动态切换会话当前前台焦点对话 |
| `POST` | `/conversations/{cid}/reparent` | `session.reparent(cid, parentId)` | 通过四重拓扑合理性预检后原子迁移目标对话的父级归属 |
| `POST` | `/directives` | `session.directive(input)` | 提交 `Control × BehaviorSet` 事务（支持缺省前台或指定 `conversationId`）；首次 `202`，同 `requestId` 幂等 `200` |
| `GET` | `/directives`、`/directives/{requestId}` | `findDirective` / `listDirectives` | 分页或按 `requestId` 查询指令状态、关联 `turnId` 与终态输出 |
| `GET` | `/directives/{requestId}/events` | `session.watch({ directive })` | 订阅单条指令及其关联 `Turn` 的 SSE 事件流 |
| `GET` | `/interactions` | `session.interactions.listPending` | 拉取当前未决的 HITL 请求单列表（含 `ask_user` 提问与 `tool_approval` 审批及 `expiresAt`） |
| `POST` | `/interactions/{id}/resolve` | `session.interactions.resolve` | 幂等回填用户回答或审批结果；若已超时或已取消则返回 `409 interaction-already-closed` |
| `POST` | `/conversations/{cid}/compact` | `conversation.compact(opts)` | 触发指定对话的异步或阻塞选择性区间压缩 |
| `POST` | `/conversations/{cid}/sidebands` | `conversation.sideband(query)` | 执行受控只读旁路采样（传入 `prompt` 与可选 `outputSchema`） |
| `GET` | `/conversations/{cid}/messages` | `session.messages(query)` | 读取指定对话在目标分支上的公开消息列表 |
| `GET` | `/activity` | `session.activity(query)` | 读取会话或指定 `conversationId` 的实时活动快照与待决交互单摘要 |
| `GET` | `/events` | `session.watch(scope)` | 订阅全局、前台跟随（`followForeground=true`）或指定 `conversationId` 的 SSE 事件流 |
| `GET` | `/responses/{requestRef}` | `session.response(requestRef)` | 读取已提交模型响应正文与有序 `blocks`；未提交完整响应时返回 `404` |
| `GET` | `/context?requestRef=...` | `session.contextBudget(ref)` | 读取指定冻结请求的窗口预算快照 |
| `GET` | `/safe-points`、`POST /rewinds` | `safePoints` / `rewind` | 列举全会话静止安全点，或按 `operationId` 幂等执行原子分叉切换 |
| `GET` | `/usage` | `session.usage(scope)` | 按会话、`conversationId`、`requestId` 或旁路维度读取五项 Token 与缓存统计 |

## 3. SSE 事件帧与 HTTP 错误码映射

### 3.1 SSE 观察流事件类型

1. **`snapshot`**：连接首帧或前台焦点切换后的完整已提交基线快照（携带 `commitSeq`）。
2. **`foreground_changed`**：`setForeground` 提交后推送 `{ previousConversationId, foregroundConversationId, commitSeq }`。
3. **`activity` / `message` / `tool`**：已落盘的对话阶段变化、公开消息提交与工具生命周期事件。
4. **`interaction`**：统一 HITL 交互通道状态事件（`requested` / `resolved` / `timed_out` / `cancelled`）。
5. **`delta`**：当前在途模型采样 `attempt` 的内存 `text` 或 `reasoning` 增量预览。
6. **`result`**：单条指令观察流的终态结束帧。

### 3.2 结构化错误码映射

| HTTP 状态码 | 适用情形 | 代表性错误码（`code`） |
|---|---|---|
| `400 Bad Request` | 指令结构非法、同维度行为冲突、拓扑自环、非法越级取消、超出对话工具上限或委派深度越界 | `invalid-directive`、`conflicting-behaviors`、`reparent-cycle`、`invalid-hierarchy-cancel`、`tool-not-allowed`、`max-depth-exceeded`、`invalid-schema` |
| `401` / `403` | 宿主网关业务身份未认证或业务状态不允许当前操作 | 由宿主业务层定义与拦截 |
| `404 Not Found` | 会话、对话、HITL 交互单、`Profile`、响应或安全点不存在 | `session-not-found`、`conversation-not-found`、`interaction-not-found`、`unknown-profile`、`response-not-found`、`rewind-point-not-found` |
| `409 Conflict` | 状态时机冲突、并发活跃子槽位已满、依赖等待成环、目标对话已关闭、交互单已超时闭合或分支过期 | `session-busy`、`no-active-turn`、`max-active-children`、`wait-deadlock`、`target-closed`、`interaction-already-closed`、`stale-branch`、`rewind-busy` |
| `413 Payload Too Large` | 单批日志记录或附件超出配置字节上限 | `record-too-large` |
| `503 Service Unavailable` | 底层存储写入熔断、日志损坏、模型凭证解析失败或慢观察者缓冲溢出 | `storage-failed`、`corrupt-session`、`invalid-credential`、`slow-observer` |

## 4. 三语言参考服务等价约定

1. **错误载荷零自由文案**：统一序列化为 `{"error": {"code": "<稳定错误码>", "details?": {...}}}`，屏蔽不同语言运行时默认异常描述差异。
2. **指令接纳回执稳定**：`POST /directives` 固定返回接纳提交瞬间的确定性快照，不在返回前二次并发查询内存状态。
3. **统计数值与未知项一致**：未获模型服务端报告的计数保持 `null`，缓存命中率与覆盖率在三语言中保持一致的数值表示。
