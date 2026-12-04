# 原生 SDK 与 HTTP/SSE 参考交付层

> **职责边界说明**：Solaris Agent 核心包只导出进程内原生编程接口（`AgentServer`、`Session`、`SessionInspector`、`ConversationHandle`、`Directive`、`InteractionChannel`、`Sideband`、`SkillLoader`）。HTTP 路由、SSE 传输、消息队列/IM 审批卡片对接以及用户身份认证与业务权限控制均由宿主应用自行包装；三语言 `examples/` 目录下的 HTTP 服务实现仅作为其中一种**参考交付层**示例提供，不构成核心 SDK 包的导出符号。

## 1. 架构分工与传输无关接入

- **核心 SDK 包（`solaris-agent` `v0.20.0`，Schema v7）**：维护声明式双粒度独占锁（`'volume' | 'session'`）、`journal.jsonl` 单写事件日志（私有封装 `_journal`）、对话注册表（`ConversationRegistry`）与拓扑/委派合理性校验、统一 HITL 交互通道（`session.interactions`）、异步推理与五轨工具调度器、`ContextManager`、`conversation.sideband`、实时 `server.modelDefaults()` / `bindingFallback` 及 18 事件族有界观察流。SDK 不绑定 HTTP，也不内置业务身份系统。
- **多样化宿主接入与非破坏性待回复保障（HTTP / IM / 工单 / 外部系统）**：`session.interactions` 是持久化待回复消息队列而非阅后即焚通道——推送事件或调用 `listPending()` 读取绝不会删除待回复消息；若宿主因网络故障或业务异常未能成功调用 `resolve()` 落盘，消息在超时前始终保留在待回复队列中供重试获取。
- **三语言契约等价核验**：`scripts/check-http-contract.py` 对三套参考 HTTP 服务执行一致的请求序列并逐字段比对状态码与 JSON 载荷。完整原生接口语义见 [第 2 章 会话服务接口](service/02-api.md) 与 [第 20 章 统一 HITL 交互通道](runtime/20-human-interaction-channel.md)。

## 2. 参考 HTTP 路由与原生 SDK 语义映射

下表会话内路径均相对于 `/sessions/{sessionId}`（全局目录接口 `/profiles`、`/model-defaults` 与 `/sessions` 除外）：

| 方法 | 路径 | 对应的原生 SDK 操作 | 核心语义 |
|---|---|---|---|
| `GET` | `/profiles` | `server.profiles()` | 返回已登记 `Profile` 目录的不可变隔离副本 |
| `GET` | `/model-defaults` | `server.modelDefaults()` | O(1) 零密钥读取当前代次全局默认模型、各 Profile `defaultModel`/`defaultEffort`/`fallbackEffort` 与模型能力摘要 |
| `GET` | `/sessions` | `server.listSessionSummaries(query)` | 逐项容错分页列举会话摘要（含 `unsupportedSchema` 摘要） |
| `PUT` | `/`（会话根路径） | `server.createSession(opts)` | 初始化会话工作区与持久化根对话；首次 `201`，同 UUID 幂等 `200` |
| `GET` | `/`（会话根路径） | `server.openSession` / `inspectSession` + `view` | 读取会话持久视图（含 `rootConversationId`、`foregroundConversationId`、当前分支与对话汇总；`inspectSession` 100% 无锁只读） |
| `POST` | `/fork` | `server.forkSession(src, opts)` | 从静止头或任意历史 `pointId` 安全点分叉派生独立新会话 |
| `DELETE` | `/`（会话根路径） | `server.deleteSession` | 物理删除完全静止的会话（`204`）；忙碌时报 `409 session-busy` |
| `POST` | `/recover` | `session.recover()` | 显式执行两阶段恢复（含未竟 `subtree-close:*` 与遗留 `delegation:*` 收口）并返回恢复报告 |
| `POST` | `/rebind` | `session.rebind(params)` | 在全会话静止边界更新 `implementationHash` v7 绑定（仅对未关闭对话物化回落绑定） |
| `POST` | `/resume` / `/resume-all` | `session.resume(id?)` / `session.resumeAll()` | `resume(id?)` 缺省仅作用于前台并返回 `ResumeResult`；`resumeAll()` 单锁整批原子配额预检并恢复/排空全部可运行目标 |
| `GET` | `/conversations` | `session.conversations.list()` | 读取对话注册表全部记录、父子拓扑与开放子槽位占用 |
| `POST` | `/conversations` | `session.conversations.create(opts)` | 宿主显式创建新 `Conversation`（支持 `model`/`effort`/`maxOutputTokens`，返 `201`） |
| `PATCH` | `/conversations/{cid}/config` | `session.conversations.configure(cid, patch)` | 静默配置原语（`idle` 零幽灵轮、`paused` 不唤醒、`active` 安全边界排队），返回结构化回执 `{ conversation, applied, model, effort?, maxOutputTokens? }` |
| `POST` | `/conversations/{cid}/terminate` | `session.conversations.terminate(cid)` | 不可逆终结当前分支非根子树进入 `lifecycle: 'closed'`，立即释放 `maxOpenChildren` 槽位（根对话报 `409 cannot-close-root`） |
| `POST` | `/conversations/{cid}/inbox` | `session.postToInbox(opts)` | 向目标对话持久化收件箱投递外部非人类异步消息（支持 `coalesceKey`、`artifactRefs` 与 `wake` 策略，物化为原生 `role: "event"` `conversation_inbox_delivery`） |
| `POST` | `/foreground` | `session.setForeground(cid)` | 动态切换会话当前前台焦点对话 |
| `POST` | `/conversations/{cid}/reparent` | `session.reparent(cid, parentId)` | 通过四项原子预检（含全子树关闭屏障、`maxOpenChildren`）迁移目标对话父级归属 |
| `POST` | `/directives` | `session.directive(input)` | 提交 `Control × BehaviorSet` 事务（`followUp | steer | interrupt | cancel`，支持省略 `conversationId` 路由至前台）；首次 `202`，同 `requestId` 幂等 `200` |
| `GET` | `/interactions` | `session.interactions.listPending` | 非破坏性拉取当前未决的 HITL 请求单列表（`ask_user` / `tool_approval` 及 `expiresAt`） |
| `POST` | `/interactions/{id}/resolve` | `session.interactions.resolve` | 幂等回填用户回答或审批结果；冲突或已过期/取消报 `409 interaction-already-settled` |
| `POST` | `/conversations/{cid}/compact` | `conv.compact(opts)` | 触发指定对话的选择性区间压缩（支持 `focus`/`prompt`/`model`/`toolsMode`/`maxOutputTokens`/`effort`） |
| `POST` | `/conversations/{cid}/sidebands` | `conv.sideband(spec)` / `conv.probe(opts)` | 执行受控旁路采样或只读进度探针 |
| `GET` | `/conversations/{cid}/messages` | `session.messagesPage` / `messageSummaries` | 索引化分页读取公开消息（含原生 `role: "event"`）或零正文大纲摘要 |
| `GET` | `/branches`、`/turns`、`/tool-facts` | `branches()` / `turns()` / `toolFacts()` / `toolFactsByRefs()` | 分支拓扑、轮次记录（含读时派生 15 码 `retryable`）与闭合工具事实 |
| `GET` | `/artifacts/{ref}` | `artifactSource(ref)` / `readArtifact(ref, opts)` | 零盘读溯源与按 UTF-8 安全字节范围验签分页读取不可变附件 |
| `GET` | `/activity`、`/events` | `session.activity()` / `session.watch(scope)` | 读取实时活动快照或订阅 18 类事件族的有界 SSE 观察流（`128` 条 / `1 MiB`） |
| `GET` | `/responses/{requestRef}`、`/context` | `session.response(ref)` / `context()` / `contextBudget(ref?)` | 读取已提交模型响应，或自省实时/冻结窗口预算快照 |
| `GET` | `/safe-points`、`POST /rewinds` | `listSafePoints` / `rewind` | 列举全会话静止安全点，或按 `operationId` 幂等执行原子分叉切换 |
| `GET` | `/usage` | `session.usage(filter?)` | `usage-statistics@0.4.0`：按会话、`conversationId`、`turnId` 或 `purpose` 聚合五维 Token 与 7 字段 `cache` 覆盖率 |

## 3. SSE 观察流事件族与统一错误码映射

### 3.1 `WatchStream` 18 类事件族（有界 `128` 条 / `1 MiB`）

1. **`snapshot`**：连接首帧完整已提交基线快照（含 `commitSeq`、各对话 `model` / `effort?` / `activeHeadline` / 可选 `taskBoard` 摘要）。
2. **`delta`**：当前在途模型采样 `attempt` 的内存 `text` / `reasoning` 增量预览（带 `blockIndex` 与单调 `sequence`）。
3. **`turn_started` / `turn_completed` / `turn_failed` / `turn_cancelled`**：轮次生命周期事件（`turn_failed` 顶层透出经白名单净化的可选 `details`）。
4. **`conversation_state` / `conversation_binding`**：对话 11 相位跃迁（含 `pauseReason`/`pauseNote`）与有效绑定三元组变更（第 18 类事件 `conversation_binding`，含升序 `changedFields` 及回落触发时的可选 `fallbackReason`）。
5. **`tool` / `tool_progress`**：工具 5 态生命周期（含 `callId`、`<= 4096 B` 内联 `rawArguments` 与 `schedule`）及零落盘瞬态进度。
6. **`usage` / `attempt_retry`**：单次 `attempt` 首次到达终态且具合法计量时的步级实时 Token/Cache 事件（第 16 类）与步内退避重试通知（第 17 类）。
7. **`interaction` / `task_board`**：统一 HITL 交互单变更与任务黑板全量快照推送。
8. **`compaction_started` / `compaction_settled`**：成对上下文压缩事件（封闭 `status` 与 `reason` 词表）。
9. **`tools_changed` / `skills_changed`**：受 `updateSurface` / `setOverrides` / `SkillLoader` 影响的动态工具池与可见技能集差分通知。

### 3.2 三语言统一结构化错误码映射

| HTTP 状态码 | 适用情形 | 代表性统一错误码（`code`） |
|---|---|---|
| `400 Bad Request` | 指令/配置/参数非法、同槽行为冲突、跨对话自指、模型/档位/模态/工具越界、发前超窗、自定义回落非法或结构化输出校验失败 | `invalid-input`、`invalid-arguments`、`invalid-directive`、`conflicting-behaviors`、`invalid-settle-preset`、`invalid-request-id`、`self-target-forbidden`、`model-not-allowed`、`effort-not-allowed`、`modality-not-supported`、`invalid-sampling`、`invalid-output`、`invalid-fallback-binding`、`reserved-tool-name`、`context-overflow` |
| `401` / `403` | 宿主网关业务认证（由宿主拦截）；或 SDK 内部拓扑/委派结构越权 | `not-descendant`、`profile-not-allowed`（业务 IAM 由宿主层自行裁决） |
| `404 Not Found` | 会话、对话、分支、Profile、HITL 交互单、附件、后台任务、响应或安全点不存在 | `session-not-found`、`conversation-not-found`、`branch-not-found`、`profile-not-found`、`interaction-not-found`、`artifact-not-found`、`background-task-not-found`、`response-not-found`、`rewind-point-not-found` |
| `409 Conflict` | 状态时机冲突、开放子槽位已满、委派深度越界、重挂载成环/非法、等待图成环、目标关闭/暂停、不可终结根对话、未处于暂停、Schema 不支持、实现漂移、锁冲突或旁路句柄密封 | `session-busy`、`volume-already-open`、`session-already-open`、`storage-layout-mismatch`、`session-schema-unsupported`、`implementation-incompatible`、`max-open-children`、`max-depth-exceeded`、`invalid-reparent`、`reparent-cycle`、`deadlock-detected`、`cannot-close-root`、`conversation-closed`、`target-closed`、`target-paused`、`not-paused`、`effort-in-use`、`model-in-use`、`sideband-sealed`、`interaction-already-settled`、`request-id-conflict`、`stale-branch`、`rewind-busy`、`reentrant-surface-update` |
| `413 Payload Too Large` | 单批日志记录或单附件超出硬字节上限 | `record-too-large` |
| `429 Too Many Requests` | 会话确认 Token 下界已达 `maxSessionTokens` 水位（未提额前拒绝唤醒或恢复） | `session-token-quota-reached`（`details: { limit, actual }`） |
| `499 Client Closed Request` | 操作被外部或内部取消信号中止 | `cancelled` |
| `503 Service Unavailable` | 底层存储写入熔断、日志损坏、用量安全整数求和溢出、凭证解析失败或慢观察者缓冲溢出 | `storage-failed`、`corrupt-session`、`usage-overflow`、`invalid-credential`、`slow-observer` |

## 4. 三语言参考服务等价约定

1. **错误载荷零自由文案**：统一序列化为 `{"error": {"code": "<稳定错误码>", "details?": {...}}}`，经 `publicDiagnostics(code, details)` 白名单净化，绝不泄漏上游散文或密钥。
2. **指令与配置接纳回执稳定**：`POST /directives` 与 `PATCH /conversations/{cid}/config` 固定返回提交瞬间的确定性结构化回执，不在返回前二次并发查询内存状态。
3. **统计数值与未知项一致**：未获模型服务端报告的计数保持 `null`，分组数组按 ASCII / Unicode 标量码点升序排列，缓存命中率与覆盖率在三语言中保持逐字段等价。
