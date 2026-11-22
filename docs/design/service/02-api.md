# 2. 服务接口

本章定义 Solaris Agent 的进程内原生 SDK 接口语义，以及供上层宿主包装 HTTP/SSE 服务时对齐的参考资源与状态码规范。

- **职责边界**：SDK 核心包只交付进程内编程 API；HTTP 路由、SSE 推送、请求大小限制与身份认证由宿主应用负责。各语言 `examples/` 中的 HTTP 服务提供与本章对齐的[参考交付层](../delivery-reference.md)。公开行为以 [session-service](../../../openspec/specs/session-service/spec.md)、[timeline-branches](../../../openspec/specs/timeline-branches/spec.md) 与 [session-configuration](../../../openspec/specs/session-configuration/spec.md) 规格为准。

## 2.1 SDK

三语言 SDK 提供一致的会话管理与通道交互能力（方法命名按各语言惯例采用 `camelCase` 或 `snake_case`）：

| 原生操作 | 核心语义与边界约束 |
|---|---|
| `createSession` | 按指定 UUID 初始化会话归属（`principal`）、通道配置、可选 `metadata` 与 `implementationHash`；同一 UUID 重复调用幂等返回原会话视图，不覆盖既有配置或元数据 |
| `openSession` | 打开已初始化的会话；若会话不存在则直接返回 `session-not-found`，不隐式创建空会话，也不自动触发恢复 |
| `listSessions` | 按 `limit`/`cursor` 分页列举当前主体具备基础读取权的会话摘要 |
| `recover` | 宿主显式恢复会话中的未完结工作：第一阶段无条件收尾已停止、已到期或崩溃未知状态；第二阶段核对实现指纹与当前 `execute` 权限后从持久检查点续行 |
| `submit` / `steer` / `interruptAndSend` / `continueWorkflow` | 按 `requestId` 幂等去重并持久接纳输入；重复 `requestId` 检查 `read` 权限后直接返回首次接纳的 `Submission` 句柄，新 `requestId` 统一先检查 `submit` 权限 |
| `findInput` / `listInputs` | 只读查询单条或分页输入视图（含 `status`、`progress`、`commitSeq`、终态 `output` 或 `error`），不重新执行业务校验回调 |
| `wait` / `watch` | 等待输入进入终态，或订阅输入范围 / 会话范围的实时事件流；客户端退出等待或关闭流不取消后台业务 |
| `whenIdle` | 只读等待会话内所有在途 `Turn`、排队输入、外部调用与子对话彻底停稳，供发起 `rewind` 或 `rebind` 前同步 |
| `messages` / `safePoints` / `rewind` | 读取指定分支的公开对话消息、列举完整提交安全点、在空闲时从安全点原子分叉切换到新分支 |
| `configuration` / `configure` | 读取当前会话配置快照，或在通道声明的候选集与上限内更新后续新输入的默认配置（需 `configure` 权限） |
| `rebind` | 在 `interactive` 空闲边界校验 `{expectedHead, implementationHash}` 并更新后续新输入的实现绑定（需 `configure` 权限） |
| `activity` / `response` / `context` / `usage` / `toolFacts` / `readToolValue` | 只读查询当前活动快照、已提交模型响应、冻结请求预算、五项 Token 与缓存统计、workflow 已闭合工具事实及大值分片 |
| `cancel` / `abort` | 持久化停止决定并等待在途调用在有限时间内收尾；`loop` 支持 `scope` 选择仅停当前轮（`current-turn`）或停止整个长期调度（`session`） |
| `deleteSession` | 在当前 `delete` 权限下原子移出并删除**静止状态**的会话；忙碌会话以 `session-busy` 拒绝 |
| `close` | 关闭当前进程内的会话句柄或整个 `Server`，中止本地在途流并保留持久检查点；`server.close` 在排空受控 I/O 后释放 OS 卷锁 |

调用方应严格区分 `createSession` 与 `openSession`：首次发起业务时调用 `createSession`，后续围绕同一历史会话续聊或查询时调用 `openSession`，以便在底层目录被误删时及时发现异常而非静默新建空会话。

## 2.2 HTTP 资源和状态

在参考 HTTP 交付层中，所有会话级路由均挂载在 `/channels/:channel/sessions/:sessionId` 下。调用方主体身份（`principal`）由宿主认证中间件从请求凭据提取，禁止从请求 JSON 正文中采信自报身份。

| 方法与路径 | 请求与响应语义 |
|---|---|
| `GET /channels/:channel/sessions` | 按 `limit`/`cursor` 分页列举当前主体可读的会话列表 |
| `PUT` 会话根路径 | 请求体 `{metadata?}`；首次创建返回 `201 Created`，同 UUID 幂等返回 `200 OK` 与会话视图 |
| `GET` 会话根路径 | 返回会话视图（含 `status`、`implementation`、`metadata`、`capabilities`、当前分支及 `loop` 状态） |
| `DELETE` 会话根路径 | 删除静止会话，成功返回 `204 No Content`；忙碌时返回 `409 session-busy` |
| `GET /configuration`、`POST /configuration` | 读取或更新会话后续输入的默认配置选项 |
| `POST /rebind` | 请求体 `{expectedHead:{branchId,head},implementationHash}`；在空闲边界更新 `interactive` 实现绑定 |
| `POST /inputs` | 提交业务输入 `{requestId,content,branchId?,mode?}`；首次接纳返回 `202 Accepted`，同 `requestId` 幂等返回 `200 OK` |
| `GET /inputs`、`GET /inputs/:requestId` | 分页列举输入或查询单条 `InputView`（业务执行失败仍返回 HTTP `200`，由 `status: "failed"` 与 `error` 表达） |
| `GET /inputs/:requestId/events` | 订阅该输入的 SSE 观察流（`snapshot`、`progress`、`message`、`delta`、终态 `result`） |
| `GET /activity`、`GET /events` | 读取会话（或指定 `conversationId`）的活动快照，或订阅会话范围的 `snapshot`/`activity`/`tool`/`delta` SSE 流 |
| `GET /responses/:requestRef` | 读取已提交模型响应 `{sessionId,requestRef,commitSeq,model,text,stop,blocks}`；未提交完整响应时返回 `404` |
| `GET /context?requestRef=...` | 读取指定冻结请求的窗口预算快照 |
| `GET /messages`、`GET /safe-points`、`POST /rewinds` | 读取分支公开消息、列举安全点、执行空闲原子 `rewind` |
| `POST /cancellations` | 请求取消并等待有限收尾；无可取消目标时返回 `409 nothing-to-cancel` |
| `GET /usage` | 读取会话、`requestId` 或 `investigationRef` 范围的 Token 与缓存统计 |

所有只读 `GET` 接口均设置 `Cache-Control: no-store`，且严格保持无副作用（不触发恢复、不调用模型、不修剪日志）。结构化错误响应统一采用 `{"error": {"code": "...", "details?": {...}}}`，状态码映射规则见 [参考交付层](../delivery-reference.md#3-sse-观察流与错误载荷约定)。

## 2.3 输入接纳、排队和明确中断

- **标识符约束**：`sessionId` 必须为标准格式 UUID；外部 `requestId` 为 1 至 128 个 ASCII 字母、数字、连字符（`-`）、下划线（`_`）或点（`.`），且不能为 `.` 或 `..`（`loop` 自动生成的轮次 ID 具有保留前缀）。
- **幂等与授权顺序**：收到输入请求时，先校验 `requestId` 格式并在当前会话内查找是否已存在同名记录。若已存在，检查当前主体的 `read` 权限与原始输入来源后直接返回原记录，不重新解析新正文；若为新 `requestId`，先统一执行 `submit` 三态授权检查，通过后再校验 `execute` 权限、通道输入名额、目标分支、队列容量与实现绑定，写入 JSONL 后确认接纳。
- **可信提交者**：开发中的原生 SDK 允许宿主先认证发件人，再为 interactive `followUp` 显式传入 `submitter`。身份随首次接纳冻结；带身份的同 ID 重试先复核当前 `read`，再核对首次绑定。参考 HTTP 路由继续使用上表的正文结构。 [接纳合同](../../../openspec/changes/2026-11-19-tool-submitter/specs/session-service/spec.md)
- **四类通道的接纳规则**：
  - `generation`：每个会话仅接纳唯一一条业务输入；若需重新生成应创建新会话。
  - `workflow`：初始仅接纳一条外部业务输入；仅在从安全点完成 `rewind` 后，允许使用新 `requestId` 提交显式续行输入（`continueWorkflow`）。
  - `interactive`：空闲时提交直接启动新 `Turn`。忙碌时默认按 `followUp` 进入有界 FIFO 队列等待下一轮；调用方也可显式调用 `steer`（在当前轮主步边界并入当前轮）或 `interruptAndSend`（原子停止当前轮并在收尾后以新输入启动下一轮）。当某轮失败或被取消时，队列中尚未处理的 `followUp` 按取消策略（`discard` 或 `preserve`）处置。
  - `loop`：仅接纳首次外部启动输入，后续各轮由内部调度器按固定节拍自动接纳。

## 2.4 SSE、刷新和历史

运行时提供两个观察流作用域（Scope），二者事件结构各有分工：

1. **输入范围观察流（`/inputs/:requestId/events`）**：围绕单条外部输入推送 `snapshot`、`progress`、终态 `result`；在 `interactive` 通道中同时推送主对话的已提交 `message` 与当前流式正文 `delta`。
2. **会话/对话范围观察流（`/events?conversationId=...`）**：围绕整个会话或指定对话推送 `snapshot`、模型/对话 `activity`、工具调用生命周期事件 `tool`（含 `callRef`、工具名、状态、起止时间与参数摘要 `argsDigest`）以及带 `blockIndex` 和类型的 `text`/`reasoning` 增量 `delta`。

流式预览（`partial` / `delta`）仅代表当前进程内存中的实时生成进度：

- 当发生瞬态重试、取消、失败或进程重启时，旧 `attempt` 的未完成预览立即作废，客户端重连后首先应用最新 `snapshot`，绝不会把上一次失败尝试的半截文本拼入新回答。
- 每次推送事件或发送 15 秒注释心跳前，均重新验证当前主体的读取权限；一旦失权或观察者积压超过有界上限（32 条通知或 1 MiB 正文），立即关闭该观察流，后台业务执行不受影响。

## 2.5 关闭、恢复与实现更新

- **本地关闭（`close`）**：`session.close()` 使当前会话的内存执行令牌（`invocation`）与活跃观察流立即失效，但完整保留磁盘上的持久检查点；`server.close()` 关闭所有已打开会话、等待受控 I/O 排空后释放数据卷独占锁。
- **实现指纹与显式重绑定（`rebind`）**：宿主在装配通道时提供 `implementationHash`。当服务升级导致某通道的 `implementationHash` 改变时，引用旧哈希的未完结工作在 `recover` 时会进入 `blocked` 状态，而历史只读查询与显式取消依然可用。对于处于空闲安全边界的 `interactive` 会话，具备 `configure` 权限的调用方可通过 `rebind` 传入 `{expectedHead, implementationHash}` 显式绑定新实现，使后续新输入按新实现执行，而历史请求与证据继续保留原绑定记录。
