# 09 · 错误码权威目录、三语言 API 对照与宿主架构范式

本章节汇总全部公开错误码分类、三语言命名与接口映射，并给出四套可直接照搬的端到端生产宿主架构装配范式。

---

## 1. `ServiceError` 核心错误码目录

所有服务错误均携带稳定机器可读 `code`、HTTP 中立状态提示 `status` 以及可选脱敏 JSON `details`（绝不泄露底层密钥、进程启动参数或原始宿主路径）：

### 1.1 存储、锁与生命周期错误

| `code` | `status` | 典型 `details` | 触发条件与处理建议 |
|---|---|---|---|
| `invalid-server-config` | `400` | `{ field, reason?, unknownFields? }` | `dataDir` 或 `storage` 非法（UTF-8 超长、路径穿越、保留名、`reserved-device-name`、`conflicts-with-sessions`、`journalFile-unsupported-in-flat-layout`） |
| `volume-already-open` | `409` | `{ constraint: 'storage-owner' }` | `lockScope: 'volume'` 下另一进程或同进程已持有该 `dataDir` 排他锁 |
| `session-already-open` | `409` | `{ constraint: 'storage-owner', sessionId }` | `lockScope: 'session'` 下另一进程已持有目标会话锁，或在大小写不敏感 FS 上以不同大小写别名访问已打开会话 |
| `storage-layout-mismatch` | `409` | `{ constraint: 'storage-layout', expectedLayout, detectedLayout }` | 启动期探测到 `sessionsRoot` 已存在另一布局的持久化会话；按升级规程切换配置或迁移后重试 |
| `session-not-found` | `404` | `{ sessionId }` | 会话不存在，或在大小写不敏感 FS 上冷读取权威 `session:meta.sessionId` 与请求不符 |
| `session-already-exists` | `409` | `{ sessionId }` | `createSession` 或 `forkSession` 目标 `sessionId` 已存在 |
| `session-busy` | `409` | `{ sessionId }` | 对活跃会话或未打开的崩溃残留非静止会话调用 `deleteSession` / 头部 `forkSession`；先 `open → recover → close` 再操作 |
| `implementation-incompatible` | `409` | `{ expectedHash?, actualHash? }` | 部署实现指纹漂移；允许只读查询与 `cancel`，静止后调用 `session.rebind()` 升级 |
| `record-too-large` | `413` | — | 单批 `Journal` 编码超出 `MAX_RECORD_BYTES`（1 MiB） |
| `storage-failed` / `corrupt-session` | `503` | — | 底层 I/O / `fsync` 故障或日志完整区域中间损坏（严禁覆写原文件） |
| `server-closed` / `session-closed` | `503` | — | 服务或会话已关闭 |

### 1.2 执行、调度、指令、协作、HITL 与观察错误

| `code` | `status` | 触发场景 |
|---|---|---|
| `invalid-directive` / `conflicting-behaviors` | `400` | 非法指令控制词或同条指令内重复声明同一行为槽 |
| `modality-not-supported` / `invalid-image` | `400` | 向纯文本模型发图，或图片魔数/尺寸/`> 20 MiB` 非法 |
| `model-not-allowed` / `effort-not-allowed` / `tool-not-allowed` | `400` | 越出 `Profile` 白名单、模型档位表或子对话 `birthTools` 交集 |
| `reserved-tool-name` / `invalid-tool` / `invalid-profile` | `400` | 注册占用 19 个保留工具名或声明不合规 |
| `deadlock-detected` / `self-target-forbidden` / `conversation-cycle` | `400` | `conversation_observe`/`ask` 等待环、自问或非法 `reparent` 成环 |
| `not-descendant` / `board-access-denied` / `approval-denied` | `403` | 越权取消非后代、越出 `TaskBoard.visibility` 读取黑板、审批被拒 |
| `safe-point-not-found` / `rewind-point-not-found` / `interaction-not-found` / `artifact-not-found` | `404` | 目标安全点、交互单或同树附件不可达 |
| `request-id-conflict` / `stale-branch` / `interaction-already-settled` / `sideband-commit-closed` / `target-closed` / `max-active-children` / `delegation-depth-exceeded` | `409` | 幂等键载荷冲突、过期分支头、交互单已结、旁路提交已封口、发往已关闭对话或拓扑容量/深度超限 |
| `turn-duration-exceeded` / `tool-timeout` / `ask-user-timed-out` / `approval-timed-out` | `408` | 单轮时间、单工具看门狗或 HITL 超时 |
| `queue-full` / `turn-step-limit` / `turn-model-limit` / `turn-tool-limit` / `background-capacity` | `429` | 排队输入、单轮软预算或后台任务容量达上限 |
| `slow-observer` | `503` | `WatchStream` 超出 `128` 条 / `1 MiB` 上限，携带 `{ constraint: 'observation', lastCommitSeq }` |

---

## 2. `ModelError` 公开重试分类表（确定性派生）

`retryable` 仅表示“以同一冻结请求再发一次是否可能得到不同结果”，**绝不代表 SDK 已自动重试或远端副作用可重做**；非模型失败不写 `retryable`：

| `retryable` | `ModelError.code` 完整清单 |
|---|---|
| **`true`（可重试）** | `transport`、`rate-limit`、`incomplete-stream` |
| **`false`（不可重试）** | `context-overflow`、`context-budget`、`model-auth`、`invalid-request`、`invalid-stream`、`invalid-usage`、`unsupported-finish-reason`、`protocol-closed`、`model-error`、`model-output-too-large`、`model-stream-too-large` |

---

## 3. 三语言公开 API 对照速查表

| 能力 | TypeScript (`solaris-agent`) | Python (`solaris_agent`) | Rust (`solaris_agent`) |
|---|---|---|---|
| 创建服务 | `await createAgentServer(opts)` | `await create_agent_server(...)` | `create_agent_server(opts)?` |
| 存储配置 | `storage: { lockScope, lockFile, layout, sessionsDir, journalFile }` | `StorageOptions(lock_scope=..., lock_file=..., ...)` | `StorageOptions::new().with_lock_scope(...).with_layout(...)` |
| 声明画像/工具/MCP | `defineProfile` / `defineTool` / `defineMcpTools` | `define_profile` / `define_tool` / `define_mcp_tools` | `define_profile` / `define_tool` / `define_mcp_tools` |
| 协议装饰基元 | `defaultProtocol` | `DefaultProtocol` | `DefaultProtocol` |
| 会话管理 | `createSession` / `openSession` / `forkSession` / `deleteSession` / `listSessions` | `create_session` / `open_session` / `fork_session` / `delete_session` / `list_sessions` | `create_session` / `open_session` / `fork_session` / `delete_session` / `list_sessions` |
| 指令控制 | `conv.directive` / `followUp` / `steer` / `interrupt` / `cancel` | `conv.directive` / `follow_up` / `steer` / `interrupt` / `cancel` | `conv.directive` / `submit` / `submit_parts` / `steer` / `interrupt` / `cancel` |
| 异步事件 | `session.postEvent(opts)` | `session.post_event(...)` | `session.post_event(opts)` |
| 旁路与探针 | `conv.sideband(spec)` / `conv.probe(opts)` | `conv.sideband(...)` / `conv.probe(...)` | `conv.sideband(opts)` / `conv.probe(...)` |
| 压缩与预算 | `conv.compact(opts)` / `conv.context()` / `conv.contextBudget()` | `conv.compact(...)` / `conv.context()` / `conv.context_budget()` | `conv.compact(opts)` / `conv.context()` / `conv.context_budget()` |
| 黑板与观察 | `session.taskBoard()` / `session.watch()` / `session.interactions` | `session.task_board()` / `session.watch()` / `session.interactions` | `session.task_board()` / `session.watch()` / `session.interactions` |
| 恢复/重绑/回退 | `session.recover()` / `rebind()` / `listSafePoints()` / `rewind()` | `session.recover()` / `rebind()` / `list_safe_points()` / `rewind()` | `session.recover()` / `rebind()` / `list_safe_points()` / `rewind()` |

---

## 4. 四套典型宿主架构装配范式

### 范式一：云端多租户长驻 HTTP/SSE 服务（参考 [examples/macro-observatory](../../examples/macro-observatory/README.md)）
- **存储配置**：保持默认 `lockScope: 'volume'` + `.lock` + `'per-session-dir'`；多副本时由接入网关按 `sessionId` 做一致性路由。
- **鉴权与隔离**：网关完成 Bearer/JWT 鉴权后，将 `{ tenantId, userId, scope }` 写入 `createSession({ metadata })`，并在工具 `execute`/`approvalPolicy` 中读取 `ctx.conversationMetadata` 执行租户行级鉴权。
- **启动与升级**：服务启动枚举 `listSessions()` → 对旧指纹会话先读取已完成输出归档，再 `recover()` / `rebind()` 或 `cancel({ closeConversation: true })` 退役；对外通过 `session.watch()` 桥接 SSE，遇 `503 slow-observer` 发送刷新信号触发客户端重拉快照。

### 范式二：无守护进程的多终端本地 CLI（Grow v3 模式）
- **存储配置**：`storage: { lockScope: 'session', lockFile: '.app.lock', layout: 'per-session-dir', sessionsDir: '', journalFile: 'events.jsonl' }`，多个终端窗口共享同一 `$APP_HOME/sessions/` 零锁冲突并发操作各自会话；同会话误双开立即捕获 `409 session-already-open` 提示用户。
- **实时 UI 状态行**：开启 `Profile.taskBoard: true`，订阅 `session.watch()` 的 `task_board`、`tool_progress` 与 `delta` 事件，直接把 `activeHeadline` 渲染为终端动态状态条（“正在执行：xxx”）。
- **`/rewind` 与 `/fork`**：空闲回退直接调 `session.rewind({ pointId })`；跨终端从正在跑的会话历史安全点分叉新窗口直接调 `server.forkSession(sourceSid, { pointId, newSessionId })`（零写锁、无须手工复制目录）。

### 范式三：宿主自定义 Goal / 自动评审收敛循环
- **声明配置**：在 `Profile.completion`（任意模式 `open | strict | collaborative`）配置 `settlePresets`（如 `'goal'`、`'review-gate'`）与 `maxSettleBounces`；开启 `taskBoard: { requireCleanOnSettle: true }` 防止模型遗留未收尾子任务。
- **裁决实现**：在 `onBeforeSettle(ctx)` 中组合确定性检查（测试退出码、Schema 规则、工作树洁净度）与零污染 `ctx.probe()` 裁判；未达标返 `{ action: 'continue', feedback }` 留在本轮内原位续跑，需人工裁决返 `{ action: 'pause', reason }` 停驻 `Paused(host_pause)`。
- **动态开关**：用户通过 CLI/UI 命令切换模式时，宿主仅需向对话发送一条 `{ type: 'settlePolicy', preset: 'goal' | null }` 的 `Directive`，运行期实时生效且冷重开持久化。

### 范式四：多智能体隔离工作树协作 + 外部事件驱动
- **隔离派生**：在 `createAgentServer({ resolveSpawnMetadata })` 中为每次 `conversation_spawn` 分配独立 Git worktree / 沙盒路径并注入 `metadata`，在业务工具（`read_file`/`run_cmd`）内强制将操作路径限制在 `ctx.conversationMetadata.workspaceDir` 内。
- **树协作**：根对话 `Profile` 配置 `delegation: { allowedProfiles: ['worker'], maxDepth: 2, maxActiveChildren: 4, allowCommunication: true }`，模型并行 `conversation_spawn` 多个子工作树任务，通过 `conversation_observe(wait=true)` 零采样汇总进度与各子对话 `activeHeadline`。
- **外部系统接入**：CI、定时巡检或监控 Webhook 通过 `session.postEvent({ source, content, data, coalesceKey, wake: 'always' })` 以成对合成工具记录安全投递至目标对话，既不伪造用户消息，又不打断已暂停或正在等待人类回复的对话。
