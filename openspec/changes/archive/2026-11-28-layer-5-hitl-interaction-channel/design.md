# Layer 5 架构设计：持久化待回复 HITL 通道与有界降级内置工具

## 1. 为什么 `InteractionChannel` 必须是持久化待回复队列而非阅后即焚 DMQ

在分布式宿主架构中，SDK 通常嵌入在无状态或可水平重启的业务服务内，前端通过 HTTP Webhook、WebSocket 或企业微信/飞书卡片向终端用户展示提问与审批单：
- 若采用类似普通内存消息队列的“阅后即焚（Pop-on-Read）”模式，一旦宿主拉走消息后在发往前端网关途中遭遇网络超时、前端页面刷新或宿主实例滚动重启，该人工交互请求便永远丢失，而对应的 `Conversation` 却仍挂起在 `SuspendedWait` 相位等待一个永远无法送达的 `interactionId`！
- 因此 `session.interactions` 设计为以 `SessionJournal` 为唯一权威的**持久化待回复状态表（Persistent Pending-Reply Queue）**：
  1. `listPending()`、`get(id)`、`onInteraction` 与 `subscribe({ replayPending: true })` 全部是纯幂等读操作；宿主重启重连后只需调用 `listPending()` 或开启 `replayPending: true` 订阅，即可 100% 找回全部尚未落盘结案的待回复项重新渲染给用户；
  2. 唯有 `resolve(interactionId, resolution)` 成功写入 `SessionJournal` 并完成 `fsync` 后，该条目才脱离 `pending` 集合并唤醒对应工具调用；
  3. 宿主因网络重传对同一 `interactionId` 提交相同决议载荷时直接幂等返回已提交记录；提交相悖载荷时明确返回 `interaction-already-settled`。

## 2. 核心跨语言架构决策

### 2.1 统一通道上的多内置机制复用
`InteractionRecord` 采用可扩展判别联合类型（`kind: 'ask_user' | 'tool_approval'`，保留清晰结构元数据如 `sessionId`、`conversationId`、`turnId`、`callId`、`createdAt`、`expiresAt`、`payload`）：
- **机制 1：对话级可配置的 `ask_user`**：
  - 由 `Profile.humanInteraction.allowAskUser` 控制；关闭时不仅禁止执行，而且在上下文组装期物理移除 `ask_user` 工具定义与 Layer 4a 提示词，防止模型幻觉尝试向人类提问；
  - 开启时挂载在 `SuspendWait` 车道，支持问题正文、可选结构化候选项（单选/多选）及补充说明。
- **机制 2：非阻塞槽位的 `tool_approval`**：
  - 业务工具声明 `approvalPolicy` 后，当判定某次调用需人工授权时，调度器先写入 `pending` 审批单并释放该调用占用的 `ConcurrentPool` 槽位，使同批次其他只读查询工具继续满速并发执行；
  - 若全对话仅剩等待审批的调用，对话自然进入零采样驻留，直至审批决议或超时到达。

### 2.2 防永久阻塞的有界超时与安全默认行为
任何人工交互严禁配置无限等待（宿主未显式配置时采用合理有限默认值，如 `askTimeoutMs` 与 `approvalTimeoutMs`），持久记录出生即固定 `expiresAt` UTC 时间戳：
- **在线运行期**：定时器在 `expiresAt` 触发原子过期结算；
- **离线关闭期与崩溃恢复**：会话关闭期间若跨过了 `expiresAt`，下次 `openSession` + `recover()` 扫描时按持久 `expiresAt <= now` 确定性补齐 `'expired'` 结算，无需等待额外计时；
- **语义化默认降级**：
  - `ask_user` 超时：写入非致命的结构化超时回执（明确告知大模型“用户在规定时间内未回复该问题，请基于已知上下文自主采取保守合理假设或向用户说明待确认项”），使模型能够平滑收尾而非整轮报错中断；
  - `tool_approval` 超时：严格执行 Fail-Closed 默认拒绝，写入 `isError: true` 的审批超时未通过回执且宿主工具执行次数严格为 `0`。

### 2.3 与 `Directive` 取消及打断的协同收口
当某个存在 `'pending'` 人工交互的 `Conversation` 收到宿主的 `cancel`、`interrupt`（带 `cancelRunningTools: true`）或祖先对话发起的 `conversation_cancel` 时，运行时在同一 `SessionJournal` 收口批次内将该对话关联的全部 `'pending'` 交互单原子标记为 `'cancelled'` 并推送状态变更通知，通知外部前端立即灰化撤回已失效的审批卡片。
