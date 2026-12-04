## MODIFIED Requirements

### Requirement: 停稳判定与等待入口
`Session` SHALL 提供 `whenIdle()`，`ConversationHandle` SHALL 提供按目标 `conversationId` 过滤的等价 `whenIdle()`（Python/Rust `when_idle()`）：
- 两者 MUST 共用完全一致的工作范围定义（仅按整会话 vs 单个 `conversationId` 过滤）：当已提交事实与运行态中不存在目标范围的活跃主循环采样、在途或排队工具调用、在途压缩、待排空 `followUp` 队列或 `wake: 'always'` 跨对话收件箱唤醒、内存关闭屏障 `closingConversations`，**以及归属目标范围的在途 `sideband` / `probe` 运行**时立即返回，否则零轮询等待上述活动全部收口后返回；
- 已进入 `'paused'`（如配额水位暂停）或仅存崩溃未恢复的持久 `subtree-close:*` 意图（无本进程内存关闭任务）的对话视为已停稳，不无限阻塞 `whenIdle()`；单对话 `conv.whenIdle()` SHALL NOT 被无关忙碌兄弟对话阻塞。

#### Scenario: 等待包含并发子对话的整会话完全停稳
- **WHEN** 根对话与子对话并发运行工具时宿主调用 `session.whenIdle()`；另在兄弟对话 `A` 正在运行 `probe()`（无主轮）而兄弟对话 `B` 正在执行主轮工具调用时，宿主同时调用 `A.whenIdle()`、`B.whenIdle()` 与 `session.whenIdle()`
- **THEN** `A.whenIdle()` 等待 `A` 的在途 `probe()` 完成即立刻返回而不受忙碌的 `B` 阻塞；`B.whenIdle()` 等待 `B` 主轮收口后返回；`session.whenIdle()` 在 `A` 与 `B` 全部活动（含旁路）收口转入 `'idle'` 或 `'closed'` 后返回

### Requirement: 惰性前缀冷开与可重算衍生索引
三语言运行时 SHALL 在 `SESSION_SCHEMA_VERSION = 7` 下，允许通过会话目录下的可丢弃衍生索引（具体磁盘编码与代际轮换策略由各语言原生规格定义，侧车元数据同步索引 `role: "event"` 的 `event` 字段、`AttemptMeta` 的可空五维用量与 `finalFields`，以及按 `(delegatorCid, delegatorTurnId)` 定向查询活跃委派所需元数据）支撑与工作集大小成正比的惰性前缀冷开，并严格遵守以下可观察不变量：
- **唯一权威源与 100% 可丢弃自愈**：主日志与内容寻址附件仍是唯一持久化事实源；删除、截断或篡改衍生索引目录时，可写打开 MUST 静默丢弃失效索引并回退至流式完整重放（在后续提交或关闭时重建），只读路径 MUST 零修改回退，所有公开查询结果（含冻结分支查询与 `usage()`）逐字节等价；
- **内部存储封装边界**：三语言公开 `Session` 句柄 MUST NOT 对外直接暴露可写 `Journal` 实例或底层可变记录表（TS 私有 `journal`、Python 私有 `_journal` 且不暴露公有 `journal`/`records`、Rust 封装于 `SessionCore`），确保所有持久写入严格经由受控提交边界与关闭屏障执行；
- **有界按需读取与篡改必检**：当有效衍生索引可用时，冷开与常规查询 MUST 仅增量读取索引覆盖边界之后的尾部并按需浅读取目标消息记录，且每条按需读取的日志记录均须通过完整性校验（发现主日志盘面篡改立即返回 `503 corrupt-session`）；
- **日常高频读取与增量提交免全历史物化**：`usage()`、`pointReady()`、`activity()`、`watch()`、`recover()`（无未配对调用时）、冷 `deleteSession()`、`postToInbox()`、`messageSummaries()`、`artifactSource()`、`CompletionGate` 本轮委派查询与 `updateSurface` 活跃分支引用预检均不得强制全量物化历史消息、历史委派或工具正文；正常提交事务采用增量校验。

#### Scenario: 含数百条历史消息与 responseRef 的大会话暖冷开仅物化工作集且删除索引后结果逐字节等价
- **WHEN** 已关闭的 `v7` 会话包含 100+ 轮带外置大响应正文的历史消息且已生成衍生索引，先执行暖 `openSession` 并依次查询 `view()`、`usage()`、`activity()`、`messageSummaries()` 与 `messagesPage({ mode: 'latest', limit: 1 })`；再关闭会话、物理删除衍生索引目录后重新冷开并执行相同查询
- **THEN** 暖冷开不扫描已索引历史正文且 `messagesPage(limit=1)` 读取有界；删除衍生索引后冷开平滑回退且全部公开查询结果与暖冷开逐字节一致

#### Scenario: 索引校验拦截盘面中段篡改且按需读取即时报 503 corrupt-session
- **WHEN** 已建立热索引的会话在其主日志前缀中段某历史消息行被人为篡改字节（保持文件长度不变）后尝试按需读取该消息
- **THEN** 校验层或按需读取的完整性核验立即拒绝并返回结构化 `503 corrupt-session`，严禁静默返回篡改内容或触发进程崩溃
