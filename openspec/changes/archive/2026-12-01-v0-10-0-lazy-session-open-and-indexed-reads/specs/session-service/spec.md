## MODIFIED Requirements

### Requirement: 消息分页的公开形状

消息分页结果 SHALL 在保留既有顺序游标分页能力的同时，在 `Session`、`ConversationHandle` 与只读 `SessionInspector` 上统一提供**索引化范围分页 `messagesPage`** 与**轻量大纲目录 `messageSummaries`**（各语言按惯例命名）：
- **`messagesPage`** 支持四种互斥索引定位查询：`latest`（`{ limit }`）、`before`（`{ index, limit }`）、`after`（`{ index, limit }`）与 `around`（`{ index, before, after }`），并支持可选 `branchId`（缺省当前活动分支，不存在报 `404 branch-not-found`；三语言既有 `listSafePoints` 对未知 `branchId` 同步统一为 `404 branch-not-found`）、可选 `conversationId`（缺省取目标 `branchId` 分支视图下的 `foregroundConversationId`，按目标分支校验存在性，不存在报 `404 conversation-not-found`）与可选紧凑 UTF-8 JSON 字节上限 `maxBytes`（非法参数如 `limit` 越出 `1..=500`、`before`/`after` 越出 `0..=500`、负 `index` 或 `maxBytes < 1` 统一报 `400 invalid-arguments`）。返回 `MessagesPage`：`{ conversationId, branchId, commitSeq, totalMessages, items, hasOlder, hasNewer }`：
  - `items` MUST 恒按物理消息下标 `index` 严格升序排列，保留各自原始 `index`、角色、正文、工具声明批及完整配对字段（`tool` 消息恒具持久化 `callId`，不得依赖跨页扫描前序消息补齐），且 SHALL NOT 在消息页内重复内嵌关联工具事实副本（配对工具事实由正交 `toolFactsByRefs` 提供）；
  - 指定 `maxBytes` 时按紧凑 UTF-8 JSON 计量：`latest`/`before` 由新向旧填充后逆转为升序，`after` 由旧向新填充，`around` 优先装入锚点 `index` 再对称向外扩展且遇首条超限候选即刻终止（保证 `items` 恒为无空洞连续区间）；若窗口内至少存在 1 条消息且锚点最近的第 1 条消息自身已超出 `maxBytes`，MUST 仍返回该第 1 条消息并立即停止，防止零推进死循环；`hasOlder`/`hasNewer` 严格按唯一饱和算术边界公式判定；
  - 仅按需浅读取本页命中的消息记录（含 `responseRef` 浅结果水合，严禁递归展开 `request.messages`），SHALL NOT 为取单页触发目标对话全量历史消息物化。
- **`messageSummaries`** 支持可选 `branchId`、`conversationId`（按目标 `branchId` 解析缺省与存在性）、角色白名单 `roles`（`user | assistant | tool | system`，集合去重，非法角色报 `400 invalid-arguments`）、`cursor`（0-based 匹配偏移，默认 `0`，`cursor >= totalMatching` 返回空页）、`limit`（默认 `200`，范围 `1..=1000`）与 `maxPreviewChars`（默认 `160`，范围 `0..=512`），返回 `MessageSummaryPage`：`{ conversationId, branchId, commitSeq, totalMessages, totalMatching, items, nextCursor }`，每项为纯中性结构 `{ index, role, turnId, createdAt, hasToolCalls, toolCallCount, contentBytes, preview, synthetic, callRef?, name?, isError? }`（`contentBytes` 仅计真实文本 UTF-8 字节，纯图片消息为 `0` 且 `preview` 源回退为 `"[image]"`；`preview` 按 Unicode 标量码点确定性截断；`role === 'tool'` 时 `createdAt` 恒为 `null`；热索引命中时 `journal.jsonl` 历史正文 `pread` 次数 MUST 为 `0`）。

工具回执消息的公开字段集 SHALL 继续保持完整配对身份（`callRef`、`callId`、`name`、`isError`），其余角色按既有字段集投影；既有顺序游标契约保持兼容不变。

#### Scenario: 末页与续读
- **WHEN** 读取方通过 `messagesPage({ mode: 'latest', limit: 20 })` 拉取最新一页，再以 `items[0].index` 调用 `before` 向上翻页，并调用 `around` 跳转到早期任意下标，且对包含超大单条消息的区间传入较小的 `maxBytes`
- **THEN** 每页 `items` 均严格按 `index` 升序、连续无空洞排列且 `hasOlder`/`hasNewer` 精确反映边界；连续翻页并集无遗漏无重叠等于完整可见历史；遇到单条超过 `maxBytes` 的消息仍保底返回该锚点消息而不陷入空页死循环；带 `responseRef` 的助手消息浅读取不触发历史 `request.messages` 级联

#### Scenario: 轻量大纲分页零正文读取且跨语言按 Unicode 码点确定性截断
- **WHEN** 对话包含 300 条含多字节中文、4 字节 Emoji 与纯图片块的混合角色消息且热索引已就绪，调用方按 `roles: ['user', 'assistant']`、`limit: 50`、`maxPreviewChars: 24` 分页调用 `messageSummaries`
- **THEN** 返回精确匹配的子集与 `nextCursor`，纯图片消息 `contentBytes === 0` 且 `preview === '[image]'`，所有 `preview` 均严格不超过 24 个 Unicode 码点且无半截代理对/UTF-8 损坏，且全程不触发对 `journal.jsonl` 历史消息正文的 `pread`

## ADDED Requirements

### Requirement: 惰性前缀冷开与可重算衍生索引

三语言运行时 SHALL 在完全复用 `SESSION_SCHEMA_VERSION = 6` 的前提下，通过 `index/` 目录下的可重算衍生索引（含每对话计数的摘要头、有序提交键列表及每提交行基于逻辑记录提取的四类轻量二级元数据 `messages`/`attempts`/`calls`/`requests`，保留最近 2 代索引文件防并发轮换读空）支撑 O(working_set) 惰性前缀冷开，并严格遵守以下不变量：
- **唯一权威源与 100% 可丢弃自愈**：`journal.jsonl` 与内容寻址附件仍是唯一持久化事实源；删除、截断或篡改 `index/` 时，可写打开 MUST 静默丢弃失效索引并回退至流式完整重放（在后续提交或 `close()` 时重建），只读路径 MUST 零修改回退，所有公开查询结果（含冻结分支查询）逐字节等价；
- **暖打开严禁整文件读入、严禁全量物化与浅水合保证**：热索引经 `sessionId`、`schemaVersion === 6`、首行摘要、frontier 行摘要、整索引 SHA-256、连续序号与状态摘要校验通过后（含非 Unix 平台基于 `mtimeNs` 的安全时间戳校验），冷开 MUST 仅流式读取 `[frontier.offset .. EOF]` 尾部，仅物化有界运行工作集；历史 `conv:<cid>:msg:*` 与已结 `call:*`/`turn:*`/`request:*`/`attempt:*` 驻留磁盘，经复用只读文件句柄按需 `pread`（带 `responseRef` 的消息走浅结果水合，单条消息至多读取 2 条日志行与 1 个产物文件，严禁递归展开 `request.messages`）并逐行校验 SHA-256（发现盘面篡改立即返回 `503 corrupt-session`，严禁进程 panic）；
- **日常高频读取与增量提交免全表扫描**：`usage()`、`pointReady()`、`activity()`、`watch()`、`recover()`（无未配对调用时）、冷 `deleteSession()`、`hasOwnPersistedArtifacts()`、`deriveAdmittedDeferredTools()`、`findLastAnnouncedToolPool()`、`postEvent()`、`projectLastResponse()`、`messageSummaries()` 与 `updateSurface` 全分支引用预检均不得强制全量物化历史消息/工具正文；正常提交事务采用增量叠加校验，SHALL NOT 在每次提交时克隆整张历史记录表。

#### Scenario: 含数百条历史消息与 responseRef 的大会话暖冷开仅物化工作集且删除索引后结果逐字节等价
- **WHEN** 已关闭的 `v6` 会话包含 100+ 轮带 `responseRef` 与外置大响应正文的历史消息且已发布衍生索引，先执行暖 `openSession` 并依次查询 `view()`、`usage()`、`activity()`、`messageSummaries()` 与 `messagesPage({ mode: 'latest', limit: 1 })`；再关闭会话、物理删除 `index/` 目录后重新冷开并执行相同查询
- **THEN** 暖冷开不读取 `[0 .. frontier.offset)` 历史正文且 `messagesPage(limit=1)` 的浅 `pread` 为 O(1)（零 `request.messages` 级联）；删除 `index/` 后冷开平滑回退且全部公开查询结果与暖冷开逐字节一致

#### Scenario: 索引校验拦截盘面中段篡改且按需读取即时报 503 corrupt-session
- **WHEN** 已建立热索引的会话在其 `journal.jsonl` 前缀中段某历史消息行被人为篡改字节（保持文件长度不变）后尝试按需读取该消息
- **THEN** 校验层或按需 `pread` 的行级 SHA-256 核验立即拒绝并返回结构化 `503 corrupt-session`，严禁静默返回篡改内容或触发进程崩溃

### Requirement: 非阻塞异步冷开、分叉与摘要扫描

三语言异步 `AgentServer` 的 `openSession`、`forkSession`、`inspectSession` 与 `listSessionSummaries` SHALL 将潜在耗时的大文件读取、索引校验、日志重放与附件复制移出异步调度线程/事件循环（Rust 使用 `tokio::task::spawn_blocking`，Python 使用 `asyncio.to_thread`，TypeScript 使用非阻塞 `fs/promises` 分块与定位读取）：
- **零持锁跨挂起点与源会话分叉保护**：严禁在持有服务器生命周期锁、热更新粗锁或会话状态互斥锁期间执行阻塞磁盘 I/O 或跨 `.await` 挂起；`forkSession` 持有源会话读引用计数阻止并发 `deleteSession(sourceId)` 并在锁外复制固定 `[0..snapshotOffset]` 切片；
- **并发双开收敛与严格取消安全**：对同一 `sessionId` 的并发 `openSession` 须经每会话排他门禁协调并幂等返回同一个活跃 `Session` 句柄，且与并发 `deleteSession`、`updateSurface` 零 TOCTOU 竞态；若调用方在 `openSession` 或 `forkSession` 执行期间取消/丢弃异步任务，底层已获取的 `VolumeLock`、`Journal` MUST 在释放该会话排他门禁前原子关闭释放（绝不提前释放门禁导致紧随其后的重开撞锁报 `409 session-already-open`，亦不泄漏孤儿会话句柄）。

#### Scenario: 并发双开与中途取消不阻塞异步事件循环且零锁泄漏
- **WHEN** 在 `lockScope: 'session'` 下对同一较大历史会话并发发起多个 `openSession(sid)`，同时在另一异步任务上对另一会话发起 `openSession(sid2)` 并在中途取消该任务，随后立即正常打开 `sid2`
- **THEN** `sid` 的并发调用均幂等获得同一活跃句柄；取消 `sid2` 后工作线程完成关闭 `Journal` 与释放会话锁后才解除排他门禁，紧随其后的 `openSession(sid2)` 稳定成功且绝不报 `session-already-open` 或死锁

### Requirement: 容错会话摘要枚举与无锁只读会话检视

`AgentServer` SHALL 提供异步只读枚举入口 `listSessionSummaries()` 与 100% 无锁只读检视入口 `inspectSession(sessionId)`（各语言按惯例命名；服务关闭后调用报 `503 server-closed`；同时支持 `'per-session-dir'` 与 `'flat'` 布局），二者均 MUST 不获取任何 `VolumeLock`（无论 `volume` 或 `session` 锁粒度）、不创建或修改锁文件、不修剪残缺尾行、不写入或删除 `index/`：
- **`listSessionSummaries()`**：按 `sessionId` 升序枚举 `sessionsRoot` 下的候选会话并返回逐项容错的 `SessionSummary[]`（`{ sessionId, status: 'ok' | 'unsupported_schema' | 'corrupt', isOpen, schemaVersion?, createdAt?, updatedAt?, rootProfileId?, foregroundConversationId?, messageCount?, conversationCount?, metadata?, errorCode? }`）：
  - 当前 `AgentServer` 已打开的会话直读内存并返回 `isOpen: true`；
  - 未打开会话优先执行 O(1) 首行 `session:meta`（含 `rootProfileId` 回退自 `conversation:<rootId>.profileKey`）预检 + 验证通过的 `manifest.json` 摘要头（含 `conversationMessageCounts`）；存在新增尾部时仅流式推进尾部（若尾部包含 `current`/`branch:*`/`rewind:*` 变更则退化至只读暖 `Journal` 精确计算），无索引时只读流式扫描完整行；`updatedAt` 严格由活动分支逻辑时间戳最大值派生；`isOpen` 严格表示当前 `AgentServer` 实例是否已打开该会话；
  - 单个会话目录为旧版 `schemaVersion !== 6` 返回 `status: 'unsupported_schema'`（`schemaVersion: found`, `errorCode: 'session-schema-unsupported'`，省略其余可选字段），单个会话损坏或目录名与权威 `session:meta.sessionId` 不符返回 `status: 'corrupt'`（`errorCode: 'corrupt-session'`，省略其余可选字段），绝不导致整表失败；枚举期间并发被删除的目录（`ENOENT`）静默跳过。
- **`inspectSession(sessionId)`**：返回独立时间点只读同步句柄 `SessionInspector`（不注册进 `openSessions`；`server.close()` 等待在途 `inspectSession`/`listSessionSummaries` 完成，已返回的独立句柄自持只读句柄直至调用方 `close()`）：
  - 打开 `journal.jsonl` 一次并钉死 `(fd, snapshotLimitOffset = last_nl)`（Windows 以全共享模式打开不阻塞并发写删），绝不因同名会话删除重建发生跨会话串读；首行预检不存在或大小写不敏感文件系统别名不匹配报 `404 session-not-found`，`schemaVersion !== 6` 报 `409 session-schema-unsupported { found, supported: 6 }`，已提交完整区域损坏报 `503 corrupt-session`；
  - 当目标会话正被同一或另一 OS 进程活跃写入（含末尾存在未写完的半行无换行字节或并发轮换 `g/<gen>.idx`）时，MUST 无锁静默忽略未换行尾字节并在遇 `generationMissing` 时有界重试 1 次，基于截至 `snapshotLimitOffset` 的已提交前缀建立一致快照；
  - 统一暴露同步只读方法 `view()`（返回统一 `InspectorSessionView`：`{ sessionId, schemaVersion, rootProfileId, foregroundConversationId, createdAt, updatedAt, commitSeq, branch, metadata, conversations, pendingInteractionCount }`）、`conversations()`、`messagesPage()`、`messageSummaries()`、`toolFacts()`、`toolFactsByRefs()`、`toolValue(callRef, opts?)`、`usage()`、`listSafePoints()` 及幂等 `close()`（关闭后再次调用任何读取方法返回 `503 session-closed`）。

#### Scenario: 混合正常、尾部变基、旧版 v5、损坏目录与并发删除时 listSessionSummaries 逐项容错
- **WHEN** `sessionsRoot` 同时存在已打开的 `s_open`、带热索引且尾部有 `setForeground`/`rewind` 的已关闭 `s_tail`、无索引的 `s_noindex`、`schemaVersion = 5` 的 `s_old_v5` 以及坏 JSON 的 `s_corrupt`
- **THEN** `listSessionSummaries()` 零写锁零改盘返回全部 5 项按 `sessionId` 升序的摘要：`s_open`（`ok`, `isOpen: true`）、`s_tail` 与 `s_noindex`（`ok`, `isOpen: false` 且 `foregroundConversationId`/`messageCount`/`conversationCount`/`metadata`/`updatedAt` 精确一致）、`s_old_v5`（`unsupported_schema`, `schemaVersion: 5`）、`s_corrupt`（`corrupt`, `errorCode: 'corrupt-session'`）

#### Scenario: 活跃写入进程持锁运行并轮换索引且存在未换行半尾行时 inspectSession 无锁零副作用读取
- **WHEN** 进程 A 在 `lockScope: 'session'` 下持有会话 `s1` 锁、持续追加并触发 `index/` 代际轮换（同时日志末尾存在未完成半行字节），进程 B 调用 `inspectSession('s1')`
- **THEN** 进程 B 不抢锁、不修尾、不写 `index/` 且不受旧代际清理影响即成功打开钉死快照，可通过 `view()`、`messagesPage()`、`messageSummaries()`、`toolFactsByRefs()`、`toolValue()`、`usage()` 读取全部已完整提交事实且进程 A 写入与后续删除丝毫不受干扰
