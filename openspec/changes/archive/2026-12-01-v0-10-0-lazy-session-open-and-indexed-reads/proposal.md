# Change: v0.10.0 O(working_set) 惰性前缀冷开、索引化分页与轻量摘要读路径、非阻塞异步冷开与无锁只读会话检视

## Why

当宿主应用（本地 TUI/CLI 如 Grow v3、桌面 IDE、Web Dashboard 或长周期后台 Agent 服务）使用 Solaris Agent SDK 承载 50 MB–500 MB+ 的长历史会话或多会话并发工作负载时，当前 `v0.9.0` 存储与读路径暴露出四处实证瓶颈：

1. **热索引惰性冷开在三语言均未真正打通，冷开复杂度为 O(all_history)**：
   - Python 与 Rust 的 `journal_index` 仍停留在 pre-v0.4 的 `INDEX_VERSION = 1` / `channel in ("loop" | "generation")` 判据，面对 `v0.9.0` 的 `session:meta`（`SESSION_SCHEMA_VERSION = 6`）100% 跳过索引发布与快速路径；
   - 三语言 `Journal.load`（及 TS `verifyFirstLineSessionMeta`）仍将整份 `journal.jsonl` 一次性读入内存，且冷开流程与日常查询（`usage()`、`pointReady()`、`hasOwnPersistedArtifacts()`、`deriveAdmittedDeferredTools()`、`updateSurface()` 全分支扫描）会立刻强行全量物化历史消息与工具调用；
   - 三语言提交事务（`commitInternal` / `commit_with_timeline`）每次写入都会深/浅拷贝整张 `records` 映射表（O(N) 每次提交），且三语言 `readOnly` 模式均跳过 `index/`，Windows 下 `sameTimestamp(None, None)` 恒返回 `false` 导致热索引总是误拒，Rust `collect_codec_refs` 尚未适配 `conv:<cid>:msg:` 并存在 `ensure_logical` `panic!` 与 `invalid_reference_casting` 隐患。
2. **缺少索引化随机范围消息分页、按引用批量工具事实查询与轻量大纲目录**：
   - Python / Rust `messages()` 仅支持全量返回，且因键 `conv:<cid>:msg:<index>` 非零填充排序，扫描需遍历整表；TypeScript `messages()` 仅支持顺序游标且缺少 `latest` / `before` / `after` / `around` 与字节预算控制；
   - 宿主渲染单页消息或右侧时间线大纲时，无法以 O(log N + k) 按需拉取目标页、按 `callRefs` 批量读取配对工具元数据（避免误读大 `artifacts/` 正文），或零 `journal.jsonl` 正文读取拉取轻量 `(index, role, turnId, createdAt, preview)` 目录。
3. **异步宿主下的冷开、分叉与扫描阻塞事件循环 / Worker 线程**：
   - Rust `open_session` / `fork_session`（含持 `lifecycle`/`SessionCore.state` 互斥锁期间直接做 `fs::read`）、Python `open_session`（持全局 `_update_lock` 做同步盘 I/O）与 TypeScript（全同步 `readFileSync` 且缺少异步 `openingSessions` 竞态锁）在加载大日志时会卡住异步调度线程。
4. **会话列表摘要与离线只读检视缺位，迫使宿主绕过 SDK 手写 JSONL 解析器**：
   - `listSessions()` 仅返回 `string[]`，宿主构建 `/resume` 列表或 Dashboard 时不得不逐个抢锁冷开或私自解析内部 `journal.jsonl`；
   - 缺少 100% 无锁零副作用的只读会话检视入口（`inspectSession`），导致离线轨迹查看、导出或并发查看另一进程活会话时无公开稳定通道。

## What Changes

- **前置与存储格式兼容性**：建立在 `v0.9.0`（`SESSION_SCHEMA_VERSION = 6`）之上；**本版完全复用 `SESSION_SCHEMA_VERSION = 6`（零 `journal.jsonl` 物理格式破坏性变更）**，旧 `v0.9.0` 会话卷零迁移直接兼容并自动生成可重算派生索引。
- **1. O(working_set) 惰性前缀冷开与可重算衍生索引升级（三语言统一不变量）**：
  - 泛化三语言 `journal_index` / `FastPrefix` 全面支持 `SESSION_SCHEMA_VERSION = 6` 的 `session:meta` 统一会话，修复 Rust `collect_codec_refs` 与 Windows `statSignals` 校验，消除 Rust `ensure_logical` `panic!` 与 `invalid_reference_casting` UB；
  - `Journal` 暖打开严格校验 `manifest.json` + `g/<gen>.idx`（含首行、frontier 行、整索引 SHA-256 与有序 `ids` 折叠状态摘要），仅流式读取 `[frontier.offset .. EOF]` 尾部，严禁整文件读入；
  - 冷开仅物化有界工作集（`session:*`、`timeline` 元数据、`conversation:*`、`board`、`compaction`、未决 `interaction`/`inbox`/`pending-directive`、运行中 `turn`/`call`/`attempt`/`sideband`）；历史 `conv:<cid>:msg:*` 与已结 `call:*`/`turn:*`/`request:*`/`attempt:*` 驻留磁盘，经复用只读文件句柄 `pread` + 行级 SHA-256 校验按需物化；
  - `g/<gen>.idx` 每提交行携带四类轻量衍生二级元数据（`messages`、`attempts`、`calls`、`requests`）且 `manifest.json` 内嵌 O(1) 会话摘要头，使 `usage()`、`pointReady()`、`hasOwnPersistedArtifacts()`、`deriveAdmittedDeferredTools()`、`findLastAnnouncedToolPool()`、`messageSummaries()` 与 `listSessionSummaries()` 均无需回读 `journal.jsonl` 历史正文，同时严格维持 `index/` 100% 可丢弃重算语义；
  - 消除三语言每次提交的 O(N) 全表克隆，改为增量 Overlay 校验。
- **2. 索引化分页 `messagesPage`、正交 `toolFactsByRefs` 与轻量 `messageSummaries`**：
  - `Session`、`ConversationHandle` 与 `SessionInspector` 统一暴露：
    - `messagesPage`（`latest` / `before` / `after` / `around` 四种索引定位模式、可选 `maxBytes` 字节预算与单条保底推进不变量、可选 `branchId`，返回统一 `MessagesPage` 且严禁内嵌重复的 tool 回执副本）；
    - `toolFactsByRefs(callRefs, options?)`（正交 O(k) 批量按引用查询，上限 `256` 条，默认仅返回元数据零 `artifacts/` I/O，可选 `includeValues: true`，返回 `{ items, missing, commitSeq }`，严格遵循目标分支可见性）；
    - `messageSummaries`（按可选 `roles`、`cursor`、`limit`、`maxPreviewChars`［默认 `160`、上限 `512`，按 Unicode 码点截断］、`branchId` 返回中性轻量大纲页 `MessageSummaryPage`，热索引下零 `journal.jsonl` 正文 `pread`）。
- **3. 非阻塞异步冷开、分叉、检视与摘要扫描**：
  - Rust 将 `open_session`、`fork_session`、`inspect_session` 与 `list_session_summaries` 的全部阻塞磁盘 I/O 与重放移入 `tokio::task::spawn_blocking`，彻底消除持 `lifecycle`/`SessionCore.state` 锁期间的磁盘 I/O，并将 `ServerOpGuard` 与 `VolumeLock` 移入阻塞任务内部保证 Future 被 drop/cancel 时零锁泄漏与零 `exclusive_ops` 残留；
  - Python 拆除持有整把 `_update_lock` 做 `open_session` I/O 的粗锁，改用细粒度 `asyncio` 生命周期门禁（`opening_sessions` / `surface_updating` / per-session `exclusive_ops`），全部阻塞磁盘 I/O 切入 `asyncio.to_thread(...)` 并保证 `CancelledError` 原子回滚；
  - TypeScript 为异步 `openSession` / `forkSession` 补齐 per-`sessionId` 排他门禁（并发双开同一 `sessionId` 幂等收敛，消除 TOCTOU），将首行预检、冷开、分叉与摘要扫描切换为有界异步 `fs/promises` I/O。
- **4. 容错会话摘要枚举 `listSessionSummaries()` 与 100% 无锁只读检视 `inspectSession(sessionId)`**：
  - `server.listSessionSummaries()` 异步枚举全部会话并返回逐项容错的 `SessionSummary[]`（`status: 'ok' | 'unsupported_schema' | 'corrupt'`；已打开会话直读内存，未打开会话优先 O(1) 读取 `manifest.json` 摘要头 + 可选尾部流式推进，单目录旧版/损坏绝不拖垮整表，并发 `deleteSession` 引发的 `ENOENT` 安全跳过，零写锁零触盘变更；`isOpen` 严格表示“当前 `AgentServer` 实例已打开”）；
  - `server.inspectSession(sessionId)` 返回 100% 无锁、零副作用、时间点一致的只读句柄 `SessionInspector`（不抢 `VolumeLock`、不修尾、不写/删 `index/`、在 `readOnly` 模式下充分利用已有 `index/` 并容忍活跃写入进程的未换行半尾行、执行 APFS 大小写别名 `404` 与 `409 session-schema-unsupported` 预检），复用 `view`、`conversations`、`messagesPage`、`messageSummaries`、`toolFacts`、`toolFactsByRefs`、`toolValue`、`usage`、`listSafePoints` 与幂等 `close()`。
- **版本与共同 Schema（纯兼容增量，`0.9.0 -> 0.10.0`）**：
  - 整体版本与三语言包同步递增至 **`0.10.0`**（核心继续保持零新增第三方依赖）；
  - 受影响的 3 份共同 Schema 递增次版本：`session-service@0.10.0`、`tool-conversations@0.9.0`、`timeline-branches@0.4.0`，其余 9 项共同 Schema 维持原版；`SESSION_SCHEMA_VERSION` 保持 **`6`**。

## Impact

- Affected root specs:
  - `openspec/specs/session-service/spec.md`（`0.9.0 -> 0.10.0`）
  - `openspec/specs/tool-conversations/spec.md`（`0.8.0 -> 0.9.0`）
  - `openspec/specs/timeline-branches/spec.md`（`0.3.0 -> 0.4.0`）
- Affected language implementations & specs: `typescript/`、`python/`、`rust/`（同步升版 `0.10.0`，保持各自 6 层无环 DAG 与语言惯例，零新增第三方依赖）
- Affected docs & checks: 根 `README.md`、`CHANGELOG.md`、`docs/manual/`、`docs/release.md`、`docs/implementation-matrix.md`、各语言 `README.md` 与受影响模块目录 `README.md`
