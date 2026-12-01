# Design: v0.10.0 O(working_set) 惰性前缀冷开、索引化分页与轻量摘要读路径、非阻塞异步冷开与无锁只读检视

## 1. 设计目标与核心不变量

1. **单一权威事实源（零第二存储）**：`journal.jsonl`（`SESSION_SCHEMA_VERSION = 6`）与内容寻址 `artifacts/` / `.skill-blobs/` 仍是唯一持久化权威源；`index/` 严格为 **100% 可丢弃重算衍生副产物**。删除或损坏 `index/` 时，任何公开读写接口必须产出逐字节等价结果（仅退化回流式完整重放，绝不丢失或伪造事实）。
2. **冷开与日常操作复杂度 O(working_set)**：对于热索引命中的 50 MB–500 MB+ 长会话，`openSession` 与 `inspectSession` 不得整文件读入 `journal.jsonl`，不得全量物化历史 `conv:<cid>:msg:*` 或已结 `call:*`/`turn:*`/`request:*`/`attempt:*`；日常 `usage()`、`pointReady()`、`activity()`、`watch()`、`listTools()`、`findLastAnnouncedToolPool()`、`recover()`（无未配对调用时）、冷 `deleteSession()`、`postEvent()`、`projectLastResponse()`、`messageSummaries()` 与 `listSessionSummaries()` 均不得触发历史消息/工具全表 `pread`。
3. **单条懒读严格 O(1)（杜绝 `responseRef -> request.messages` 级联）**：懒物化任意一条带 `responseRef` 的助手消息时，仅浅读取目标 `request:<responseRef>` 的 `result.{text, blocks}`（至多 2 条日志行 + 1 个外部 `resultBody` 产物文件），**严禁递归展开 `request.messages`**。
4. **写路径零 O(N) 退化**：单次提交的验证与发布不得在每次提交时复制整张历史 `records` 映射表（消除 TS `new Map(branchRecords)`、Python `dict(journal.records)`、Rust `journal.records().clone()`）。
5. **100% 并发安全与事件循环友好**：阻塞磁盘 I/O 与大日志重放不阻塞异步调度线程；严禁持锁跨 `.await` 或阻塞任务；取消/丢弃在途异步调用时确保 `VolumeLock`、`Journal` 与 `exclusive_ops` 原子回滚零泄漏；`inspectSession` 与 `listSessionSummaries` 100% 无写锁、零修尾、零 `index/` 写入。
6. **零新增第三方依赖与严格 6 层无环 DAG**：TypeScript、Python（`dependencies = []`）、Rust（`Cargo.toml` 无新增 crate）均维持严格 6 层 DAG（L0 `errors`/`util` → L1 `definitions`/`records` → L2 `storage`/`llm` → L3 `surface` → L4 `runtime` → L5 `observation`/`session`/`server`，0 向上跨层、0 SCC）。

---

## 2. 衍生索引架构（`index/` 内部格式升级与统一内存二级索引）

> 注：依据根 `AGENTS.md` 与 `multilanguage-sdk/spec.md`，`index/` 内部编码与 `indexVersion` 属单语言内部实现细节（不与 `SESSION_SCHEMA_VERSION = 6` 或共同 Schema 耦合），但三语言 MUST 共同遵守下述校验规则、数据语义、DAG 边界与自愈不变量。

### 2.1 `manifest.json` 扩展、跨平台校验与完整性边界

- `manifest.session` 三语言统一记录：
  - `{ sessionId, schemaVersion: 6, initializationCommitDigest }`（彻底移除 Python/Rust 历史 `channel` 字段）。
- `manifest.frontier` 保留 `{ seq, offset, lineDigest, sizeAtPublish, mtimeNs, ctimeNs }`。
  - **Windows / 非 Unix 平台时间戳采集与校验修复**：
    - Rust 在 `#[cfg(not(unix))]` 下 MUST 通过 `metadata.modified()`（相对 `SystemTime::UNIX_EPOCH` 的纳秒数）填充 `mtimeNs`（绝不返回 `(None, None)`）；
    - 当 `stat.size === frontier.offset` 且 `statSignals` 启用时，仅比对当前操作系统实际可用的时间戳字段（Unix 同时比对 `mtimeNs` 与 `ctimeNs`；若 OS 仅提供 `mtimeNs` 而无 `ctimeNs`，只比对 `mtimeNs`；绝不因 `ctimeNs = None` 恒返回 `false` 导致 Windows 永久回退慢路径）。
  - **完整性校验边界**：暖打开严格校验 `manifest.json` 结构、`g/<gen>.idx` 完整字节长与 SHA-256、offset `0` 首行摘要（`initializationCommitDigest`）、`frontier.offset` 处 frontier 行摘要（`lineDigest`）、连续 `seq = 1..frontier.seq` 与 `verification.stateDigest`，并在 `size === frontier.offset` 时核对 `statSignals`；前缀中段冷历史行 `[2 .. frontier - 1]` 在按需懒 `pread` 时逐行核验 `sha256(raw_line_with_lf) === row.digest`（及逻辑记录摘要 `sha256(canon(logicalVal)) === row.ids[id]`），一旦发现盘面篡改立即返回 **`503 corrupt-session`**（Rust 严禁 `panic!`）。
- **`manifest.summary`（O(1) 轻量会话摘要头）**：
  ```json
  {
    "createdAt": "2026-12-01T00:00:00.000Z",
    "updatedAt": "2026-12-01T01:23:45.678Z",
    "rootProfileId": "main",
    "foregroundConversationId": "main",
    "conversationMessageCounts": { "main": 42, "c2": 7 },
    "metadata": { "title": "..." }
  }
  ```
  - 公开摘要字段精确派生：`conversationCount = Object.keys(conversationMessageCounts).length`、`messageCount = conversationMessageCounts[foregroundConversationId] ?? 0`。持有每对话计数表后，即使尾部出现 `setForeground` 切换或已有对话追加消息，尾部增量推进仍数学精确。
  - **跨语言统一 `rootProfileId` 提取**：`session:meta.rootProfileId ?? conversation:<rootConversationId>.profileKey`（两者均保证在 `seq = 1` 首行批次落盘，兼容 TS `SessionMetaRecord` 不冗余保存 `rootProfileId` 的现状）。
  - **跨语言统一 `updatedAt` 派生集合**：取当前活动分支可见记录中全部逻辑 ISO-8601 UTC 时间戳的最大值，精确覆盖：`session:meta.createdAt`、`conversation:*.createdAt`、`conv:*:msg:*.createdAt`、`conv:*:turn:*.createdAt`、`conv:*:turn:*.completedAt`、`session:binding.boundAt`、当前活动 `branch:<current.branchId>.createdAt` 及指向该分支的 `rewind:*.createdAt`（若有）；**绝不依赖易变文件系统 `mtime`**，保证三语言以及 `forkSession` / `rewind` / 索引重建 100% 确定性一致。

### 2.2 `g/<generation>.idx` 行格式、四类轻量二级元数据与 DAG 分层约束

- **严格 L1/L2 依赖边界**：L2 `storage/journalIndex` 仅从**中性 JSON 记录形状与 L1 `records/` 纯辅助函数/常量**（将共享 Unicode 码点 `preview`/`contentBytes` 提取器及记录键前缀常量下沉至 L1 `records/`）提取所有摘要与二级元数据，**严禁从 L2 `storage/` 向上导入 L3 `surface/`、L4 `runtime/` 或 L5 `observation/`**。
- **保留最近 2 代索引防活读取竞态**：`cleanupGenerations` MUST 保留最新 **2 代** `g/<gen>.idx`（仅清理早于最近 2 代的旧 `.idx` 文件），配合 `readOnly` 路径遇到 `generationMissing`（`ENOENT`）时最多 **1 次有界重试**重新读取 `manifest.json`，彻底消除活跃写入方刚轮换索引即 `unlink` 旧文件导致并发 `inspectSession`/`listSessionSummaries` 误退化全表扫描的 TOCTOU 竞态。
- 每条提交（`seq = 1..frontier.seq`）在 `g/<gen>.idx` 写为单行 JSON：
  ```json
  {
    "seq": 42,
    "offset": 123456,
    "length": 8192,
    "digest": "<sha256(raw_line_with_lf)>",
    "ids": [["conv:main:msg:10", "<sha256(canon(val))>"], ["conversation:main", "<sha256>"]],
    "meta": {
      "messages": [ ... ],
      "attempts": [ ... ],
      "calls": [ ... ],
      "requests": [ ... ]
    }
  }
  ```
- **有序 `ids` 数组**：三语言统一以有序二元组列表保存批次内键与逻辑值摘要，彻底修复 Rust 原 `BTreeMap<String, String>` 丢失同批键插入顺序导致 `deriveAdmittedDeferredTools` 排序漂移的隐患。
- **四类按提交行（`seq`）锚定的轻量二级元数据**（按 `seq` 锚定天然兼容多分支 `rewind` 与同下标重写；所有字段均从**逻辑记录**提取）：
  1. `messages`（对本提交非 `null` 的 `conv:<cid>:msg:<index>`，**MUST 基于逻辑水合后［post-response-hydration］消息计算**，绝不可从剥离了 `content`/`blocks` 的物理 JSONL 行提取空摘要）：
     - `{ cid, index, role, turnId, createdAt, hasToolCalls, toolCallCount, contentBytes, preview, synthetic, imageArtifactRefs?, callRef?, name?, isError?, assistantToolCallRefs? }`
     - `preview` 保存经 §3.3 统一规则截断的前 **`512` 个 Unicode 标量码点**；
     - `assistantToolCallRefs` 与 `callRef` 支撑 `pointReady()` 与 `recover()` 零历史正文 `pread` 完成全量工具配对闭合检测；
     - 可选 `imageArtifactRefs?: string[]`（为空时省略）支撑 `postEvent` / `conversation_send` / TS `hasCommittedMessageImageRef` 零 `pread` 校验。
  2. `attempts`（对本提交非 `null` 的 `attempt:<ref>` 生成）：
     - `{ ref, requestRef, conversationId, turnId, model, purpose, status, usage, finalFields }`
     - TS 从统一 `meta.requests` 关联填充 `model`/`purpose`/`conversationId`/`turnId`，彻底消除 TS `usage()` 逐条回读 `request:<ref>`；支撑三语言 `usage()` 与轮次配额检查在所有物理分支上零 `journal.jsonl` `pread` 聚合（严格符合 `usage-statistics/spec.md`）。
  3. `calls`（对本提交非 `null` 的 `call:<ref>` 生成）：
     - `{ callRef, conversationId, turnId, name, status, dispatchStarted, changeIndex, isAdmittedSearchTools?, admittedToolNames?, p1?, continuationDigest?, evidenceArtifactRef?, argsArtifactRef?, receiptImageRefs?, isOwnArtifact? }`
     - 保留批次内 `changeIndex`（与有序 `ids` 一致）确保 `deriveAdmittedDeferredTools()` 在暖打开、冷回退与实时追加三种路径下产出逐字节一致的准入顺序；
     - 完整包含 `p1`、`continuationDigest`、`evidenceArtifactRef`、`argsArtifactRef`、`receiptImageRefs`，使 `hasOwnPersistedArtifacts()`、`read_artifact` 生产者定位、`postEvent` / `conversation_send` 产物可达性校验及 TS `activity()` 均零历史 `call:*` `pread`；需完整 `CallRecord` 或 `toolFactsByRefs` 时仅对命中的 `k` 条做精准 O(k) `pread`。
  4. `requests`（对本提交非 `null` 的 `request:<ref>` 生成，不含 `messages` 与 `result` 正文）：
     - `{ requestRef, conversationId, turnId?, model, purpose, hasResult, hasAnnouncedToolPool? }`
     - 支撑 TS `meta.attempts` 暖增量构建、TS `activity()`/`watch()` 活跃请求状态投影，以及三语言 `findLastAnnouncedToolPool()` O(1) 定位最近一条含 `announcedToolPool` 的已提交 `purpose === 'turn'` 请求（至多 1 次浅 `pread` 读取该请求的 `announcedToolPool` 字段，绝不水合 `request.messages`）。

### 2.3 统一内存 `SecondaryMetaIndex`、浅水合 `readRequestResult`、多分支可见性与零 O(N) 提交

1. **统一内存 `SecondaryMetaIndex` 生命周期**：
   - `Journal` 内部维护统一的 `SecondaryMetaIndex`（包含按 `seq` 索引的 `messages`/`attempts`/`calls`/`requests` 元数据与 `versionSeqs`、`latestSeqByKey`），并通过**同一套确定性更新路径**填充：
     - 暖打开：加载 `g/<gen>.idx` 前缀 `1..frontier.seq` + 流式重放尾部 `frontier.seq+1..seq`；
     - 冷回退（无索引或索引校验失败）：流式重放全量 `1..seq` 时同步填充每条 `seq` 的二级元数据（Python/Rust **严禁**因后续 `rewind` 写入 `null` 墓碑而丢弃早期 `seq` 的历史 `versionSeqs`/`messages`/`calls` 元数据！）；
     - 运行期实时 `append()` / `rewind()`：每笔提交同步增量更新 `SecondaryMetaIndex` 与每对话活动分支有序数值消息索引。
2. **有界首行预检（`verifyFirstLineSessionMeta`）**：
   - 修复 TS `storage/fork.ts:61` 整文件 `readFileSync`：三语言统一仅读取首行（上限 `MAX_RECORD_BYTES + 1`）解析 `session:meta`（及同批 `conversation:<rootId>`），完成 APFS 大小写 `sessionId` 一致性（`404 session-not-found`）与 `schemaVersion !== 6`（`409 session-schema-unsupported { found, supported: 6 }`）零副作用预检。
3. **暖打开、复用只读 `pread` 句柄与浅水合 `readRequestResult(requestRef)`**：
   - 可写与 `readOnly` 模式共用同一套暖打开校验流水线：校验通过后绝不读取 `[0 .. frontier.offset)` 的 `journal.jsonl` 正文，仅流式读取 `[frontier.offset .. EOF]` 尾部（`readOnly` 精确截断至最后一个 `\n` 忽略未换行半尾行）；仅物化有界工作集（`session:*`、`current`、`branch:*`、`node:*`、`point:*`、`conversation:*`、`conv:*:board`、`conv:*:compaction*`、非终态/挂起 `interaction:*`、未消费 `conv:*:inbox:*`、排队中 `conv:*:pending-directive:*`、非终态 `conv:*:turn:*`/`call:*`/`attempt:*`/`sideband:*`）。
   - `Journal` 持有可复用的只读 `File`/`FileHandle`（POSIX `CLOEXEC`；Windows `FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE`，`close()` 时释放），按需 `pread` 目标 `(offset, length)` 并核验 `sha256(raw_line_with_lf) === row.digest`（不匹配即报 `503 corrupt-session`）。
   - **浅结果水合路径 `readRequestResult(requestRef)`（根治 P0-1 级联）**：
     - 当按需物化带 `responseRef` 的助手消息 `conv:<cid>:msg:<index>`（或在物理重放中计算其逻辑 `meta.messages`）时，Runtime MUST 调用浅结果水合 `readRequestResult(responseRef)`：仅 `pread` 全局最新非 `null` 的 `request:<responseRef>` 所在单行（**不按 `branchSeqs` 过滤**，因为 Python/Rust 的 `request:*` 写入无节点记账批次且 `responseRef` 为不可变 UUID），核验行 SHA-256，若 `resultBody` 外置则仅读取该单个 `artifacts/<digest>.json` 并核验 SHA-256，**仅提取 `result.{text, blocks}` 而绝不递归展开 `request.messages`**，最后校验水合后逻辑消息的 `sha256(canon(msg)) === row.ids[msgKey]`；
     - 同理，读取 `request:<ref>.announcedToolPool` 亦走浅读取，不展开 `request.messages`。修复 Rust `collect_codec_refs` 支持 v6 键并彻底消除 `journal/replay.rs` 中的 `#[allow(invalid_reference_casting)]` UB 与 `ensure_logical` `panic!`。
4. **跨语言统一冻结分支解析与每对话数值消息索引**：
   - **活动分支**：三语言均维护每对话按数值 `index` 有序的活动分支消息索引 `cid -> SortedMap<u64, MsgSlot { seq, meta }>`，随 `append` 与 `rewind` 增量维护；TS 同步将 `Session.branchRecords` 替换为基于 `activeBranchSeqs` 的**懒分支视图**（彻底消除 `openSession` 时 `journal.snapshot({ seqs })` 的全量物化）。
   - **任意历史冻结分支（`branchId !== currentBranchId`）**：**三语言统一**通过 `branchSeqs = visible(timeline, branchId).seqs` 在 `SecondaryMetaIndex`（`versionSeqs` + `meta.messages` + `meta.calls`）中筛选每个键在 `branchSeqs` 内的最大 `seq`（自动忽略不在 `branchSeqs` 中的 Python/Rust 墓碑提交与新分支提交），**无论暖索引还是删除 `index/` 后的冷回退路径均 100% 一致**，且零全表正文物化。
5. **全路径 O(working_set) 清单与零 O(N) 提交 Overlay**：
   - **强制 O(working_set) 路径**：`openSession`、`inspectSession`、`listSessionSummaries`、`recover()`（无未配对工具时零消息正文 `pread`）、冷 `deleteSession()`、`usage()`、`pointReady()`、`activity()`、`watch()`、`listTools()`、`findLastAnnouncedToolPool()`、`postEvent()`、`conversation_send`、`projectLastResponse()`、`buildObserveItem()`、`updateSurface()` 全分支引用预检（Rust 停止调用全量 `for_each_batch_change`、TS 停止按分支调用 `journal.snapshot`）、`messagesPage`（仅 `pread` 本页项）、`toolFactsByRefs`（仅 `pread` 至多 `k` 条 `call:*`）、`messageSummaries`（零历史正文 `pread`）；
   - **刻意读取有限活动窗或显式全量旧接口**：`sampling`/`context`/`compaction` 读取当前未压缩活动窗 `[coveredThroughIndex .. end]`；既有历史全量接口（`rawMessages()`、旧无参 `messages()`、词法搜索 `recall_context(query)`）按显式调用语义按需读取；
   - **提交 Overlay**：`commitInternal` / `commit_with_timeline` 使用只读叠加视图 `OverlayRecords(base, pendingChanges)` 执行前置校验，严禁在每次提交时克隆整张历史 `records` 表。

---

## 3. 公开索引化读路径 API 契约

以下三个原语统一暴露于 **`Session`**、**`ConversationHandle`**（省略 `conversationId` 且固定作用域至该对话）及 **`SessionInspector`**（只读同步句柄），三语言命名按语言惯例（TS `camelCase`，Python/Rust `snake_case`）：

### 3.1 `messagesPage` / `messages_page`

- **输入参数**：
  - `branchId?`（缺省取当前活动分支；不存在报 **`404 branch-not-found`**）；
  - `conversationId?`（`Session` / `SessionInspector` 缺省取**目标 `branchId` 分支视图下**的 `session:meta.foregroundConversationId`；按**目标 `branchId` 分支视图**校验 `conversation:<cid>` 存在性，不存在报 **`404 conversation-not-found`**）；
  - 定位查询（四种互斥模式，默认 `{ mode: 'latest', limit: 50 }`）：
    - `latest`: `{ mode: 'latest', limit }`（`limit ∈ 1..=500`）
    - `before`: `{ mode: 'before', index, limit }`（`index >= 0`，`limit ∈ 1..=500`；严格返回 `msg.index < index` 中最靠近 `index` 的至多 `limit` 条）
    - `after`: `{ mode: 'after', index, limit }`（`index >= 0`，`limit ∈ 1..=500`；严格返回 `msg.index > index` 中最靠近 `index` 的至多 `limit` 条）
    - `around`: `{ mode: 'around', index, before, after }`（`index >= 0`，`before ∈ 0..=500`，`after ∈ 0..=500`；目标下标范围 `[index.saturating_sub(before) ..= index.saturating_add(after)]`）
  - `maxBytes?`（可选正整数 `>= 1`；不传或 `null` 表示不限字节）。
  - 非法参数（负整数、非安全整数、`limit` 越出 `1..=500`、`before`/`after` 越出 `0..=500`、`maxBytes < 1` 或非法 `mode`）统一报 **`400 invalid-arguments`**。
- **排序、紧凑 UTF-8 JSON `maxBytes`、连续无洞扩展与单条保底推进**：
  - 返回的 `items` **恒按 `index` 严格升序排列**（由旧到新），每条消息完整保留持久化字段（v6 不持久化非打断 `role === 'system'` 消息，`tool` 消息恒持久化 `callId`，TS 投影严禁依赖跨页扫描前序 `assistant` 补 `callId`），且严禁在消息页内重复内嵌关联工具事实副本；
  - `maxBytes` 严格按**紧凑 UTF-8 JSON** 字节长度计量（TS `Buffer.byteLength(JSON.stringify(item), 'utf8')`、Python `len(json.dumps(item, ensure_ascii=False, separators=(',', ':')).encode('utf-8'))`、Rust `serde_json::to_string(&item).len()`）；
  - **单条保底推进**：当窗口内至少有 1 条候选消息、且锚点最近的第 1 条消息自身已超过 `maxBytes` 时，MUST 仍返回该第 1 条消息并立即停止装入；
  - 各模式填充顺序与**无洞连续性**：
    - `latest` / `before`：从窗口内最大 `index` 向小填充，遇首条导致累计超过 `maxBytes` 的后续消息即停止，最后逆转为升序；
    - `after`：从窗口内最小 `index` 向大填充，遇超限即停止；
    - `around`：若 `index` 在可见集中则先装入锚点 `index`，再按 `index - 1, index + 1, index - 2, index + 2, ...` 在 `[index.saturating_sub(before) ..= index.saturating_add(after)]` 内依次试探——**一旦遇到任意一条会导致累计超过 `maxBytes` 的候选即立刻终止整个扩展**（绝不跳过单侧继续塞入更远消息导致返回区间出现下标空洞），最终按 `index` 升序排列；若 `index` 大于窗口内最大可见下标且窗口非空，从窗口内最大可见下标向左连续填充。
- **返回结构（`MessagesPage`）与唯一权威 `hasOlder` / `hasNewer` 公式**：
  ```ts
  {
    conversationId: string;
    branchId: string | null;
    commitSeq: number;
    totalMessages: number;
    items: MessageView[];
    hasOlder: boolean;
    hasNewer: boolean;
  }
  ```
  - 设目标分支该对话可见消息最小/最大下标为 `minIdx` / `maxIdx`：
    - 若 `totalMessages === 0`：`hasOlder = false`，`hasNewer = false`；
    - 若 `items.length > 0`：`hasOlder = items[0].index > minIdx`，`hasNewer = items[items.length - 1].index < maxIdx`；
    - 若 `items.length === 0` 且 `totalMessages > 0`：
      - `before(index)`：`hasOlder = false`，`hasNewer = index <= maxIdx`；
      - `after(index)`：`hasOlder = index >= minIdx`，`hasNewer = false`；
      - `around(index, before, after)`：`hasOlder = index.saturating_sub(before) > minIdx`，`hasNewer = index.saturating_add(after) < maxIdx`；
      - `latest`：不会在 `totalMessages > 0` 时为空（`limit >= 1` + 单条保底）。
  - **惰性读取保证**：仅对本页实际装入的 `items`（至多 `limit` 或 `before + after + 1` 条，且遇 `maxBytes` 终止即停止）执行浅 `pread`。

### 3.2 `toolFactsByRefs` / `tool_facts_by_refs`

- **输入参数**：
  - `callRefs: readonly string[]`（上限 **`256`** 项；空数组返回 `{ items: [], missing: [], commitSeq }`；超过 `256` 项或含非字符串/空串报 **`400 invalid-arguments`**）；
  - `options?: { includeValues?: boolean (默认 false), branchId?: string }`（在 `ConversationHandle` 上调用时额外限定 `call.conversationId === this.conversationId`，其他对话的 `callRef` 归入 `missing`；不存在的 `branchId` 报 **`404 branch-not-found`**）。
- **行为与统一返回结构（`ToolFactsByRefsResult`）**：
  - 按调用方传入顺序稳定去重；仅对目标 `call:<callRef>` 执行 O(k) 分支感知按需 `pread`（绝不扫描全表 `call:*`）；
  - 三语言统一元数据字段集：`{ callRef, conversationId, turnId, requestId, name, status, dispatchStarted, interactionId?, error?, effectUncertain?, evidenceBytes?, artifactRef?, continuation?, value? }`（其中不存在的可选字段省略；TS 同步补齐 `evidenceBytes`/`artifactRef`/`continuation`/`effectUncertain` 投影）；
  - **`includeValues` 与产物损坏错误码统一**：默认 `includeValues: false` 零 `artifacts/` 磁盘读取；显式 `includeValues: true` 时读取证据值，若外部 `artifacts/<sha256>.json` 缺失、SHA-256 校验失败或 JSON 损坏，三语言统一快速失败报 **`503 artifact-unavailable`**（对齐 `toolValue` 与 Python/Rust 约定；日志行本身篡改仍报 `503 corrupt-session`）；
  - 不存在、已在目标分支被 `rewind` 回退或越出对话作用域的 `callRef` 按去重后顺序归入 `missing: string[]`；返回 `{ items, missing, commitSeq }`。

### 3.3 `messageSummaries` / `message_summaries`

- **输入参数**：
  - `branchId?`（缺省当前活动分支，不存在报 **`404 branch-not-found`**）；
  - `conversationId?`（缺省取**目标 `branchId`** 下的 `foregroundConversationId`，按目标 `branchId` 校验存在性，不存在报 **`404 conversation-not-found`**）；
  - `roles?: readonly ('user' | 'assistant' | 'tool' | 'system')[]`（可选角色白名单，按集合去重；含非法角色报 `400 invalid-arguments`；空数组 `[]` 返回空页 `totalMatching: 0`）；
  - `cursor?: number`（0-based 匹配偏移，默认 `0`，须为 `>= 0` 安全整数；`cursor >= totalMatching` 合法返回 `{ items: [], nextCursor: null, ... }`）；
  - `limit?: number`（默认 `200`，范围 `1..=1000`）；
  - `maxPreviewChars?: number`（默认 `160`，范围 `0..=512`）。
- **确定性中性 `preview`、`contentBytes` 与 `createdAt` 规则（三语言逐码点一致）**：
  - **真实文本提取**：若逻辑消息 `content` 为非空字符串，则 `realText = content`；否则若 `parts` 非空，筛选所有 `type === 'text'` 且 `text.length > 0` 的文本段以 `"\n"` 拼接为 `realText`；其余情况 `realText = ""`；
  - **`contentBytes`**：恒等于 `utf8ByteLength(realText)`（纯图片无文字消息恒为 `0`，绝不把占位符长度误算作文本字节）；
  - **`previewSource`**：若 `realText.length > 0` 取 `realText`；否则若 `parts` 中存在至少 1 个 `type === 'image'` 段取 `"[image]"`；否则取 `""`；
  - **`preview`**：取 `previewSource` 的前 `maxPreviewChars` 个 **Unicode 标量码点**（`maxPreviewChars === 0` 时恒为 `""`，绝不在多字节 UTF-8 或 UTF-16 代理对中间切断）；
  - **`createdAt`**：严格遵循根 `session-service/spec.md` 工具回执契约——`role === 'tool'` 时恒为 `null`，其余角色（`user` / `assistant` / `system`）取持久化 `stored.createdAt ?? null`。
- **返回结构（`MessageSummaryPage`）**：
  ```ts
  {
    conversationId: string;
    branchId: string | null;
    commitSeq: number;
    totalMessages: number;
    totalMatching: number;
    items: MessageSummary[];
    nextCursor: number | null;
  }
  ```
  每项 `MessageSummary`：`{ index, role, turnId, createdAt, hasToolCalls, toolCallCount, contentBytes, preview, synthetic, callRef?, name?, isError? }`（`callRef`/`name`/`isError` 仅 `role === 'tool'` 时出现）。
- **零正文 I/O 保证**：热索引命中时，`messageSummaries` 完全由 `SecondaryMetaIndex` 的 `meta.messages` 生成，**`journal.jsonl` 历史正文 `pread` 次数恒为 `0`**。

---

## 4. 非阻塞异步并发与取消安全设计

### 4.1 统一并发门禁、双开幂等与多操作隔离

- 同一 `sessionId` 的并发 `openSession(sid)` 经每会话排他门禁协调并幂等返回同一个活跃 `Session` 句柄（先到达者失败时后到达者重新评估；并发删除中报 `409 session-busy`）；
- 不同 `sessionId` 的 `openSession`/`forkSession` 并发推进互不阻塞；`updateSurface` 等待在途 `openingSessions` 归零后按 `sessionId` 升序获取各会话 `commitMutex`；
- `forkSession(sourceId, opts)` 对源会话维护每会话读引用计数（`forkReaders`），阻塞并发 `deleteSession(sourceId)` 直至日志与附件复制完成，并在 `pointId` 省略（头部静止分叉）时禁止并发提交破坏静止边界。

### 4.2 三语言非阻塞与取消安全落地约束

1. **Rust**：
   - `open_session`、`fork_session`、`inspect_session`、`list_session_summaries` 的全部磁盘扫描、首行校验、索引验证、重放与附件复制运行于 **`tokio::task::spawn_blocking`**；
   - 彻底消除 `agent_server.rs:737`（持 `lifecycle` + `open_sessions` 锁做首行校验）与 `agent_server.rs:830`（持 `SessionCore.state` 锁做 `fs::read`）：`resolve_fork_cut` 基于懒时间线元数据与工作集 `point_ready`（绝不调用 `st.journal.records()`），在短锁内取得 `snapshot_offset` 并注册 `source_session_id` `fork_readers` 计数后立即释放锁，再于 `spawn_blocking` 中仅复制 `[0..snapshot_offset]` 与必要附件；
   - **`PendingOpenGuard` 取消安全 RAII 交接**：异步侧在调用 `spawn_blocking` 前构造共享 `cancelled: Arc<AtomicBool>` 与 async-drop 哨兵，将 `Arc`-backed `ServerOpGuard` 移入阻塞闭包；阻塞闭包在关键检查点轮询 `cancelled`，完成后返回 `PendingOpenGuard { session, lock, op_guard }`（**不在阻塞线程内提前插入 `open_sessions`**）。仅在 `.await` 正常返回后由异步侧在短锁内原子插入 `open_sessions` 并 `defuse()` 守卫；若 Future 在 `.await` 前后任意时刻被 drop/cancel，`PendingOpenGuard::drop` 严格按 `Journal close -> VolumeLock release -> ServerOpGuard release & notify` 原子清理，零锁泄漏、零僵尸 `open_sessions`、零 `exclusive_ops` 滞留。
2. **Python**：
   - 拆除 `open_session` 持有粗粒度 `self._update_lock` 的做法，改用细粒度 `asyncio.Condition` 状态机（`_opening_sessions`、`_surface_updating`、`_exclusive_ops: set[str]`、`_fork_readers: dict[str, int]`、`_deleting_sessions`）；
   - 将 `open_session`、`fork_session`、`inspect_session`、`list_session_summaries` 的阻塞 I/O 切入 `asyncio.to_thread(...)`，传入 `cancel_event = threading.Event()`；
   - **取消安全锁释放**：一旦外层协程收到 `asyncio.CancelledError`，立即 `cancel_event.set()`，但**MUST 仅在工作线程的 `finally` 完成关闭 `Journal` 并释放 `VolumeLock` 之后**（通过工作线程结束时 `loop.call_soon_threadsafe` 触发事件/释放回调）才从 `_exclusive_ops` 移除 `sid` 并唤醒等待者，彻底杜绝取消后立即重开撞上工作线程未释锁引发的 `409 session-already-open`。
3. **TypeScript**：
   - 引入 `exclusiveSessionOps`、`openingSessions` 与 `forkReaders` 协调门禁（位于 `surfaceGate` 读侧，确保 `updateSurface` 与并发 `openSession`/`forkSession`/`deleteSession` 零 TOCTOU 竞态，并在附着注册时同步复核 APFS `(dev, ino)` 身份表）；
   - 将 `verifyFirstLineSessionMeta`、`Journal` 暖/冷加载、`forkSession` 复制、`inspectSession` 与 `listSessionSummaries` 切换为非阻塞 `fs/promises`（`FileHandle.read` 分块异步读取），保证事件循环响应性并在异常/中止时保证释放 `FileHandle` 与 `VolumeLock`。

---

## 5. `listSessionSummaries()` 与无锁只读 `inspectSession(sessionId)`

### 5.1 `server.listSessionSummaries()`

- 异步方法，关闭后调用抛 **`503 server-closed`**；完整支持 `layout: 'per-session-dir'` 与 `'flat'` 两种布局，按 `sessionId` ASCII 码点升序返回 `SessionSummary[]`（自动跳过 `.skill-blobs`、`.solaris-tmp-*`、`.delete-*` 等内部目录，与 `listSessions()` 对齐）；
- **零锁零变更**：严禁获取/打开/创建任何锁文件，严禁修尾，严禁写或删 `index/`；
- **执行路径**：
  1. 当前 `AgentServer` 已打开会话 → 直读内存状态，`isOpen: true`；
  2. 未打开会话 → 先做有界首行预检（`session:meta` 及同批 `conversation:<rootId>`）：
     - 并发删除导致的 `ENOENT` → 静默跳过；
     - `schemaVersion !== 6` → `{ sessionId, status: 'unsupported_schema', isOpen: false, schemaVersion: found, errorCode: 'session-schema-unsupported' }`（省略其他可选字段）；
     - 首行损坏或 `session:meta.sessionId !== sessionId` → `{ sessionId, status: 'corrupt', isOpen: false, errorCode: 'corrupt-session' }`（省略其他可选字段）；
     - 合法 v6 会话 → 只读验证 `index/manifest.json`（含首行与 frontier 行摘要，遇 `generationMissing` 最多重试 1 次）：
       - 命中且 `size === frontier.offset` → 直接由 `manifest.summary` 计算返回（O(1)）；
       - 命中且 `size > frontier.offset` → 仅流式扫描 `[frontier.offset .. last_nl]`（忽略未换行半尾行）：若尾部**不含** `current`/`branch:*`/`rewind:*` 变更，直接在 `manifest.summary.conversationMessageCounts` 上增量应用 `session:meta` / `conversation:*` 与 `updatedAt`；若尾部**包含** `current`/`branch:*`/`rewind:*`，退化至只读暖 `Journal`（加载 `g/<gen>.idx` + 尾部，零前缀正文 `pread`）精确推导活动分支摘要；
       - 未命中 → 只读流式扫描完整 `\n` 行计算摘要（绝不写 `index/`）；
       - 扫描中发现完整区域损坏 → 仅将该项标为 `{ sessionId, status: 'corrupt', isOpen: false, errorCode: 'corrupt-session' }`，**绝不抛错中断其余会话**。
- `isOpen` 严格定义为“当前 `AgentServer` 实例是否已打开该会话句柄”。

### 5.2 `server.inspectSession(sessionId)`（无锁只读 `SessionInspector`）

- 异步方法，关闭服务后调用抛 **`503 server-closed`**；完整支持 `'per-session-dir'` 与 `'flat'` 布局；严禁计入 `openSessions`、严禁触碰任何 `VolumeLock`、严禁修尾或写/删 `index/`；
- **单句柄时间点钉死（防重建串读 & 防 Windows 锁删冲突）**：
  - 打开 `journal.jsonl` **一次**并立即钉死 `(fd, snapshotLimitOffset = last_nl)`（Windows 以 `FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE` 共享打开，绝不阻断并发写入或 `deleteSession`）；全部首行校验、尾行读取与后续按需 `pread` 均经同一 `fd` 且严格拒绝 `>= snapshotLimitOffset` 的任何读取，彻底杜绝同名会话删除重建后串读新会话；
  - 校验顺序：非法 `sessionId` → `400 invalid-session-id`；不存在或 APFS 大小写别名失配 → `404 session-not-found`；`schemaVersion !== 6` → `409 session-schema-unsupported { found, supported: 6 }`；完整前缀损坏 → `503 corrupt-session`；未换行半尾行静默忽略。
- **专用只读视图 `InspectorSessionView` 与同步方法面**：
  - `server.inspectSession()` 为 `async`；返回的 `SessionInspector` 上全部只读方法与 `Session` 保持一致为**同步方法**（在钉死的只读 `fd` 上执行有界 O(page_size) `pread`）：
    - `view()`：返回三语言严格统一的 `InspectorSessionView`：`{ sessionId, schemaVersion, rootProfileId, foregroundConversationId, createdAt, updatedAt, commitSeq, branch, metadata, conversations, pendingInteractionCount }`（刻意省略 `implementation`，因只读检视不绑定运行期 `HostSurfaceSnapshot`）；
    - `conversations()`：返回当前活动分支各对话摘要列表；
    - `messagesPage(opts?)`、`messageSummaries(opts?)`、`toolFacts(opts?)`、`toolFactsByRefs(callRefs, opts?)`、`toolValue(callRef, opts?)`（支持可选 `branchId`，产物文件缺失/篡改统一报 `503 artifact-unavailable`）、`usage(opts?)`、`listSafePoints(opts?)`（三语言同步将未知 `branchId` 统一对齐为 **`404 branch-not-found`**）；
    - `close()`：幂等释放只读 `fd`；关闭后调用任一读取方法统一抛 `503 session-closed`。
- **与 `server.close()` 的生命周期关系**：`server.close()` 等待所有在途 `inspectSession()` / `listSessionSummaries()` 异步调用完成后再关闭服务；已返回给调用方的独立 `SessionInspector` 句柄自持其只读 `fd` 直到调用方自行 `inspector.close()`（不阻塞 `server.close()`，亦不持有任何卷锁或会话锁）。
