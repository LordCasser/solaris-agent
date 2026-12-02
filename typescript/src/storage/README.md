# `storage/` — 物理存储、响应去重、会话分叉与排他锁（L2）

`storage/` 负责管理磁盘数据卷的物理读写边界：提供声明式存储布局与路径解析（`layout`）、基于 `node:sqlite` 的跨进程卷/会话独占锁（`lock`）、按批次原子追加并 `fsync` 的 JSONL 日志引擎（`journal` 与 `journalCodec`）、适配正交键空间的模型响应正文去重编解码（`response`）、可随时重建的派生读索引发布（`journalIndex`）以及跨会话安全点分叉引擎（`fork`）。

## 架构位置与职责边界

本模块位于 **L2**：向下仅依赖 L0（[errors/](../errors/README.md)、[util/](../util/README.md)）与 L1（[records/](../records/README.md)），为 [session/](../session/README.md) 与 [server/](../server/README.md) 提供物理持久层服务。

- **提交原子性与故障熔断**：每次 `append` 将一个完整提交批次编码为单行 UTF-8 JSON（上限 1 MiB），经 `write` + `fs.fsyncSync` 确认落盘后才更新内存 `records` 镜像、递增 `seq` 并更新内存读索引。一旦写入或 `fsync` 失败，立即将 `Journal` 标为 `faulted` 并拒绝后续写入（返回 `503 storage-failed`）。
- **冷重放与尾修边界**：冷打开时逐行校验 `version`、连续递增 `seq` 与记录结构；中间行损坏直接抛 `503 corrupt-session` 且不改写文件；仅对写入者打开时末尾无换行符的残缺尾字节执行补换行或 `ftruncate + fsync` 截断修复。

## 核心能力

1. **声明式存储布局与路径解析（`layout.ts`）**：校验与规范化 `StorageOptions`（`lockScope`、`lockFile`、`layout`、`sessionsDir`、`journalFile`，v0.11.0 彻底移除 `.skill-blobs` 与 `skills.json` 保留路径，保持会话目录 100% 自包含）；提供启动期零写入布局错配探测 `detectStorageLayoutMismatch`、异步会话列表枚举 `listStoredSessionIdsAsync` 与显式 `SessionPaths`。
2. **OS 级自动回收的数据卷与会话独占锁（`lock.ts`）**：使用 Node.js >= 24 内置 `node:sqlite` 开启中性默认锁文件 `.lock` 的 `BEGIN EXCLUSIVE` 事务并配合进程内规范路径集与 POSIX `(dev, ino)` 探测 fd 复核重试机制防并发删除/重建双写；支持 `'volume'` 与 `'session'` 两种粒度，进程退出或 `SIGKILL` 后内核自动释放锁。
3. **正交键响应正文物理去重与浅结果水合（`response.ts`）**：将权威 `blocks` 保存在 `request:<ref>.result`（紧凑 UTF-8 超过 8,192 字节时先行 `fsync` 落盘至会话附件目录并以 `{artifactRef, bytes}` 引用；`reasoning` 块白名单支持 `signature`/`redactedData`/`encryptedContent`/`reasoningId`/`reasoningFormat`［严格 `'content' | 'summary'`］/`reasoningSummary` 且保持 `SESSION_SCHEMA_VERSION = 6` 不变），同批或后续的 `attempt`、`msg` 与 `turn` 通过 `responseRef` 引用权威请求并省略重复正文；v0.10.0 新增零全表拷贝叠层 `withOverlay` 与浅水合路径（`decodeShallowRequestResult`、`hydrateMessageShallow`/`hydrateAttemptShallow`/`hydrateTurnShallow`），读取单条 `responseRef` 消息仅读 `<= 2` 个日志行 + `<= 1` 个响应附件，绝不递归解开 `request.messages`。
4. **O(working_set) 惰性前缀日志、统一 `SecondaryMetaIndex` 与索引 v4（`journal.ts`、`secondaryIndex.ts`、`journalCodec.ts`、`journalIndex.ts`）**：
   - `journalIndex.ts`（v0.11.0 升级至 `INDEX_VERSION = 4`、`VALIDATION_FAMILY = 'journal-dense-v4'`，自动失效重建旧 v3 索引）保存有序 `ids` 键值摘要对、每行逻辑二级元数据（`messages`/`attempts`/`calls`［拆出独立 `preparedArtifactRef`］/`requests`［新增预水合 `resultBodyArtifactRef`］/`lifecycle`/`timeline`，且彻底剔除 `<= 8 KiB` 内联图片 `sha256` 误索引）与 `manifest.summary`（含 `conversationMessageCounts`、确定性活动分支 `updatedAt` 与 `rootProfileId` 回退）；发布时保留最近 2 代索引文件防并发只读检视读空，`checkStatSignals` 兼容 Windows `ctimeNs === null`。
   - `journal.ts` 彻底消除整文件 `readFileSync`，支持非阻塞分块 `Journal.openAsync` 与钉死只读句柄 `Journal.openFromPinnedFdAsync`（钉死复用 `readFd` + `snapshotLimitOffset`，`readOnly` 模式启用只读暖索引并带 1 次 `generationMissing` 重试且零写盘）；在 `replayOneLine`/`repairTail`/`append` 中严格于 `decodeResponses` 水合前捕获 `extractPhysicalResultBodyRefs` 注入 `RowMeta`；热前缀仅读取尾部 `[frontier.offset .. EOF]`，预暖经摘要核验的 `timeline` 记录，按需 `pread` 中间行时逐行校验 SHA-256（篡改报 `503 corrupt-session`）；实现浅 `readRequestResult`/`readRequestAnnouncedToolPool` 与全分支零 `pread` `allPhysicalConversationRefs`。
   - `secondaryIndex.ts` 在暖前缀加载、尾部增量重放、冷重放、实时 `append` 与 `rewind` 中统一维护内存 `SecondaryMetaIndex`（永不丢弃历史版本，并暴露 `allPhysicalRequests()` 支撑无时间线节点会计提交的时间线区间分支隔离），并提供实现 `ReadonlyMap<string, unknown>` + `BranchMetaView` 的 `LazyBranchView`（活动与任意冻结分支统一按 `visible(timeline, branchId).seqs` 解析，零全表快照物化）。
5. **原生跨会话安全点分叉与有界异步首行门禁（`fork.ts`）**：实现有界首行读取的 `verifyFirstLineSessionMeta`/`verifyFirstLineSessionMetaAsync`/`inspectFirstLineMetaFromFdAsync`（绝不整文件读盘）、直接基于 `Journal` 解析分叉切点的 `resolveForkCutFromJournal` 与非阻塞异步分叉引擎（`prepareForkPayloadAsync` / `writeForkedSessionFilesAsync`，按引用精准硬链接/复制附件，零 `skills.json` 复制，缺失报 `503 artifact-unavailable`；传入 `options.metadata` 时仅覆盖新会话 `session:meta.metadata` 而不覆写 `conversation:<root>.metadata`）。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [layout.ts](layout.ts) | 定义与校验 `StorageOptions`，提供 `'per-session-dir'`（默认）与 `'flat'` 布局的 `SessionPaths` 计算、布局错配探测与同步/异步会话枚举（零 `.skill-blobs`/`skills.json` 保留） |
| [lock.ts](lock.ts) | 实现 `VolumeLock` 与 `cleanupLockArtifacts`：基于 `node:sqlite` `BEGIN EXCLUSIVE` 事务、POSIX 探测 fd 复核与进程内规范路径集实现卷级或会话级排他锁 |
| [journalCodec.ts](journalCodec.ts) | 定义 `MAX_RECORD_BYTES`、`JournalRow` 与延迟记录容器（并重导出 [records/change.ts](../records/change.ts) 的 `Change`），提供单行校验/解码、流式行迭代器、`readRegionFromFd`、异步尾换行定位 `findLastNewlineOffsetAsync`、引用收集与隔离深拷贝辅助函数 |
| [secondaryIndex.ts](secondaryIndex.ts) | 实现跨暖/冷/实时/`rewind` 统一维护的 `SecondaryMetaIndex`（每对话数值消息索引、调用/尝试/请求/生命周期、O(1) `attemptByKey`、首提交批 `firstCallChangeIndex` 及 `allPhysicalAttempts`/`allPhysicalRequests`/`allPhysicalConversationRefs`）与按分支 `seqs` 懒物化的 `LazyBranchView` |
| [journal.ts](journal.ts) | 实现 `Journal`：管理单会话 `.jsonl` 文件的同步/非阻塞异步打开（`openAsync`/`openFromPinnedFdAsync`）、预水合 `resultBodyArtifactRef` 捕获、O(working_set) 暖前缀懒物化与钉死复用 `readFd`/`snapshotLimitOffset`、浅 `readRequestResult`/`readRequestAnnouncedToolPool`、`branchView`、`computeSummary`、`getReadStats`、尾修、单行 1 MiB 校验、`fsyncSync` 追加与派生索引发布 |
| [response.ts](response.ts) | 实现适配 `request:*`、`attempt:*`、`conv:<cid>:msg:<seq>` 与 `conv:<cid>:turn:<turnId>` 的响应正文去重编码、零全表拷贝叠层 `withOverlay`、外部 `.json` 正文附件落盘、冷重放还原校验及浅结果水合（`decodeShallowRequestResult`、`hydrate*Shallow`） |
| [journalIndex.ts](journalIndex.ts) | 实现派生读索引 v4（`INDEX_VERSION = 4`、`VALIDATION_FAMILY = 'journal-dense-v4'`）目录与 `manifest.json`（含 `summary`）的生成、有序 `ids` 与 `RowMeta`（含 `preparedArtifactRef`/`resultBodyArtifactRef`）序列化校验、保留最近 2 代索引文件的 `cleanupGenerations`、Windows 安全 `checkStatSignals`、异步 `classifySourceAsync` 与失配全量回退 |
| [fork.ts](fork.ts) | 实现有界首行预检 `verifyFirstLineSessionMeta`/`Async`/`FromFdAsync`、`inspectFirstLineMetaFromFdAsync`、`resolveForkCutFromJournal`、`collectRequiredArtifacts`、`prepareForkPayload`/`Async`（`options.metadata` 仅覆盖 `session:meta.metadata`）与 `writeForkedSessionFiles`/`Async`（零 `skills.json` 复制），支撑冷打开门禁、只读摘要扫描与跨会话 `forkSession` |
