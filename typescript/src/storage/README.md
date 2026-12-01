# `storage/` — 物理存储、响应去重、会话分叉与排他锁（L2）

`storage/` 负责管理磁盘数据卷的物理读写边界：提供声明式存储布局与路径解析（`layout`）、基于 `node:sqlite` 的跨进程卷/会话独占锁（`lock`）、按批次原子追加并 `fsync` 的 JSONL 日志引擎（`journal` 与 `journalCodec`）、适配正交键空间的模型响应正文去重编解码（`response`）、可随时重建的派生读索引发布（`journalIndex`）以及跨会话安全点分叉引擎（`fork`）。

## 架构位置与职责边界

本模块位于 **L2**：向下仅依赖 L0（[errors/](../errors/README.md)、[util/](../util/README.md)）与 L1（[records/](../records/README.md)），为 [session/](../session/README.md) 与 [server/](../server/README.md) 提供物理持久层服务。

- **提交原子性与故障熔断**：每次 `append` 将一个完整提交批次编码为单行 UTF-8 JSON（上限 1 MiB），经 `write` + `fs.fsyncSync` 确认落盘后才更新内存 `records` 镜像、递增 `seq` 并更新内存读索引。一旦写入或 `fsync` 失败，立即将 `Journal` 标为 `faulted` 并拒绝后续写入（返回 `503 storage-failed`）。
- **冷重放与尾修边界**：冷打开时逐行校验 `version`、连续递增 `seq` 与记录结构；中间行损坏直接抛 `503 corrupt-session` 且不改写文件；仅对写入者打开时末尾无换行符的残缺尾字节执行补换行或 `ftruncate + fsync` 截断修复。

## 核心能力

1. **声明式存储布局与路径解析（`layout.ts`）**：校验与规范化 `StorageOptions`（`lockScope`、`lockFile`、`layout`、`sessionsDir`、`journalFile`），禁止 `sessionsDir` 首段及双锁粒度下的 `lockFile`（含 `-journal`/`-wal`/`-shm` sidecar）与数据卷级 `.skill-blobs` 冲突；提供 `skillBlobsDirOf(dataDir)`、启动期零写入布局错配探测 `detectStorageLayoutMismatch` 与显式 `SessionPaths`。
2. **OS 级自动回收的数据卷与会话独占锁（`lock.ts`）**：使用 Node.js >= 24 内置 `node:sqlite` 开启中性默认锁文件 `.lock` 的 `BEGIN EXCLUSIVE` 事务并配合进程内规范路径集与 POSIX `(dev, ino)` 探测 fd 复核重试机制防并发删除/重建双写；支持 `'volume'` 与 `'session'` 两种粒度，进程退出或 `SIGKILL` 后内核自动释放锁。
3. **正交键响应正文物理去重（`response.ts`）**：将权威 `blocks` 保存在 `request:<ref>.result`（紧凑 UTF-8 超过 8,192 字节时先行 `fsync` 落盘至会话附件目录并以 `{artifactRef, bytes}` 引用），同批或后续的 `attempt`、`msg` 与 `turn` 通过 `responseRef` 引用权威请求并省略重复正文；冷重放时按阶段校验摘要并精确还原。
4. **日志引擎、编解码与派生读索引（`journal.ts`、`journalCodec.ts`、`journalIndex.ts`）**：在内存维护不可变批次数组与版本链，支持严格只读快照（`readOnly`），并将行解码、范围切分与结构校验分离至 `journalCodec.ts`；达阈值或 `rewind` 时按 `canonical → index → manifest` 原子发布派生索引，失配时无感回退全量重放。
5. **原生跨会话安全点分叉与零触盘首行门禁（`fork.ts`）**：实现零副作用首行元信息/Schema v6 预检（`verifyFirstLineSessionMeta`）、按目标安全点裁剪并重写单分支 JSONL 载荷（`prepareForkPayload`）以及按存储槽位精准硬链接/复制被引用的不可变附件（含 `continuation.digest + ".json"`，缺失报 `503 artifact-unavailable`）与轻量 `skills.json` 复制（`writeForkedSessionFiles`）。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [layout.ts](layout.ts) | 定义与校验 `StorageOptions`（含 `.skill-blobs` 与 sidecar 冲突防线），提供 `SKILL_BLOBS_DIR`/`skillBlobsDirOf`、`'per-session-dir'`（默认）与 `'flat'` 布局的 `SessionPaths` 计算、布局错配探测与会话枚举 |
| [lock.ts](lock.ts) | 实现 `VolumeLock` 与 `cleanupLockArtifacts`：基于 `node:sqlite` `BEGIN EXCLUSIVE` 事务、POSIX 探测 fd 复核与进程内规范路径集实现卷级或会话级排他锁 |
| [journalCodec.ts](journalCodec.ts) | 定义 `MAX_RECORD_BYTES`、`JournalRow` 与延迟记录容器（并重导出 [records/change.ts](../records/change.ts) 的 `Change`），提供单行校验/解码、区域扫描、引用收集与隔离深拷贝辅助函数 |
| [journal.ts](journal.ts) | 实现 `Journal`：管理单会话 `.jsonl` 文件的冷重放、尾修、严格只读快照、单行 1 MiB 校验、`fsyncSync` 追加、内存版本索引、`snapshot`/`versions` 查询及派生发布触发 |
| [response.ts](response.ts) | 实现适配 `request:*`、`attempt:*`、`conv:<cid>:msg:<seq>` 与 `conv:<cid>:turn:<turnId>` 的响应正文去重编码、外部 `.json` 正文附件落盘与冷重放还原校验 |
| [journalIndex.ts](journalIndex.ts) | 实现派生读索引目录与 `manifest.json` 的生成（支持显式 `indexDir` 与 `sessionId` 绑定）、SHA-256 校验、按需物化与失配回退 |
| [fork.ts](fork.ts) | 实现 `verifyFirstLineSessionMeta`、`persistedSessionIdOf`、`collectRequiredArtifacts`、`prepareForkPayload` 与 `writeForkedSessionFiles`，支撑冷打开前置门禁与跨会话 `forkSession` |
