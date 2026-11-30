# `storage/` — 物理存储、响应去重与数据卷独占锁

`storage/` 负责管理磁盘数据卷的物理读写边界：提供基于 `node:sqlite` 的跨进程独占数据卷锁（`VolumeLock`）、按批次原子追加并 `fsync` 的 JSONL 日志引擎（`Journal`）、适配正交键空间的模型响应正文去重编解码（`newresponse`）以及可随时重建的派生读索引发布（`journalIndex`）。

## 架构位置与职责边界

本模块位于最底层持久化边界，只对 [server/](../server/README.md) 和 [session/](../session/README.md) 提供存储服务：

- **提交原子性与故障熔断**：每次 `append` 将一个完整提交批次编码为单行 UTF-8 JSON（上限 1 MiB），经 `write` + `fs.fsyncSync` 确认落盘后才更新内存 `records` 镜像、递增 `seq` 并更新内存读索引。一旦写入或 `fsync` 失败，立即将 `Journal` 标为 `faulted` 并拒绝后续写入（返回 `503 storage-failed`）。
- **冷重放与尾修边界**：冷打开时逐行校验 `version`、连续递增 `seq` 与记录结构；中间行损坏直接抛 `503 corrupt-session` 且不改写文件；仅对写入者打开时末尾无换行符的残缺尾字节执行补换行或 `ftruncate + fsync` 截断修复。

## 核心能力

1. **声明式存储布局与路径解析（`layout.ts`）**：按 UTF-8 字节上限统一校验与规范化 `StorageOptions`（`lockScope`、`lockFile`、`layout`、`sessionsDir`、`journalFile`），默认采用高度内聚的 `'per-session-dir'` 布局（`<sessionsRoot>/<sid>/{journal.jsonl, artifacts/, index/, skills.json?, <lockFile>?}`）并保留 `'flat'` 兼容布局；提供启动期零写入布局错配探测 `detectStorageLayoutMismatch`（防旧版扁平卷与新版目录布局混开），并通过显式 `SessionPaths` 向 `Journal`、`newresponse`、`journalIndex` 与 `skillCatalog` 提供路径和会话身份。
2. **OS 级自动回收的数据卷与会话独占锁（`lock.ts`）**：使用 Node.js >= 24 内置 `node:sqlite` 开启中性默认锁文件 `.lock`（或宿主自定义单级文件名）的 `BEGIN EXCLUSIVE` 事务并配合模块级规范路径集合防同进程重入；POSIX 下通过伴随生命周期的探测 fd 在加锁后核对 `(dev, ino)` 并在失配时重试（最多 8 次）防并发删除/重建引发过期 inode 双写（探测 fd 严格在 `database.close()` 后关闭；锁文件属 SDK 内部，宿主代码勿直接打开/关闭）；支持卷级（`409 volume-already-open`）与会话级（`409 session-already-open`）两种作用域，进程退出或 `SIGKILL` 后内核自动释放锁。
3. **正交键响应正文物理去重（`newresponse.ts`）**：将权威 `blocks` 保存在 `request:<ref>.result`（紧凑 UTF-8 超过 8,192 字节时先行 `fsync` 落盘至会话 `artifacts/<sha256>.json` 或扁平模式 `<stem>.artifacts/<sha256>.json` 并以 `{artifactRef, bytes}` 引用），同批或后续的 `attempt:<ref>:<n>`、`conv:<cid>:msg:<seq>` 与 `conv:<cid>:turn:<turnId>` 通过 `responseRef` 引用权威请求并省略重复正文；冷重放时按阶段校验摘要并精确还原。
4. **内存版本索引、严格只读快照与派生发布索引（`journal.ts`、`journalIndex.ts`）**：在内存维护不可变批次数组与 `id → [(commitSeq, value)]` 版本链；支持零副作用 `readOnly` 快照加载（不打开写句柄、不修尾、不写索引，供 `session` 锁模式下的跨进程安全点 `forkSession` 复用）；达到阈值或 `rewind` 时按 `canonical → index → manifest` 原子发布派生索引（显式绑定 `sessionId` 身份），冷开校验失配时自动无感回退全量重放。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [layout.ts](layout.ts) | 定义与校验 `StorageOptions`（`lockScope`、`lockFile`、`layout`、`sessionsDir`、`journalFile`），提供 `'per-session-dir'`（默认）与 `'flat'` 两种布局的 `SessionPaths` 计算与会话目录枚举 |
| [lock.ts](lock.ts) | 实现 `VolumeLock` 与 `cleanupLockArtifacts`：基于 `node:sqlite` `BEGIN EXCLUSIVE` 事务与进程内规范化路径集实现卷级或会话级单写者排他锁（默认中性名 `.lock`） |
| [journal.ts](journal.ts) | 实现 `Journal`：管理单会话 `.jsonl` 文件的冷重放、尾修、严格只读快照（`readOnly`）、单行 1 MiB 校验、`fsyncSync` 追加、内存版本索引、`snapshot`/`versions` 查询及派生发布触发 |
| [newresponse.ts](newresponse.ts) | 实现适配 `request:*`、`attempt:*`、`conv:<cid>:msg:<seq>` 与 `conv:<cid>:turn:<turnId>` 的响应正文去重编码、外部 `.json` 正文附件落盘（支持显式 `responseArtifactsDir`）与冷重放还原校验 |
| [journalIndex.ts](journalIndex.ts) | 实现派生读索引目录与 `manifest.json` 的生成（支持显式 `indexDir` 与 `sessionId` 绑定，含会话/对话/交互摘要折叠）、SHA-256 校验、按需物化与失配回退 |
