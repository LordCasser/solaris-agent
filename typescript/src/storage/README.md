# `storage/` — 物理存储、响应去重与数据卷独占锁

`storage/` 负责管理磁盘数据卷的物理读写边界：提供基于 `node:sqlite` 的跨进程独占数据卷锁（`VolumeLock`）、按批次原子追加并 `fsync` 的 JSONL 日志引擎（`Journal`）、模型大响应正文去重编解码（`newresponse`）以及可随时重建的派生读索引发布（`journalIndex`）。

## 架构位置与职责边界

本模块位于最底层持久化边界，只对 [server/](../server/README.md) 和 [session/](../session/README.md) 提供存储服务：

- **提交原子性与故障熔断**：每次 `append` 将一个完整提交批次编码为单行 UTF-8 JSON（上限 1 MiB），经 `write` + `fs.fsyncSync` 确认落盘后才更新内存 `records` 镜像、递增 `seq` 并更新内存读索引。一旦写入或 `fsync` 失败，立即将该 `Journal` 标为 `faulted`，此后拒绝任何后续写入（返回 `503 storage-failed`），防止在未知磁盘状态上继续叠加数据。
- **冷重放与尾修边界**：冷打开日志时逐行校验 `version`、连续递增的 `seq` 与记录结构。中间行出现 JSON 损坏或结构异常直接报 `503 corrupt-session` 且不修改文件；仅当写入者打开且末尾存在无换行符的残缺尾字节时，按完整批次判据补齐换行或执行 `ftruncate` + `fsync` 截断尾修。

## 核心能力

1. **OS 级自动回收的数据卷独占锁（`lock.ts`）**：
   - 在数据卷根目录下打开 `.solaris-agent.lock` SQLite 数据库（使用 Node.js >= 24 内置的 `node:sqlite`）并开启 `BEGIN EXCLUSIVE` 独占事务，同时在进程内维护规范化路径集合防止同进程重复打开。
   - 其它进程或同进程重复获取锁时立即抛出 `409 volume-already-open`（`details: {constraint: "storage-owner"}`）；当持有进程正常 `close()` 或遭 `SIGKILL` 强杀退出时，操作系统内核自动关闭文件描述符并回滚释放 SQLite 锁，无需人工清理残留锁文件。
2. **模型响应正文物理去重（`newresponse.ts`）**：
   - 为避免同一模型响应在 `request.result`、`attempt`、`assistant` 消息、主 `Turn` 终态、冻结请求历史以及 `workflow` 直接请求缓存中被重复序列化多次而撑爆单行 1 MiB 上限，编码器将响应的权威 `blocks` 集中保存在 `request.result`（当紧凑 UTF-8 JSON `{blocks}` 超过 8,192 字节时，先写入并 `fsync` 到 `<stem>.artifacts/<sha256>.json`，日志中仅存 `{artifactRef, bytes}`）。
   - 同批次及后续关联的 `attempt`、`assistant` 消息、主 `Turn` 与 `workflow.requests` 缓存条目在磁盘上通过 `responseRef` 引用该权威请求并省略重复正文；冷重放时按四阶段顺序精确还原完整逻辑对象并校验引用与 SHA-256 摘要。
3. **内存一次解析读索引与磁盘派生发布（`journal.ts`、`journalIndex.ts`）**：
   - **内存读索引**：已提交批次不可变，`Journal` 在内存维护按 `seq` 排列的批次数组与 `id → [(commitSeq, value)]` 版本索引，使 `snapshot({seqs, untilSeq})` 与 `versions(id)` 无需反复执行 `JSON.parse`。
   - **磁盘派生发布（`<stem>.index/`）**：当未发布追加满 1 MiB 或 128 批（或在 `rewind` 提交时），按 `canonical → index → manifest` 顺序原子写出生成文件与清单。`loop` 与 `generation` 在冷打开时若校验 manifest 与主日志完全吻合，直接按需物化已发布前缀并仅重放未发布尾部；任何失配均整体回退到从头全量重放。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [lock.ts](lock.ts) | 实现 `VolumeLock`：基于 `node:sqlite` `BEGIN EXCLUSIVE` 事务与进程内路径集实现单写者数据卷独占锁 |
| [journal.ts](journal.ts) | 实现 `Journal`：管理单会话 `.jsonl` 文件的冷重放、尾修、单行 1 MiB 校验、`fsyncSync` 追加、内存版本索引、`snapshot`/`versions` 查询及按需派生发布触发 |
| [newresponse.ts](newresponse.ts) | 实现模型响应权威 `blocks` 的内联/`.artifacts/<sha256>.json` 附件落盘、派生记录 `responseRef` 物理去重编码与冷重放四阶段还原校验 |
| [journalIndex.ts](journalIndex.ts) | 实现 `<stem>.index/` 派生读索引与 `manifest.json` 的生成、SHA-256 校验、按需前缀物化以及失配自动回退全量重放 |
