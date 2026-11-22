# `storage/` — 物理存储、响应去重与数据卷独占锁

`storage/` 管理磁盘数据卷的物理读写边界：提供跨进程独占数据卷锁（`VolumeLock`，POSIX `fcntl.flock` / Windows `msvcrt.locking`）、按批次原子追加并 `os.fsync` 的 JSONL 日志引擎（`Journal`）、模型大响应正文去重编解码（`response`）以及可随时重建的派生读索引与按需水合机制（`journal_index`）。

## 架构位置与职责边界

本模块处于最底层持久化边界，只对 [server/](../server/README.md) 和 [session/](../session/README.md) 提供存储服务：

- **提交原子性与故障熔断**：每次 `append` 将一个完整提交批次编码为单行 UTF-8 JSON（上限 1 MiB），经 `write` + `flush` + `os.fsync` 确认落盘后才递增 `seq` 并更新内存 `records` 镜像与版本索引。一旦写入或同步抛出 `OSError`，立即将该 `Journal` 标为 `faulted`，此后拒绝任何后续写入（抛出 `503 storage-failed`）。
- **冷重放与尾修边界**：冷打开日志时逐行校验 `version`、连续递增的 `seq` 与记录结构。中间行出现 JSON 损坏或结构异常直接抛出 `503 corrupt-session` 且不修改文件；仅当末尾存在无换行符的尾字节时，先按完整批次判据检查（若本身已是完整合法的下一批次则补写 `\n` 保留，否则执行截断尾修）。

## 核心能力

1. **OS 级自动回收的数据卷独占锁（`lock.py`）**：
   - `VolumeLock` 以 `a+b` 打开 `<data_dir>/.solaris-agent.lock`（不预写内容）。平台模块在加锁时导入：POSIX 为 `fcntl.flock(fd, LOCK_EX | LOCK_NB)`；Windows 先 `seek(0)` 再 `msvcrt.locking(fd, LK_NBLCK, 1)`（CRT 允许锁越过 EOF）。只有非阻塞加锁调用本身的争用映射为 `409 volume-already-open`（`details: {"constraint": "storage-owner"}`）：Windows 为 `errno.EACCES`，POSIX 为 `EACCES`/`EAGAIN`。打不开文件、`seek` 失败、原生锁模块缺失（`ImportError`）或其他 I/O 错误为 `503 storage-failed`，且已打开的句柄会关闭。
   - 持有同一文件句柄。显式 `close()` 在 Windows 上先从 offset 0 `LK_UNLCK`（失败同样是 `503 storage-failed`）再在 `finally` 中关闭句柄；POSIX 关闭描述符即释放 `flock`。进程退出（含强杀）后由操作系统释放锁，锁文件保留。接纳与所有权仍由 `AgentServer` 既有路径负责。
2. **模型响应正文物理去重（`response.py`）**：
   - 将模型响应的权威有序 `blocks` 集中保存在 `request:<ref>.result`（当紧凑 UTF-8 JSON `{blocks}` 超过 8,192 字节时，先写入并 `fsync` 到 `<stem>.artifacts/<sha256>.json`，日志中仅存 `{artifactRef, bytes}`）。
   - 关联的 succeeded `attempt`、`assistant` 消息、主 `Turn` 完成记录、冻结请求历史以及 `workflow.requests` 直接请求缓存在磁盘上通过 `responseRef` 引用该权威请求并省略重复正文；冷重放时按四阶段顺序精确还原完整逻辑对象并校验 SHA-256 摘要。
3. **内存已解析版本索引、派生读索引与按需水合（`journal.py`、`journal_index.py`）**：
   - **内存版本索引**：`Journal` 在内存中维护按记录 ID 排列的 `(commit_seq, value)` 已解析版本列表，使 `snapshot(seqs=..., until_seq=...)` 与 `versions(id, until_seq=...)` 无需重复执行 `json.loads`。
   - **派生读索引与 Hydrate（`<stem>.index/`）**：当未发布追加达到阈值（1 MiB 或 128 批）或执行 `rewind` 时，原子发布内容寻址生成文件与 `manifest.json`。`loop` 与 `generation` 在冷打开校验 manifest 通过后启用按需水合（hydrate），按记录从经摘要核对的日志偏移按需物化，跳过已闭合历史大响应附件的密集扫描；任何校验失配均整体回退到全量顺序重放（dense replay）。索引文件以二进制方式读写（Windows 带 `O_BINARY`；无 `pread` 时在本次读取独有的 FD 上 seek/read，短读拼齐，`OSError` 视为读不到）。生成文件仍独占创建并用 `os.write` 刷盘，manifest 同目录替换；POSIX 在替换后 fsync 目录，Windows 没有目录 fsync，只省略这一步。该索引可丢弃重建，主 Journal 的 fsync 不变。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [`__init__.py`](__init__.py) | 子包入口，重导出 `Journal` 与 `VolumeLock` |
| [lock.py](lock.py) | 实现 `VolumeLock`：按 `os.name` 选择 POSIX `fcntl.flock` 或 Windows `msvcrt.locking` 的单写者数据卷独占锁 |
| [journal.py](journal.py) | 实现 `Journal`：管理 `.jsonl` 文件的冷重放、尾修、单行 1 MiB 校验、`os.fsync` 追加、内存版本索引、`snapshot`/`versions`/`first_commit_seq` 及派生发布/按需水合 |
| [journal_index.py](journal_index.py) | 实现 `<stem>.index/` 派生读索引与 `manifest.json` 的生成、分类校验、状态摘要核对与原子发布/清理；二进制区间读与 Windows 下省略目录 fsync |
| [response.py](response.py) | 实现模型响应权威 `blocks` 的内联/`.artifacts/<sha256>.json` 落盘、`responseRef` 物理去重编码与冷重放四阶段还原校验 |
