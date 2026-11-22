# `storage/` — 物理存储、响应去重与数据卷独占锁

`storage/` 管理磁盘数据卷的物理读写边界：提供基于 `std::fs::File::try_lock` 的跨进程独占数据卷锁（`VolumeLock`）、按批次原子追加并 `sync_all` 的 JSONL 日志引擎（`Journal`）、模型大响应正文去重编解码（`response`）以及可随时重建的派生读索引与按需水合机制（`journal_index`）。

## 架构位置与职责边界

本目录的父模块声明位于 [../storage.rs](../storage.rs)。本模块处于最底层持久化边界，只对 [server/](../server/README.md) 和 [session/](../session/README.md) 提供存储服务：

- **提交原子性与故障熔断**：每次 `append` 将一个完整提交批次序列化为单行 UTF-8 JSON（上限 1 MiB），经 `write_all` + `sync_all` 确认落盘后才递增 `seq` 并更新内存 `records`/`order` 与版本槽。一旦写入或同步失败，立即将该 `Journal` 标为 `faulted`，此后拒绝任何后续写入（返回 `503 storage-failed`）。
- **冷重放与尾修边界**：冷打开日志时逐行校验 `version`、连续递增的 `seq` 与记录结构。中间行出现 JSON 损坏或结构异常直接返回 `503 corrupt-session` 且不修改文件；仅当末尾存在无换行符的尾字节时，先按完整批次判据检查（若本身已是完整合法的下一批次则补写 `\n` 保留，否则执行截断尾修）。

## 核心能力

1. **OS 级自动回收的数据卷独占锁（`lock.rs`）**：
   - `VolumeLock::acquire` 使用标准库 `File::try_lock` 独占锁定 `<data_dir>/.solaris-agent.lock`。若锁已被其他进程或同一进程重复持有，立即返回 `409 volume-already-open`（`details: {"constraint": "storage-owner"}`）。
   - 当服务显式 `close`、被 `drop` 或进程异常退出（含 `SIGKILL`）时，操作系统内核自动释放文件描述符锁，不残留死锁。
2. **模型响应正文物理去重（`response.rs`）**：
   - 将模型响应的权威有序 `blocks` 集中保存在 `request:<ref>.result`（当紧凑 UTF-8 JSON `{blocks}` 超过 8,192 字节时，先写入并 `sync_all` 到 `<stem>.artifacts/<sha256>.json`，日志中仅保存 `{artifactRef, bytes}`）。
   - 关联的 succeeded `attempt`、`assistant` 消息、主 `Turn` 完成记录、冻结请求历史以及 `workflow.requests` 直接请求缓存在磁盘上通过 `responseRef` 引用该权威请求并省略重复正文；冷重放时按四阶段顺序精确还原完整逻辑值并校验 SHA-256 摘要。
3. **内存版本槽、派生读索引与按需水合（`journal.rs`、`journal_index.rs`）**：
   - **内存版本槽**：`Journal` 在内存中维护不可变批次数组与按记录 ID 指向 `(seq, 批下标, 批内下标)` 的版本槽，使 `snapshot(seqs, until_seq)` 与 `versions(id, until_seq)` 无需二次解析 JSON 字符串。
   - **派生读索引与 Hydrate（`<stem>.index/`）**：当未发布追加达到阈值（1 MiB 或 128 批）或执行 `rewind` 时，原子发布生成文件与 `manifest.json`。`loop` 与 `generation` 在冷打开校验 manifest 通过后启用按需水合（hydrate），仅按 ID 解码当前活跃记录而不全量扫描已闭合的历史响应附件；`interactive`/`workflow` 或任何校验失配则整体回退到全量顺序重放（dense replay）。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../storage.rs](../storage.rs) | 父模块声明，导出 `Journal` 与 `VolumeLock` |
| [lock.rs](lock.rs) | 实现 `VolumeLock`：基于 `std::fs::File::try_lock` 与进程内路径表实现单写者数据卷独占锁 |
| [journal.rs](journal.rs) | 实现 `Journal`：管理 `.jsonl` 文件的冷重放、尾修、单行 1 MiB 校验、`write_all` + `sync_all` 追加、内存版本槽、`snapshot`/`versions`/`materialize` 及派生发布触发 |
| [journal_index.rs](journal_index.rs) | 实现 `<stem>.index/` 派生读索引与 `manifest.json` 的生成、分类校验、状态摘要核对与原子发布/删除 |
| [response.rs](response.rs) | 实现模型响应权威 `blocks` 的内联/`.artifacts/<sha256>.json` 落盘、`responseRef` 物理去重编码与冷重放四阶段还原校验 |
| [response_message_tests.rs](response_message_tests.rs)、[response_payload_tests.rs](response_payload_tests.rs)、[response_terminal_tests.rs](response_terminal_tests.rs)、[response_cache_tests.rs](response_cache_tests.rs) | 挂接在 `response.rs` 下的模块内单元测试：分别验证助手消息、冻结请求历史、主 `Turn` 终态与 `workflow` 直接请求缓存的去重编解码与损坏检测 |
