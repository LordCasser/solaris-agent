# `storage/` — 声明式存储布局、物理日志、响应去重与双粒度排他锁

`storage/` 管理磁盘数据卷的物理读写边界：提供声明式存储布局与配置校验（`layout`）、基于 `std::fs::File::try_lock` 与进程内规范路径表/POSIX `(dev, ino)` 防脑裂校验的卷/会话双粒度排他锁（`VolumeLock`）、按批次原子追加并 `sync_all` 且支持严格零副作用只读快照的 JSONL 日志引擎（`Journal`）、模型大响应正文去重编解码（`response`）以及绑定显式 `sessionId` 的可重建派生读索引（`journal_index`）。

## 架构位置与职责边界

本目录的父模块声明位于 [../storage.rs](../storage.rs)。本模块处于最底层持久化边界，只对 [server/](../server/README.md) 和 [session/](../session/README.md) 提供存储服务（`layout.rs` 中的配置类型 `StorageOptions`/`StorageLockScope`/`StorageLayout` 及默认常量经 `server.rs` 与 `lib.rs` 公开导出，物理句柄 `Journal` 与 `VolumeLock` 保持 crate 私有）：

- **提交原子性与故障熔断**：每次 `append` 将一个完整提交批次序列化为单行 UTF-8 JSON（上限 1 MiB），经 `write_all` + `sync_all` 确认落盘后才递增 `seq` 并更新内存 `records`/`order` 与版本槽。一旦写入或同步失败，立即将该 `Journal` 标为 `faulted`，此后拒绝任何后续写入（返回 `503 storage-failed`）。
- **冷重放、尾修与严格只读快照边界**：可写打开日志时逐行校验 `version`、连续递增的 `seq` 与记录结构（完整区内坏行返回 `503 corrupt-session` 且不改文件；末尾无换行字节按完整批次判据补写 `\n` 或截断）。`JournalOpenOptions { read_only: true, initial_data: Some(...) }` 模式绝不创建目录、绝不打开写句柄、绝不修尾或写索引，仅从单次预读字节安全重放至最后一个 `\n`，支撑跨进程活跃源会话的历史安全点 `fork_session`。

## 核心能力

1. **声明式存储布局与严格同步校验（`layout.rs`）**：
   - `StorageOptions` 默认使用中性锁名 `.lock`、`StorageLockScope::Volume`、`StorageLayout::PerSessionDir`（`<sessionsRoot>/<sid>/{<journalFile>, artifacts/, index/, <lockFile>?}`，工具证据、多模态图片与大响应正文统一内容寻址落于 `artifacts/`）、`sessions_dir = "sessions"`（支持 `""` 与嵌套相对路径）及 `journal_file = "journal.jsonl"`；保留 `StorageLayout::Flat` 兼容扁平布局。
   - `validate_storage_options` 与单一事实来源 `is_valid_session_id` 在创建目录或加锁前执行完整校验（UTF-8 字节上限、大小写不敏感保留名/后缀/sidecar 冲突、Windows 非法字符与保留设备名统一返回 `reason: "reserved-device-name"`、空 `sessions_dir` 下防 `is_valid_session_id` 碰撞、`Flat` 拒绝非默认 `journal_file`、严格小写 `.jsonl` 后缀），违规一律返回 `400 invalid-server-config`；`detect_storage_layout_mismatch` 提供零写入启动期布局错配探测，供 `create_agent_server` 拦截 `PerSessionDir` 与 `Flat` 混用。
2. **OS 级自动回收的双粒度排他锁（`lock.rs`）**：
   - `VolumeLock::acquire` / `VolumeLock::acquire_with` 使用标准库 `File::try_lock`（Unix 恒带 `O_CLOEXEC`）搭配进程全局规范路径集合 `OWNERS`（`canonical_dir\0lock_file`）及 POSIX 加锁后 `(dev, ino)` 一致性校验（发现并发重命名/删锁导致的过期 inode 时立即丢弃句柄并有界重试，绝不误删活锁文件；`create_dir == true` 下遇到并发删目录导致的 `NotFound` 自动重建目录并重试）。
   - `session_id == None` 冲突返回 `409 volume-already-open`；`session_id == Some(sid)` 冲突返回 `409 session-already-open`（附 `sessionId`）；`create_dir == false` 确保既有会话路径消失时直接返回 `404 session-not-found` 而不复活空目录；`close()` / `Drop` / 进程 `SIGKILL` 均自动释放。
3. **模型响应正文物理去重（`response.rs`）**：
   - 将模型响应权威有序 `blocks` 集中保存在 `request:<ref>.result`（紧凑 UTF-8 `{blocks}` 超过 8,192 字节时，先写入并 `sync_all` 到显式 `response_artifacts_dir/<sha256>.json`，默认回退 `<stem>.artifacts/`）。
   - 关联的 succeeded `attempt`、`assistant` 消息、主 `Turn` 完成记录与冻结请求历史通过 `responseRef` 引用权威请求并省略重复正文；冷重放按四阶段还原并校验 SHA-256。
4. **内存版本槽、派生读索引与显式会话身份（`journal.rs`、`journal_index.rs`）**：
   - **内存版本槽**：`Journal` 在内存中维护不可变批次数组与按记录 ID 指向 `(seq, 批下标, 批内下标)` 的版本槽。
   - **显式身份派生索引**：`journal_index` 优先采用显式 `index_dir` 与 `session_id` 写入和校验 `manifest.json`（避免 `PerSessionDir` 下所有会话身份撞名为 `"journal"`），校验失配时整体回退全量顺序重放。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../storage.rs](../storage.rs) | 父模块声明，导出 `StorageOptions`/`StorageLockScope`/`StorageLayout`、`Journal`/`JournalOpenOptions`、`VolumeLock` 及内部布局/索引清理辅助 |
| [layout.rs](layout.rs) | 实现声明式 `StorageOptions`/`StorageLockScope`/`StorageLayout`、`SessionPaths`（含每会话 `skills_path`：`PerSessionDir` 下 `skills.json`，`Flat` 下 `<sid>.skills.json`）、`is_valid_session_id` 单一校验、严格同步配置校验（含 `reserved-device-name` 与 UTF-8 字节上限）、零写入启动期错配探测 `detect_storage_layout_mismatch`、路径解析与容忍并发 `NotFound` 的会话枚举 |
| [lock.rs](lock.rs) | 实现 `VolumeLock`：基于 `std::fs::File::try_lock`、进程内规范路径集合 `OWNERS`、POSIX `(dev, ino)` 防脑裂校验与 `create_dir` 并发 `NotFound` 重试的卷/会话双粒度排他锁 |
| [journal.rs](journal.rs) | 实现 `Journal` 与 `JournalOpenOptions`：管理 `.jsonl` 冷重放、严格只读快照模式、尾修、单行 1 MiB 校验、`write_all` + `sync_all` 追加、内存版本槽、全分支引用扫描 `for_each_batch_change`、物理 `(commit_seq, change_idx)` 提交序查询 `first_matching_commit_order` 与派生发布 |
| [journal_index.rs](journal_index.rs) | 实现显式目录与显式 `sessionId` 的派生读索引与 `manifest.json` 生成、分类校验、状态摘要核对与原子发布/删除 |
| [response.rs](response.rs) | 实现模型响应权威 `blocks` 的内联/显式 `artifacts` 目录落盘、`responseRef` 物理去重编码与冷重放四阶段还原校验 |
| [response_message_tests.rs](response_message_tests.rs)、[response_payload_tests.rs](response_payload_tests.rs)、[response_terminal_tests.rs](response_terminal_tests.rs)、[response_cache_tests.rs](response_cache_tests.rs) | 挂接在 `response.rs` 下的模块内单元测试：验证助手消息、冻结请求历史、主 `Turn` 终态与直接请求引用缓存的去重编解码与损坏检测 |
