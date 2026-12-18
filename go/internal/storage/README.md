# `internal/storage` — 声明式存储布局、双粒度排他锁、Schema v8 日志与原子分叉引擎（L2）

本包位于 Solaris Go SDK 6 层无环 DAG 的 **L2**，仅依赖标准库、`golang.org/x/sys`、`github.com/google/uuid`、L0（`internal/errors`、`internal/util`）与 L1（`internal/records`、`internal/definitions`），严禁向上依赖或导入同层 `internal/llm/*`、L3 `internal/surface`、L4 `internal/runtime/*` 与 L5。

## 职责边界

- **跨平台声明式布局与零写探测**：校验并解析 `StorageOptions`（默认 `lockScope = "volume"`、`lockFile = ".lock"`、`layout = "per-session-dir"`、`sessionsDir = "sessions"`、`journalFile = "journal.jsonl"`，支持 `flat` 与显式空 `sessionsDir`），在任何触盘操作前同步拦截长度超限、保留名、SQLite sidecar 冲突、Windows 非法字符与保留设备名（`400 invalid-server-config { reason: "reserved-device-name" }`）；支持零写布局错配探测（`409 storage-layout-mismatch`）与底层 `FileIdentity`（Unix `(dev, ino)` / 非 Unix 规范小写路径）。
- **双粒度跨平台排他锁**：`VolumeLock` 结合进程全局规范所有者表与 OS 非阻塞排他文件锁（Unix `unix.Flock` + `O_CLOEXEC` + 加锁后 `os.SameFile` 防过期 inode 脑裂 8 次有界重试；Windows `windows.LockFileEx`），支持 `volume`（`409 volume-already-open`）与 `session`（`409 session-already-open`），`createDir = false` 不复活空目录，POSIX 下绝不在释放锁后 `unlink` 活锁路径，提供持锁暂存重命名原子删除 `RemoveDirUnderLock`（降级逐项清理路径按 `os.SameFile` 与规范路径识别活锁，在符号链接父目录下亦绝不误删活锁）。
- **内容寻址附件与响应去重**：`WriteVerifiedArtifact` / `ReadVerifiedArtifact` 强制 `os.Lstat` 拒绝符号链接、校验常规文件与 `os.SameFile` 并先完整校验 SHA-256（损坏或缺失返 `503 artifact-unavailable`），写入采用 `.tmp + Write + Sync + Close + os.Rename`（Windows 安全）及 Unix `SyncDir`；`ValidateContentBlock` 严守 `reasoning` 字段白名单与 `"content" | "summary"` `reasoningFormat`（违规返 `503 corrupt-session`）；`ReadRequestResult` 仅读 1 行日志与至多 1 份外部 `resultBody` 附件，永不展开 `request.messages`。
- **Schema v8 日志、可重建 v10 侧车索引与无业务策略二级索引**：打开前零副作用预检 `schemaVersion == 8`（不符含 v7 返 `409 session-schema-unsupported { found, supported: 8 }`）；单行硬限 `1 MiB`（`413 record-too-large`），原子 `Write + Sync` 追加；`OpenPinnedReadOnly` 钉死单共享只读句柄于 `lastNL`，忽略未换行半尾行、零建目录/零修尾/零写索引并对 `GenerationMissing` 做 1 次有界重试；内存 `SecondaryMetaIndex` 维护 O(本轮委派) 零历史 `pread` 的 `ActiveDelegationsByTurn`、纯物理单调 `CalibrationSlot`（不含 `4096` 阈值或 `2.5` 夹紧，业务策略归 L4 `runtime/context`）与 `ActiveCompactionCommitSeq`；`ReadRecordAtSeq` 先校验原始行 SHA-256（中段篡改立返 `503 corrupt-session`），原始行完好而暖索引摘要漂移时自动 `fallbackToDense()` 全量重放并在可写 `Close()` 时自愈发布 `index/`（保留最新 2 代 `index/g/<sha256>.idx`）。
- **原子单分支分叉**：`ForkJournal` 经钉死只读快照重写目标分支（支持对活跃源历史安全点零副作用分叉），保留 `rebind` 绑定、`limitOverrides` 与活态 `maxSessionTokens`（含显式 `null` 清空与键删除对账），仅覆写 `session:meta.metadata`（绝不触碰 `conversation:main.metadata`），重映射 `request.owner.snapshotSeq`，严格验签并仅硬链/复制实际引用的 64-hex 附件（缺失 `continuation.digest + ".json"` 立返 `503 artifact-unavailable` 并清理残留）。

## 文件说明

| 文件 | 功能说明 |
| --- | --- |
| [layout.go](layout.go) | `StorageLockScope`/`StorageLayout`/`StorageOptions`/`ResolvedStorageLayout`/`SessionPaths`、`ValidateAndResolveStorage`、`DetectStorageLayoutMismatch`、`ListSessionEntries`、有界首行预检及持锁清理 `LockedCleanupSessionPaths`（始终释锁并向上传播日志/核心数据删除错误为 `503 storage-failed`） |
| [file_id_unix.go](file_id_unix.go) | Unix 平台基于 `syscall.Stat_t` `(Dev, Ino)` 的 `FileIdentity` 与 `ComputeFileIdentity` |
| [file_id_other.go](file_id_other.go) | 非 Unix 平台基于规范小写路径的 `FileIdentity` 与 `ComputeFileIdentity` |
| [sync_unix.go](sync_unix.go) | Unix 平台目录落盘原语 `SyncDir` |
| [sync_other.go](sync_other.go) | 非 Unix 平台空实现 `SyncDir` |
| [stat_bsd.go](stat_bsd.go) | macOS/BSD 平台纳秒级 `mtime`/`ctime` 提取辅助 |
| [stat_linux.go](stat_linux.go) | Linux 平台纳秒级 `mtime`/`ctime` 提取辅助 |
| [stat_other.go](stat_other.go) | 非 Unix 平台 `ModTime` 提取辅助（`ctime` 为 `nil`） |
| [open_unix.go](open_unix.go) | 非 Windows 平台共享只读句柄打开辅助 `OpenReadOnlyShared`（及包内委托） |
| [open_windows.go](open_windows.go) | Windows 平台 `FILE_SHARE_READ \| WRITE \| DELETE` 共享只读句柄打开辅助 `OpenReadOnlyShared`（及包内委托） |
| [lock.go](lock.go) | `VolumeLock`、`AcquireLock`（双粒度 + 进程全局规范所有者表 + 8 次过期 inode 重试［重试前显式解锁防 `fork..execve` `flock` 残留］ + `createDir=false` 返 404）、幂等 `Release`（关闭 fd 前显式调用平台 `unlockFile`）与持锁原子删目录 `RemoveDirUnderLock` |
| [lock_unix.go](lock_unix.go) | Unix 平台 `SyscallConn()` + `unix.Flock(LOCK_EX\|LOCK_NB)` / `EINTR` 安全 `unlockFile(LOCK_UN)`、`os.SameFile` 校验（POSIX 永不删活锁路径）与原子空目录删除 `RemoveEmptyDirOnly`（`unix.Rmdir` 绝不误删常规文件或符号链接） |
| [lock_windows.go](lock_windows.go) | Windows 平台 `SyscallConn()` + `windows.LockFileEx` 非阻塞排他锁 / `windows.UnlockFileEx` 显式解锁与仅删空目录 `RemoveEmptyDirOnly`（`os.Lstat` + `windows.RemoveDirectory`） |
| [lock_other.go](lock_other.go) | 兜底非 Unix/非 Windows 平台锁实现（含 `unlockFile` 空实现）与仅删空目录 `RemoveEmptyDirOnly` |
| [lock_unix_test.go](lock_unix_test.go) | Unix 平台 `unix.Dup` 模拟并发 `fork..execve` 打开文件描述共享（`f_count = 2`）下 `VolumeLock.Release()` 显式 `LOCK_UN` 立即释锁回归测试 |
| [response.go](response.go) | 内容寻址附件原子写与防符号链接 SHA-256 验签读（`WriteVerifiedArtifact`/`ReadVerifiedArtifact`/`ReadVerifiedArtifactFile`）、`ValidateContentBlock`、响应去重编解码与 O(1) 浅水合 `ReadRequestResult` |
| [journal_codec.go](journal_codec.go) | `MaxRecordBytes`（1 MiB）、`Change`/`JournalLine`/`CommitBatch`、变更校验与值规范化、单行编码/严格解码、v8 首行资格判定及响应引用闭包提取 |
| [journal_index.go](journal_index.go) | 可重建 v10 侧车索引（`IndexVersion = 10`、`ValidationFamily = "journal-v10"`、`RetainGenerations = 2`）、`RowMeta` 抽取与序列化（含 `CallMeta` 的 `continuationBytes`/`argumentsBytes`/`hasArgumentsBytes`/`argumentsOversized`）、延迟准入仅读取搜索回执的 `admitted`、`manifest.json` 与 `g/<sha256>.idx` 分类/校验/发布/轮换清理及定位 `ReadAt` 辅助 |
| [journal_meta.go](journal_meta.go) | 统一内存二级索引 `SecondaryMetaIndex`、纯存储无策略 `CalibrationSlot`、`MsgSlot` 与 O(本轮委派) `ActiveDelegationsByTurn` 增量维护 |
| [journal_queries.go](journal_queries.go) | 零 `pread` 索引查询：`LoadTurnDelegations`、`LatestConfirmedTurnAttemptSample`、`ActiveCompactionCommitSeq`、`ResolveBranchCallsMeta`/`ResolveBranchRequestsMeta`/`ResolveAllBranchMessagesMeta`、`DeriveAdmittedDeferredOrder`、`FindLastCommittedTurnAnnouncedPoolJSON`、`LatestAttemptStatus`、`ProjectUsage`、`ComputeSummary` 与 `IsPointReadyWithOverlay`（含 `subtree-close:*` 与 `subtree-reparent:*` 活跃屏障阻断） |
| [journal_replay.go](journal_replay.go) | 64 KiB 流式冷/尾重放、Schema v8 零副作用预检、暖前缀安装与 `GenerationMissing` 1 次重试、单行 SHA-256 校验 `ReadRecordAtSeq`（中段篡改返 `503` / 索引漂移自动 `fallbackToDense()` 自愈）、可写尾行修复与周期/强制派生发布 |
| [journal.go](journal.go) | `Journal` 与 `JournalOpenOptions` 门面：`OpenJournal`、`OpenPinnedReadOnly`、`OpenPinnedReadOnlyFile`、`Append`（单行 `Write + Sync`）、校准槽位与委派桶同步以及 `Close` |
| [fork.go](fork.go) | 存储层原子分叉：`ForkJournal`、`ResolveForkCut`、`RewriteForkJournal`（剥离 `subtree-reparent:*` 瞬态分块屏障防历史分叉残留）、`MaterializeForkFiles`、`IsQuiescentWorkingSet` 与 `ReadFilePrefix` |
| [storage_test.go](storage_test.go) | 布局校验/错配/文件身份、双粒度锁（含真实子进程 flock 争用与并发删目录重试）、Schema v8 预检（拒绝 v7）、CAS 防符号链接与篡改、日志篡改 `503`/暖索引漂移自愈/O(本轮委派)零 `pread`/无策略校准样本、只读半尾免疫及原子分叉全套单元测试 |
