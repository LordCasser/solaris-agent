# `storage/` 模块

位于 L2（持久化与并发所有权底座），负责声明式存储布局、跨平台卷锁与会话锁、单文件 fsync JSONL 追加日志、大响应正文去重编码、派生读索引以及原生存储级会话分叉。

## 文件说明

- `__init__.py`：模块内部导出聚合（包根仅公开导出 `StorageOptions`）。
- `layout.py`：声明式冻结配置 `StorageOptions`（默认 `lock_scope="volume"`、`lock_file=".lock"`、`layout="per-session-dir"`、`sessions_dir="sessions"`、`journal_file="journal.jsonl"`）、卷级技能 CAS 目录常量与路径（`SKILL_BLOBS_DIR = ".skill-blobs"`、`skill_blobs_dir_of`，同步阻断 `sessionsDir` 首段或 `lockFile` 与 `.skill-blobs` 及 SQLite sidecar 冲突）、`SessionPaths`（含会话轻量 `skills_path`）、`resolve_storage_options`、`detect_storage_layout_mismatch`、`sessions_root_of`、`session_paths_of` 与 `list_stored_session_ids`。
- `lock.py`：跨平台卷/会话独占锁 `VolumeLock`（POSIX `fcntl.flock` + `CLOEXEC` + `(st_dev, st_ino)` 核对与重试，Windows `msvcrt.locking`，进程内 canonical realpath 集合防重入）、底层文件身份 `file_identity`、`cleanup_lock_artifacts`、持锁重命名释放 `release_and_remove_lock` 以及 `atomic_cleanup_session_files` 原子清理。
- `journal.py`：追加式 JSONL `Journal`（支持 v6 O(working_set) 暖冷开流式尾部重放、钉死复用只读 fd + `snapshot_limit_offset` + 逐行 SHA-256 核验、只读路径复用索引 + 1 次 `GENERATION_MISSING` 重试、尾部与残尾 `_DigestDrift` 原子回退冷重放无重复发布、浅结果水合 `read_request_result` 与浅 `read_request_announced_tool_pool`、每对话数值消息槽位索引、冻结分支按 `visible(timeline, branch_id).seqs` 解析、零历史扫描 `point_ready_fast` 与 `compute_active_summary`、`cancel_event` 协作取消、`suppress_derived_publication()` 与阈值/`rewind`/`close()` 发布衍生索引）。
- `journal_meta.py`：统一内存二级元数据索引 `SecondaryMetaIndex`（暖前缀、尾重放、冷流式重放、增量 `append` 与 `rewind` 五路径写入同一结构，墓碑 `None` 永不抹除历史 `version_seqs`/`msg_meta_at`/`calls_meta_at`/`turns_meta_at`，支撑零正文 `pread` 的 `usage`/`message_summaries`/`point_ready`/`find_unpaired_tool_refs`、冻结分支版本解析与零 turn 正文 `pread` 的 `extract_fork_plan`）。
- `journal_codec.py`：`Journal` 内部行解码（`_decode`）、1 MiB 限制常量（`MAX_RECORD_BYTES`）、延迟解码视图（`_LazyRecords`，含前缀键遍历 `iter_keys_with_prefix`、时间线直达与安全 `__copy__`/`__deepcopy__`）、正交键编解码引用收集及数据隔离辅助函数。
- `journal_index.py`：v6 统一衍生索引（`INDEX_VERSION = 6`、`VALIDATION_FAMILY = "journal-v6-meta"`、`manifest.session`/`manifest.summary` 含 `conversationMessageCounts` 与确定性 `updatedAt`、有序 `ids` 对、四类逻辑 `meta`、同名 `.idx` SHA-256 校验与篡改原子自愈替换、保留最近 2 代 `cleanup_generations`、Windows 兼容 `stat_signals` 比较、`open_readonly_shared` 共享只读打开及钉死 fd 定位读取）。
- `response.py`：超过 8 KiB 模型响应 `blocks` 的内容寻址附件去重编解码，基于 `MutableOverlay` 零全表拷贝提交校验，以及浅结果水合辅助（`decode_request_result_shallow`、`hydrate_message_shallow`、`hydrate_attempt_shallow`、`hydrate_turn_shallow`）。
- `fork.py`：原生存储级 `fork_session` 实现（参数解析 `parse_fork_options`、钉死 fd 有界首行元数据嗅探 `first_line_meta_info_fd`、锁外懒切片方案 `extract_fork_plan`/`read_fork_raw_rows_from_slice`/`read_cold_fork_cut`、废弃分支过滤与连续序号重写 `rewrite_fork_journal`、必选 `<sha256>` 证据及 `continuation.digest + ".json"` 产物硬链接/复制、轻量 `skills.json` 复制及 `fsync + os.replace` 原子落盘 `copy_fork_bundle_and_write_journal`）。
