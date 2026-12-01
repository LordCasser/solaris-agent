# `storage/` 模块

位于 L2（持久化与并发所有权底座），负责声明式存储布局、跨平台卷锁与会话锁、单文件 fsync JSONL 追加日志、大响应正文去重编码、派生读索引以及原生存储级会话分叉。

## 文件说明

- `__init__.py`：模块内部导出聚合（包根仅公开导出 `StorageOptions`）。
- `layout.py`：声明式冻结配置 `StorageOptions`（默认 `lock_scope="volume"`、`lock_file=".lock"`、`layout="per-session-dir"`、`sessions_dir="sessions"`、`journal_file="journal.jsonl"`）、卷级技能 CAS 目录常量与路径（`SKILL_BLOBS_DIR = ".skill-blobs"`、`skill_blobs_dir_of`，同步阻断 `sessionsDir` 首段或 `lockFile` 与 `.skill-blobs` 及 SQLite sidecar 冲突）、`SessionPaths`（含会话轻量 `skills_path`）、`resolve_storage_options`、`detect_storage_layout_mismatch`、`sessions_root_of`、`session_paths_of` 与 `list_stored_session_ids`。
- `lock.py`：跨平台卷/会话独占锁 `VolumeLock`（POSIX `fcntl.flock` + `CLOEXEC` + `(st_dev, st_ino)` 核对与重试，Windows `msvcrt.locking`，进程内 canonical realpath 集合防重入）、底层文件身份 `file_identity`、`cleanup_lock_artifacts`、持锁重命名释放 `release_and_remove_lock` 以及 `atomic_cleanup_session_files` 原子清理。
- `journal.py`：追加式 JSONL `Journal`（支持显式 `session_id`、`response_artifacts_dir`、`index_dir` 与零副作用 `read_only` / `initial_data` 快照加载，含冷重放、尾行截断修复、内存版本索引与按需派生索引发布）。
- `journal_codec.py`：`Journal` 内部行解码（`_decode`）、1 MiB 限制常量（`MAX_RECORD_BYTES`）、延迟解码视图（`_LazyRecords`）、正交键编解码引用收集及数据隔离辅助函数。
- `journal_index.py`：可重建二进制读索引 manifest 与代际文件管理（显式 `session_id` 身份绑定、`_fsync_directory` 与无 `os.pread` 回退）。
- `response.py`：超过 8 KiB 模型响应 `blocks` 的内容寻址附件去重编解码（支持显式 `artifacts_dir` 及推理块 `signature`/`redactedData`/`encryptedContent` 元数据）。
- `fork.py`：原生存储级 `fork_session` 实现（参数解析 `parse_fork_options`、零副作用首行元数据嗅探、开放/冷会话静默与历史安全点切分 `extract_fork_cut`/`read_cold_fork_cut`［向 `compute_hash` 传递活动分支 `(root_pid, profiles, active_models)`］、废弃分支过滤与连续序号重写 `rewrite_fork_journal`、必选 `<sha256>` 证据及 `continuation.digest + ".json"` 产物硬链接/复制、轻量 `skills.json` 复制及 `fsync + os.replace` 原子落盘 `copy_fork_bundle_and_write_journal`）。
