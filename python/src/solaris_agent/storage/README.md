# `storage/` 模块

物理持久化、声明式存储布局与并发所有权底座，以 JSONL 追加日志为唯一权威并确保每批提交 `flush + os.fsync`。

## 文件说明

- `__init__.py`：模块内部导出聚合（包根仅公开导出 `StorageOptions`）。
- `layout.py`：声明式冻结配置 `StorageOptions`（默认 `lock_scope="volume"`、`lock_file=".lock"`、`layout="per-session-dir"`、`sessions_dir="sessions"`、`journal_file="journal.jsonl"`）、`SessionPaths`（含会话冻结技能目录快照 `skills_path`，默认 `<sid>/skills.json` / `'flat'` 为 `<sid>.skills.json`）、`resolve_storage_options`（支持 snake_case 与 camelCase 字典键，按 UTF-8 字节长度与大小写不敏感规则严格校验保留名/后缀/SQLite sidecar/保留设备名/控制字符并抛 `400 invalid-server-config`）、启动期零写入布局错配探测 `detect_storage_layout_mismatch`、`sessions_root_of`、`session_paths_of` 与单项容错的 `list_stored_session_ids`。
- `lock.py`：跨平台卷/会话独占锁 `VolumeLock`（默认中性 `.lock`，POSIX `fcntl.flock` + `os.set_inheritable(fd, False)` + 加锁后 `(st_dev, st_ino)` 核对与最多 8 次重试防过期 inode 脑裂，Windows `msvcrt.locking`，线程安全进程内 canonical realpath 集合拒绝同进程与符号链接别名重入，按 `session_id` 区分 `409 session-already-open` / `409 volume-already-open`，支持 `create_dir=False` 防止已删目录复活）及 `cleanup_lock_artifacts`。
- `journal.py`：追加式 JSONL `Journal`（支持显式 `session_id`、`response_artifacts_dir`、`index_dir` 与严格零副作用 `read_only` / `initial_data` 快照加载，含冷重放、尾行截断修复、内存版本索引、正交键编解码引用收集及按需派生索引发布）。
- `response.py`：超过 8 KiB 模型响应 `blocks` 的内容寻址附件去重编解码（支持显式 `artifacts_dir` 及推理块可选 `signature`、`redactedData` 与 `encryptedContent` 元数据），兼容正交 `conv:<cid>:msg:*` / `conv:<cid>:turn:*` 与历史键测试。
- `journal_index.py`：可重建二进制读索引 manifest 与代际文件管理（支持显式 `index_dir` 与 `source_identity_of(..., session_id=...)` 绑定，默认位于 `<sid>/index/`，`'flat'` 为 `<sid>.index/`）。
