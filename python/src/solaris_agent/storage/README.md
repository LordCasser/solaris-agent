# `storage/` 模块

物理持久化与并发控制底座，以 JSONL 追加日志为唯一权威并确保每批提交 `flush + os.fsync`。

## 文件说明

- `__init__.py`：模块导出。
- `lock.py`：跨平台数据卷独占锁 `VolumeLock`（POSIX `fcntl.flock`，Windows `msvcrt.locking`）。
- `journal.py`：追加式 JSONL `Journal`（冷重放、尾行截断修复、内存版本索引、正交键编解码引用收集及按需派生索引发布）。
- `response.py`：超过 8 KiB 模型响应 `blocks` 的内容寻址附件去重编解码（支持推理块可选 `signature`、`redactedData` 与 `encryptedContent` 元数据），兼容正交 `conv:<cid>:msg:*` / `conv:<cid>:turn:*` 与历史键测试。
- `journal_index.py`：`<stem>.index/` 可重建二进制读索引 manifest 与代际文件管理。
