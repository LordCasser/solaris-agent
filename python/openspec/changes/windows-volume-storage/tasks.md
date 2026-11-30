# Tasks

- [x] 1. 将平台卷锁延迟到服务装配，保留真实独占、冲突映射和退出释放。
- [x] 2. 让派生索引与权威大响应附件适配 Windows 定位读取与目录/只读 `fsync` 跳过（`storage/journal_index.py`、`storage/response.py`），保留规范 Journal 文件级 `fsync` 与 `os.replace` 原子替换；在 macOS 上通过替身专项覆盖 `msvcrt.locking` 卷锁争用/释放、无 `os.pread` 回退及 `os.name == "nt"` 大响应落盘（见 `python/tests/test_journal_index_io.py`）。
- [ ] 3. 在原生 Windows 实机环境执行公开导入、卷争用与冷重开验收（架构兼容与替身验证已完成，实机验证按决策暂缓）。
