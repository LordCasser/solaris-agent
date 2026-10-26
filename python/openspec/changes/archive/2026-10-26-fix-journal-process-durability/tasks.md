## 1. Python 实现

- [x] 将 Journal 追加改为无缓冲二进制写入，保持同步提交和读路径不修尾。
- [x] 更新 Python 实现规格与架构，区分进程崩溃恢复和断电保证。

## 2. Python 对抗性验证

- [x] 真实子进程首次接纳确认后 SIGKILL，重开保留原输入并可显式恢复。
- [x] 真实子进程完成确认后 SIGKILL，重开保留原结果，不重新采样。
- [x] 验证短写、部分写失败、零进展及 fault 后拒绝提交。
- [x] 运行 targeted、Python 全量及 OpenSpec strict，记录命令和结果。

2026-10-26：初次 targeted 在旧实现下重现接纳/完成强杀后 session-not-found；改为无缓冲追加后 `python/.venv/bin/python -m pytest -q python/tests/test_process_durability.py python/tests/test_journal.py` 为 9 passed。两 change 合并验证的 targeted 为 26 passed，Python 全量 91 passed。语言目录 OpenSpec strict 4 项通过。真实强杀仅针对进程，不是断电、真实模型或容器验收。
