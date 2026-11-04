## ADDED Requirements

### Requirement: 日志确认不依赖进程退出刷缓冲

Python Journal SHALL 在完整批次已交给操作系统后才发布内存记录及确认成功，不能依赖后续 close 刷新 Python 用户态缓冲。该约束保持同步无 await 提交，不扩大为断电 fsync 保证。

#### Scenario: 确认后直接终止进程
- **WHEN** 接纳或完成结果已交付，进程没有执行 close 即被 SIGKILL
- **THEN** 新进程从原数据目录找到完整确认批次，原输入和已完成结果不丢失
