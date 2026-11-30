# `test/fixtures/` — 跨进程崩溃与锁竞争测试子进程

本目录存放由父测试进程通过 `node dist/test/fixtures/*.js` 启动的独立子进程脚本，用于验证真实操作系统进程级互斥锁（`node:sqlite` 独占事务）以及在持久化边界发送 `SIGKILL` 强杀后的冷重开与 `session.recover()` 恢复行为。

## 文件说明

| 文件 | 角色与测试用途 |
|---|---|
| [lock-child.ts](lock-child.ts) | 获取数据卷独占锁后输出 `locked` 并保持阻塞，供进程级卷锁测试发送 `SIGKILL` 验证内核自动回收独占锁 |
| [sigkill-worker.ts](sigkill-worker.ts) | 多场景崩溃子进程驱动器（`mid-tool`、`pending-approval`、`pending-approval-unexpired`、`pending-approval-short`、`pending-ask-unexpired`、`directive-and-reparent`、`queued-followup`、`mixed-batch-approval`），在关键 `Journal` 落盘后输出 `READY:` 信号并等待父进程 `SIGKILL`，供 [crash-recovery-sigkill.test.ts](../crash-recovery-sigkill.test.ts) 验证跨进程冷恢复、未到期 HITL 挂起单续跑、活跃态排队指令持久恢复与混合批次工具完整配对 |
