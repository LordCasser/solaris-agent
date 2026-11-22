# `test/fixtures/` — 跨进程崩溃与锁竞争测试子进程

本目录存放由父测试进程通过 `node dist/test/fixtures/*.js` 启动的独立子进程脚本，用于测试真实操作系统进程级互斥锁（`node:sqlite` 独占事务）以及在特定 I/O 窗口发送 `SIGKILL` 后的持久化恢复行为。

## 文件说明

| 文件 | 角色与测试用途 |
|---|---|
| [lock-child.ts](lock-child.ts) | 获取数据卷独占锁后向标准输出打印 `locked` 并保持阻塞，供 `lock.test.ts` 发送 `SIGKILL` 验证内核自动回收文件描述符锁且不残留死锁 |
| [journal-publication-child.ts](journal-publication-child.ts) | 打开 `interactive` 会话并触发 `<stem>.index/` 派生读索引发布，支持通过命令行参数在“发布入口”、“生成文件写完但 manifest 重命名前”、“manifest 重命名后”三个窗口自发 `SIGKILL`，供 `journal-publication.test.ts` 验证崩溃原子性 |
| [rewind-publication-child.ts](rewind-publication-child.ts) | 打开已完成的 `workflow` 会话并执行 `rewind` 触发同代强制派生发布，在发布入口或 manifest 重命名后自发 `SIGKILL`，供 `rewind-publication.test.ts` 验证分叉与索引发布的一致性 |
| [mixed-batch-child.ts](mixed-batch-child.ts) | 启动启用委派的 `interactive` 会话并驱动包含“系统协调工具 + 普通外部工具”的混合批次，在执行中途挂起供父测试发送 `SIGKILL` 验证崩溃重放 |
| [plain-batch-child.ts](plain-batch-child.ts) | 启动普通工具批次并在工具执行期间挂起，供 `ts-plain-batch-crash.test.ts` 验证进程被杀后的 `result-unknown` 收尾与配对完整性 |
