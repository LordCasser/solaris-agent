# 跨进程夹具子进程

这些文件由测试以真实子进程方式启动（`node dist/test/fixtures/*.js`），用来验证进程崩溃、被杀和重放边界；它们不是被测模块的实现代码。

| 文件 | 职责 |
|---|---|
| `lock-child.ts` | 获取卷锁后打印 `locked` 并一直持有，供父进程 SIGKILL 验证操作系统回收锁、SQLite 事务不残留。 |
| `journal-publication-child.ts` | 打开 interactive 会话，置位片 5 强制发布钩子并提交一个输入，使接纳批次触发派生发布；按参数在发布入口、生成文件写后 rename 前、rename 后三个崩溃点自我 SIGKILL，供 `journal-publication.test.ts` 的三个真实 kill 窗口使用（也可作为装配 `publicationServer` 被父测试复用）。 |
| `rewind-publication-child.ts` | 打开已完成的 workflow 会话并 rewind 到检查点。父进程先把会话写到可切换的空闲态；子进程只做这次 rewind，并在该批次的派生发布入口或 manifest rename 之后自我 SIGKILL。 |
| `mixed-batch-child.ts` | 打开一个启用委派的 interactive 会话，驱动“协调调用与普通工具同批”的模型结果，供崩溃/重放回归使用。 |
| `plain-batch-child.ts` | 打开无委派的 interactive 会话，驱动一个普通工具批；工具永久挂起，用于验证停止与崩溃后的重放层级。 |
