# 跨进程夹具子进程

这些文件由测试以真实子进程方式启动（`node dist/test/fixtures/*.js`），用来验证进程崩溃、被杀和重放边界；它们不是被测模块的实现代码。

| 文件 | 职责 |
|---|---|
| `lock-child.ts` | 获取卷锁后打印 `locked` 并一直持有，供父进程 SIGKILL 验证操作系统回收锁、SQLite 事务不残留。 |
| `mixed-batch-child.ts` | 打开一个启用委派的 interactive 会话，驱动“协调调用与普通工具同批”的模型结果，供崩溃/重放回归使用。 |
| `plain-batch-child.ts` | 打开无委派的 interactive 会话，驱动一个普通工具批；工具永久挂起，用于验证停止与崩溃后的重放层级。 |
