# 隔离 Rust 阻塞存储调用

## Why

Journal 重放/写入、附件及目录操作原先同步占用 Tokio 执行线程。共享记录快照消除了正文复制，但磁盘等待仍会拖住单线程运行时。FIFO 实际读取的受控实验中，100ms 等待使同步重放占用执行线程约 105ms。

## What Changes

使用 Tokio 的异步 session 状态锁和阻塞线程池承接文件操作。提交取得状态锁后，将 owned guard 连同 journal 写入、发布和通知交给阻塞任务；本地 await 被取消不撤销该所有权。关闭等待此前取得所有权的操作，随后使旧调用失效。资格检查保留在同一顺序边界，新的锁等待后复核 epoch/close generation；不引入 actor、数据库、新日志或重试层。

重放在全局 session registry 锁之外执行，最终只登记一个 session；未采用的并发只读重放不取得 append 文件。async 服务创建、恢复/列表目录枚举及工具附件读写进入阻塞池。公开的同步 `Journal`、`AgentServer::ids` 和 `hash_artifacts` 仍是同步 API。

## Impact

仅改变 Rust 内部执行与所有权，不改变 JSONL、HTTP、Rust 公开方法签名、持久接纳/停止/显式恢复语义，也不改逐批 fsync 策略。current spec 与架构文档同步更新，已完成统一行为比较和审查。真实磁盘容量、provider/IAM 和跨进程持卷协调不属于受控测试结论。
