## ADDED Requirements

### Requirement: 阻塞文件操作隔离

Rust 运行时 SHALL 将可能等待磁盘的 journal、附件及异步入口的目录文件操作移出 Tokio 异步执行线程。session SHALL 使用异步锁等待串行状态所有权，获得资格的阻塞任务 SHALL 持有 owned guard，顺序完成写入与内存发布；关闭 SHALL 等待先取得所有权的存储操作完成。公开同步存储/文件工具 SHALL 明确同步性质。

#### Scenario: 慢磁盘与并发 session
- **WHEN** 一个 session 的重放或文件提交被阻塞，另一个 session 有可执行工作
- **THEN** 其他 session 的公开 open 和异步定时任务仍可推进，全局 registry 不跨磁盘等待持锁，同一 session 不发生批次重排，尚未成功的提交不发布

#### Scenario: 等待写入时关闭
- **WHEN** 阻塞操作已取得 session guard，但原 await 被取消或宿主关闭 session
- **THEN** 原阻塞任务仍顺序完成此次写入及至多一次发布，关闭等待该所有权释放后使旧调用失效；尚未取得所有权的旧调用在新锁等待后重新检查资格，不得采用迟到结果

#### Scenario: 部分写入失败
- **WHEN** journal 的实际 append 在写入前缀后失败
- **THEN** 候选 records 与 seq 不发布、session fault；重新打开只采用完整前缀，显式 repair 后才允许继续写入

## MODIFIED Requirements

### Requirement: 单个 journal 的同步提交边界

Rust 实现 SHALL 由 session 独占的 `Journal` 顺序提交 JSONL 批次；写入成功后才更新内存记录与发布对应通知。独立 `Journal` API SHALL 保持同步；异步 runtime SHALL 用 Tokio 阻塞任务承接文件操作，并以同一 session owned guard 保留资格检查、写入及发布的顺序边界。读取、修尾、提交及关闭的失败语义遵循根共享合同。

#### Scenario: 异步执行路径调用同步 journal
- **WHEN** runtime 从 worker、接纳、恢复或关闭调用 journal 文件操作
- **THEN** 文件工作在阻塞线程内执行，其他异步任务不通过同步状态锁等待磁盘；本地 future 被取消不被解释为写入已停止
