# 阻塞存储的所有权边界

## 路径与选择

前置 [share-record-snapshots](../2026-10-26-share-record-snapshots/design.md) 已完成。原实现由 `std::sync::Mutex<Runtime>` 同时保护资格、Journal 和发布；在原锁内单独 spawn 文件操作会让其他 Tokio 调用同步等锁，仍然堵住执行线程。另建持久 actor 或缓存账本不是解决该问题的必要条件。

采用 `State(Arc<tokio::sync::Mutex<Runtime>>)`。状态读取及提交资格检查异步取得同一锁。`StateGuard::blocking` 将 `OwnedMutexGuard` 移入 `spawn_blocking`；`publish_commit` 在该任务内完成原有校验、编码、写入、内存 records/seq 发布以及通知捕获。独占 guard 决定次序，文件操作没有独立排队后的重排机会。候选失败不发布；文件错误仍 fault journal、关闭执行资格并发送错误。

阻塞线程内不进行授权、网络或 worker/timer 派发。异步调用方拿回 guard 后才能继续后续步骤；等待被取消时，closure 继续持有 guard 并完成一次发布，结果无人接收后 guard 自动释放。`Stored::close` 取得同锁后使 ready/epoch/观察 generation 失效，因而等待并接管先取得所有权的写入，之后等待 worker/timer。关闭优先于尚未取得所有权的旧调用；这类调用重新核对 epoch、generation 和 server closed，不能采用旧快照盲写。不会宣称实际写入已被撤回。

## 其他文件路径

- 服务创建目录与规范化、session 只读重放、async recover/list 的目录枚举使用阻塞池。registry 只用于查询或登记 `Stored`，不跨磁盘等待持有；并发同 key 可重复只读重放，但最终 `entry` 只采用一份 journal，未采用者未 repair/open append。
- 修尾与 journal close 通过 owned session guard 执行；append 和关闭同步策略不变。
- 工具附件 mkdir/write/rename 及读取在 session guard 的 blocking operation 内执行。关闭等待在途附件操作；写文件前在最终锁内重查执行资格。附件完成与 evidence commit 是原有两个阶段，取消可留下无 journal 引用的文件，但不会把它当已保存证据或重试许可。
- `AgentServer::ids`、`Journal` 和 `hash_artifacts` 的公开同步接口保留同步性质；异步 runtime 内不直接调用其磁盘路径。同步宿主 handler 的阻塞归属仍由应用负责。

新等待点逐项审查：`active_commit`/workflow 的 `checked_commit` 保留最终锁内检查；block/save_stop 在最终锁核对 epoch；维护操作核对 close generation；abort 在授权前捕获 generation 并在磁盘操作前复核。timer 的快照计算和安装改在同一次短状态锁内，delta 在最终锁内复核资格。

## 受控证据与局限

`core::storage_tests` 使用单线程 Tokio 和确定性 gate 验证：取消 await 后仍完成一次提交；第二批排在第一批后且 close 等待两批；close 先取得锁后旧调用不能提交；fault 不发布候选。Unix FIFO 对真实 replay 读取施加等待：同步基线约 105ms 期间 10ms timer 不能完成，隔离后 FIFO 仍挂起，其他 session 的公开 `open_session`、10ms timer 和并发同 key load 合计约 12ms 完成。该实验验证调度隔离，不是磁盘吞吐或 p99 基准。

`journal::partial_write_tests` 用 Unix socket 在实际 `write_all` 已写前缀后断开，验证 records/seq 不发布、journal fault、只读重放忽略尾片段、repair 截断后可以顺序续写。既有文件失败/校验失败、权限撤销、工具配对及显式恢复回归保持通过；workflow 工具测试增强为真实大附件 write/rename/read/hash/receipt 闭环。

没有逐批 fsync、跨进程文件锁、actor 或容量承诺。单 session 的读取仍排在其磁盘事务之后；其他 session 与异步任务可以继续。受控 fixture 不等于真实 provider、IAM、掉电或生产磁盘验收。Atlas 的已有结构缓存返回旧签名与行号，因此本轮只将 scoped 查询作为调查入口，最终以当前源码、编译和测试核实边界。
