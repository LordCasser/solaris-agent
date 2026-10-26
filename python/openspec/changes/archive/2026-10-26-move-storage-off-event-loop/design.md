# Python 文件操作与状态发布边界

## 选择依据

同一事件循环拥有执行资格、records/seq 和观察器。需要移出的工作是可能阻塞的文件操作，而不是把整个状态机送入线程。沿用标准库 `asyncio.to_thread` 与每 session 的 `asyncio.Lock`；不引入 actor、通用请求队列、重试策略、线程状态表或新持久格式。受控慢文件测试比 SSD 上的单次吞吐更能证明隔离边界。

本机 Python 3.15，1 ms asyncio 心跳、临时本地文件，单次对比（不是性能门限）：

| 操作 | 原同步耗时 / 最大心跳间隔 | 迁移后耗时 / 最大心跳间隔 |
|---|---|---|
| 5000 批约 10 MiB 回放 | 60.45 / 60.54 ms | 58.62 / 13.76 ms |
| 512 KiB 单批提交 | 1.98 / 2.01 ms | 2.13 / 2.03 ms |
| 受控 150 ms 文件追加 | 155.09 / 155.15 ms | 154.13 / 1.18 ms |
| 8 MiB 附件写读 | 1.72 / 1.76 ms | 1.62 / 1.15 ms |
| 1000 session 目录扫描 | 6.65 / 6.71 ms | 8.04 / 2.56 ms |

回放样本是 5000 次覆盖同一 JSON 值，用来隔离读取/解码成本，不代表长历史引用校验的全部成本；线程不能消除 GIL 竞争。提交前的 JSON 克隆、完整候选校验和编码仍在事件循环，因此 512 KiB CPU 成本基本不变。

## 所有权

`_Stored.storage` 覆盖确定性检查、当前记录读取、changes 构造、文件追加和发布。create/submit/abort、队列提升、停止和停止收尾均在锁内重读相关状态；`active_commit` 接受延迟构造的 changes，在锁内先检查 epoch、当前输入、停止和 deadline，再构造批次。workflow context 同时复查 changed/revision/active slot，避免等锁期间另一个调用取得阶段归属。授权、credential、模型流、tool execute/bind/close 和 advance 不持锁。

Journal 把准备、原始字节追加和内存发布拆开。线程不修改 records/seq/faulted，也不通知观察器；线程错误回到事件循环后令 Journal faulted，旧投影不可继续派发。短写继续原字节串，部分写或完整写后异常均不发布候选；重新打开以完整日志判断事实。

`_Stored.commit` 创建持有真正操作的 Task；外层等待通过 shield，记录等待者取消，直到这个 Task 完成并在循环发布或故障后才传播取消。重复 cancel 不能释放存储锁，也不能取消持有任务。取消单个等待者不等同于业务 abort。附件写读和修复也登记在 pending I/O 中，取消期间完成原文件操作；迟到附件须通过原 epoch 与当前工具资格才可链接到日志。

close 立即清除 ready、使 epoch 失效、清理观察器和计时器，取消本地执行，接着等待 pending I/O 和存储临界区退出。它不撤销此前取得所有权的批次；尚在等锁的旧调用必须复查。loop resume 最终调度批次完成后也重新检查原 epoch、当前 resuming Task 与 server.closed，防止本地 session.close 期间写入完成的旧恢复重新启用 ready。多项停止收尾在下一批前检查 epoch，不能把一次持锁误当作所有后续批次的资格。

## 打开、目录与附件

首次 `_load` 以共享 Task 合并同 session 打开；线程返回新的 Journal，事件循环才安装 `_Stored`。只读打开保留末尾半行；显式可写 repair 在线程打开/重放/修复，返回 handle 和快照后由循环安装。core.close 等待在途加载，再清理新得到的 Journal。

异步工厂在线程 resolve/mkdir，随后在事件循环同步构造运行态、检查并登记卷。取消目录准备最多留下空目录；不会出现线程登记成功而调用方丢失 server 的卷占用泄漏。直接同步构造函数保留同步准备语义。

附件仍为临时文件写完后 rename，再将引用、字节数及摘要链接到调用记录。停止期间已经开始的文件写可能留下未引用文件，不把它当作已确认工具证据，也不增加清理/重打包机制。close 等待该写完成后才释放卷。读取附件回到循环后再检查执行资格，读取和列表仍不触发恢复。

## 验证边界

门控真实 file.write、load、repair、目录与附件操作，检查其他 session 和 asyncio 任务可推进；检查发布前投影/seq/通知不变，同 session 等待者重读去重与 active slot。覆盖重复取消、abort/close、迟到 block/stop/success、loop 最终恢复写入、短写/部分失败/完整写后异常。真实子进程 SIGKILL 覆盖接纳、完成结果，以及大附件和配对工具消息确认后无 close 重开；后者显式恢复不重复工具调用。受控测试不替代真实 BYOK/IAM、容器或断电测试。
