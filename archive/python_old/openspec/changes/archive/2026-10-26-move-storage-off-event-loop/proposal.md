# 将 Python 文件存储移出事件循环

## Why

同步 Journal 回放、追加、目录扫描和附件 I/O 会让所有 session 共用的事件循环停顿。5000 批约 10 MiB 日志回放使 1 ms 心跳出现 60.54 ms 间隔；受控 150 ms 文件写使间隔达到 155.15 ms。直接 `to_thread(commit)` 又会把 records/seq 发布和观察器带入线程，并使旧资格检查跨过新的 await。

## What Changes

每个 session 用一个 `asyncio.Lock` 串行持久状态变更；资格检查和 changes 构造在取得所有权后进行，线程只处理文件操作。完整追加返回后在事件循环一次发布记录、序号和观察事件。待定 I/O 由独立 Task 持有，等待者反复取消仍先完成该操作；close 使 epoch 失效并等待已开始的 I/O 和提交临界区，再关闭 Journal、释放卷。

回放和修复在线程构造独立快照，在事件循环安装；首次加载合并并发打开。目录准备、扫描及附件文件写读使用标准库线程执行。异步工厂的线程只准备目录，运行态与进程内卷登记仍在事件循环一次完成。授权、模型、工具和 workflow 回调等待不持存储锁。

## Impact

只修改 Python 内部实现、失败测试及本语言规格/文档；根功能、HTTP、持久格式、依赖和显式恢复合同不变。提交的 JSON 克隆、候选校验和编码仍在事件循环；Python GIL 也可能使线程回放产生毫秒级循环间隔，不宣称硬实时或断电 fsync 保证。同步直接构造 `AgentServer` 和独立 `Journal.commit` 仍是同步 API，宿主异步入口使用 `await create_agent_server(...)`。
