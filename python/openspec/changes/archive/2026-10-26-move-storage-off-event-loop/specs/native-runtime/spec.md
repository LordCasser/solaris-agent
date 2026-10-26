## RENAMED Requirements

- FROM: `### Requirement: 同步日志提交是发布边界`
- TO: `### Requirement: 日志单写者提交是发布边界`

## MODIFIED Requirements

### Requirement: 单事件循环拥有执行状态

同一 `AgentServer` 及其句柄 SHALL 由一个 `asyncio` 事件循环使用。session 持久状态变更 SHALL 通过本 session 的 `asyncio.Lock` 串行取得所有权，在锁内复查执行资格和当前记录再构造批次；文件操作在线程完成，records/seq、faulted 与观察器仍由事件循环发布。授权、模型、工具和部署回调的外部等待不得持存储锁；存储 `await` 返回后改变 ready、调度或派发前 SHALL 再检查原 epoch 与关闭状态。运行时以 `Task`、`Event`、epoch 和 workflow revision 管理执行与失效，以 `Semaphore` 限制请求及工具容量。

#### Scenario: 授权挂起期间关闭或竞争创建
- **WHEN** 一个调用等待授权，另一个调用先关闭执行资格或占用 workflow active slot
- **THEN** 原调用返回后复查 epoch、当前记录及 active slot，不能以挂起前状态启动或提交新的工作

### Requirement: 日志单写者提交是发布边界

Python Journal SHALL 在事件循环校验并编码候选 JSONL 批次，由存储所有者在线程追加完整字节，再回到事件循环一次发布内存记录表和序号；线程不得修改公开记录投影或观察队列。回放与修复在线程构造独立快照，再由事件循环安装。读打开保留末尾半行，显式可写恢复才修复尾部；写入不明进入 faulted，不能继续依赖旧内存派发。该边界不宣称具备未实现的逐提交 `fsync`、跨进程写入锁或消除 GIL/同步校验的 CPU 成本。

#### Scenario: 批次追加抛错
- **WHEN** Journal 写入失败或只完成部分追加
- **THEN** 不发布候选记录表，session 停止派发；重新打开后以完整日志批次确定事实，不能沿旧对象继续确认成功

### Requirement: 日志确认不依赖进程退出刷缓冲

Python Journal SHALL 在完整批次已交给操作系统后才发布内存记录及确认成功，不能依赖后续 close 刷新 Python 用户态缓冲。该约束保持完整字节追加后才发布，不扩大为断电 fsync 保证。

#### Scenario: 确认后直接终止进程
- **WHEN** 接纳或完成结果已交付，进程没有执行 close 即被 SIGKILL
- **THEN** 新进程从原数据目录找到完整确认批次，原输入和已完成结果不丢失

## ADDED Requirements

### Requirement: 异步存储保留单写者发布所有权

Python 文件操作 SHALL 使用标准库线程执行，存储所有者持有待定 Task 直到确认写入并完成 loop 发布或故障阻断；取消等待者不能取消该 Task、提前释放存储锁或使已写批次丢失。close SHALL 先使执行资格失效，再等待在途加载、修复、追加及附件 I/O 和临界区退出，最后关闭 Journal 并释放卷。异步工厂 SHALL 仅在线程准备目录，运行态和卷登记在事件循环一次完成。

#### Scenario: 写入挂起期间停止和关闭
- **WHEN** 一个批次已取得存储所有权，等待者多次取消，业务 abort 与 core.close 随后到达
- **THEN** 已取得所有权的批次按序完成发布或故障；等锁调用复查当前状态，close 等待待定写入且不能提前释放卷，不因旧资格检查复活执行

#### Scenario: loop 恢复最后一次写入期间本地关闭
- **WHEN** resume 已取得最后一个调度批次的写入所有权，文件写入挂起时 session.close 使原 epoch 失效
- **THEN** 该批次可完成发布，但旧 resume 不能设置 ready、重新装配 timer 或派发工作

#### Scenario: 异步工厂准备目录期间取消
- **WHEN** 工厂在线程等待目录操作时调用方取消，或者两个工厂同时创建同一数据卷
- **THEN** 取消准备不会登记无人拥有的运行态；同卷最多一个构造在事件循环获得所有权
