# 持久存储

## 职责

- `storage/` 拥有物理数据卷和编码边界。
- session 提交已校验的变更批次；storage 将批次追加到 Journal，确认完整写入后才让 session 发布新快照。
- 恢复沿日志重建记录和索引。
- 大型响应/工具证据以不可变 artifact 保存，Journal 只引用其长度与摘要。
- server 持有卷级单进程锁。
- storage 不执行模型、工具、授权或 session 生命周期策略。

## 文件

- [`journal.py`](journal.py) · [文件设计](journal.md)　单 session 的追加日志和提交序号。
- [`replay.py`](replay.py) · [文件设计](replay.md)　从 Journal 顺序恢复并验证已提交记录，派生当前索引。
- [`response_codec.py`](response_codec.py) · [文件设计](response_codec.md)　将大型响应正文与记录变更编码为可恢复的附件引用，并在读取时核对长度/摘要。
- [`artifact.py`](artifact.py) · [文件设计](artifact.md)　持久化大型工具证据/附件。
- [`volume_lock.py`](volume_lock.py) · [文件设计](volume_lock.md)　在打开或修复任何 Journal 前取得数据卷单写者所有权，并在 server 完成受控 I/O 后释放。

## 冷读与损坏

- 冷读与恢复修尾是不同操作：只读查询固定完整提交边界并解析到该边界，不截尾、不补写。
- 只有显式恢复/写入路径可按日志合同处理末尾未换行的残片。
- 若坏 JSON 行已有换行，它是完整损坏记录，必须报损坏并停止，不得跳过后续行或“修好”后继续。
- 若追加返回前发生 I/O 错误且是否写全不明，session 停止派发，重开后再据文件判定提交事实。

## 可判断的故障验证

- 构造两份日志，一份末尾只有半条且无换行，另一份含换行但 JSON 无效。
- 冷查询对两者都只报告边界/损坏而不改文件。
- 显式恢复仅按合同截去第一份不完整尾部，第二份仍拒绝。
- 再注入部分写入故障，旧内存快照不得继续作为写入基线。
- 合同导航：[session-service](../../openspec/specs/session-service/spec.md) 的查询不变更执行、完整性与卷所有权。
- 测试导航：[TypeScript Journal](../../typescript/test/journal.test.ts)、[Python Journal](../../python/tests/test_journal.py)、[Rust recovery](../../rust/tests/recovery.rs) 及 [volume ownership](../../rust/tests/storage_ownership.rs)。
- 附件与响应编码实现见 [TypeScript](../../typescript/src/core/storage/response-codec.ts)、[Python](../../python/src/solaris_agent/core/storage/response_storage.py)、[Rust](../../rust/src/core/storage/native_codec.rs)。

## 三语言实现模型

- 三语言的实现模型不同： [TypeScript Journal](../../typescript/src/core/storage/journal.ts)、[Python Journal](../../python/src/solaris_agent/core/storage/journal.py)、[Rust Journal](../../rust/src/core/storage/journal.rs)。
- 不得把 Promise 队列、asyncio 所有权和 Rust guard 改写成同一种目录或同步原语。

[上一级模块](../README.md) · [完整文件索引](../DIRECTORY.md)

> 恢复职责([设计 4.5](../../docs/design/runtime/04-storage.md)):冷重放(replay.py)之后的尾修与损坏分级(完整坏行拒绝、写入结果不明停止派发)是 journal.py 提交边界的职责,不再单设 repair 文件。
