# journal.py

单 session 的追加日志和提交序号。输入是有序记录变更，输出是完整批次及恢复视图。它独立于业务 session，因为 Journal 只负责持久原子批次和冷读取；完整行损坏、序号不连续或写入结果不明必须失败并阻止继续派发，不能跳过或用旧内存态续写。

## 边界示例

写入异常可能发生在最后一个字节已交给内核之后。旧进程不能根据异常推断磁盘一定没有这一行；令 Journal faulted，再按重开的完整日志判断。

[所属模块](README.md) · [示例文件](journal.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
