# snapshot.py

表示某一完整提交边界的不可变 records 视图，并持有查找原归属用的派生索引。供 read/project 使用；索引能重建，不能成为超越 Journal 的事实来源。

## 边界示例

历史请求只需要共享某个固定版本。若把所有读取都绑定活动 map，之后追加一项消息会悄悄改变先前已冻结的 payload。

[所属模块](README.md) · [示例文件](snapshot.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
