# node.py

输入为 session commit 批次中的新 node id、parent 与此次写入形成的记录版本；输出是出生时固定的节点版本和路径深度，供 head 解析。Journal 在完整批次确认后发布索引，request/context 按该 node 读取。它与 branch 状态分开，因一个 node 表示一次不可变提交位置，branch 只是指向某 node 的可变当前指针。重复写入已存在 node id（即使 JSON 相同）都应在追加前拒绝；否则冻结请求可能读到后来改写的数据。

## 边界示例

节点标识指向特定提交出生版本。若共享引用随最新记录更新，旧节点可能读取到创建它以后才出现的 response 或附件。

[所属模块](README.md) · [示例文件](node.py) · [相关现行合同](../../../openspec/specs/timeline-branches/spec.md)
