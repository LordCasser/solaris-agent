# history_index.py

输入为已验证提交批次的 history entries、节点版本及稀疏用户输入引用；输出为不可变、可从原 head 查找消息和输入来源的派生索引。context 历史构造、摘要来源重建和固定范围读取会消费它。它不保存独立业务事实，冷开可从 Journal 重建；例如摘要覆盖大量 assistant/tool 正文而区间内只有少量用户输入时，索引直接定位这些输入，不必扫描整段消息正文。索引与日志不一致时视为 corrupt-session，不以索引“修好”日志。

## 边界示例

冷开重建与在线查询要对同一个 head 返回相同的历史次序。缓存命中只优化查找；索引不能成为第二份持久历史或偷偷回退到 current。

[所属模块](README.md) · [示例文件](history_index.py) · [相关现行合同](../../../openspec/specs/timeline-branches/spec.md)
