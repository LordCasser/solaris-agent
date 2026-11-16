# Timeline：解释 head 所指向的历史版本

## 职责

- `timeline/` 从已提交记录解释 branch、node、祖先关系、可继承的历史范围和可安全分叉点。
- 它不执行 rewind，也不创建用户可观察的 continuation。
- 原子分叉与新输入接纳归 `session/rewind.py`、`session/continuation.py`。
- Context 用 timeline 给定的 head 组装历史，session read 用它固定分页边界。

## 文件职责

- [node.py](node.py) · [文件设计](node.md)　输入为 session commit 批次中的新 node id、parent 与此次写入形成的记录版本；输出是出生时固定的节点版本和路径深度，供 head 解析。
- [branch.py](branch.py) · [文件设计](branch.md)　输入是 branch id 与其固定版本的 head；输出为可继承祖先、目标节点路径及该 head 可见记录范围。
- [history_index.py](history_index.py) · [文件设计](history_index.md)　输入为已验证提交批次的 history entries、节点版本及稀疏用户输入引用；输出为不可变、可从原 head 查找消息和输入来源的派生索引。
- [safe_point.py](safe_point.py) · [文件设计](safe_point.md)　输入为 node 的 channel/checkpoint 事实、turn 状态和 delegation 父子收尾关系；输出是该 node 是否能安全 rewind 的判定及稳定 point 引用。

## 路径

- session 读取指定 branch/head。
- timeline 验证节点和安全边界。
- context 根据版本索引读取消息。
- 如需 rewind，session 在一个提交批次切换 branch head。
- 缺节点、跨分支引用或伪造安全点时，冷重放应拒绝 session，而不是用当前 head 补齐。

## 实现与合同

- [Python timeline 索引](../../../python/src/solaris_agent/core/storage/timeline.py)
- [Python rewind/read 查询](../../../python/src/solaris_agent/core/session/_commands.py)
- [timeline branches spec](../../../openspec/specs/timeline-branches/spec.md)
- 设计：[分支、rewind 与 safe point](../../../docs/design/runtime/16-timeline-branches.md)、[上下文冻结](../../../docs/design/runtime/15-context.md)

## 失败例

- 日志中的 safe point 指向一个仍有活动 turn 的 node。
- 若把它列为可 rewind 点，旧工具调用可能在切换后仍提交到错误分支。
- `safe_point.py` 应将其排除。
- 若该伪造点已经出现在完整日志，重放校验应报 corrupt-session。

[上一级模块](../README.md) · [完整文件索引](../../DIRECTORY.md)
