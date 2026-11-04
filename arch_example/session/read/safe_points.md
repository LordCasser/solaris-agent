# safe_points.py

按分支和固定边界列出可作为 rewind/continuation 的安全点；把可见候选映射到 timeline 检查，读操作本身不切换分支。

## 边界示例

一条 assistant 消息已经可读，但其工具回执或所属 child 仍未闭合。这条消息不能据此作为 rewind 点；应按原 channel 的安全点合同返回候选。

[所属模块](README.md) · [示例文件](safe_points.py) · [相关现行合同](../../../openspec/specs/session-service/spec.md)
