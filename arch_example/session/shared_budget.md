# shared_budget.py

在接纳请求或工具批次的同一提交中，按原输入的监督调用树核对共享额度；将额度约束与易变执行计数分开，避免并发调用超额。

## 边界示例

两条 child 同时准备模型请求且原输入只剩一笔额度，额度检查与首次冻结必须在同一次提交边界完成。传输重试计为 attempt，不重复扣一笔逻辑调用。

[所属模块](README.md) · [示例文件](shared_budget.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
