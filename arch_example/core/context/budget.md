# budget.py

输入是已经组装的完整消息、工具 schema、选定模型窗口、输出上限与 headroom；输出是冻结前的输入估算和剩余预算。`request.py` 使用估算决定可否派发或是否进入阻塞压缩，session 的预算查询投影已存估算。provider 实际 usage 由 attempt 记录，不能从 estimate 反推；重读旧 request 时必须复用其保存值，不按当前 adapter 重新估算。

## 边界示例

同样的历史文字，增加工具 schema 或提高输出预留后可能不再装得下。应以完整冻结请求计预算，不宜用聊天窗口的显示字数代表实际输入。

[所属模块](README.md) · [示例文件](budget.py) · [相关现行合同](../../../openspec/specs/timeline-branches/spec.md)
