# artifact.py

持久化大型工具证据/附件。输入是不可变字节和 session 范围，输出是稳定引用、长度与摘要；读取按引用重新校验。它独立于 ToolCall 事实，因为文件本身不授予读取权限，也不证明工具成功；未被日志引用的孤立文件不参与业务恢复。

## 边界示例

附件完整写出，随后 Journal 提交失败，会留下未被引用的文件。它的存在不能证明 ToolCall 成功；只有已接纳的记录引用才可参与查询或恢复。

[所属模块](README.md) · [示例文件](artifact.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
