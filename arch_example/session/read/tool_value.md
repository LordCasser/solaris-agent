# tool_value.py

按 callRef、字段和有界字节 offset 读取 inline 值或附件切片；附件读取是单独的材料读取点，因此需要来源授权及 UTF-8 边界处理。

## 边界示例

一个合法 callRef 出现在他人的截图里，仍不足以读取附件。主体、原调查/对话、调用参数和来源权限均成立后，才从指定 offset 返回有界片段。

[所属模块](README.md) · [示例文件](tool_value.py) · [相关现行合同](../../../openspec/specs/session-service/spec.md)
