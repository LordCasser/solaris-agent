# arguments.py

输入是 provider 原始 arguments 字符串、工具 schema 与宿主同步 `parse_arguments`；输出是校验后的独立参数快照及必要的大值 artifact 引用。response 落下 ToolCall 后、dispatch 前调用，恢复直接读 prepared snapshot，不再次运行解析器。与执行拆开是为了把参数解释固定在副作用之前；例如解析器版本更新后，恢复仍沿原快照执行。schema 错误或准备文件写失败时 call 以 not-executed 收尾，不进入宿主回调。

## 边界示例

解析器可能把字符串转为一个结构对象。原参数仍须与 provider ToolCall 配对，转换结果单独固定以便恢复；重复解析可能得到不同数据。

[所属模块](README.md) · [示例文件](arguments.py) · [相关现行合同](../../../openspec/specs/tool-conversations/spec.md)
