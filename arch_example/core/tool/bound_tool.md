# bound_tool.py

输入是某个 call 对应的工具定义、远端 schema/连接和凭证；输出是独占的 execute/close 句柄，供 dispatch 使用。MCP binding 与需要本地资源的工具通过它接入。它和 registry 的静态定义分开，避免跨 call 共享过期连接状态；无论执行成功、取消或异常都在原调用 finally 路径释放，恢复时根据原 call 重新绑定但不刷新冻结工具 schema。

## 边界示例

绑定某条 MCP 连接后，它在等待许可时被更换。旧调用不能按工具名改走新连接；必须使用符合原调用绑定身份的实际资源。

[所属模块](README.md) · [示例文件](bound_tool.py) · [相关现行合同](../../../openspec/specs/tool-conversations/spec.md)
