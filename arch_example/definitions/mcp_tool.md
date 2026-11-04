# definition.py

输入是宿主选择的 MCP server/工具名、该连接发现的远端 schema 与本地允许配置；输出是符合 core/tool `definition.py` 的静态工具 spec。server/channel 装配调用它，registry 再按工具名和 channel 上限决定模型可见集合。它只转译定义、不执行调用；与 `binding.py` 分开是为了固定模型看到的 schema，不让每次连接变化暗中改写冻结 request。远端 schema 不匹配或未开放时装配失败，不将新参数猜测性映射。

## 边界示例

定义一项 MCP 工具后，它仍沿普通 ToolCall 的参数、授权、证据与重放合同执行。只有选择了 MCP 集成的消费者才需要官方客户端。

[所属模块](../core/tool/mcp/README.md) · [示例文件](mcp_tool.py) · [相关现行合同](../../openspec/specs/tool-conversations/spec.md)
