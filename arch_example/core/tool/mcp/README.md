# MCP：把可选远端工具接入普通工具合同

## 边界

- MCP 子模块只负责按需绑定远端工具并适配成 core/tool 的普通定义。
- 它不拥有 session、request 或工具调用事实。
- 每次远程执行仍经过普通的参数准备、当前授权、证据保存和回执配对。
- MCP 客户端是可选依赖，默认 SDK 导入和 native tool 不应因此要求安装 MCP 包。

## 文件职责

- [definition.py](../../../definitions/mcp_tool.py) · [文件设计](../../../definitions/mcp_tool.md)　输入是宿主选择的 MCP server/工具名、该连接发现的远端 schema 与本地允许配置；输出是符合 core/tool `definition.py` 的静态工具 spec。
- [binding.py](binding.py) · [文件设计](binding.md)　输入是原 ToolCall、冻结 schema id、当前 credential 与 deadline；输出是仅供该 call 使用的 bound MCP client/execute handle。

## 下游

- 下游为 `tool/dispatch.py`，结果回到 `tool/evidence.py` 和 `receipt.py`。
- session/commit 持久化调用事实。
- 真实 Python 参照：[MCP 公开装配入口](../../../../python/src/solaris_agent/mcp.py)、[可选 extra 与入口](../../../../python/pyproject.toml)、[Python MCP 合同](../../../../python/openspec/specs/native-runtime/spec.md)。
- 跨语言包边界见 [multilanguage SDK spec](../../../../openspec/specs/multilanguage-sdk/spec.md)。

## 失败例

- 模型按冻结 schema 发出工具参数，但远端 server 重连后报告了不同 schema。
- `binding.py` 不应将参数按新 schema 猜测性转换后执行。
- 此次调用应失败并保留原调用身份。
- 连接释放后才允许后续独立调用重新绑定。

[上一级模块](../README.md) · [完整文件索引](../../../DIRECTORY.md)
