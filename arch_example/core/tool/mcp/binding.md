# binding.py

输入是原 ToolCall、冻结 schema id、当前 credential 与 deadline；输出是仅供该 call 使用的 bound MCP client/execute handle。普通 tool dispatch 在锁外等待连接与远端执行，结束后关闭绑定，再把结果交 evidence/receipt。它与 static definition 拆开是为了让每次连接生命周期独立，且不把连接对象持久化。重连拿到不同 schema、凭证解析失败、期限到期或关闭期间失效时，此 call 失败/未知并释放资源；不能沿新 schema 改参数，也不能用上一个 call 的授权继续运行。

## 边界示例

远端在 bind 后宣布定义发生变化，不能将旧调用悄悄送给同名新 handler。确认所选 schema 和连接身份后再派发，结束时释放该调用资源。

[所属模块](README.md) · [示例文件](binding.py) · [相关现行合同](../../../../openspec/specs/tool-conversations/spec.md)
