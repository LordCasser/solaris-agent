# message.py · 统一的通信工具入口

conversation_message 的 mode 选择 ask 或 send。它从原 invocation 和 ToolCall 取得真实发送方、目标、原输入与期限，核对树归属和来源读取权，再交给对应机制。二者最终都通过同一个工具回执路径交付；调用方不能在参数中另报一个更高权限的 sender。普通工具或 MCP 映射也不能用同名注册取代系统行为。[工具定义与派发](../../tool/README.md)

## 边界示例

用户文本、ask 问题和 send 补充都可能长得像一句自然语言，真正的发送者与消息模式应来自已授权 ToolCall，不靠解析正文猜测控制动作。

[所属模块](README.md) · [示例文件](message.py) · [相关现行合同](../../../../openspec/specs/conversation-delegation/spec.md)
