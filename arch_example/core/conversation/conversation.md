# conversation.py · 确定上下文和监督归属

标识当前 conversation、所处 submission、原历史以及创建方。主对话可跨多个 turn 延续；调查有独立历史；委派的 child 可追到实际创建它的父 turn 和 ToolCall。将“谁创建我”和“我可以读取什么”分开，既能在父级取消时找到后代，也能避免把整个父历史连同未授权材料复制给下游。session 仍持有唯一提交权。

## 边界示例

主对话和 child 在同一 session 共享提交次序，却拥有彼此隔离的上下文。创建归属使父级可取消 child，但不会自动允许父级读取它的私有历史。

[所属模块](README.md) · [示例文件](conversation.py) · [相关现行合同](../../../openspec/specs/conversation-delegation/spec.md)
