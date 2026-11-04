# cancel_child.py · 局部取消的控制范围

由创建方的当前 turn 定位直属 child，保存停止决定并向该 child 的后代传递，再等待受控本地调用收尾。兄弟仅凭 conversationId 没有此控制权。网络调用已发出时，取消本地等待无法撤销外部副作用。已保存的证据或终态保留原归属，迟到结果不能覆盖第一个有效停止决定。其余兄弟仍可运行，除非已有更大范围的父级或 session 停止。

## 边界示例

A 和 B 是同一父级的两个调查。取消 A 应能收尾 A 的后代而让 B 继续；若沿 sessionId 广播取消，就把局部控制错误扩大到整个输入。

[所属模块](README.md) · [示例文件](cancel_child.py) · [相关现行合同](../../../../openspec/specs/conversation-delegation/spec.md)
