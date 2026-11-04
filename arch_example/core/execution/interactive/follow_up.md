# follow_up.py

接纳 busy 时到达的 followUp，并在前项完成后按 FIFO 开始下一 turn。输入是新 requestId、分支和正文，输出是原 submission 的接纳/排队回执。队列由 session 持久拥有，channel 只定义其纳入主 conversation 的顺序；超过上限、前项停止后遗留的输入不得无声复活。行为见 [连续对话与有界队列](../../../../openspec/specs/interactive-channel/spec.md)。

## 边界示例

I0 在途时收到 I1，先给 I1 独立接纳回执，I0 的冻结请求不变。若 I0 成功收尾再取 I1；若原停止规则把 I1 标成 discarded，重开后不应把它复活。

关联职责：[session/driver.py](../driver.md) · [channel/interactive/main_conversation.py](main_conversation.md)。

[所属模块](README.md) · [示例文件](follow_up.py) · [相关现行合同](../../../../openspec/specs/interactive-channel/spec.md)
