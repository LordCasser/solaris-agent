# main_conversation.py

建立或取得 session 的主 conversation，并把已接纳输入送入新 turn。输入必须绑定原 input、分支和冻结配置；输出是该 turn 的执行引用。它与 session 分开，是因为 conversation 拥有历史和 turn，而 session 拥有输入幂等、队列和提交边界。恢复时复用原身份；不能将失效输入挪到新分支或把 child 内容并入主流。

## 边界示例

第二次提问需要看第一轮的已提交证据和配对消息，但不能看仍在内存的旧 partial。主 conversation 保持身份，turn 和 input 则按本次提问重新确定。

关联职责：[channel/interactive/follow_up.py](follow_up.md) · [core/conversation/turn.py](../../conversation/turn.md)。

[所属模块](README.md) · [示例文件](main_conversation.py) · [相关现行合同](../../../../openspec/specs/interactive-channel/spec.md)
