# send.py · 让接纳回执与接收事实同时成立

一次 send 的稳定消息身份来自原 callRef。核对发送方及接收方的原材料权限和目标 turn 状态后，将 accepted 证据／回执所需事实与目标收件事实同批提交；传输成功表示“已接纳”，消费和采用在目标的安全边界发生。这条路径可组合 [inject.py](../inject.py) 的投递职责，具体提交仍由 session 协调。目标 [inbox.py](../inbox.py) 读取本次获准材料，标明发送者并持久标记 consumed；恢复要能区分 accepted 和 consumed。相同 callRef 的重试不创建第二条消息。

## 边界示例

同一 callRef 的 accepted 已写入，而发送方丢失响应。恢复应找回原收件与回执，不能在目标 inbox 再插入第二份正文。

关联职责：[core/conversation/inject.py](../inject.md)。

[所属模块](README.md) · [示例文件](send.py) · [相关现行合同](../../../../openspec/specs/conversation-delegation/spec.md)
