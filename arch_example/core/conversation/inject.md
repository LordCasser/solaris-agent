# inject.py · 内部材料如何被持久接纳

目标结构中供发送方复用的投递操作。输入需要能定位目标 turn、原消息身份、正文和经核对的来源；接纳后存为待消费材料。该操作本身不要求启动 driver。对应已交付行为的一个调用方是 delegation/send，它还负责发送方身份、当前权限、成功回执与收件事实的原子关系。抽出投递操作只为让接收路径可复用，不能让 send 先写自己的成功、随后另开一笔提交写收件。通用 inject 没有现行外部 HTTP 或 SDK 输入模式。[send 合同](../../../openspec/specs/conversation-delegation/spec.md)

## 边界示例

子调查投递证据时父级正在等待，投递可以通知原等待者重新核对收件。内部材料本身不创建新的 submission 或空闲 turn，旧请求 R 的重试仍用原 payload。

关联职责：[core/conversation/delegation/send.py](delegation/send.md) · [core/conversation/inbox.py](inbox.md)。

[所属模块](README.md) · [示例文件](inject.py) · [相关现行合同](../../../openspec/specs/conversation-delegation/spec.md)
