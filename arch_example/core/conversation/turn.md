# turn.py · 表示一次处理的继续位置

同一个 conversation 可以保有历史，而每次处理有自己的 turnId、期限、有效工具、模型或工具批次位置和终态。工具批次闭合只表示可准备下一个请求；是否到了业务成功边界，还取决于创建入口。对一个旧 turn 发出的取消、send 或迟到采样都须核对原身份，不能作用于后来使用同一个主 conversation 的输入。

## 边界示例

主会话第二轮已开始时，第一轮迟到的 send 或 cancel 仍指向第一轮。复核原 turnId 才能避免跨轮吸收过期材料或取消错误目标。

关联职责：[channel/interactive/main_conversation.py](../execution/interactive/main_conversation.md)。

[所属模块](README.md) · [示例文件](turn.py) · [相关现行合同](../../../openspec/specs/conversation-delegation/spec.md)

持久记录形状见 [records/turn](../../records/turn/README.md)，这里负责当前轮的推进与资格。
