# frozen_payload.py

输入是原 request 绑定的 branch/head、配置快照、历史闭合边界、材料来源和有效工具选择；输出是不可变的 canonical payload 与来源索引。sampler 持久 request 后 endpoint 只消费此 payload。它与 `model_messages.py` 分开，是为了把“哪些历史可见”的重建规则与“消息如何表达”分离；恢复遇到旧 head 时仍读出生版本。重新组装时若材料顺序变化，旧 request 不得被替换，只能创建明确的新 request。

## 边界示例

模型第一次发送后收到一条新 send。对原 requestRef 的重试仍需相同的历史截止点和材料；只有下一次新准备的请求可纳入那条消息。

关联职责：[core/context/model_messages.py](model_messages.md) · [core/sampler/request.py](../model/request.md)。

[所属模块](README.md) · [示例文件](frozen_payload.py) · [相关现行合同](../../../openspec/specs/timeline-branches/spec.md)
