# inbox.py · 目标何时实际消费

按目标 turn 和接纳次序定位 pending 消息。在模型／工具批次闭合的安全边界，取出本次待处理的确定集合，检查这些材料的当前读取权；在同一提交中将消息追加到历史并标记为已消费。授权等待期间后来到达的消息留给下一次检查。这样，崩溃发生在“接纳后、消费前”时可以接着消费；发生在“消费后、下一次采样前”时不会重复追加。inbox 读取现有收件事实，内存唤醒信号仅提示调用方重查记录。[当前 consume 实现](../../../python/src/solaris_agent/core/execution/_delegation.py)

## 边界示例

消费集合已快照并开始等来源授权，其间又到达一条新的 send。只能标记本次已核对的消息为 consumed；新增消息应留给下一次消费。

关联职责：[channel/interactive/steer.py](../execution/interactive/steer.md) · [core/conversation/react_loop.py](react_loop.md) · [core/conversation/inject.py](inject.md)。

[所属模块](README.md) · [示例文件](inbox.py) · [相关现行合同](../../../openspec/specs/conversation-delegation/spec.md)
