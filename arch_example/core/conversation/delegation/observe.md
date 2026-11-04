# observe.py · 等待已经存在的工作

不传目标时观察当前 turn 的直属 child；显式 ID 可在同输入、同有效归属树内选择目标。返回内容限于状态、正在做什么以及计数。一次 wait 挂起原 ToolCall，释放模型和外部工具许可，提交或收件通知后再根据当前事实返回或继续等。登记监听和复核终态须覆盖“最后一个 child 恰在登记期间结束”的时序。否则单许可部署也可能永久卡在一个本应已结束的等待上。

## 边界示例

父级只有一张模型许可，child 还要采样。observe 若持有许可等待 child，会造成自锁；等待应保留原 ToolCall 身份并释放实际派发资源。

关联职责：[core/conversation/delegation/create_child.py](create_child.md) · [core/conversation/delegation/wait_graph.py](wait_graph.md)。

[所属模块](README.md) · [示例文件](observe.py) · [相关现行合同](../../../../openspec/specs/conversation-delegation/spec.md)
