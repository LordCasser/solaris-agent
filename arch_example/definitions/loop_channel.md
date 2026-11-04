# definition.py

声明 interval 与每轮 workflow 配置。输入是 channel 定义，输出是可被 server 验证并冻结的静态合同。它独立于 schedule，避免将配置合法性和某次时点计算混为一谈；interval 必须为正安全整数，不能声明不支持的交互控制。见 [loop-channel](../../openspec/specs/loop-channel/spec.md) 与 [workflow-channel](../../openspec/specs/workflow-channel/spec.md)。

## 边界示例

一个定义给出固定间隔及单轮 workflow 所需回调。若调度字段与 interactive 的用户插队策略混放，运行时就无法判断第二条输入究竟来自定时器还是新用户。

[所属模块](../core/execution/loop/README.md) · [示例文件](loop_channel.py) · [相关现行合同](../../openspec/specs/loop-channel/spec.md)
