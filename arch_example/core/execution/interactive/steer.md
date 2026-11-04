# steer.py

目标设计中的 steer 控制入口，接收对活动 turn 的新指令并返回接纳或拒绝结果。它独立于普通 followUp，因为 steer 会影响当前执行而 followUp 只排队。此能力尚未交付；当前合同明确要求声明能力并拒绝未启用的 steer/interrupt/manualCompact。若目标活动 turn 已结束，回退策略尚未确定，不能在文档或实现中假定转成 followUp、重开 turn 或丢弃请求。具体见 [实际能力声明](../../../../openspec/specs/interactive-channel/spec.md)。

## 边界示例

目标例：R 已发出，用户明确要求当前调查缩短时间范围。R 的重试仍读取 R；调整最多影响获准接纳后的下一份新请求。目标 turn 已关闭时能否接纳须在共同规范确定。

关联职责：[core/conversation/inbox.py](../../conversation/inbox.md)。

[所属模块](README.md) · [示例文件](steer.py) · [相关现行合同](../../../../openspec/specs/interactive-channel/spec.md)
