# 父子委派对抗性审计修复

## Why

独立审查复现了创建材料丢失来源、异步授权后仍提交 send、冻结 ask 被目标新历史影响，以及三语言观测/通信语义差异。需要在既有委派机制内修复，不增加协议或资源实体。

## What Changes

- 初始材料保留来源并受出生权限约束，系统副作用提交前重验授权。
- ask 使用同一冻结快照；生命周期摘要、send 按实际材料确定读取权限。
- 统一观测 reason 和协调期限，消费消息使用已授权快照。
- 对抗性验证 IDLE 唤醒、局部取消、恢复和三语言共同可观察行为。

## Capabilities

### Modified Capabilities

- `conversation-delegation`：来源、授权提交边界和协调执行语义。

## Impact

复用 conversation、ToolCall、request 和 inbox。首次正式发布前共同 schema 与包版本保持 0.1.0；不改变公开参数结构。
