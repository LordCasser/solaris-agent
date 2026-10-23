## Why

固定 workflow 适合系统调用，但分析人员需要在同一上下文中继续提问，并在刷新后恢复消息和处理状态。本增量先解决连续对话、排队与可靠显示，再考虑插入和打断。

依据：[交互 PRD](../../../../docs/prd/interactive.md)，I-01、I-02。优先级 P2，对应 MVP-2；依赖已验收归档的 [add-tool-workflows](../2026-10-23-add-tool-workflows/proposal.md) 中对话、工具和收尾合同。实现及技术场景验收已完成，真实业务和 UI/IAM 接入仍待确认。

## What Changes

- 提供 defineInteractiveChannel 与唯一主 conversation，复用既有模型/工具循环。
- 接入 followUp、有界队列、多 turn、期限和失败时丢弃未纳入输入。
- 提供正文 delta、持久 messages、按输入观察及刷新/重连补历史。
- 报告实际 capabilities，未启用 steer/interrupt/manualCompact 时明确拒绝。

不做完整 Web 产品、真实威胁狩猎数据接入、模型委派、插入打断、压缩或反馈表单。W-05 阻塞压缩单独实施，本 change 在预算超限时明确结束本轮。

## Capabilities

### New Capabilities

- `interactive-channel`：持续对话、输入排队、流式显示与可恢复历史。

### Modified Capabilities

无；沿用 session-service 和 tool-conversations，不改变它们的权限与恢复合同。

## Impact

扩展 channel 装配、输入投递及公开消息投影。服务继续沿用同一 session 提交入口与存储，不新增聊天数据库、会话级事件总线或完整前端依赖。键盘操作和业务报告仍待确认。
