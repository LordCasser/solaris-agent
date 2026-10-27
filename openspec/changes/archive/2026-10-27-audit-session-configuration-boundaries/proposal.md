# 复核会话配置提交边界

## Why
对抗审查发现输入授权与默认值更新之间的竞态、ask 直接提交绕过共享额度检查，以及共享逻辑额度误替换原 turn 重试上限。需要按既有配置/委派合同修复三语言差异。

## What Changes
- 输入接纳在授权等待后重比配置并重新授权新选择，重复输入保持原事实。
- ask 与其他请求共用冻结和共享额度的串行检查，超额不保存新请求。
- 共享逻辑额度与宿主原 turn/重试上限独立，关闭重开不阻断原本允许的安全重放。
- 仍属初始 0.1.0，不增加 schema 或包版本。

## Impact
共同边界见 [session-configuration](../../../specs/session-configuration/spec.md) 和 [conversation-delegation](../../../specs/conversation-delegation/spec.md)；修复实现与失败/恢复验证，不扩展配置面。
