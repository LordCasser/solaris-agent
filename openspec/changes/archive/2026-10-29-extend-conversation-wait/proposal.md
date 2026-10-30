## Why

用户要求吸收 Grow 的原 subagent 等待与完成唤醒机制，允许同一归属树内 conversation 互等，并检测、拒绝等待环。现有 `conversation_observe(wait=true)` 已能无采样等待直接 child，但无法等待兄弟；直接放宽目标检查会引入 A 等 B、B 等 A，以及 child 等待必须先收尾 child 的 ancestor 等死锁。

前置为已交付的 conversation-delegation、会话活动、当前授权和显式恢复合同。沿用 PRD 受监督委派范围，不引入通用 task 或新的执行层。

## What Changes

- 扩展原 conversation_observe：显式 ID 可选择同一输入、同一有效归属树内其他 conversation；省略 ID 仍选当前 turn 的直接 child，cancel 的控制范围保持直接 child。
- 等待挂起前在原串行提交边界检查显式等待和隐式父子收尾依赖，成环返回 wait-deadlock。复用原 ToolCall 的派发事实重建等待，不增加等待账本。
- 保留 wait-any、消息唤醒、原期限、取消、授权和状态摘要语义；完成先提交再唤醒，注册后重查，重启由宿主显式恢复。
- 创建回执附原 ID 的可调用 wait 参数；所有拥有 observe 的 conversation 都得到独立工作结束后等待原依赖的指引，避免 sleep 占位与模型轮询。

## Impact

共同 conversation-delegation@0.1.0 合同及三个原生实现、工具提示和验证更新。创建回执新增 wait 字段，观测目标权限扩大到同树状态摘要；正文仍经原 ask/来源授权读取，不增加输出或历史导出接口。首次正式发布前保持包和 schema 0.1.0，不发布兼容别名。跨 session/channel、跨输入或不同根的目标不开放。
