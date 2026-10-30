## ADDED Requirements

### Requirement: 工具事实范围和真实身份

interactive 事实读取 SHALL 支持正常完成的主 conversation 和原输入所属 child；child 使用自身 turn 和真实父子归属，不要求其 turnId 与主输入相等。所有返回事实 SHALL 含真实 conversationId；workflow 另含 investigationRef，query scope 仍互斥。跨原输入/turn、未获准目标和跨 scope cursor SHALL 拒绝。

#### Scenario: 已完成 child 查询
- **WHEN** interactive child 正常完成且原调用方具备当前读取权
- **THEN** 原 requestId/conversationId 可读取 child 的工具事实及值，并保留自身 turn/call 范围

#### Scenario: workflow 事实关联活动
- **WHEN** 查询获准 workflow investigation 的工具事实
- **THEN** 每项同时含真实 conversationId 和 investigationRef，可与工具事件关联

### Requirement: 事实句柄永久失效

删除后旧句柄 SHALL 不能交付工具事实、inline 值、artifact 值或空页。读取 SHALL 在异步授权等待前后及交付前复核旧对象可用性，不能从同 ID 新对象取得数据。server/session close 的原观察失效合同 SHALL 同样适用。

#### Scenario: 删除完成后读取旧证据
- **WHEN** 删除空闲 session 完成后通过原 Session 查询工具事实或值
- **THEN** 返回句柄不可用错误，不返回保留在内存中的证据

#### Scenario: 授权等待期间删除并重建
- **WHEN** 旧读取在授权等待期间跨过删除及同 ID 显式重建
- **THEN** 旧读取失败，新 session 的数据不受影响
