# session-service Specification

## Purpose
允许业务调用方将非唯一业务 metadata 随 session 初始化保存、在授权范围内枚举/读取 session，并安全删除静止 session。

## ADDED Requirements

### Requirement: Session metadata 原子创建与读取

session create SHALL 可携带 JSON object metadata，首次省略时保持缺省；显式非 object metadata SHALL 返回 invalid-metadata/400；SDK 惯用拼写及 HTTP 的 create 请求均使用 metadata，并 SHALL 在首次 session 初始化持久提交时与 session 身份、归属原子保存。相同 channel/sessionId 的幂等 create SHALL 返回首次保存的 metadata，不以重试参数覆盖。metadata 中的业务 ID SHALL 作为普通值处理，不隐含唯一约束或重复创建拒绝。授权的 session view 与 list SHALL 读取已保存的 metadata；它们 SHALL 不恢复或调度 session。

#### Scenario: 首次创建携带 metadata
- **WHEN** 主体在创建新 session 时提交 metadata
- **THEN** 服务在确认创建前将 metadata 与初始化同批持久化，后续获准 view/list 返回相同值

#### Scenario: 创建写入中断
- **WHEN** 初始化与 metadata 批次未完整提交便发生存储中断
- **THEN** 服务不确认创建，也不暴露只有 session 或只有 metadata 的半成品；恢复按原 Journal 原子性处理

#### Scenario: 相同 ID 使用不同 metadata 重试
- **WHEN** 首次创建已保存 metadata M1，调用方以相同 sessionId 及 metadata M2 重试 create
- **THEN** 服务返回原 session 和 M1，不覆盖为 M2

#### Scenario: 业务 ID 重复
- **WHEN** 两个获准创建的 session metadata 含相同业务 ID
- **THEN** 服务按各自 session 身份保存并返回该值，不自动判重或合并 session

#### Scenario: 未授权枚举或读取
- **WHEN** 主体请求其无权访问的 channel/主体 session list 或 view
- **THEN** 服务不返回 metadata，也不泄露被隔离 session 的存在性

### Requirement: 授权的 Session 列举

服务 SHALL 提供获准调用方按可访问 channel 与主体列举 session 的只读入口。列表仅含当前可读取的 session 和公开 metadata；列举不触发恢复、调度或创建。

#### Scenario: 列举调用方可读 session
- **WHEN** 调用方在 channel 上具有当前列举/读取权限
- **THEN** 服务只返回该授权范围内的 session 标识与公开视图，包括已保存 metadata

#### Scenario: 枚举期间权限变化
- **WHEN** 列表生成或逐项交付时读取授权撤销或无法确认
- **THEN** 服务拒绝或停止交付受限条目，不改变 session 执行状态

### Requirement: 仅删除静止 Session

HTTP SHALL 提供 `DELETE /channels/:channel/sessions/:sessionId`，SDK 提供对应操作并检查当前 delete 权限；成功返回 204，不存在的对象返回 session-not-found/404。服务 SHALL 仅允许删除没有在途调用、排队或待执行输入、活动 loop 调度/轮次、未收尾子工作及待提交事务的 session。检查与删除 SHALL 在原 session 串行提交/生命周期边界内完成。忙碌时服务 SHALL 返回 409 session-busy 明确拒绝且不得隐式取消、停止或修改其工作。删除接受后，session SHALL 先从可见集合移除，再清除 Journal 与关联 session 文件；已移除的 session 不得因删除中断而由 list/open/recover 作为有效 session 重新呈现。

#### Scenario: 删除静止 session
- **WHEN** 当前主体有删除权限，且 session 无活动、排队、调度或待提交工作
- **THEN** 服务先将 session 从可见集合移除，再清除持久 Journal/文件，成功返回删除完成

#### Scenario: 删除活动 session
- **WHEN** session 存在在途请求、排队/待执行输入、活动 loop 或未收尾子工作
- **THEN** 服务拒绝删除，不隐式取消、停止调度或丢弃输入

#### Scenario: 删除与新输入竞争
- **WHEN** delete 与输入接纳同时到达
- **THEN** 串行边界只允许一个先完成：若输入先接纳则 delete 按忙碌拒绝；若 delete 先将 session 移出可见集合，输入不得重新创建或接纳到被删除 session

#### Scenario: 文件清理中断
- **WHEN** session 已从可见集合移除，但文件清理中断或部分失败
- **THEN** 服务报告删除未完成/存储错误，但 list/open/recover 不得把该 session 作为有效对象复活


#### Scenario: 删除后显式重建同一 ID
- **WHEN** 静止 session 已被移出可见集合，调用方随后显式 create 同一 channel/sessionId
- **THEN** 服务创建新的 session 对象；原句柄、迟到授权或旧清理只能影响旧对象，不能修改或删除新对象

#### Scenario: 已停止 loop 删除
- **WHEN** loop 的未来调度已明确停止且所有轮次及子工作已收尾
- **THEN** 服务允许获准调用方删除，不因 kind 为 loop 而一概拒绝

#### Scenario: 删除与服务关闭竞争
- **WHEN** 已接受删除仍在清除移出可见集合的文件，宿主关闭 server
- **THEN** 关闭等待该受控 I/O 完成后才释放存储卷所有权，旧对象不恢复为有效 session
