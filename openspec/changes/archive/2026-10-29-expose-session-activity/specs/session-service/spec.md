# session-service Specification

## Purpose
为调用方提供从已提交 session 事实派生的活动快照、增量观察及稳定进度读取。

## ADDED Requirements

### Requirement: Session 活动投影与范围观察

服务 SHALL 从原持久 Journal 事实派生活动 snapshot 和增量，不维护第二份活动账本。HTTP SHALL 提供 `GET /channels/:channel/sessions/:sessionId/activity` 与 session 范围 `GET /channels/:channel/sessions/:sessionId/events`；既有输入范围观察继续使用原资源。快照 SHALL 为 `{sessionId,commitSeq,conversations,requests}`；conversation 项包含 conversationId、parentConversationId（根为 null）、turnId、generation、status、activity、modelCalls、toolCalls、lastEventAt，使用原创建归属关联 submission/call。无 conversation 请求使用 requests 项的 requestRef、purpose、status、conversationId:null 表达。增量事件 SHALL 使用 `type:"activity"` 或 `type:"tool"` 并携带原身份和 commitSeq；同一 session 的活动观察 SHALL 可选缩小到一个 conversation。无 conversation 的直接 request SHALL 如实标记为不属于 conversation，不得合成虚假 conversation。公开活动 SHALL 不含 role 字段。查询与观察只读，不启动或恢复工作；快照和增量交付均检查当前读取权限。

#### Scenario: session 活动快照
- **WHEN** 调用方具有 session 当前读取权并请求 activity snapshot
- **THEN** 服务返回同一提交边界的活动投影，并可从持久事实重建

#### Scenario: 缩小到一个 conversation
- **WHEN** 调用方请求 session 内某 conversation 的活动
- **THEN** 返回投影只包含该 conversation scope 的活动，不改变其他活动或执行状态

#### Scenario: 直接 request 未创建 conversation
- **WHEN** session 通过不创建 conversation 的 channel 执行 request
- **THEN** 活动投影保留 request 状态并明确无 conversation 归属，不创建占位 conversation

#### Scenario: 活动观察连接断开并重连
- **WHEN** 观察者断开后以当前合法 scope 重连
- **THEN** 服务提供当前快照及之后已提交增量，不丢失执行事实、不触发重复执行

#### Scenario: 读取权限撤销
- **WHEN** activity snapshot 或增量交付前调用方读取权失效或无法确认
- **THEN** 服务拒绝/关闭观察且丢弃未交付缓冲，不改变 session 执行

### Requirement: Input 进度的稳定读取路径

服务 SHALL 允许调用方通过 `find_input(request_id).progress` 获取该 request 所属 input 最近一次已提交的 progress；输入完成后仍返回最终已提交值。查询 SHALL 只读，不额外累计或持久化进度账本，并遵循既有当前读取授权。

#### Scenario: 活动 input 查询进度
- **WHEN** input 尚未终结且存在已提交 progress
- **THEN** 查找该 input 后的 progress 返回对应 request 最新已提交进度

#### Scenario: 已完成 input 查询进度
- **WHEN** input 已完成且不再变化
- **THEN** 相同读取路径返回最后已提交 progress，而不要求查询者定位内部 projection 字段

#### Scenario: progress 尚未产生
- **WHEN** 该 input 未提交任何 progress
- **THEN** progress.phase 继续反映既有输入状态，业务 progress.details 在没有已提交业务投影时可省略或为 null，不伪造空步骤或零进度
