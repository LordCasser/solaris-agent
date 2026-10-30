# session-service Specification

## Purpose
为公开服务错误提供稳定、受权限约束的机器可读定位信息，并保证 SDK、HTTP、SSE 与历史结果一致。

## ADDED Requirements

### Requirement: 结构化服务错误

服务错误 SHALL 保留稳定的 `code` 与 `message`，并可附带可选的结构化 `details`。details SHALL 只描述解释本次错误所需、调用方有权获知的有限事实；不要求所有错误都提供 details。公开 details SHALL 使用 JSON object。SDK 生成的约束诊断以 constraint 标识判定位置，当前增量包括 material-read、target、generation、capacity 与 conversation-tools；按实际关联可含 conversationId、target、tool、sourceTool、sourceCallRef、limit、actual 或 callRef，不返回任意内部对象。相同失败经 SDK、HTTP、SSE `result.error` 和历史查询呈现时 SHALL 保持相同字段语义。

#### Scenario: 授权拒绝可定位
- **WHEN** 当前调用因 conversation、source 工具或 delegation target 不在允许范围而被拒绝
- **THEN** 错误保留既有 code，并在适用时提供调用方可见的相关标识或已声明上限，SDK 与 HTTP 返回相同 details

#### Scenario: 已接纳请求执行失败
- **WHEN** 已接纳请求在工具或执行步骤失败并提交错误结果
- **THEN** SSE `result.error` 与后续历史读取返回同一 code、message 和 details，不创建独立错误记录

#### Scenario: 传输不能表达 details
- **WHEN** 相同服务错误通过另一支持的传输方式返回
- **THEN** details 保持结构化字段并语义一致，不折叠进 message 文本

#### Scenario: 失败细节涉及受限材料
- **WHEN** 错误根因包含 credential、工具参数或结果正文、私有路径，或调用方无权访问的资源
- **THEN** 服务不在 details 中泄露这些值，也不通过错误确认受限资源是否存在

#### Scenario: 旧错误没有扩展信息
- **WHEN** 某类拒绝没有调用方可公开的额外定位事实
- **THEN** 服务仍返回原 code 与 message，details 可省略且不伪造空字段或内部诊断内容

### Requirement: 工具错误详情沿原调用保存

SDK 产生的工具失败详情 SHALL 随原 ToolCall 保存，公开工具事实可含可选 details。有 details 的模型工具错误回执 SHALL 使用 `{error:{code,message,details}}`，以便调用方定位拒绝；没有 details 的既有工具回执保持原合同。来源读取拒绝 SHALL 只失败本次协调操作，不把它升级为父级执行撤权。第一停止原因与终态 SHALL 保持不可覆盖，取消与迟到失败竞争仍遵循原提交顺序。

#### Scenario: 目标材料读取失败但父级仍可执行
- **WHEN** 已声明目标对交付材料的当前 read 授权被拒绝，父级自身执行权仍成立
- **THEN** 本次创建回执保存 conversation-forbidden 和 material-read 约束详情；父级仍可处理该错误并选择获准目标，未创建的 child 不占容量

#### Scenario: 迟到错误不覆盖取消
- **WHEN** 取消决定已持久提交后，在途调用返回带 details 的失败
- **THEN** 原取消和停止原因保持；后来的错误不得改写已确定终态或重新启动执行
