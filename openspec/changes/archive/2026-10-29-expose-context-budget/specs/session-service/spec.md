# session-service Specification

## Purpose
明确 request 预算查询按 requestRef 授权并定位到对应冻结输入。

## ADDED Requirements

### Requirement: 请求预算查询授权

按 requestRef 读取预算快照 SHALL 首先从指定 session/input 内定位实际模型请求，并使用其既有当前读取权限和归属规则。不得通过未授权 requestRef 判断受限 session 是否存在或读取其上下文内容。

#### Scenario: 获准读取 request 预算
- **WHEN** 调用方当前具有对应 session/input 的读取权
- **THEN** 服务可返回该 request 的只读预算投影

#### Scenario: 未授权读取其他主体 request
- **WHEN** 调用方对 request 所属 session 没有当前读取权
- **THEN** 服务拒绝且不返回窗口、估值、输入正文或可确认资源存在性的细节
